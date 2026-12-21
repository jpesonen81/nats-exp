package cmd

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// specsInSectorRange filters provisioned specs to a sector range,
// preserving the generation index mapping even when provisioning
// skipped some streams.
func specsInSectorRange(specs []streamSpec, min, max int) []streamSpec {
	var out []streamSpec
	for _, s := range specs {
		if s.Index >= min && s.Index <= max {
			out = append(out, s)
		}
	}
	return out
}

// managePubPool spawns publisher workers up to the target pool
// size at the spawn interval. It returns only after ctx is done
// AND every spawned worker has finished.
func managePubPool(ctx context.Context, nc *nats.Conn, js jetstream.JetStream, specs []streamSpec, cfg pubPoolConfig, rng *swarmRNG, stats *swarmStats) {
	candidates := specsInSectorRange(specs, cfg.SectorMin, cfg.SectorMax)
	if len(candidates) == 0 {
		stats.logEvent(fmt.Sprintf("PUB pool %s: no provisioned streams in sector range [%d, %d]", cfg.Role, cfg.SectorMin, cfg.SectorMax))
		return
	}

	var poolActive atomic.Int32
	var poolWG sync.WaitGroup
	var seq uint64

	ticker := time.NewTicker(cfg.SpawnInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			poolWG.Wait()
			return
		case <-ticker.C:
			if int(poolActive.Load()) >= cfg.TargetPoolSize {
				continue
			}
			poolActive.Add(1)
			stats.ActivePubs.Add(1)
			seq++
			id := fmt.Sprintf("%s-%d", cfg.Role, seq)
			ttl := randomDuration(rng.NewRand(), cfg.TTLMin, cfg.TTLMax)
			stats.logEvent(fmt.Sprintf("PUB + %s spawned (TTL %s)", id, ttl.Round(time.Second)))

			poolWG.Add(1)
			go func(workerID string, life time.Duration) {
				defer poolWG.Done()
				defer poolActive.Add(-1)
				defer stats.ActivePubs.Add(-1)
				defer stats.logEvent(fmt.Sprintf("PUB - %s retired", workerID))
				publishWorker(ctx, nc, js, candidates, cfg, workerID, rng.NewRand(), life, stats)
			}(id, ttl)
		}
	}
}

func publishWorker(ctx context.Context, nc *nats.Conn, js jetstream.JetStream, candidates []streamSpec, cfg pubPoolConfig, workerID string, rng *rand.Rand, life time.Duration, stats *swarmStats) {
	wCtx, wCancel := context.WithTimeout(ctx, life)
	defer wCancel()

	ticker := time.NewTicker(cfg.PublishInterval)
	defer ticker.Stop()

	var seq uint64
	for {
		select {
		case <-wCtx.Done():
			return
		case <-ticker.C:
			seq++

			// Rogue core traffic: publish somewhere no stream
			// backs, falling back to a plain core publish.
			if rng.Float64() < cfg.RogueCoreProb {
				subj := fmt.Sprintf("rogue.untracked.%d", rng.IntN(999))
				if _, err := js.Publish(wCtx, subj, []byte("rogue-ping")); err != nil {
					if cerr := nc.Publish(subj, []byte("rogue-core-fallback")); cerr != nil {
						stats.CorePubErr.Add(1)
						stats.logEvent(fmt.Sprintf("PUB %s rogue core publish failed: %v", workerID, cerr))
					} else {
						stats.CorePubOK.Add(1)
						stats.RogueCore.Add(1)
					}
				} else {
					stats.JSPubOK.Add(1)
				}
				continue
			}

			spec := candidates[rng.IntN(len(candidates))]
			event := cfg.EventTypes[rng.IntN(len(cfg.EventTypes))]
			subj := spec.publishSubject(event)
			payload := []byte(fmt.Sprintf(`{"pub":%q,"seq":%d,"event":%q,"ts":%d}`, workerID, seq, event, time.Now().UnixMilli()))
			if _, err := js.Publish(wCtx, subj, payload); err != nil {
				stats.JSPubErr.Add(1)
				if wCtx.Err() != nil {
					stats.logEvent(fmt.Sprintf("PUB %s publish to %s failed while stopping: %v", workerID, subj, err))
					continue
				}
				if cerr := nc.Publish(subj, payload); cerr != nil {
					stats.CorePubErr.Add(1)
					stats.logEvent(fmt.Sprintf("PUB %s JetStream publish to %s failed: %v; core fallback failed: %v", workerID, subj, err, cerr))
				} else {
					stats.CorePubOK.Add(1)
					stats.logEvent(fmt.Sprintf("PUB %s JetStream publish to %s failed: %v; core fallback succeeded", workerID, subj, err))
				}
			} else {
				stats.JSPubOK.Add(1)
			}
		}
	}
}
