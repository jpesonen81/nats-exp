package cmd

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// sampleSpecs picks n distinct specs at random.
func sampleSpecs(rng *rand.Rand, candidates []streamSpec, n int) []streamSpec {
	if n > len(candidates) {
		n = len(candidates)
	}
	perm := rng.Perm(len(candidates))
	out := make([]streamSpec, 0, n)
	for _, idx := range perm[:n] {
		out = append(out, candidates[idx])
	}
	return out
}

// pauseCtx sleeps for d or until ctx is done. It reports whether
// the pause completed (false on ctx cancellation).
func pauseCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// manageSubPool spawns roaming subscriber workers up to the target
// pool size at the spawn interval. It returns only after ctx is
// done AND every spawned worker has finished.
func manageSubPool(ctx context.Context, js jetstream.JetStream, specs []streamSpec, cfg subPoolConfig, poolRNG *rand.Rand, stats *swarmStats, consumers *swarmConsumerSet) {
	candidates := specsInSectorRange(specs, cfg.SectorMin, cfg.SectorMax)
	if len(candidates) == 0 {
		stats.logEvent(fmt.Sprintf("SUB pool %s: no provisioned streams in sector range [%d, %d]", cfg.Role, cfg.SectorMin, cfg.SectorMax))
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
			stats.ActiveSubs.Add(1)
			seq++
			id := fmt.Sprintf("%s-%d", cfg.Role, seq)
			ttl := randomDuration(poolRNG, cfg.TTLMin, cfg.TTLMax)
			workerRNG := childRand(poolRNG)
			stats.logEvent(fmt.Sprintf("SUB + %s spawned (TTL %s)", id, ttl.Round(time.Second)))

			poolWG.Add(1)
			go func(workerID string, life time.Duration, workerRNG *rand.Rand) {
				defer poolWG.Done()
				defer poolActive.Add(-1)
				defer stats.ActiveSubs.Add(-1)
				defer stats.logEvent(fmt.Sprintf("SUB - %s retired", workerID))
				subscribeWorker(ctx, js, candidates, cfg, workerID, workerRNG, life, stats, consumers)
			}(id, ttl, workerRNG)
		}
	}
}

func subscribeWorker(ctx context.Context, js jetstream.JetStream, candidates []streamSpec, cfg subPoolConfig, workerID string, workerRNG *rand.Rand, life time.Duration, stats *swarmStats, consumers *swarmConsumerSet) {
	wCtx, wCancel := context.WithTimeout(ctx, life)
	defer wCancel()

	numStreams := randomInt(workerRNG, cfg.StreamsPerWorkerMin, cfg.StreamsPerWorkerMax)
	chosen := sampleSpecs(workerRNG, candidates, numStreams)

	var subWG sync.WaitGroup
	for _, spec := range chosen {
		streamRNG := childRand(workerRNG)
		subWG.Add(1)
		go func(spec streamSpec, streamRNG *rand.Rand) {
			defer subWG.Done()
			consumeStreamLoop(wCtx, js, spec, cfg, streamRNG, stats, consumers)
		}(spec, streamRNG)
	}
	subWG.Wait()
}

// consumeStreamLoop pull-consumes one stream under a run-scoped
// durable consumer shared by all workers on that stream. The run
// cleans up owned consumers after every worker has exited.
// It re-resolves the stream/consumer each round so a chaos-deleted
// stream is picked back up once respawned. A worker ending mid-work
// leaves the message pending (unacked).
func consumeStreamLoop(ctx context.Context, js jetstream.JetStream, spec streamSpec, cfg subPoolConfig, rng *rand.Rand, stats *swarmStats, consumers *swarmConsumerSet) {
	for {
		if ctx.Err() != nil {
			return
		}
		stream, err := js.Stream(ctx, spec.Name)
		if err != nil {
			if !pauseCtx(ctx, 400*time.Millisecond) {
				return
			}
			continue
		}
		cons, err := consumers.createOrGet(ctx, stream, spec.Name, jetstream.ConsumerConfig{
			AckPolicy: jetstream.AckExplicitPolicy,
			AckWait:   4 * time.Second,
		})
		if err != nil {
			if !pauseCtx(ctx, 400*time.Millisecond) {
				return
			}
			continue
		}
		msgs, err := cons.Fetch(1, jetstream.FetchMaxWait(800*time.Millisecond))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			continue
		}
		for msg := range msgs.Messages() {
			work := randomDuration(rng, cfg.WorkMin, cfg.WorkMax)
			if !pauseCtx(ctx, work) {
				return
			}
			if rng.Float64() < cfg.FailureProb {
				// Delayed NAK: avoids an immediate-redelivery
				// hot loop on a permanently failing message.
				if work > 0 {
					_ = msg.NakWithDelay(work)
				} else {
					_ = msg.Nak()
				}
				stats.SubNak.Add(1)
				continue
			}
			if err := msg.Ack(); err != nil {
				stats.SubAckErr.Add(1)
				stats.logEvent(fmt.Sprintf("SUB ack on %s failed: %v", spec.Name, err))
			} else {
				stats.SubAck.Add(1)
			}
		}
	}
}
