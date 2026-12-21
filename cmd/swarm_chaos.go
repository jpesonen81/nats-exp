package cmd

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// chaosTickBase and chaosRespawnDelay are variables so tests can
// shorten the reaper cadence; production defaults match the
// snippet (tick every ~2-3.5s, 1.2s respawn delay).
var (
	chaosTickBase     = 2 * time.Second
	chaosRespawnDelay = 1200 * time.Millisecond
)

func chaosInterval(rng *rand.Rand) time.Duration {
	return chaosTickBase + time.Duration(rng.Int64N(int64(1500*time.Millisecond)))
}

// chaosEnabled reports whether chaos reapers should run: the
// operator must explicitly pass --allow-chaos AND the plan must
// configure non-zero chaos probabilities.
func chaosEnabled(plan swarmPlan, allow bool) bool {
	return allow && (plan.Streams.ChaosDeleteProb > 0 || plan.Streams.ChaosPurgeProb > 0)
}

// runChaosReaper periodically deletes or purges random streams
// according to each stream's configured probabilities, respawning
// deleted streams (with retry) so the swarm keeps running.
// Returns only after ctx is done.
func runChaosReaper(ctx context.Context, js jetstream.JetStream, specs []streamSpec, stats *swarmStats, reaperID int, rng *rand.Rand) {
	if len(specs) == 0 {
		return
	}
	ticker := time.NewTicker(chaosInterval(rng))
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			spec := specs[rng.IntN(len(specs))]
			roll := rng.Float64()

			switch {
			case roll < spec.ChaosDeleteProb:
				if err := js.DeleteStream(ctx, spec.Name); err != nil {
					stats.ChaosErr.Add(1)
					stats.logEvent(fmt.Sprintf("CHAOS-%d delete %s failed: %v", reaperID, spec.Name, err))
					continue
				}
				stats.ChaosNukes.Add(1)
				stats.logEvent(fmt.Sprintf("CHAOS-%d NUKED %s! Respawning...", reaperID, spec.Name))
				if !pauseCtx(ctx, chaosRespawnDelay) {
					return
				}
				for {
					if err := provisionStream(ctx, js, spec); err == nil {
						break
					} else {
						stats.ChaosErr.Add(1)
						stats.logEvent(fmt.Sprintf("CHAOS-%d respawn %s failed: %v (retrying)", reaperID, spec.Name, err))
					}
					if !pauseCtx(ctx, 400*time.Millisecond) {
						return
					}
				}
				stats.logEvent(fmt.Sprintf("CHAOS-%d RESPAWNED %s", reaperID, spec.Name))

			case roll < spec.ChaosDeleteProb+spec.ChaosPurgeProb:
				stream, err := js.Stream(ctx, spec.Name)
				if err != nil {
					stats.ChaosErr.Add(1)
					continue
				}
				if err := stream.Purge(ctx); err != nil {
					stats.ChaosErr.Add(1)
					stats.logEvent(fmt.Sprintf("CHAOS-%d purge %s failed: %v", reaperID, spec.Name, err))
					continue
				}
				stats.ChaosPurges.Add(1)
				stats.logEvent(fmt.Sprintf("CHAOS-%d PURGED %s", reaperID, spec.Name))
			}
		}
	}
}
