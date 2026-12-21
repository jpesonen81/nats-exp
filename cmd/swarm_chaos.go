package cmd

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// chaosTickBase and chaosRespawnDelay are variables so tests can
// shorten the reaper cadence; production defaults match the
// snippet (tick every ~2-3.5s, 1.2s respawn delay).
var (
	chaosTickBase       = 2 * time.Second
	chaosRespawnDelay   = 1200 * time.Millisecond
	chaosRestoreTimeout = 15 * time.Second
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

type chaosRestoreError struct {
	err error
}

func (e *chaosRestoreError) Error() string {
	return fmt.Sprintf("restore deleted streams after chaos shutdown: %v", e.err)
}

func (e *chaosRestoreError) Unwrap() error {
	return e.err
}

func swarmShutdownResult(ctx context.Context, err error) error {
	var restoreErr *chaosRestoreError
	var consumerCleanupErr *swarmConsumerCleanupError
	if errors.As(err, &restoreErr) || errors.As(err, &consumerCleanupErr) {
		return err
	}
	return shutdownResult(ctx, err)
}

// runChaosReaper periodically deletes or purges random streams
// according to each stream's configured probabilities, respawning
// deleted streams (with retry) so the swarm keeps running.
// Returns only after ctx is done and all deleted streams are restored.
func runChaosReaper(ctx context.Context, js jetstream.JetStream, specs []streamSpec, stats *swarmStats, reaperID int, rng *rand.Rand) (result error) {
	if len(specs) == 0 {
		return nil
	}
	pending := make(map[string]struct{})
	defer func() {
		if len(pending) == 0 {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), chaosRestoreTimeout)
		defer cancel()
		if err := restoreDeletedStreams(cleanupCtx, js, specs, pending, stats, reaperID); err != nil {
			result = errors.Join(result, &chaosRestoreError{err: err})
		}
	}()

	ticker := time.NewTicker(chaosInterval(rng))
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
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
				pending[spec.Name] = struct{}{}
				stats.ChaosNukes.Add(1)
				stats.logEvent(fmt.Sprintf("CHAOS-%d NUKED %s! Respawning...", reaperID, spec.Name))
				if !pauseCtx(ctx, chaosRespawnDelay) {
					return nil
				}
				for {
					if err := restoreStream(ctx, js, spec); err == nil {
						delete(pending, spec.Name)
						break
					} else {
						stats.ChaosErr.Add(1)
						stats.logEvent(fmt.Sprintf("CHAOS-%d respawn %s failed: %v (retrying)", reaperID, spec.Name, err))
					}
					if !pauseCtx(ctx, 400*time.Millisecond) {
						return nil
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

func restoreDeletedStreams(ctx context.Context, js jetstream.JetStream, specs []streamSpec, pending map[string]struct{}, stats *swarmStats, reaperID int) error {
	var restoreErrors []error
	for _, spec := range specs {
		if _, deleted := pending[spec.Name]; !deleted {
			continue
		}
		for {
			if err := restoreStream(ctx, js, spec); err == nil {
				delete(pending, spec.Name)
				stats.logEvent(fmt.Sprintf("CHAOS-%d RESTORED %s during shutdown", reaperID, spec.Name))
				break
			} else {
				stats.ChaosErr.Add(1)
				if !pauseCtx(ctx, 400*time.Millisecond) {
					restoreErrors = append(restoreErrors, fmt.Errorf("stream %q: %w", spec.Name, err))
					break
				}
			}
		}
	}
	return errors.Join(restoreErrors...)
}

func restoreStream(ctx context.Context, js jetstream.JetStream, spec streamSpec) error {
	if err := provisionStream(ctx, js, spec); err != nil {
		return err
	}
	stream, err := js.Stream(ctx, spec.Name)
	if err != nil {
		return fmt.Errorf("verify stream %q after provisioning: %w", spec.Name, err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return fmt.Errorf("verify stream %q info after provisioning: %w", spec.Name, err)
	}
	if !subjectCoveredByAny(spec.Subject, info.Config.Subjects) {
		return fmt.Errorf("verify stream %q: configured subjects %v do not cover %q", spec.Name, info.Config.Subjects, spec.Subject)
	}
	return nil
}
