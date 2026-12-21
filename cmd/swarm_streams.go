package cmd

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// streamSpec is one provisioned stream in a swarm run.
type streamSpec struct {
	Index           int // 1-based sector number from generation
	Name            string
	Subject         string // stream subject pattern, e.g. "swarm.05.events.>"
	Retention       string
	RetentionPolicy jetstream.RetentionPolicy
	MaxAge          time.Duration

	ChaosDeleteProb float64
	ChaosPurgeProb  float64
}

// publishSubject derives the concrete subject to publish event to
// from the stream's subject pattern: a trailing ".>" or ".*" is
// replaced by the event; a concrete subject is used unchanged.
func (s streamSpec) publishSubject(event string) string {
	switch {
	case s.Subject == ">":
		return event
	case strings.HasSuffix(s.Subject, ".>"):
		return strings.TrimSuffix(s.Subject, ">") + event
	case strings.HasSuffix(s.Subject, ".*"):
		return strings.TrimSuffix(s.Subject, "*") + event
	default:
		return s.Subject
	}
}

func retentionPolicyOf(name string) jetstream.RetentionPolicy {
	switch name {
	case "workqueue":
		return jetstream.WorkQueuePolicy
	case "interest":
		return jetstream.InterestPolicy
	default:
		return jetstream.LimitsPolicy
	}
}

// generateStreamSpecs builds specs without touching the server:
// names, subjects, and per-stream randomized retention/max-age.
func generateStreamSpecs(gen streamGeneratorConfig, rng *rand.Rand) []streamSpec {
	specs := make([]streamSpec, 0, gen.Count)
	for i := 1; i <= gen.Count; i++ {
		retention := gen.Retentions[rng.IntN(len(gen.Retentions))]
		specs = append(specs, streamSpec{
			Index:           i,
			Name:            streamNameFor(gen.NamePrefix, i),
			Subject:         streamSubjectFor(gen.SubjectTemplate, i),
			Retention:       retention,
			RetentionPolicy: retentionPolicyOf(retention),
			MaxAge:          randomDuration(rng, gen.MaxAgeMin, gen.MaxAgeMax),
			ChaosDeleteProb: gen.ChaosDeleteProb,
			ChaosPurgeProb:  gen.ChaosPurgeProb,
		})
	}
	return specs
}

func provisionStream(ctx context.Context, js jetstream.JetStream, spec streamSpec) error {
	_, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      spec.Name,
		Subjects:  []string{spec.Subject},
		Retention: spec.RetentionPolicy,
		MaxAge:    spec.MaxAge,
	})
	if err != nil {
		return fmt.Errorf("create stream %q: %w", spec.Name, err)
	}
	return nil
}

// provisionStreams creates (or updates) every generated stream,
// skipping-and-counting failures, and errors only if none could
// be provisioned.
func provisionStreams(ctx context.Context, js jetstream.JetStream, gen streamGeneratorConfig, rng *rand.Rand, stats *swarmStats) ([]streamSpec, error) {
	var ok []streamSpec
	for _, spec := range generateStreamSpecs(gen, rng) {
		if err := provisionStream(ctx, js, spec); err != nil {
			// A pre-existing stream from an earlier run may
			// reject updates (e.g. retention changes). Adopt
			// it when its subjects already satisfy the spec.
			if existing, ferr := js.Stream(ctx, spec.Name); ferr == nil {
				if info, ierr := existing.Info(ctx); ierr == nil && subjectCoveredByAny(spec.Subject, info.Config.Subjects) {
					stats.logEvent(fmt.Sprintf("Adopting existing stream %s (update rejected: %v)", spec.Name, err))
					ok = append(ok, spec)
					stats.StreamsProvisioned.Add(1)
					continue
				}
			}
			stats.StreamErrors.Add(1)
			stats.logEvent(fmt.Sprintf("ERR creating %s: %v", spec.Name, err))
			continue
		}
		ok = append(ok, spec)
		stats.StreamsProvisioned.Add(1)
	}
	stats.logEvent(fmt.Sprintf("Provisioned %d streams", len(ok)))
	if len(ok) == 0 {
		return nil, fmt.Errorf("no streams provisioned")
	}
	return ok, nil
}
