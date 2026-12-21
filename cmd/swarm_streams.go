package cmd

import (
	"context"
	"errors"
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
	_, err := provisionStreamWithPlan(ctx, js, spec, nil)
	return err
}

func provisionStreamForPlan(ctx context.Context, js jetstream.JetStream, spec streamSpec, gen streamGeneratorConfig) (streamSpec, error) {
	return provisionStreamWithPlan(ctx, js, spec, &gen)
}

func provisionStreamWithPlan(ctx context.Context, js jetstream.JetStream, spec streamSpec, gen *streamGeneratorConfig) (streamSpec, error) {
	stream, err := js.Stream(ctx, spec.Name)
	if err == nil {
		return prepareExistingSwarmStream(ctx, js, stream, spec, gen)
	}

	config := jetstream.StreamConfig{
		Name:      spec.Name,
		Subjects:  []string{spec.Subject},
		Retention: spec.RetentionPolicy,
		MaxAge:    spec.MaxAge,
	}
	_, err = js.CreateStream(ctx, config)
	if err != nil {
		stream, lookupErr := js.Stream(ctx, spec.Name)
		if lookupErr != nil {
			return spec, fmt.Errorf("create stream %q: %w", spec.Name, err)
		}
		return prepareExistingSwarmStream(ctx, js, stream, spec, gen)
	}
	return spec, nil
}

type streamConfigCompatibilityError struct {
	err error
}

func (e *streamConfigCompatibilityError) Error() string {
	return e.err.Error()
}

func (e *streamConfigCompatibilityError) Unwrap() error {
	return e.err
}

func prepareExistingSwarmStream(ctx context.Context, js jetstream.JetStream, stream jetstream.Stream, spec streamSpec, gen *streamGeneratorConfig) (streamSpec, error) {
	info, err := stream.Info(ctx)
	if err != nil {
		return spec, fmt.Errorf("fetch stream %q info: %w", spec.Name, err)
	}
	if gen == nil {
		if info.Config.Retention != spec.RetentionPolicy {
			return spec, &streamConfigCompatibilityError{err: fmt.Errorf(
				"existing stream %q has retention %v, expected %v",
				spec.Name, info.Config.Retention, spec.RetentionPolicy)}
		}
		if info.Config.MaxAge != spec.MaxAge {
			return spec, &streamConfigCompatibilityError{err: fmt.Errorf(
				"existing stream %q has max age %s, expected %s",
				spec.Name, info.Config.MaxAge, spec.MaxAge)}
		}
	} else {
		retention := ""
		for _, allowed := range gen.Retentions {
			if retentionPolicyOf(allowed) == info.Config.Retention {
				retention = allowed
				break
			}
		}
		if retention == "" {
			return spec, &streamConfigCompatibilityError{err: fmt.Errorf(
				"existing stream %q has retention %v, not allowed by the plan",
				spec.Name, info.Config.Retention)}
		}
		if !maxAgeAllowedByPlan(info.Config.MaxAge, gen.MaxAgeMin, gen.MaxAgeMax) {
			maxAgeRange := fmt.Sprintf("[%s, %s)", gen.MaxAgeMin, gen.MaxAgeMax)
			if gen.MaxAgeMax <= gen.MaxAgeMin {
				maxAgeRange = gen.MaxAgeMin.String()
			}
			return spec, &streamConfigCompatibilityError{err: fmt.Errorf(
				"existing stream %q has max age %s, outside the plan range %s",
				spec.Name, info.Config.MaxAge, maxAgeRange)}
		}
		spec.Retention = retention
		spec.RetentionPolicy = info.Config.Retention
		spec.MaxAge = info.Config.MaxAge
	}
	if err := ensureStreamSubjects(ctx, js, info.Config, []string{spec.Subject}); err != nil {
		return spec, err
	}
	return spec, nil
}

func maxAgeAllowedByPlan(maxAge, min, max time.Duration) bool {
	if max <= min {
		return maxAge == min
	}
	return maxAge >= min && maxAge < max
}

// provisionStreams creates missing streams and updates only the
// subject list of compatible existing streams. Existing retention
// and max-age values are preserved in the returned specs.
func provisionStreams(ctx context.Context, js jetstream.JetStream, gen streamGeneratorConfig, rng *rand.Rand, stats *swarmStats) ([]streamSpec, error) {
	var ok []streamSpec
	for _, spec := range generateStreamSpecs(gen, rng) {
		provisionedSpec, err := provisionStreamForPlan(ctx, js, spec, gen)
		if err != nil {
			stats.StreamErrors.Add(1)
			stats.logEvent(fmt.Sprintf("ERR creating %s: %v", spec.Name, err))
			var compatibilityErr *streamConfigCompatibilityError
			if errors.As(err, &compatibilityErr) {
				return ok, err
			}
			continue
		}
		ok = append(ok, provisionedSpec)
		stats.StreamsProvisioned.Add(1)
	}
	stats.logEvent(fmt.Sprintf("Provisioned %d streams", len(ok)))
	if len(ok) == 0 {
		return nil, fmt.Errorf("no streams provisioned")
	}
	return ok, nil
}

func validateRogueSubjectIsolationForStreams(ctx context.Context, js jetstream.JetStream, specs []streamSpec) error {
	for _, spec := range specs {
		stream, err := js.Stream(ctx, spec.Name)
		if err != nil {
			return fmt.Errorf("fetch stream %q for rogue subject validation: %w", spec.Name, err)
		}
		info, err := stream.Info(ctx)
		if err != nil {
			return fmt.Errorf("fetch stream %q info for rogue subject validation: %w", spec.Name, err)
		}
		if err := validateRogueSubjectIsolation(info.Config.Subjects); err != nil {
			return fmt.Errorf("stream %q: %w", spec.Name, err)
		}
	}
	return nil
}
