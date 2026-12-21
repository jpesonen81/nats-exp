package cmd

import (
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const validSwarmPlan = `
simulation:
  name: "test"
  duration: "30s"
stream_generator:
  count: 3
  name_prefix: "SW_"
  subject_template: "sw.%02d.events.>"
  retentions: ["limits"]
  max_age:
    min: "1s"
    max: "1m"
  chaos_delete_prob: 0.1
  chaos_purge_prob: 0.1
publishers:
  - role: "PUB"
    target_pool_size: 1
    spawn_interval: "100ms"
    ttl:
      min: "1s"
      max: "2s"
    publish:
      interval: "10ms"
      sector_range: [1, 3]
      event_types: ["temp"]
      rogue_core_prob: 0
subscribers:
  - role: "SUB"
    target_pool_size: 1
    spawn_interval: "100ms"
    ttl:
      min: "1s"
      max: "2s"
    consume:
      streams_per_worker:
        min: 1
        max: 2
      sector_range: [1, 3]
      work_duration:
        min: "1ms"
        max: "10ms"
      failure_probability: 0.1
`

func writeSwarmPlan(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "plan.yaml")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write plan: %v", err)
	}
	return path
}

func TestLoadSwarmPlanValid(t *testing.T) {
	plan, err := loadSwarmPlan(writeSwarmPlan(t, validSwarmPlan))
	if err != nil {
		t.Fatalf("load valid plan: %v", err)
	}
	if plan.Duration != 30*time.Second || plan.Streams.Count != 3 {
		t.Errorf("got duration=%v count=%d, want 30s/3", plan.Duration, plan.Streams.Count)
	}
	if plan.Streams.MaxAgeMin != time.Second || plan.Streams.MaxAgeMax != time.Minute {
		t.Errorf("max_age got %v..%v, want 1s..1m", plan.Streams.MaxAgeMin, plan.Streams.MaxAgeMax)
	}
	if len(plan.Publishers) != 1 || plan.Publishers[0].PublishInterval != 10*time.Millisecond || plan.Publishers[0].SectorMax != 3 {
		t.Errorf("publisher pool normalized incorrectly: %+v", plan.Publishers)
	}
	if len(plan.Subscribers) != 1 || plan.Subscribers[0].StreamsPerWorkerMax != 2 {
		t.Errorf("subscriber pool normalized incorrectly: %+v", plan.Subscribers)
	}
}

func TestLoadSwarmPlanDefaultsDuration(t *testing.T) {
	content := strings.Replace(validSwarmPlan, "  duration: \"30s\"\n", "", 1)
	plan, err := loadSwarmPlan(writeSwarmPlan(t, content))
	if err != nil {
		t.Fatalf("load plan without duration: %v", err)
	}
	if plan.Duration != 5*time.Minute {
		t.Errorf("default duration got %v, want 5m", plan.Duration)
	}
}

func TestLoadSwarmPlanInvalid(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(string) string
		want   string
	}{
		{"unknown field", func(s string) string {
			return strings.Replace(s, "simulation:\n", "simulation:\n  bogus: 1\n", 1)
		}, "bogus"},
		{"zero count", func(s string) string {
			return strings.Replace(s, "count: 3", "count: 0", 1)
		}, "count"},
		{"bad duration", func(s string) string {
			return strings.Replace(s, `duration: "30s"`, `duration: "bogus"`, 1)
		}, "duration"},
		{"chaos probs sum over 1", func(s string) string {
			s = strings.Replace(s, "chaos_delete_prob: 0.1", "chaos_delete_prob: 0.8", 1)
			return strings.Replace(s, "chaos_purge_prob: 0.1", "chaos_purge_prob: 0.8", 1)
		}, "chaos"},
		{"NaN chaos delete probability", func(s string) string {
			return strings.Replace(s, "chaos_delete_prob: 0.1", "chaos_delete_prob: .nan", 1)
		}, "chaos_delete_prob"},
		{"NaN chaos purge probability", func(s string) string {
			return strings.Replace(s, "chaos_purge_prob: 0.1", "chaos_purge_prob: .nan", 1)
		}, "chaos_purge_prob"},
		{"NaN rogue core probability", func(s string) string {
			return strings.Replace(s, "rogue_core_prob: 0", "rogue_core_prob: .nan", 1)
		}, "rogue_core_prob"},
		{"NaN subscriber failure probability", func(s string) string {
			return strings.Replace(s, "failure_probability: 0.1", "failure_probability: .nan", 1)
		}, "failure_probability"},
		{"sector beyond streams", func(s string) string {
			return strings.Replace(s, "sector_range: [1, 3]", "sector_range: [1, 9]", 1)
		}, "sector_range"},
		{"empty retentions", func(s string) string {
			return strings.Replace(s, `retentions: ["limits"]`, `retentions: []`, 1)
		}, "retentions"},
		{"template without verb", func(s string) string {
			return strings.Replace(s, `subject_template: "sw.%02d.events.>"`, `subject_template: "sw.events.>"`, 1)
		}, "subject_template"},
		{"template with two verbs", func(s string) string {
			return strings.Replace(s, `subject_template: "sw.%02d.events.>"`, `subject_template: "sw.%d.%d.>"`, 1)
		}, "exactly one"},
		{"empty event types", func(s string) string {
			return strings.Replace(s, `event_types: ["temp"]`, `event_types: []`, 1)
		}, "event_types"},
		{"invalid spawn interval", func(s string) string {
			return strings.Replace(s, `spawn_interval: "100ms"`, `spawn_interval: "bogus"`, 1)
		}, "spawn_interval"},
		{"zero spawn interval", func(s string) string {
			return strings.Replace(s, `spawn_interval: "100ms"`, `spawn_interval: "0s"`, 1)
		}, "spawn_interval"},
		{"streams per worker exceeds count", func(s string) string {
			return strings.Replace(s, "        max: 2\n      sector_range:", "        max: 9\n      sector_range:", 1)
		}, "streams_per_worker"},
		{"wildcard event type", func(s string) string {
			return strings.Replace(s, `event_types: ["temp"]`, `event_types: ["foo.*"]`, 1)
		}, "event_types"},
		{"stream template captures rogue namespace", func(s string) string {
			s = strings.Replace(s, `subject_template: "sw.%02d.events.>"`, `subject_template: "rogue.untracked.%d"`, 1)
			return strings.Replace(s, "rogue_core_prob: 0", "rogue_core_prob: 1", 1)
		}, "rogue core subject"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			content := tc.mutate(validSwarmPlan)
			if content == validSwarmPlan {
				t.Fatalf("mutation for %q did not change the plan", tc.name)
			}
			_, err := loadSwarmPlan(writeSwarmPlan(t, content))
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q does not contain %q", err, tc.want)
			}
		})
	}
}

func TestCheckProbRejectsInfiniteValues(t *testing.T) {
	for _, value := range []float64{math.Inf(1), math.Inf(-1)} {
		if err := checkProb(value, "test_probability"); err == nil || !strings.Contains(err.Error(), "finite") {
			t.Errorf("checkProb(%v) = %v, want finite-value error", value, err)
		}
	}
}

func TestLoadSwarmPlanNoPools(t *testing.T) {
	content := `
simulation:
  duration: "30s"
stream_generator:
  count: 2
  name_prefix: "SW_"
  subject_template: "sw.%02d.events.>"
  retentions: ["limits"]
`
	_, err := loadSwarmPlan(writeSwarmPlan(t, content))
	if err == nil || !strings.Contains(err.Error(), "at least one") {
		t.Errorf("got %v, want at-least-one-pool error", err)
	}
}

func TestSwarmServerURLPrecedence(t *testing.T) {
	defer func(s string) { serverURL = s }(serverURL)

	t.Setenv("NATS_URL", "nats://envhost:4222")
	serverURL = "nats://flaghost:4222"
	if got := swarmServerURL("nats://planhost:4222"); got != "nats://flaghost:4222" {
		t.Errorf("flag wins: got %q", got)
	}
	serverURL = ""
	if got := swarmServerURL("nats://planhost:4222"); got != "nats://envhost:4222" {
		t.Errorf("env wins over plan: got %q", got)
	}
	t.Setenv("NATS_URL", "")
	if got := swarmServerURL("nats://planhost:4222"); got != "nats://planhost:4222" {
		t.Errorf("plan fallback: got %q", got)
	}
	if got := swarmServerURL(""); got == "" {
		t.Error("expected nats.go default URL, got empty")
	}
}

func TestSwarmRNGDeterministic(t *testing.T) {
	a := newSwarmRNG(42).RandFor("test", 0)
	b := newSwarmRNG(42).RandFor("test", 0)
	for i := 0; i < 3; i++ {
		if x, y := a.Uint64(), b.Uint64(); x != y {
			t.Fatalf("same seed diverged at step %d: %v != %v", i, x, y)
		}
	}
	c := newSwarmRNG(43).RandFor("test", 0)
	if c.Uint64() == newSwarmRNG(42).RandFor("test", 0).Uint64() {
		t.Error("different seeds produced identical first value")
	}
}

func TestSwarmRNGAssignmentsIgnoreRequestOrder(t *testing.T) {
	makeAssignments := func(order []uint64) map[uint64]*rand.Rand {
		root := newSwarmRNG(42)
		assignments := make(map[uint64]*rand.Rand, len(order))
		for _, poolID := range order {
			assignments[poolID] = root.RandFor("publisher-pool", poolID)
		}
		return assignments
	}

	first := makeAssignments([]uint64{1, 2, 3})
	reversed := makeAssignments([]uint64{3, 2, 1})
	for poolID, firstRNG := range first {
		reversedRNG := reversed[poolID]
		for draw := 0; draw < 4; draw++ {
			if firstValue, reversedValue := firstRNG.Uint64(), reversedRNG.Uint64(); firstValue != reversedValue {
				t.Fatalf("pool %d assignment diverged at draw %d: %d != %d", poolID, draw, firstValue, reversedValue)
			}
		}
	}
}

func TestRandomHelpersBounds(t *testing.T) {
	rng := newSwarmRNG(7).RandFor("bounds", 0)
	for i := 0; i < 100; i++ {
		if got := randomDuration(rng, 10*time.Millisecond, 20*time.Millisecond); got < 10*time.Millisecond || got >= 20*time.Millisecond {
			t.Fatalf("randomDuration out of bounds: %v", got)
		}
		if got := randomInt(rng, 2, 5); got < 2 || got > 5 {
			t.Fatalf("randomInt out of bounds: %d", got)
		}
	}
}
