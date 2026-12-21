package cmd

import (
	"context"
	"testing"
	"time"
)

func TestSampleSpecsDistinct(t *testing.T) {
	candidates := []streamSpec{{Index: 1}, {Index: 2}, {Index: 3}, {Index: 4}}
	got := sampleSpecs(newSwarmRNG(3).NewRand(), candidates, 2)
	if len(got) != 2 {
		t.Fatalf("got %d specs, want 2", len(got))
	}
	seen := map[int]bool{}
	for _, s := range got {
		if seen[s.Index] {
			t.Errorf("duplicate spec sampled: %v", got)
		}
		seen[s.Index] = true
	}
	if got := sampleSpecs(newSwarmRNG(3).NewRand(), candidates, 10); len(got) != 4 {
		t.Errorf("oversample: got %d, want capped at 4", len(got))
	}
}

func runSubPoolFor(t *testing.T, cfg subPoolConfig, runFor time.Duration) *swarmStats {
	t.Helper()
	js := startTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), runFor)
	defer cancel()

	stats := &swarmStats{}
	specs, err := provisionStreams(ctx, js, testStreamGen(), newSwarmRNG(1).NewRand(), stats)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	// Publish a few messages before subscribers start (pull
	// consumers deliver from the beginning by default).
	for _, spec := range specs {
		for i := 0; i < 2; i++ {
			if _, err := js.Publish(ctx, spec.publishSubject("temp"), []byte("hello")); err != nil {
				t.Fatalf("publish seeding message: %v", err)
			}
		}
	}

	done := make(chan struct{})
	go func() {
		manageSubPool(ctx, js, specs, cfg, newSwarmRNG(99), stats)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("subscriber pool did not return after ctx timeout")
	}
	return stats
}

func baseSubCfg() subPoolConfig {
	return subPoolConfig{
		Role: "SUB", TargetPoolSize: 2, SpawnInterval: 10 * time.Millisecond,
		TTLMin: 5 * time.Second, TTLMax: 5 * time.Second,
		StreamsPerWorkerMin: 1, StreamsPerWorkerMax: 2,
		SectorMin: 1, SectorMax: 3,
		WorkMin: time.Millisecond, WorkMax: 2 * time.Millisecond,
	}
}

func TestManageSubPoolAcks(t *testing.T) {
	stats := runSubPoolFor(t, baseSubCfg(), 1500*time.Millisecond)
	snap := stats.snapshot()
	if snap.SubAck == 0 {
		t.Errorf("expected acks, got %+v", snap)
	}
	if snap.ActiveSubs != 0 {
		t.Errorf("workers still active after pool return: %d", snap.ActiveSubs)
	}
}

func TestManageSubPoolFailureNaks(t *testing.T) {
	cfg := baseSubCfg()
	cfg.FailureProb = 1
	stats := runSubPoolFor(t, cfg, 1200*time.Millisecond)
	snap := stats.snapshot()
	if snap.SubNak == 0 {
		t.Errorf("expected naks, got %+v", snap)
	}
	if snap.SubAck != 0 {
		t.Errorf("failureProb=1 should produce no acks, got %d", snap.SubAck)
	}
}
