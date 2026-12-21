package cmd

import (
	"context"
	"testing"
	"time"
)

func TestChaosEnabled(t *testing.T) {
	withProbs := swarmPlan{}
	withProbs.Streams.ChaosPurgeProb = 0.1
	without := swarmPlan{}

	if !chaosEnabled(withProbs, true) {
		t.Error("allow + probs > 0 should enable chaos")
	}
	if chaosEnabled(withProbs, false) {
		t.Error("chaos must stay disabled without --allow-chaos")
	}
	if chaosEnabled(without, true) {
		t.Error("chaos must stay disabled with zero probabilities")
	}
}

func fastChaosTicks(t *testing.T) {
	t.Helper()
	origBase, origRespawn := chaosTickBase, chaosRespawnDelay
	chaosTickBase = 10 * time.Millisecond
	chaosRespawnDelay = 10 * time.Millisecond
	t.Cleanup(func() { chaosTickBase, chaosRespawnDelay = origBase, origRespawn })
}

func chaosGen() streamGeneratorConfig {
	gen := testStreamGen()
	gen.Retentions = []string{"limits"}
	gen.MaxAgeMin, gen.MaxAgeMax = time.Minute, time.Minute
	return gen
}

func TestRunChaosReaperPurges(t *testing.T) {
	fastChaosTicks(t)
	js := startTestServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	gen := chaosGen()
	gen.ChaosDeleteProb, gen.ChaosPurgeProb = 0, 1
	stats := &swarmStats{}
	specs, err := provisionStreams(ctx, js, gen, newSwarmRNG(1).NewRand(), stats)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	for _, spec := range specs {
		if _, err := js.Publish(ctx, spec.publishSubject("temp"), []byte("x")); err != nil {
			t.Fatalf("seed publish: %v", err)
		}
	}

	done := make(chan struct{})
	go func() {
		runChaosReaper(ctx, js, specs, stats, 1, newSwarmRNG(5).NewRand())
		close(done)
	}()

	deadline := time.Now().Add(10 * time.Second)
	for stats.ChaosPurges.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("reaper did not stop after cancel")
	}
	if stats.ChaosPurges.Load() == 0 {
		t.Error("expected at least one purge")
	}
}

func TestRunChaosReaperDeletesAndRespawns(t *testing.T) {
	fastChaosTicks(t)
	js := startTestServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	gen := chaosGen()
	gen.ChaosDeleteProb, gen.ChaosPurgeProb = 1, 0
	stats := &swarmStats{}
	specs, err := provisionStreams(ctx, js, gen, newSwarmRNG(1).NewRand(), stats)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}

	done := make(chan struct{})
	go func() {
		runChaosReaper(ctx, js, specs, stats, 1, newSwarmRNG(5).NewRand())
		close(done)
	}()

	// Poll for a moment when a nuke has happened and every
	// stream exists again (i.e. respawn completed).
	deadline := time.Now().Add(15 * time.Second)
	found := false
	for time.Now().Before(deadline) && !found {
		if stats.ChaosNukes.Load() > 0 {
			found = true
			for _, spec := range specs {
				if _, err := js.Stream(ctx, spec.Name); err != nil {
					found = false
					break
				}
			}
		}
		if !found {
			time.Sleep(20 * time.Millisecond)
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("reaper did not stop after cancel")
	}
	if !found {
		t.Errorf("never observed a deleted stream respawned (nukes=%d)", stats.ChaosNukes.Load())
	}
}
