package cmd

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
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
	origBase, origRespawn, origRestore := chaosTickBase, chaosRespawnDelay, chaosRestoreTimeout
	chaosTickBase = 10 * time.Millisecond
	chaosRespawnDelay = 10 * time.Millisecond
	chaosRestoreTimeout = 15 * time.Second
	t.Cleanup(func() {
		chaosTickBase, chaosRespawnDelay, chaosRestoreTimeout = origBase, origRespawn, origRestore
	})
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
	specs, err := provisionStreams(ctx, js, gen, newSwarmRNG(1).RandFor("test-provision", 0), stats)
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
		runChaosReaper(ctx, js, specs, stats, 1, newSwarmRNG(5).RandFor("test-reaper", 1))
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
	specs, err := provisionStreams(ctx, js, gen, newSwarmRNG(1).RandFor("test-provision", 0), stats)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}

	done := make(chan struct{})
	go func() {
		runChaosReaper(ctx, js, specs, stats, 1, newSwarmRNG(5).RandFor("test-reaper", 1))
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

func TestRunChaosReaperRestoresDeletedStreamAfterCancellation(t *testing.T) {
	fastChaosTicks(t)
	chaosRespawnDelay = time.Hour
	js := startTestServer(t)
	gen := chaosGen()
	gen.ChaosDeleteProb, gen.ChaosPurgeProb = 1, 0
	stats := &swarmStats{}
	specs, err := provisionStreams(context.Background(), js, gen, newSwarmRNG(1).RandFor("test-provision", 0), stats)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runChaosReaper(ctx, js, specs, stats, 1, newSwarmRNG(5).RandFor("test-reaper", 1))
	}()

	deadline := time.Now().Add(5 * time.Second)
	for stats.ChaosNukes.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if stats.ChaosNukes.Load() == 0 {
		cancel()
		t.Fatal("reaper did not delete a stream")
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("reaper failed to restore deleted stream: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("reaper did not finish restoration after cancel")
	}
	for _, spec := range specs {
		if _, err := js.Stream(context.Background(), spec.Name); err != nil {
			t.Errorf("stream %s missing after shutdown restoration: %v", spec.Name, err)
		}
	}
}

type failingRestoreJetStream struct {
	jetstream.JetStream
	deleted chan struct{}
	once    sync.Once
}

func (f *failingRestoreJetStream) DeleteStream(context.Context, string) error {
	f.once.Do(func() { close(f.deleted) })
	return nil
}

func (f *failingRestoreJetStream) Stream(context.Context, string) (jetstream.Stream, error) {
	return nil, errors.New("stream not found")
}

func (f *failingRestoreJetStream) CreateStream(context.Context, jetstream.StreamConfig) (jetstream.Stream, error) {
	return nil, errors.New("restore unavailable")
}

func TestRunChaosReaperReturnsRestorationFailure(t *testing.T) {
	fastChaosTicks(t)
	chaosRestoreTimeout = 50 * time.Millisecond
	js := &failingRestoreJetStream{deleted: make(chan struct{})}
	specs := []streamSpec{{Name: "SW_01", Subject: "sw.01.events.>", ChaosDeleteProb: 1}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runChaosReaper(ctx, js, specs, &swarmStats{}, 1, newSwarmRNG(5).RandFor("test-reaper", 1))
	}()
	select {
	case <-js.deleted:
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("reaper did not delete a stream")
	}
	cancel()

	select {
	case err := <-done:
		var restoreErr *chaosRestoreError
		if !errors.As(err, &restoreErr) {
			t.Fatalf("got %v, want chaos restoration error", err)
		}
		if swarmShutdownResult(ctx, err) == nil {
			t.Fatal("swarmShutdownResult suppressed a failed restoration")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("reaper did not report restoration failure")
	}
}
