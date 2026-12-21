package cmd

import (
	"context"
	"testing"
	"time"
)

func TestSpecsInSectorRange(t *testing.T) {
	specs := []streamSpec{{Index: 1}, {Index: 2}, {Index: 4}, {Index: 7}}
	got := specsInSectorRange(specs, 2, 4)
	if len(got) != 2 || got[0].Index != 2 || got[1].Index != 4 {
		t.Errorf("got %v, want indices [2 4]", got)
	}
}

func runPubPoolFor(t *testing.T, cfg pubPoolConfig, runFor time.Duration) *swarmStats {
	t.Helper()
	js := startTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), runFor)
	defer cancel()

	stats := &swarmStats{}
	specs, err := provisionStreams(ctx, js, testStreamGen(), newSwarmRNG(1).NewRand(), stats)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}

	done := make(chan struct{})
	go func() {
		managePubPool(ctx, js.Conn(), js, specs, cfg, newSwarmRNG(99), stats)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("publisher pool did not return after ctx timeout")
	}
	return stats
}

func TestManagePubPoolPublishes(t *testing.T) {
	stats := runPubPoolFor(t, pubPoolConfig{
		Role: "PUB", TargetPoolSize: 2, SpawnInterval: 10 * time.Millisecond,
		TTLMin: 5 * time.Second, TTLMax: 5 * time.Second,
		PublishInterval: 10 * time.Millisecond,
		SectorMin:       1, SectorMax: 3, EventTypes: []string{"temp"},
	}, 600*time.Millisecond)

	snap := stats.snapshot()
	if snap.JSPubOK == 0 {
		t.Errorf("expected JS publishes, got %+v", snap)
	}
	if snap.ActivePubs != 0 {
		t.Errorf("workers still active after pool return: %d", snap.ActivePubs)
	}
}

func TestManagePubPoolRogueCore(t *testing.T) {
	stats := runPubPoolFor(t, pubPoolConfig{
		Role: "PUB", TargetPoolSize: 1, SpawnInterval: 10 * time.Millisecond,
		TTLMin: 5 * time.Second, TTLMax: 5 * time.Second,
		PublishInterval: 10 * time.Millisecond,
		SectorMin:       1, SectorMax: 3, EventTypes: []string{"temp"},
		RogueCoreProb: 1,
	}, 400*time.Millisecond)

	snap := stats.snapshot()
	if snap.CorePubOK == 0 || snap.RogueCore == 0 {
		t.Errorf("expected rogue core publishes, got %+v", snap)
	}
	if snap.JSPubOK != 0 {
		t.Errorf("rogue-only pool should have no JS publishes, got %d", snap.JSPubOK)
	}
}
