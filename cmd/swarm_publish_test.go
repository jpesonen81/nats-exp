package cmd

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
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
	specs, err := provisionStreams(ctx, js, testStreamGen(), newSwarmRNG(1).RandFor("test-provision", 0), stats)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}

	done := make(chan struct{})
	go func() {
		managePubPool(ctx, js.Conn(), js, specs, cfg, newSwarmRNG(99).RandFor("test-publisher-pool", 0), stats)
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

func TestPublishWorkerRogueTrafficUsesCoreDirectly(t *testing.T) {
	js := startTestServer(t)
	var jsCalls atomic.Int32
	fake := &fakeJetStream{
		conn: js.Conn(),
		publishFn: func(context.Context, string, []byte) (*jetstream.PubAck, error) {
			jsCalls.Add(1)
			return nil, errors.New("JetStream publish should not be called for rogue traffic")
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	stats := &swarmStats{}
	cfg := pubPoolConfig{
		PublishInterval: 10 * time.Millisecond,
		RogueCoreProb:   1,
	}
	publishWorker(ctx, js.Conn(), fake, []streamSpec{{Subject: "sw.01.events.>"}}, cfg, "PUB-1", newSwarmRNG(2).RandFor("test-publisher", 0), time.Second, stats)

	snap := stats.snapshot()
	if jsCalls.Load() != 0 {
		t.Errorf("rogue traffic attempted %d JetStream publishes", jsCalls.Load())
	}
	if snap.RogueCore == 0 || snap.CorePubOK != snap.RogueCore || snap.CorePubErr != 0 {
		t.Errorf("unexpected rogue core counters: %+v", snap)
	}
}

func TestPublishWorkerFallsBackToCoreAfterTransientJetStreamError(t *testing.T) {
	js := startTestServer(t)
	nc := js.Conn()
	subject := "sw.01.events.temp"
	sub, err := nc.SubscribeSync(subject)
	if err != nil {
		t.Fatalf("subscribe to core subject: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush core subscription: %v", err)
	}

	var calls atomic.Int32
	var failedSubject string
	var failedPayload []byte
	fake := &fakeJetStream{
		conn: nc,
		publishFn: func(_ context.Context, subject string, payload []byte) (*jetstream.PubAck, error) {
			if calls.Add(1) == 1 {
				failedSubject = subject
				failedPayload = append([]byte(nil), payload...)
				return nil, errors.New("transient JetStream error")
			}
			return &jetstream.PubAck{}, nil
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	stats := &swarmStats{}
	cfg := pubPoolConfig{
		Role: "PUB", PublishInterval: 10 * time.Millisecond,
		EventTypes: []string{"temp"},
	}
	publishWorker(ctx, nc, fake, []streamSpec{{Subject: "sw.01.events.>"}}, cfg, "PUB-1", newSwarmRNG(1).RandFor("test-publisher", 0), time.Second, stats)

	snap := stats.snapshot()
	if snap.JSPubErr != 1 || snap.CorePubOK != 1 || snap.CorePubErr != 0 {
		t.Errorf("unexpected fallback counters: %+v", snap)
	}
	if snap.JSPubOK == 0 {
		t.Errorf("expected subsequent JetStream publishes to succeed: %+v", snap)
	}
	if snap.RogueCore != 0 {
		t.Errorf("normal event fallback must not count as rogue traffic: %d", snap.RogueCore)
	}
	if !strings.Contains(snap.LastEvent, "core fallback") {
		t.Errorf("expected fallback outcome to be logged, got %q", snap.LastEvent)
	}

	msg, err := sub.NextMsg(time.Second)
	if err != nil {
		t.Fatalf("receive fallback core message: %v", err)
	}
	if msg.Subject != subject || msg.Subject != failedSubject || !bytes.Equal(msg.Data, failedPayload) {
		t.Errorf("unexpected fallback message: subject=%q data=%s", msg.Subject, msg.Data)
	}
}
