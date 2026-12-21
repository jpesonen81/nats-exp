package cmd

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func TestSampleSpecsDistinct(t *testing.T) {
	candidates := []streamSpec{{Index: 1}, {Index: 2}, {Index: 3}, {Index: 4}}
	got := sampleSpecs(newSwarmRNG(3).RandFor("test-sample", 0), candidates, 2)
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
	if got := sampleSpecs(newSwarmRNG(3).RandFor("test-sample", 0), candidates, 10); len(got) != 4 {
		t.Errorf("oversample: got %d, want capped at 4", len(got))
	}
}

func runSubPoolFor(t *testing.T, cfg subPoolConfig, runFor time.Duration) *swarmStats {
	t.Helper()
	js := startTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), runFor)
	defer cancel()

	stats := &swarmStats{}
	specs, err := provisionStreams(ctx, js, testStreamGen(), newSwarmRNG(1).RandFor("test-provision", 0), stats)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	consumers, err := newSwarmConsumerSet()
	if err != nil {
		t.Fatalf("create consumer set: %v", err)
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
		manageSubPool(ctx, js, specs, cfg, newSwarmRNG(99).RandFor("test-subscriber-pool", 0), stats, consumers)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("subscriber pool did not return after ctx timeout")
	}
	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), swarmConsumerCleanupTimeout)
	defer cleanupCancel()
	if err := consumers.cleanup(cleanupCtx, js); err != nil {
		t.Fatalf("cleanup swarm consumers: %v", err)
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

func TestRunSwarmCleansUpOnlyOwnedConsumers(t *testing.T) {
	js := startTestServer(t)
	gen := testStreamGen()
	gen.Count = 1
	gen.Retentions = []string{"limits"}
	gen.MaxAgeMin, gen.MaxAgeMax = time.Minute, time.Minute
	stats := &swarmStats{}
	specs, err := provisionStreams(context.Background(), js, gen, newSwarmRNG(1).RandFor("test-provision", 0), stats)
	if err != nil {
		t.Fatalf("provision stream: %v", err)
	}
	stream, err := js.Stream(context.Background(), specs[0].Name)
	if err != nil {
		t.Fatalf("fetch stream: %v", err)
	}
	const preexistingDurable = "workers-sw_01"
	if _, err := stream.CreateConsumer(context.Background(), jetstream.ConsumerConfig{
		Durable:   preexistingDurable,
		AckPolicy: jetstream.AckExplicitPolicy,
		AckWait:   4 * time.Second,
	}); err != nil {
		t.Fatalf("create pre-existing durable: %v", err)
	}

	plan := swarmPlan{
		Streams: gen,
		Subscribers: []subPoolConfig{{
			Role: "SUB", TargetPoolSize: 1, SpawnInterval: 10 * time.Millisecond,
			TTLMin: 2 * time.Second, TTLMax: 2 * time.Second,
			StreamsPerWorkerMin: 1, StreamsPerWorkerMax: 1,
			SectorMin: 1, SectorMax: 1,
		}},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := runSwarm(ctx, js, plan, false, newSwarmRNG(2))
		done <- err
	}()
	sawSwarmConsumer := false
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !sawSwarmConsumer {
		lister := stream.ListConsumers(context.Background())
		for info := range lister.Info() {
			if info.Name != preexistingDurable {
				sawSwarmConsumer = true
			}
		}

		if err := lister.Err(); err != nil {
			cancel()
			t.Fatalf("list consumers during swarm: %v", err)
		}
		if !sawSwarmConsumer {
			time.Sleep(10 * time.Millisecond)
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runSwarm: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("runSwarm did not finish consumer cleanup")
	}
	if !sawSwarmConsumer {
		t.Fatal("swarm did not create its run-scoped consumer")
	}

	stream, err = js.Stream(context.Background(), specs[0].Name)
	if err != nil {
		t.Fatalf("fetch stream after swarm: %v", err)
	}
	var consumers []string
	lister := stream.ListConsumers(context.Background())
	for info := range lister.Info() {
		consumers = append(consumers, info.Name)
	}
	if err := lister.Err(); err != nil {
		t.Fatalf("list consumers after swarm: %v", err)
	}
	if len(consumers) != 1 || consumers[0] != preexistingDurable {
		t.Errorf("remaining consumers = %v, want only pre-existing %q", consumers, preexistingDurable)
	}
}

func TestSwarmConsumerCleanupSkipsExistingNameCollision(t *testing.T) {
	js := startTestServer(t)
	ctx := context.Background()
	spec := streamSpec{
		Name: "SW_01", Subject: "sw.01.events.>",
		RetentionPolicy: jetstream.LimitsPolicy, MaxAge: time.Minute,
	}
	if err := provisionStream(ctx, js, spec); err != nil {
		t.Fatalf("provision stream: %v", err)
	}
	stream, err := js.Stream(ctx, spec.Name)
	if err != nil {
		t.Fatalf("fetch stream: %v", err)
	}
	consumers, err := newSwarmConsumerSet()
	if err != nil {
		t.Fatalf("create consumer set: %v", err)
	}
	preexisting := consumers.consumerName(spec.Name, 0)
	config := jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy}
	if _, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: preexisting, AckPolicy: jetstream.AckExplicitPolicy,
	}); err != nil {
		t.Fatalf("create pre-existing consumer: %v", err)
	}
	if _, err := consumers.createOrGet(ctx, stream, spec.Name, config); err != nil {
		t.Fatalf("create run-owned consumer after collision: %v", err)
	}

	cleanupCtx, cancel := context.WithTimeout(context.Background(), swarmConsumerCleanupTimeout)
	defer cancel()
	if err := consumers.cleanup(cleanupCtx, js); err != nil {
		t.Fatalf("cleanup run-owned consumer: %v", err)
	}
	if _, err := stream.Consumer(ctx, preexisting); err != nil {
		t.Errorf("pre-existing consumer was removed: %v", err)
	}
	if _, err := stream.Consumer(ctx, consumers.consumerName(spec.Name, 1)); !errors.Is(err, jetstream.ErrConsumerNotFound) {
		t.Errorf("run-owned consumer lookup error = %v, want consumer not found", err)
	}
}
