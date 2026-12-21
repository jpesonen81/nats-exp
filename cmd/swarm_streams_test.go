package cmd

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func testStreamGen() streamGeneratorConfig {
	return streamGeneratorConfig{
		Count:           3,
		NamePrefix:      "SW_",
		SubjectTemplate: "sw.%02d.events.>",
		Retentions:      []string{"limits", "workqueue"},
		MaxAgeMin:       10 * time.Second,
		MaxAgeMax:       20 * time.Second,
		ChaosDeleteProb: 0.1,
		ChaosPurgeProb:  0.2,
	}
}

func TestGenerateStreamSpecs(t *testing.T) {
	specs := generateStreamSpecs(testStreamGen(), newSwarmRNG(7).NewRand())
	if len(specs) != 3 {
		t.Fatalf("got %d specs, want 3", len(specs))
	}
	wantNames := []string{"SW_01", "SW_02", "SW_03"}
	wantSubjects := []string{"sw.01.events.>", "sw.02.events.>", "sw.03.events.>"}
	for i, spec := range specs {
		if spec.Name != wantNames[i] || spec.Subject != wantSubjects[i] {
			t.Errorf("spec %d: got %q/%q, want %q/%q", i, spec.Name, spec.Subject, wantNames[i], wantSubjects[i])
		}
		if spec.MaxAge < 10*time.Second || spec.MaxAge >= 20*time.Second {
			t.Errorf("spec %d: maxAge %v out of [10s, 20s)", i, spec.MaxAge)
		}
		if spec.Retention != "limits" && spec.Retention != "workqueue" {
			t.Errorf("spec %d: unexpected retention %q", i, spec.Retention)
		}
		if spec.ChaosDeleteProb != 0.1 || spec.ChaosPurgeProb != 0.2 {
			t.Errorf("spec %d: chaos probs not carried over: %+v", i, spec)
		}
	}
}

func TestPublishSubjectDerivation(t *testing.T) {
	tests := []struct {
		subject, event, want string
	}{
		{"swarm.05.events.>", "temp", "swarm.05.events.temp"},
		{"swarm.05.events.*", "temp", "swarm.05.events.temp"},
		{"swarm.05.events", "temp", "swarm.05.events"},
		{">", "temp", "temp"},
	}
	for _, tc := range tests {
		spec := streamSpec{Subject: tc.subject}
		if got := spec.publishSubject(tc.event); got != tc.want {
			t.Errorf("subject %q publish %q: got %q, want %q", tc.subject, tc.event, got, tc.want)
		}
	}
}

func TestProvisionStreamsAdoptsExistingStream(t *testing.T) {
	js := startTestServer(t)
	ctx := context.Background()
	stats := &swarmStats{}

	gen := testStreamGen()
	gen.Retentions = []string{"workqueue"}
	gen.MaxAgeMin, gen.MaxAgeMax = time.Minute, time.Minute
	if _, err := provisionStreams(ctx, js, gen, newSwarmRNG(1).NewRand(), stats); err != nil {
		t.Fatalf("first provision: %v", err)
	}

	// Second run with a different retention: the server may
	// reject the update, but the existing streams satisfy the
	// subjects, so provisioning adopts them instead of failing.
	gen.Retentions = []string{"limits"}
	specs, err := provisionStreams(ctx, js, gen, newSwarmRNG(2).NewRand(), stats)
	if err != nil {
		t.Fatalf("second provision: %v", err)
	}
	if len(specs) != 3 {
		t.Fatalf("adopted %d specs, want 3", len(specs))
	}
	stream, err := js.Stream(ctx, "SW_01")
	if err != nil {
		t.Fatalf("fetch stream: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("info: %v", err)
	}
	if info.Config.Retention != jetstream.WorkQueuePolicy {
		t.Errorf("existing retention changed to %v, want original workqueue kept", info.Config.Retention)
	}
}

func TestProvisionStreams(t *testing.T) {
	js := startTestServer(t)
	ctx := context.Background()
	stats := &swarmStats{}

	gen := testStreamGen()
	gen.Retentions = []string{"workqueue"}
	gen.MaxAgeMin, gen.MaxAgeMax = time.Minute, time.Minute

	specs, err := provisionStreams(ctx, js, gen, newSwarmRNG(1).NewRand(), stats)
	if err != nil {
		t.Fatalf("provisionStreams: %v", err)
	}
	if len(specs) != 3 || stats.StreamsProvisioned.Load() != 3 {
		t.Fatalf("provisioned specs=%d stats=%d, want 3/3", len(specs), stats.StreamsProvisioned.Load())
	}

	for _, spec := range specs {
		stream, err := js.Stream(ctx, spec.Name)
		if err != nil {
			t.Fatalf("fetch stream %q: %v", spec.Name, err)
		}
		info, err := stream.Info(ctx)
		if err != nil {
			t.Fatalf("info %q: %v", spec.Name, err)
		}
		if info.Config.Retention != jetstream.WorkQueuePolicy {
			t.Errorf("stream %q retention = %v, want workqueue", spec.Name, info.Config.Retention)
		}
		if len(info.Config.Subjects) != 1 || info.Config.Subjects[0] != spec.Subject {
			t.Errorf("stream %q subjects = %v, want [%s]", spec.Name, info.Config.Subjects, spec.Subject)
		}
		if info.Config.MaxAge != time.Minute {
			t.Errorf("stream %q maxAge = %v, want 1m", spec.Name, info.Config.MaxAge)
		}
	}
}
