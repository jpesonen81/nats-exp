package cmd

import (
	"context"
	"reflect"
	"strings"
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
	specs := generateStreamSpecs(testStreamGen(), newSwarmRNG(7).RandFor("test-provision", 0))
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

func TestProvisionStreamPreservesCompatibleExistingConfiguration(t *testing.T) {
	js := startTestServer(t)
	ctx := context.Background()
	original := jetstream.StreamConfig{
		Name:      "SW_01",
		Subjects:  []string{"legacy.>"},
		Retention: jetstream.WorkQueuePolicy,
		MaxAge:    time.Minute,
		Storage:   jetstream.MemoryStorage,
		MaxBytes:  1 << 20,
	}
	if _, err := js.CreateStream(ctx, original); err != nil {
		t.Fatalf("create existing stream: %v", err)
	}

	spec := streamSpec{
		Name:            original.Name,
		Subject:         "sw.01.events.>",
		RetentionPolicy: original.Retention,
		MaxAge:          original.MaxAge,
	}
	if err := provisionStream(ctx, js, spec); err != nil {
		t.Fatalf("provision compatible existing stream: %v", err)
	}

	stream, err := js.Stream(ctx, "SW_01")
	if err != nil {
		t.Fatalf("fetch stream: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("info: %v", err)
	}
	if got, want := info.Config.Subjects, []string{"legacy.>", spec.Subject}; !reflect.DeepEqual(got, want) {
		t.Errorf("subjects = %v, want original binding plus swarm subject %v", got, want)
	}
	if info.Config.Retention != original.Retention ||
		info.Config.MaxAge != original.MaxAge ||
		info.Config.Storage != original.Storage ||
		info.Config.MaxBytes != original.MaxBytes {
		t.Errorf("existing configuration changed: got retention=%v maxAge=%v storage=%v maxBytes=%d",
			info.Config.Retention, info.Config.MaxAge, info.Config.Storage, info.Config.MaxBytes)
	}
}

func TestProvisionStreamRejectsIncompatibleExistingConfiguration(t *testing.T) {
	tests := []struct {
		name        string
		specPolicy  jetstream.RetentionPolicy
		specMaxAge  time.Duration
		wantMessage string
	}{
		{"retention", jetstream.LimitsPolicy, time.Minute, "retention"},
		{"max age", jetstream.WorkQueuePolicy, 2 * time.Minute, "max age"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			js := startTestServer(t)
			ctx := context.Background()
			original := jetstream.StreamConfig{
				Name:      "SW_01",
				Subjects:  []string{"legacy.>"},
				Retention: jetstream.WorkQueuePolicy,
				MaxAge:    time.Minute,
				Storage:   jetstream.MemoryStorage,
				MaxBytes:  1 << 20,
			}
			if _, err := js.CreateStream(ctx, original); err != nil {
				t.Fatalf("create existing stream: %v", err)
			}
			err := provisionStream(ctx, js, streamSpec{
				Name: "SW_01", Subject: "sw.01.events.>",
				RetentionPolicy: tc.specPolicy, MaxAge: tc.specMaxAge,
			})
			if err == nil || !strings.Contains(err.Error(), tc.wantMessage) {
				t.Fatalf("provision error = %v, want error containing %q", err, tc.wantMessage)
			}
			stream, err := js.Stream(ctx, original.Name)
			if err != nil {
				t.Fatalf("fetch existing stream: %v", err)
			}
			info, err := stream.Info(ctx)
			if err != nil {
				t.Fatalf("info: %v", err)
			}
			if !reflect.DeepEqual(info.Config.Subjects, original.Subjects) ||
				info.Config.Retention != original.Retention ||
				info.Config.MaxAge != original.MaxAge ||
				info.Config.Storage != original.Storage ||
				info.Config.MaxBytes != original.MaxBytes {
				t.Errorf("incompatible stream was modified: %+v", info.Config)
			}
		})
	}
}

func TestProvisionStreamsRejectsIncompatibleExistingStream(t *testing.T) {
	js := startTestServer(t)
	ctx := context.Background()
	original := jetstream.StreamConfig{
		Name:      "SW_01",
		Subjects:  []string{"sw.01.events.>"},
		Retention: jetstream.WorkQueuePolicy,
		MaxAge:    time.Minute,
	}
	if _, err := js.CreateStream(ctx, original); err != nil {
		t.Fatalf("create existing stream: %v", err)
	}
	gen := testStreamGen()
	gen.Count = 1
	gen.Retentions = []string{"limits"}
	gen.MaxAgeMin, gen.MaxAgeMax = time.Minute, time.Minute

	stats := &swarmStats{}
	_, err := provisionStreams(ctx, js, gen, newSwarmRNG(1).RandFor("test-provision", 0), stats)
	if err == nil || !strings.Contains(err.Error(), "retention") {
		t.Fatalf("provisionStreams error = %v, want incompatible retention error", err)
	}
	if stats.StreamErrors.Load() != 1 {
		t.Errorf("stream errors = %d, want 1", stats.StreamErrors.Load())
	}
}

func TestProvisionStreamsRejectsExistingMaxAgeOutsidePlanRange(t *testing.T) {
	js := startTestServer(t)
	ctx := context.Background()
	original := jetstream.StreamConfig{
		Name:      "SW_01",
		Subjects:  []string{"legacy.>"},
		Retention: jetstream.WorkQueuePolicy,
		MaxAge:    3 * time.Minute,
	}
	if _, err := js.CreateStream(ctx, original); err != nil {
		t.Fatalf("create existing stream: %v", err)
	}

	gen := testStreamGen()
	gen.Count = 1
	gen.Retentions = []string{"workqueue"}
	gen.MaxAgeMin = time.Minute
	gen.MaxAgeMax = 2 * time.Minute
	_, err := provisionStreams(ctx, js, gen, newSwarmRNG(1).RandFor("test-provision", 0), &swarmStats{})
	if err == nil || !strings.Contains(err.Error(), "max age") {
		t.Fatalf("provisionStreams error = %v, want incompatible max-age error", err)
	}
	stream, err := js.Stream(ctx, original.Name)
	if err != nil {
		t.Fatalf("fetch existing stream: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("existing stream info: %v", err)
	}
	if !reflect.DeepEqual(info.Config.Subjects, original.Subjects) ||
		info.Config.Retention != original.Retention ||
		info.Config.MaxAge != original.MaxAge {
		t.Errorf("incompatible stream was modified: %+v", info.Config)
	}
}

func TestProvisionStreamsReusesExistingRandomizedConfiguration(t *testing.T) {
	js := startTestServer(t)
	ctx := context.Background()
	gen := testStreamGen()
	gen.Count = 1
	gen.MaxAgeMin = 10 * time.Second
	gen.MaxAgeMax = 2 * time.Hour

	firstSeed, secondSeed := int64(11), int64(202)
	firstGenerated := generateStreamSpecs(gen, newSwarmRNG(firstSeed).RandFor("test-provision", 0))[0]
	secondGenerated := generateStreamSpecs(gen, newSwarmRNG(secondSeed).RandFor("test-provision", 0))[0]
	if firstGenerated.Retention == secondGenerated.Retention && firstGenerated.MaxAge == secondGenerated.MaxAge {
		t.Fatal("test seeds produced identical generated retention and max age")
	}

	first, err := provisionStreams(ctx, js, gen, newSwarmRNG(firstSeed).RandFor("test-provision", 0), &swarmStats{})
	if err != nil {
		t.Fatalf("first provisioning: %v", err)
	}
	second, err := provisionStreams(ctx, js, gen, newSwarmRNG(secondSeed).RandFor("test-provision", 0), &swarmStats{})
	if err != nil {
		t.Fatalf("second provisioning: %v", err)
	}
	if len(first) != 1 || len(second) != 1 {
		t.Fatalf("provisioned %d then %d specs, want 1 each", len(first), len(second))
	}
	if second[0].Retention != first[0].Retention ||
		second[0].RetentionPolicy != first[0].RetentionPolicy ||
		second[0].MaxAge != first[0].MaxAge {
		t.Errorf("second spec config = %q/%v/%s, want existing config %q/%v/%s",
			second[0].Retention, second[0].RetentionPolicy, second[0].MaxAge,
			first[0].Retention, first[0].RetentionPolicy, first[0].MaxAge)
	}

	if err := js.DeleteStream(ctx, first[0].Name); err != nil {
		t.Fatalf("delete stream before simulated chaos restoration: %v", err)
	}
	if err := restoreStream(ctx, js, second[0]); err != nil {
		t.Fatalf("restore stream from second run spec: %v", err)
	}
	stream, err := js.Stream(ctx, first[0].Name)
	if err != nil {
		t.Fatalf("fetch restored stream: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("restored stream info: %v", err)
	}
	if info.Config.Retention != first[0].RetentionPolicy || info.Config.MaxAge != first[0].MaxAge {
		t.Errorf("restored config retention=%v maxAge=%s, want %v/%s",
			info.Config.Retention, info.Config.MaxAge, first[0].RetentionPolicy, first[0].MaxAge)
	}
}

func TestProvisionStreams(t *testing.T) {
	js := startTestServer(t)
	ctx := context.Background()
	stats := &swarmStats{}

	gen := testStreamGen()
	gen.Retentions = []string{"workqueue"}
	gen.MaxAgeMin, gen.MaxAgeMax = time.Minute, time.Minute

	specs, err := provisionStreams(ctx, js, gen, newSwarmRNG(1).RandFor("test-provision", 0), stats)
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
