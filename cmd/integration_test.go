package cmd

import (
	"context"
	"io"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// startTestServer runs an embedded NATS server with JetStream enabled
// and returns a JetStream client connected to it.
func startTestServer(t *testing.T) jetstream.JetStream {
	js, _ := startTestServerURL(t)
	return js
}

// startTestServerURL is startTestServer plus the server URL, for
// tests that exercise the full command path (which dials itself).
func startTestServerURL(t *testing.T) (jetstream.JetStream, string) {
	t.Helper()

	opts := &server.Options{
		Host:      "127.0.0.1",
		Port:      -1,
		JetStream: true,
		StoreDir:  t.TempDir(),
		NoLog:     true,
		NoSigs:    true,
	}
	s, err := server.NewServer(opts)
	if err != nil {
		t.Fatalf("create server: %v", err)
	}
	go s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("server not ready")
	}
	t.Cleanup(s.Shutdown)

	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)

	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("create JetStream client: %v", err)
	}
	return js, s.ClientURL()
}

// lineWriter forwards each Write to a channel so tests can observe
// consume output written from handler goroutines.
type lineWriter struct {
	ch chan string
}

func (w lineWriter) Write(p []byte) (int, error) {
	w.ch <- string(p)
	return len(p), nil
}

func discardLogger() *log.Logger {
	return log.New(io.Discard, "", 0)
}

// Consume must work when started before anything published: the
// command wiring ensures the stream exists first.
func TestConsumeBeforePublish(t *testing.T) {
	js := startTestServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := ensureStream(ctx, js, "TEST_STREAM"); err != nil {
		t.Fatalf("ensure stream: %v", err)
	}

	lines := make(chan string, 10)
	errCh := make(chan error, 1)
	go func() {
		errCh <- consumeLoop(ctx, js, consumeOptions{stream: "TEST_STREAM", subject: "TEST_STREAM.*"}, lineWriter{lines}, discardLogger())
	}()

	if _, err := js.Publish(ctx, "TEST_STREAM.subj", []byte("hello")); err != nil {
		t.Fatalf("publish: %v", err)
	}

	select {
	case got := <-lines:
		if !strings.Contains(got, "hello") || !strings.Contains(got, "TEST_STREAM.subj") {
			t.Errorf("unexpected line: %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for message")
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Errorf("consumeLoop returned error on cancel: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("consumeLoop did not stop after cancel")
	}
}

func TestPublishLoopPublishesAndStops(t *testing.T) {
	js := startTestServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := ensureStream(ctx, js, "TEST_STREAM"); err != nil {
		t.Fatalf("ensure stream: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- publishLoop(ctx, js, publishOptions{
			subject:  "TEST_STREAM.subj",
			interval: func() time.Duration { return 10 * time.Millisecond },
		}, discardLogger())
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		stream, err := js.Stream(ctx, "TEST_STREAM")
		if err == nil {
			info, err := stream.Info(ctx)
			if err == nil && info.State.Msgs > 0 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for published messages")
		}
		time.Sleep(20 * time.Millisecond)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Errorf("publishLoop returned error on cancel: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("publishLoop did not stop after cancel")
	}
}

func TestPublishLoopReturnsPublishError(t *testing.T) {
	js := startTestServer(t)

	// No stream binds this subject, so publishing must fail loudly
	// instead of being silently dropped.
	err := publishLoop(context.Background(), js, publishOptions{
		subject:  "NOSTREAM.subj",
		interval: func() time.Duration { return time.Millisecond },
	}, discardLogger())
	if err == nil {
		t.Fatal("expected publish error, got nil")
	}
	if !strings.Contains(err.Error(), "NOSTREAM.subj") {
		t.Errorf("error should mention subject, got: %v", err)
	}
}

func streamSubjectsOf(t *testing.T, ctx context.Context, js jetstream.JetStream, name string) []string {
	t.Helper()
	stream, err := js.Stream(ctx, name)
	if err != nil {
		t.Fatalf("fetch stream %q: %v", name, err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream %q info: %v", name, err)
	}
	return info.Config.Subjects
}

func containsSubject(subjects []string, subject string) bool {
	for _, s := range subjects {
		if s == subject {
			return true
		}
	}
	return false
}

// An override outside <stream>.* must work on a fresh server:
// provisioning adds it to the stream subjects before publishing.
func TestPublishSubjectOverrideOnFreshServer(t *testing.T) {
	js := startTestServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	subject := publishedSubject("TEST_STREAM", "custom.events")
	if err := ensureStreamWithSubject(ctx, js, "TEST_STREAM", subject); err != nil {
		t.Fatalf("ensure stream for override subject: %v", err)
	}
	if subjects := streamSubjectsOf(t, ctx, js, "TEST_STREAM"); !containsSubject(subjects, "custom.events") {
		t.Fatalf("stream subjects %v do not include override %q", subjects, "custom.events")
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- publishLoop(ctx, js, publishOptions{
			subject:  subject,
			interval: func() time.Duration { return 10 * time.Millisecond },
		}, discardLogger())
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		stream, err := js.Stream(ctx, "TEST_STREAM")
		if err == nil {
			if info, err := stream.Info(ctx); err == nil && info.State.Msgs > 0 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for messages on override subject")
		}
		time.Sleep(20 * time.Millisecond)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Errorf("publishLoop returned error on cancel: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("publishLoop did not stop after cancel")
	}
}

// Same for consume: an override outside <stream>.* on a fresh server
// must receive messages published to that subject.
func TestConsumeSubjectOverrideOnFreshServer(t *testing.T) {
	js := startTestServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	subject := subscribedSubject("TEST_STREAM", "custom.events")
	if err := ensureStreamWithSubject(ctx, js, "TEST_STREAM", subject); err != nil {
		t.Fatalf("ensure stream for override subject: %v", err)
	}

	lines := make(chan string, 10)
	errCh := make(chan error, 1)
	go func() {
		errCh <- consumeLoop(ctx, js, consumeOptions{stream: "TEST_STREAM", subject: subject}, lineWriter{lines}, discardLogger())
	}()

	if _, err := js.Publish(ctx, "custom.events", []byte("hello override")); err != nil {
		t.Fatalf("publish to override subject: %v", err)
	}

	select {
	case got := <-lines:
		if !strings.Contains(got, "hello override") || !strings.Contains(got, "custom.events") {
			t.Errorf("unexpected line: %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for message on override subject")
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Errorf("consumeLoop returned error on cancel: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("consumeLoop did not stop after cancel")
	}
}

// If the stream already exists without the override subject,
// provisioning updates it to add the missing subject.
func TestEnsureStreamAddsOverrideSubjectToExistingStream(t *testing.T) {
	js := startTestServer(t)
	ctx := context.Background()

	config := jetstream.StreamConfig{
		Name:       "TEST_STREAM",
		Subjects:   []string{"TEST_STREAM.*", "legacy.>"},
		Retention:  jetstream.WorkQueuePolicy,
		MaxAge:     time.Minute,
		Duplicates: time.Second,
		Storage:    jetstream.MemoryStorage,
		MaxBytes:   1 << 20,
	}
	if _, err := js.CreateStream(ctx, config); err != nil {
		t.Fatalf("create existing stream: %v", err)
	}
	if subjects := streamSubjectsOf(t, ctx, js, "TEST_STREAM"); containsSubject(subjects, "custom.events") {
		t.Fatalf("precondition: default stream unexpectedly binds custom.events: %v", subjects)
	}

	if err := ensureStreamWithSubject(ctx, js, "TEST_STREAM", "custom.events"); err != nil {
		t.Fatalf("ensure stream with override subject: %v", err)
	}
	if subjects := streamSubjectsOf(t, ctx, js, "TEST_STREAM"); !containsSubject(subjects, "custom.events") {
		t.Fatalf("updated stream subjects %v do not include override %q", subjects, "custom.events")
	}
	stream, err := js.Stream(ctx, "TEST_STREAM")
	if err != nil {
		t.Fatalf("fetch updated stream: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("fetch updated stream info: %v", err)
	}
	if info.Config.Retention != jetstream.WorkQueuePolicy ||
		info.Config.MaxAge != time.Minute ||
		info.Config.Duplicates != time.Second ||
		info.Config.Storage != jetstream.MemoryStorage ||
		info.Config.MaxBytes != 1<<20 ||
		!containsSubject(info.Config.Subjects, "legacy.>") {
		t.Errorf("subject update overwrote existing configuration: %+v", info.Config)
	}

	if _, err := js.Publish(ctx, "custom.events", []byte("after update")); err != nil {
		t.Fatalf("publish to override subject after update: %v", err)
	}
}
