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
	return js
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
		errCh <- consumeLoop(ctx, js, "TEST_STREAM", "TEST_STREAM.*", lineWriter{lines}, discardLogger())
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
		errCh <- publishLoop(ctx, js, "TEST_STREAM.subj", discardLogger(),
			func() time.Duration { return 10 * time.Millisecond })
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
	err := publishLoop(context.Background(), js, "NOSTREAM.subj", discardLogger(),
		func() time.Duration { return time.Millisecond })
	if err == nil {
		t.Fatal("expected publish error, got nil")
	}
	if !strings.Contains(err.Error(), "NOSTREAM.subj") {
		t.Errorf("error should mention subject, got: %v", err)
	}
}
