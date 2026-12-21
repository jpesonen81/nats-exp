package cmd

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"
)

func TestValidateStreamName(t *testing.T) {
	valid := []string{"TEST_STREAM", "my-stream_1"}
	for _, name := range valid {
		if err := validateStreamName(name); err != nil {
			t.Errorf("validateStreamName(%q): unexpected error %v", name, err)
		}
	}
	invalid := []string{"", "has.dot", "has*", "has>", "has space", "has/slash", "has\\backslash", "has\ttab"}
	for _, name := range invalid {
		if err := validateStreamName(name); err == nil {
			t.Errorf("validateStreamName(%q): expected error, got nil", name)
		}
	}
}

func TestValidateSubjects(t *testing.T) {
	publishValid := []string{"TEST_STREAM.subj", "custom.events", "a"}
	for _, s := range publishValid {
		if err := validatePublishSubject(s); err != nil {
			t.Errorf("validatePublishSubject(%q): unexpected error %v", s, err)
		}
	}
	publishInvalid := []string{"", "foo.*", "foo.>", "foo..bar", ".foo", "foo.", "has space"}
	for _, s := range publishInvalid {
		if err := validatePublishSubject(s); err == nil {
			t.Errorf("validatePublishSubject(%q): expected error, got nil", s)
		}
	}

	subscribeValid := []string{"TEST_STREAM.*", "foo.>", ">", "custom.events"}
	for _, s := range subscribeValid {
		if err := validateSubscribeSubject(s); err != nil {
			t.Errorf("validateSubscribeSubject(%q): unexpected error %v", s, err)
		}
	}
	subscribeInvalid := []string{"", "foo.>.bar", "foo..bar", "has space"}
	for _, s := range subscribeInvalid {
		if err := validateSubscribeSubject(s); err == nil {
			t.Errorf("validateSubscribeSubject(%q): expected error, got nil", s)
		}
	}
}

func TestCommandValidationStreamAndSubject(t *testing.T) {
	origStream, origPubSubj, origConsSubj := streamName, publishSubjectFlag, consumeSubjectFlag
	defer func() {
		streamName, publishSubjectFlag, consumeSubjectFlag = origStream, origPubSubj, origConsSubj
	}()

	streamName = "bad.name"
	if err := runPublishCmd(&cobra.Command{}, nil); err == nil || !strings.Contains(err.Error(), "stream name") {
		t.Errorf("publish with bad stream: got %v, want stream name error", err)
	}
	if err := runConsumeCmd(&cobra.Command{}, nil); err == nil || !strings.Contains(err.Error(), "stream name") {
		t.Errorf("consume with bad stream: got %v, want stream name error", err)
	}

	streamName = "OK_STREAM"
	publishSubjectFlag = "foo.*"
	if err := runPublishCmd(&cobra.Command{}, nil); err == nil || !strings.Contains(err.Error(), "publish subject") {
		t.Errorf("publish wildcard subject: got %v, want publish subject error", err)
	}

	publishSubjectFlag = ""
	consumeSubjectFlag = "foo.>.bar"
	if err := runConsumeCmd(&cobra.Command{}, nil); err == nil || !strings.Contains(err.Error(), "subscribe subject") {
		t.Errorf("consume bad subject: got %v, want subscribe subject error", err)
	}
}

func TestConnectJetStreamContextCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	_, _, err := connectJetStream(ctx, "nats://user:secret@10.255.255.1:4222")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("connect took %v despite cancelled ctx, want prompt return", elapsed)
	}
	if strings.Contains(err.Error(), "secret") {
		t.Errorf("error leaks credentials: %v", err)
	}
}

// --- fakes for consumer-stop and write-error tests ---

type fakeConsumeContext struct {
	closed chan struct{}
}

func (f *fakeConsumeContext) Stop()                   {}
func (f *fakeConsumeContext) Drain()                  {}
func (f *fakeConsumeContext) Closed() <-chan struct{} { return f.closed }

type fakePushConsumer struct {
	consumeFn func(handler jetstream.MessageHandler, opts ...jetstream.PushConsumeOpt) (jetstream.ConsumeContext, error)
}

func (f fakePushConsumer) Consume(handler jetstream.MessageHandler, opts ...jetstream.PushConsumeOpt) (jetstream.ConsumeContext, error) {
	return f.consumeFn(handler, opts...)
}
func (f fakePushConsumer) Info(context.Context) (*jetstream.ConsumerInfo, error) {
	return nil, nil
}
func (f fakePushConsumer) CachedInfo() *jetstream.ConsumerInfo { return nil }

type fakeMsg struct {
	jetstream.Msg
	acked *atomic.Bool
}

func (m fakeMsg) Data() []byte    { return []byte("payload") }
func (m fakeMsg) Subject() string { return "TEST_STREAM.subj" }
func (m fakeMsg) Ack() error      { m.acked.Store(true); return nil }

type errWriter struct{}

func (errWriter) Write([]byte) (int, error) { return 0, errBoom }

// If the consumer stops on its own (deleted, terminal connection
// loss), consumeLoop must return an error instead of hanging.
func TestConsumeLoopReturnsWhenConsumerStops(t *testing.T) {
	real := startTestServer(t)

	closed := make(chan struct{})
	close(closed)
	fake := &fakeJetStream{
		conn: real.Conn(),
		createOrUpdatePushConsFn: func(ctx context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.PushConsumer, error) {
			return fakePushConsumer{consumeFn: func(handler jetstream.MessageHandler, opts ...jetstream.PushConsumeOpt) (jetstream.ConsumeContext, error) {
				return &fakeConsumeContext{closed: closed}, nil
			}}, nil
		},
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- consumeLoop(context.Background(), fake,
			consumeOptions{stream: "TEST_STREAM", subject: "TEST_STREAM.*"}, io.Discard, discardLogger())
	}()

	select {
	case err := <-errCh:
		if err == nil || !strings.Contains(err.Error(), "consumer stopped") {
			t.Fatalf("got %v, want consumer stopped error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("consumeLoop hung after consumer stopped")
	}
}

// A message that could not be written to the output must not be
// acked (it stays pending for redelivery instead of being lost).
func TestConsumeLoopDoesNotAckOnWriteError(t *testing.T) {
	real := startTestServer(t)

	var acked atomic.Bool
	closed := make(chan struct{})
	fake := &fakeJetStream{
		conn: real.Conn(),
		createOrUpdatePushConsFn: func(ctx context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.PushConsumer, error) {
			return fakePushConsumer{consumeFn: func(handler jetstream.MessageHandler, opts ...jetstream.PushConsumeOpt) (jetstream.ConsumeContext, error) {
				handler(fakeMsg{acked: &acked})
				close(closed)
				return &fakeConsumeContext{closed: closed}, nil
			}}, nil
		},
	}

	// The consumer stops right after the failed write, so
	// consumeLoop returns the stopped error; what matters here
	// is that the message was not acked.
	_ = consumeLoop(context.Background(), fake,
		consumeOptions{stream: "TEST_STREAM", subject: "TEST_STREAM.*"}, errWriter{}, discardLogger())

	if acked.Load() {
		t.Error("message was acked despite write failure")
	}
}
