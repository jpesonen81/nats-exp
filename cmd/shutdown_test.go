package cmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var errBoom = errors.New("boom")

// fakeJetStream overrides only the methods under test; the embedded
// nil interface satisfies the rest of jetstream.JetStream.
type fakeJetStream struct {
	jetstream.JetStream
	conn *nats.Conn

	publishFn                func(ctx context.Context, subject string, payload []byte) (*jetstream.PubAck, error)
	streamFn                 func(ctx context.Context, stream string) (jetstream.Stream, error)
	createStreamFn           func(ctx context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error)
	createOrUpdatePushConsFn func(ctx context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.PushConsumer, error)
}

func (f *fakeJetStream) Conn() *nats.Conn { return f.conn }

func (f *fakeJetStream) Publish(ctx context.Context, subject string, payload []byte, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	return f.publishFn(ctx, subject, payload)
}

func (f *fakeJetStream) Stream(ctx context.Context, stream string) (jetstream.Stream, error) {
	return f.streamFn(ctx, stream)
}

func (f *fakeJetStream) CreateStream(ctx context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	return f.createStreamFn(ctx, cfg)
}

func (f *fakeJetStream) CreateOrUpdatePushConsumer(ctx context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.PushConsumer, error) {
	return f.createOrUpdatePushConsFn(ctx, stream, cfg)
}

func TestShutdownResult(t *testing.T) {
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	tests := []struct {
		name    string
		ctx     context.Context
		err     error
		wantNil bool
	}{
		{"cancelled during operation", cancelledCtx, fmt.Errorf("op: %w", context.Canceled), true},
		{"deadline during operation", cancelledCtx, fmt.Errorf("op: %w", context.DeadlineExceeded), true},
		{"unrelated error while cancelled", cancelledCtx, errBoom, false},
		{"cancelled error, context not cancelled", context.Background(), fmt.Errorf("op: %w", context.Canceled), false},
		{"nil error", cancelledCtx, nil, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := shutdownResult(tc.ctx, tc.err)
			if tc.wantNil && got != nil {
				t.Errorf("got %v, want nil", got)
			}
			if !tc.wantNil && got == nil {
				t.Errorf("got nil, want %v preserved", tc.err)
			}
		})
	}
}

// Cancellation while a publish is in flight (SIGINT/SIGTERM) must be
// a clean shutdown, not a failure.
func TestPublishLoopCancellationDuringPublish(t *testing.T) {
	started := make(chan struct{}, 1)
	fake := &fakeJetStream{
		publishFn: func(ctx context.Context, subject string, payload []byte) (*jetstream.PubAck, error) {
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- publishLoop(ctx, fake, publishOptions{
			subject:  "TEST_STREAM.subj",
			interval: func() time.Duration { return 0 },
		}, discardLogger())
	}()

	<-started // publish is in flight
	cancel()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("publishLoop returned %v on shutdown, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("publishLoop did not return after cancellation")
	}
}

// An unrelated publish failure must still surface even if shutdown
// was requested at the same time.
func TestPublishLoopPreservesUnrelatedErrorDuringShutdown(t *testing.T) {
	started := make(chan struct{}, 1)
	fake := &fakeJetStream{
		publishFn: func(ctx context.Context, subject string, payload []byte) (*jetstream.PubAck, error) {
			started <- struct{}{}
			<-ctx.Done()
			return nil, errBoom
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- publishLoop(ctx, fake, publishOptions{
			subject:  "TEST_STREAM.subj",
			interval: func() time.Duration { return 0 },
		}, discardLogger())
	}()

	<-started
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, errBoom) {
			t.Fatalf("publishLoop returned %v, want %v preserved", err, errBoom)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("publishLoop did not return after cancellation")
	}
}

// Cancellation during stream setup (ensureStream) surfaces as a
// context error from ensureStream, which the command boundary
// converts to a clean shutdown via shutdownResult.
func TestEnsureStreamCancellationDuringSetup(t *testing.T) {
	started := make(chan struct{}, 1)
	fake := &fakeJetStream{
		streamFn: func(ctx context.Context, stream string) (jetstream.Stream, error) {
			return nil, errors.New("stream not found")
		},
		createStreamFn: func(ctx context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- ensureStream(ctx, fake, "TEST_STREAM") }()

	<-started // stream creation is in flight
	cancel()

	var err error
	select {
	case err = <-errCh:
	case <-time.After(5 * time.Second):
		t.Fatal("ensureStream did not return after cancellation")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ensureStream returned %v, want context.Canceled", err)
	}
	if got := shutdownResult(ctx, err); got != nil {
		t.Fatalf("shutdownResult at command boundary returned %v, want nil", got)
	}
}

// Cancellation while creating the consumer in consumeLoop must also
// be a clean shutdown.
func TestConsumeLoopCancellationDuringConsumerCreate(t *testing.T) {
	real := startTestServer(t) // only used for a real *nats.Conn (NewInbox)

	started := make(chan struct{}, 1)
	fake := &fakeJetStream{
		conn: real.Conn(),
		createOrUpdatePushConsFn: func(ctx context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.PushConsumer, error) {
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- consumeLoop(ctx, fake, consumeOptions{stream: "TEST_STREAM", subject: "TEST_STREAM.*"}, io.Discard, discardLogger())
	}()

	<-started // consumer creation is in flight
	cancel()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("consumeLoop returned %v on shutdown, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("consumeLoop did not return after cancellation")
	}
}
