package cmd

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// defaultStreamName is used when --stream is not given.
const defaultStreamName = "TEST_STREAM"

// signalContext returns a context cancelled on SIGINT/SIGTERM.
func signalContext(parent context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
}

// shutdownResult converts an operation error caused by ctx being
// cancelled (requested shutdown via SIGINT/SIGTERM) into success, so
// an interrupt mid-operation exits cleanly instead of failing.
// Unrelated errors, and cancellation errors from a context that was
// not cancelled, are preserved.
func shutdownResult(ctx context.Context, err error) error {
	if err != nil && ctx.Err() != nil &&
		(errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return nil
	}
	return err
}

// connectJetStream connects to NATS and returns the connection plus a
// JetStream client. Errors are wrapped with the failing operation.
func connectJetStream(url string) (*nats.Conn, jetstream.JetStream, error) {
	nc, err := nats.Connect(url,
		nats.Name("nats-exp"),
		nats.DrainTimeout(10*time.Second),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("connect to NATS at %s: %w", url, err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, fmt.Errorf("create JetStream client: %w", err)
	}
	return nc, js, nil
}

// drainConn gracefully drains the connection, logging any failure.
func drainConn(nc *nats.Conn) {
	if err := nc.Drain(); err != nil {
		log.Printf("drain connection: %v", err)
	}
}

// ensureStream creates the stream if it does not already exist.
func ensureStream(ctx context.Context, js jetstream.JetStream, name string) error {
	if _, err := js.Stream(ctx, name); err == nil {
		return nil
	}
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name:     name,
		Subjects: []string{name + ".*"},
	}); err != nil {
		// Another process may have created the stream concurrently.
		if _, serr := js.Stream(ctx, name); serr == nil {
			return nil
		}
		return fmt.Errorf("create stream %q: %w", name, err)
	}
	return nil
}
