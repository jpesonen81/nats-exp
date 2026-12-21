package cmd

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
)

// defaultServerURL is the temporary hard-coded endpoint used until
// the --server flag / NATS_URL env var lands in phase 2.
const defaultServerURL = "nats://foo:bar@127.0.0.1:4222"

const defaultStreamName = "TEST_STREAM"

// signalContext returns a context cancelled on SIGINT/SIGTERM.
func signalContext(parent context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
}

// connectJetStream connects to NATS and returns the connection plus a
// JetStream context. Errors are wrapped with the failing operation.
func connectJetStream(url string) (*nats.Conn, nats.JetStreamContext, error) {
	nc, err := nats.Connect(url,
		nats.Name("nats-exp"),
		nats.DrainTimeout(10*time.Second),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("connect to NATS at %s: %w", url, err)
	}
	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return nil, nil, fmt.Errorf("create JetStream context: %w", err)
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
func ensureStream(js nats.JetStreamContext, name string) error {
	if _, err := js.StreamInfo(name); err == nil {
		return nil
	}
	if _, err := js.AddStream(&nats.StreamConfig{
		Name:     name,
		Subjects: []string{name + ".*"},
	}); err != nil {
		// Another process may have created the stream concurrently.
		if _, serr := js.StreamInfo(name); serr == nil {
			return nil
		}
		return fmt.Errorf("create stream %q: %w", name, err)
	}
	return nil
}
