package cmd

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// blockedSubscription returns channels signalling that a handler
// is blocked processing a message, plus an idempotent release.
func blockedSubscription(t *testing.T, nc *nats.Conn) (started <-chan struct{}, release func()) {
	t.Helper()

	startedCh := make(chan struct{})
	releaseCh := make(chan struct{})
	var once sync.Once
	release = func() { once.Do(func() { close(releaseCh) }) }
	t.Cleanup(release)

	if _, err := nc.Subscribe("drain.test", func(_ *nats.Msg) {
		close(startedCh)
		<-releaseCh
	}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := nc.Publish("drain.test", []byte("x")); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	select {
	case <-startedCh:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}
	return startedCh, release
}

// drainConn must wait for in-flight work (here: a blocked handler,
// standing in for pending acknowledgments being flushed) instead
// of returning immediately because the command context is done.
func TestDrainConnWaitsForPendingWork(t *testing.T) {
	js := startTestServer(t)
	nc := js.Conn()
	_, release := blockedSubscription(t, nc)

	orig := drainGracePeriod
	drainGracePeriod = 5 * time.Second
	defer func() { drainGracePeriod = orig }()

	done := make(chan struct{})
	go func() {
		drainConn(nc)
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("drainConn returned while handler still blocked")
	case <-time.After(300 * time.Millisecond):
	}

	release()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("drainConn did not return after handler released")
	}
	if !nc.IsClosed() {
		t.Error("connection not closed after drain")
	}
}

// When the drain cannot finish within the grace period, drainConn
// explicitly closes the connection and still waits for cleanup
// to finish before returning.
func TestDrainConnTimesOutAndCloses(t *testing.T) {
	js := startTestServer(t)
	nc := js.Conn()
	_, release := blockedSubscription(t, nc)
	defer release()

	orig := drainGracePeriod
	drainGracePeriod = 200 * time.Millisecond
	defer func() { drainGracePeriod = orig }()

	start := time.Now()
	drainConn(nc)
	elapsed := time.Since(start)

	if elapsed > 5*time.Second {
		t.Errorf("drainConn took %v, want bounded by grace period", elapsed)
	}
	if !nc.IsClosed() {
		t.Error("connection not closed after drain timeout")
	}
}

func TestDrainConnAlreadyClosed(t *testing.T) {
	js := startTestServer(t)
	nc := js.Conn()
	nc.Close()

	done := make(chan struct{})
	go func() {
		drainConn(nc)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("drainConn hung on already-closed connection")
	}
	if !strings.Contains(nc.Status().String(), "CLOSED") && !nc.IsClosed() {
		t.Error("expected closed connection")
	}
}
