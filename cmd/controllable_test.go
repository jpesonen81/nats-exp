package cmd

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"
)

func TestFormatPublishMessage(t *testing.T) {
	if got := formatPublishMessage("hello {seq}", 3); got != "hello 3" {
		t.Errorf("seq template: got %q, want %q", got, "hello 3")
	}
	if got := formatPublishMessage("static", 2); got != "static" {
		t.Errorf("static: got %q, want %q", got, "static")
	}
	got := formatPublishMessage("{time}", 1)
	if strings.Contains(got, "{time}") || !strings.Contains(got, "T") {
		t.Errorf("time template: got %q, want an RFC3339 timestamp", got)
	}
	if got := formatPublishMessage("", 1); !strings.HasPrefix(got, "Time ") {
		t.Errorf("default template: got %q, want Time ... message", got)
	}
}

func TestParseDeliverFrom(t *testing.T) {
	tests := []struct {
		in      string
		want    jetstream.DeliverPolicy
		wantErr bool
	}{
		{"all", jetstream.DeliverAllPolicy, false},
		{"", jetstream.DeliverAllPolicy, false},
		{"ALL", jetstream.DeliverAllPolicy, false},
		{"new", jetstream.DeliverNewPolicy, false},
		{"last", jetstream.DeliverLastPolicy, false},
		{"bogus", 0, true},
	}
	for _, tc := range tests {
		got, err := parseDeliverFrom(tc.in)
		if tc.wantErr && err == nil {
			t.Errorf("parseDeliverFrom(%q): expected error, got policy %v", tc.in, got)
		}
		if !tc.wantErr && (err != nil || got != tc.want) {
			t.Errorf("parseDeliverFrom(%q) = %v, %v; want %v, nil", tc.in, got, err, tc.want)
		}
	}
}

func TestPublishIntervalFunc(t *testing.T) {
	if got := publishIntervalFunc(250 * time.Millisecond)(); got != 250*time.Millisecond {
		t.Errorf("fixed interval: got %v, want 250ms", got)
	}
	for i := 0; i < 20; i++ {
		if got := publishIntervalFunc(0)(); got < time.Second || got > 5*time.Second {
			t.Fatalf("random interval: got %v, want within [1s, 5s]", got)
		}
	}
}

func TestCommandFlagValidation(t *testing.T) {
	origCount, origInterval, origMsg := publishCountFlag, publishIntervalFlag, publishMessageFlag
	origMax, origFrom := consumeMaxMessagesFlag, consumeFromFlag
	defer func() {
		publishCountFlag, publishIntervalFlag, publishMessageFlag = origCount, origInterval, origMsg
		consumeMaxMessagesFlag, consumeFromFlag = origMax, origFrom
	}()

	publishCountFlag, publishIntervalFlag = -1, 0
	if err := runPublishCmd(&cobra.Command{}, nil); err == nil || !strings.Contains(err.Error(), "--count") {
		t.Errorf("negative --count: got %v, want --count error", err)
	}
	publishCountFlag, publishIntervalFlag = 0, -time.Second
	if err := runPublishCmd(&cobra.Command{}, nil); err == nil || !strings.Contains(err.Error(), "--interval") {
		t.Errorf("negative --interval: got %v, want --interval error", err)
	}

	publishCountFlag, publishIntervalFlag = 0, 0
	consumeMaxMessagesFlag = -2
	if err := runConsumeCmd(&cobra.Command{}, nil); err == nil || !strings.Contains(err.Error(), "--max-messages") {
		t.Errorf("negative --max-messages: got %v, want --max-messages error", err)
	}
	consumeMaxMessagesFlag, consumeFromFlag = 0, "bogus"
	if err := runConsumeCmd(&cobra.Command{}, nil); err == nil || !strings.Contains(err.Error(), "--from") {
		t.Errorf("invalid --from: got %v, want --from error", err)
	}
}

func TestPublishLoopCountAndMessage(t *testing.T) {
	js := startTestServer(t)
	ctx := context.Background()

	if err := ensureStream(ctx, js, "TEST_STREAM"); err != nil {
		t.Fatalf("ensure stream: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- publishLoop(ctx, js, publishOptions{
			subject:  "TEST_STREAM.subj",
			count:    3,
			message:  "hello {seq}",
			interval: func() time.Duration { return time.Millisecond },
		}, discardLogger())
	}()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("publishLoop with count returned: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("publishLoop did not stop after count messages")
	}

	stream, err := js.Stream(ctx, "TEST_STREAM")
	if err != nil {
		t.Fatalf("fetch stream: %v", err)
	}
	for seq := uint64(1); seq <= 3; seq++ {
		raw, err := stream.GetMsg(ctx, seq)
		if err != nil {
			t.Fatalf("get message %d: %v", seq, err)
		}
		want := "hello " + string(rune('0'+seq))
		if string(raw.Data) != want {
			t.Errorf("message %d: got %q, want %q", seq, raw.Data, want)
		}
	}
}

func TestConsumeLoopMaxMessages(t *testing.T) {
	js := startTestServer(t)
	ctx := context.Background()

	if err := ensureStream(ctx, js, "TEST_STREAM"); err != nil {
		t.Fatalf("ensure stream: %v", err)
	}
	for _, m := range []string{"m1", "m2", "m3"} {
		if _, err := js.Publish(ctx, "TEST_STREAM.subj", []byte(m)); err != nil {
			t.Fatalf("publish %q: %v", m, err)
		}
	}

	lines := make(chan string, 10)
	errCh := make(chan error, 1)
	go func() {
		errCh <- consumeLoop(ctx, js, consumeOptions{
			stream:        "TEST_STREAM",
			subject:       "TEST_STREAM.*",
			maxMessages:   2,
			deliverPolicy: jetstream.DeliverAllPolicy,
		}, lineWriter{lines}, discardLogger())
	}()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("consumeLoop with max-messages returned: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("consumeLoop did not stop after max-messages")
	}

	if got := len(lines); got != 2 {
		t.Fatalf("received %d lines, want exactly 2", got)
	}
}

func waitForConsumer(t *testing.T, ctx context.Context, js jetstream.JetStream, streamName string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		stream, err := js.Stream(ctx, streamName)
		if err == nil {
			count := 0
			for range stream.ListConsumers(ctx).Info() {
				count++
			}
			if count > 0 {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("timed out waiting for consumer to be created")
}

func TestConsumeLoopFromNewSkipsExisting(t *testing.T) {
	js := startTestServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := ensureStream(ctx, js, "TEST_STREAM"); err != nil {
		t.Fatalf("ensure stream: %v", err)
	}
	if _, err := js.Publish(ctx, "TEST_STREAM.subj", []byte("old")); err != nil {
		t.Fatalf("publish old: %v", err)
	}

	lines := make(chan string, 10)
	errCh := make(chan error, 1)
	go func() {
		errCh <- consumeLoop(ctx, js, consumeOptions{
			stream:        "TEST_STREAM",
			subject:       "TEST_STREAM.*",
			maxMessages:   1,
			deliverPolicy: jetstream.DeliverNewPolicy,
		}, lineWriter{lines}, discardLogger())
	}()

	waitForConsumer(t, ctx, js, "TEST_STREAM")

	if _, err := js.Publish(ctx, "TEST_STREAM.subj", []byte("fresh")); err != nil {
		t.Fatalf("publish fresh: %v", err)
	}

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("consumeLoop returned: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("consumeLoop did not stop after 1 new message")
	}

	select {
	case got := <-lines:
		if !strings.Contains(got, "fresh") {
			t.Errorf("got %q, want only the fresh message", got)
		}
	default:
		t.Fatal("no message received")
	}
	if got := len(lines); got != 0 {
		t.Errorf("received %d extra lines, want 0 (old message must be skipped)", got)
	}
}
