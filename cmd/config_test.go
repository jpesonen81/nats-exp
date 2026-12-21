package cmd

import (
	"context"
	"strings"
	"testing"

	"github.com/nats-io/nats.go"
)

func TestDefaultServerURL(t *testing.T) {
	t.Setenv("NATS_URL", "nats://example:4222")
	if got, want := defaultServerURL(), "nats://example:4222"; got != want {
		t.Errorf("with NATS_URL set: got %q, want %q", got, want)
	}

	t.Setenv("NATS_URL", "")
	if got, want := defaultServerURL(), nats.DefaultURL; got != want {
		t.Errorf("with NATS_URL empty: got %q, want %q", got, want)
	}
}

func TestRedactedServerURL(t *testing.T) {
	tests := []struct {
		raw, want string
	}{
		{"nats://user:secret@127.0.0.1:4222", "nats://127.0.0.1:4222"},
		{"nats://user@127.0.0.1:4222", "nats://127.0.0.1:4222"},
		{"nats://127.0.0.1:4222", "nats://127.0.0.1:4222"},
		{"nats://user:secret@h1:4222,nats://h2:4222", "nats://h1:4222,nats://h2:4222"},
		{"user:secret@127.0.0.1:4222", "127.0.0.1:4222"},
		{"nats://user:secret@127.0.0.1:badport", "nats://127.0.0.1:badport"},
		{"nats://user:secret@127.0.0.1:4222/?token=abc123", "nats://127.0.0.1:4222/"},
		{"nats://user:secret@h:4222?token=abc#frag", "nats://h:4222"},
		{"user:secret@h:4222?token=abc", "h:4222"},
		{"nats://host:4222/?token=secretvalue", "nats://host:4222/"},
		{"nats://127.0.0.1:4222?token=secretvalue", "nats://127.0.0.1:4222"},
		{"nats://127.0.0.1:4222#secretvalue", "nats://127.0.0.1:4222"},
		{"localhost:4222?token=secretvalue", "localhost:4222"},
		{"127.0.0.1:4222?token=secretvalue", "127.0.0.1:4222"},
	}
	for _, tc := range tests {
		got := redactedServerURL(tc.raw)
		if got != tc.want {
			t.Errorf("redactedServerURL(%q) = %q, want %q", tc.raw, got, tc.want)
		}
		if strings.Contains(got, "secret") {
			t.Errorf("redactedServerURL(%q) = %q leaks credentials", tc.raw, got)
		}
	}
}

func TestConnectErrorRedactsCredentials(t *testing.T) {
	_, _, err := connectJetStream(context.Background(), "nats://user:s3cr3tpass@127.0.0.1:1")
	if err == nil {
		t.Fatal("expected connection error")
	}
	if strings.Contains(err.Error(), "s3cr3tpass") || strings.Contains(err.Error(), "user:") {
		t.Errorf("connection error leaks credentials: %v", err)
	}
	if !strings.Contains(err.Error(), "127.0.0.1:1") {
		t.Errorf("connection error should identify target host, got: %v", err)
	}
	if !strings.Contains(err.Error(), "no servers available") {
		t.Errorf("underlying diagnosis lost, got: %v", err)
	}
}

func TestConnectErrorRedactsQueryTokenWithoutUserinfo(t *testing.T) {
	_, _, err := connectJetStream(context.Background(), "nats://127.0.0.1:1/?token=secretvalue")
	if err == nil {
		t.Fatal("expected connection error")
	}
	if strings.Contains(err.Error(), "secretvalue") || strings.Contains(err.Error(), "token=") {
		t.Errorf("connection error leaks query token: %v", err)
	}
	if !strings.Contains(err.Error(), "127.0.0.1:1") {
		t.Errorf("connection error should identify target host, got: %v", err)
	}
}

func TestResolvedServerURL(t *testing.T) {
	defer func(s string) { serverURL = s }(serverURL)

	t.Setenv("NATS_URL", "nats://envhost:4222")
	serverURL = ""
	if got, want := resolvedServerURL(), "nats://envhost:4222"; got != want {
		t.Errorf("env fallback: got %q, want %q", got, want)
	}

	serverURL = "nats://flaghost:4222"
	if got, want := resolvedServerURL(), "nats://flaghost:4222"; got != want {
		t.Errorf("flag wins over env: got %q, want %q", got, want)
	}

	t.Setenv("NATS_URL", "")
	serverURL = ""
	if got := resolvedServerURL(); got != nats.DefaultURL {
		t.Errorf("fallback default: got %q, want %q", got, nats.DefaultURL)
	}
}

func TestPublishedSubject(t *testing.T) {
	tests := []struct {
		stream, override, want string
	}{
		{"TEST_STREAM", "", "TEST_STREAM.subj"},
		{"MY_STREAM", "", "MY_STREAM.subj"},
		{"TEST_STREAM", "custom.subject", "custom.subject"},
	}
	for _, tc := range tests {
		if got := publishedSubject(tc.stream, tc.override); got != tc.want {
			t.Errorf("publishedSubject(%q, %q) = %q, want %q", tc.stream, tc.override, got, tc.want)
		}
	}
}

func TestSubscribedSubject(t *testing.T) {
	tests := []struct {
		stream, override, want string
	}{
		{"TEST_STREAM", "", "TEST_STREAM.*"},
		{"MY_STREAM", "", "MY_STREAM.*"},
		{"TEST_STREAM", "custom.>", "custom.>"},
	}
	for _, tc := range tests {
		if got := subscribedSubject(tc.stream, tc.override); got != tc.want {
			t.Errorf("subscribedSubject(%q, %q) = %q, want %q", tc.stream, tc.override, got, tc.want)
		}
	}
}
