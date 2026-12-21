package cmd

import (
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
