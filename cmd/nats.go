package cmd

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/signal"
	"strings"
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
		return nil, nil, fmt.Errorf("connect to NATS at %s: %w", redactedServerURL(url), err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, fmt.Errorf("create JetStream client: %w", err)
	}
	return nc, js, nil
}

// redactedServerURL returns raw unchanged except that any userinfo
// (credentials) is stripped from each comma-separated server URL, so
// connection errors never expose credentials from --server/NATS_URL
// while still identifying the target host.
func redactedServerURL(raw string) string {
	parts := strings.Split(raw, ",")
	for i, p := range parts {
		p = strings.TrimSpace(p)
		if u, err := url.Parse(p); err == nil && u.User != nil {
			u.User = nil
			parts[i] = u.String()
		} else if strings.Contains(p, "@") {
			// Unparseable or scheme-less URL that still carries
			// userinfo: strip it textually rather than echo it.
			parts[i] = stripUserinfo(p)
		} else {
			parts[i] = p
		}
	}
	return strings.Join(parts, ",")
}

// stripUserinfo removes the "user[:password]@" authority prefix.
func stripUserinfo(s string) string {
	prefix, rest := "", s
	if idx := strings.Index(rest, "://"); idx >= 0 {
		prefix, rest = rest[:idx+3], rest[idx+3:]
	}
	authority, tail := rest, ""
	if idx := strings.Index(rest, "/"); idx >= 0 {
		authority, tail = rest[:idx], rest[idx:]
	}
	if at := strings.LastIndex(authority, "@"); at >= 0 {
		authority = authority[at+1:]
	}
	return prefix + authority + tail
}

// drainConn gracefully drains the connection, logging any failure.
func drainConn(nc *nats.Conn) {
	if err := nc.Drain(); err != nil {
		log.Printf("drain connection: %v", err)
	}
}

// ensureStream creates the stream if it does not already exist,
// binding the default "<name>.*" subject.
func ensureStream(ctx context.Context, js jetstream.JetStream, name string) error {
	return ensureStreamWithSubject(ctx, js, name, name+".*")
}

// ensureStreamWithSubject creates the stream if needed and ensures
// its subjects support the requested subject (which may lie outside
// "<name>.*", e.g. a --subject override). An existing stream missing
// a needed subject is updated to add it.
func ensureStreamWithSubject(ctx context.Context, js jetstream.JetStream, name, subject string) error {
	desired := desiredStreamSubjects(name, subject)

	stream, err := js.Stream(ctx, name)
	if err != nil {
		if _, cerr := js.CreateStream(ctx, jetstream.StreamConfig{
			Name:     name,
			Subjects: desired,
		}); cerr != nil {
			// Another process may have created the stream concurrently;
			// retry the lookup and validate its subjects below.
			stream, err = js.Stream(ctx, name)
			if err != nil {
				return fmt.Errorf("create stream %q: %w", name, cerr)
			}
		} else {
			return nil
		}
	}

	info, err := stream.Info(ctx)
	if err != nil {
		return fmt.Errorf("fetch stream %q info: %w", name, err)
	}
	missing := missingStreamSubjects(desired, info.Config.Subjects)
	if len(missing) == 0 {
		return nil
	}
	cfg := info.Config
	cfg.Subjects = append(append([]string{}, info.Config.Subjects...), missing...)
	if _, err := js.UpdateStream(ctx, cfg); err != nil {
		return fmt.Errorf("update stream %q subjects %v: %w", name, missing, err)
	}
	return nil
}

// desiredStreamSubjects returns the subjects a stream should bind to
// support subject: always "<name>.*", plus the subject itself when it
// falls outside that pattern (e.g. an override like "custom.events"
// or a consume filter like "custom.*").
func desiredStreamSubjects(name, subject string) []string {
	subjects := []string{name + ".*"}
	if subject != "" && !subjectCoveredByAny(subject, subjects) {
		subjects = append(subjects, subject)
	}
	return subjects
}

// missingStreamSubjects returns the desired subjects not already
// covered by any of the existing stream subjects.
func missingStreamSubjects(desired, existing []string) []string {
	var missing []string
	for _, s := range desired {
		if !subjectCoveredByAny(s, existing) {
			missing = append(missing, s)
		}
	}
	return missing
}

func subjectCoveredByAny(subject string, patterns []string) bool {
	for _, p := range patterns {
		if subjectCoveredBy(p, subject) {
			return true
		}
	}
	return false
}

// subjectCoveredBy reports whether every concrete subject matching
// subject (which may itself be a pattern, e.g. a consume filter)
// also matches the stream subject pattern.
func subjectCoveredBy(pattern, subject string) bool {
	if pattern == subject {
		return true
	}
	p := strings.Split(pattern, ".")
	s := strings.Split(subject, ".")
	if p[len(p)-1] == ">" {
		// ">" matches one or more tokens.
		if len(s) < len(p) {
			return false
		}
		for i := 0; i < len(p)-1; i++ {
			if p[i] != "*" && p[i] != s[i] {
				return false
			}
		}
		return true
	}
	if len(p) != len(s) {
		return false
	}
	for i := range p {
		if s[i] == ">" {
			return false // only a ">" pattern token can cover ">"
		}
		if p[i] != "*" && p[i] != s[i] {
			return false
		}
	}
	return true
}
