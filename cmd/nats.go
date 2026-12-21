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
	"unicode"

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
// nats.Connect has no context variant, so it runs in a goroutine and
// a cancelled ctx abandons the attempt (closing the connection if
// it eventually succeeds) instead of blocking shutdown.
func connectJetStream(ctx context.Context, url string) (*nats.Conn, jetstream.JetStream, error) {
	type connectResult struct {
		nc  *nats.Conn
		err error
	}
	resultCh := make(chan connectResult, 1)
	go func() {
		nc, err := nats.Connect(url,
			nats.Name("nats-exp"),
			nats.DrainTimeout(10*time.Second),
		)
		resultCh <- connectResult{nc, err}
	}()

	var nc *nats.Conn
	select {
	case <-ctx.Done():
		go func() {
			if r := <-resultCh; r.nc != nil {
				r.nc.Close()
			}
		}()
		return nil, nil, fmt.Errorf("connect to NATS at %s: %w", redactedServerURL(url), ctx.Err())
	case r := <-resultCh:
		if r.err != nil {
			return nil, nil, fmt.Errorf("connect to NATS at %s: %w", redactedServerURL(url), r.err)
		}
		nc = r.nc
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
		if u, err := url.Parse(p); err == nil {
			if strings.Contains(u.Opaque, "@") {
				// Scheme-less user:pass@host parses as
				// scheme+opaque with no User; strip textually.
				parts[i] = stripUserinfo(p)
				continue
			}
			// Always strip credentials and query/fragment (which
			// can carry tokens), even when there is no userinfo:
			// e.g. nats://host:4222/?token=x must not echo x.
			u.User = nil
			u.RawQuery = ""
			u.Fragment = ""
			// Scheme-less opaque forms (host:port?token=x) keep
			// the query inside Opaque, so truncate textually too.
			parts[i] = stripQueryFragment(u.String())
		} else if strings.Contains(p, "@") {
			// Unparseable or scheme-less URL that still carries
			// userinfo: strip it textually rather than echo it.
			parts[i] = stripUserinfo(p)
		} else {
			// Unparseable and no userinfo: still never echo a
			// query/fragment, which may carry a token.
			parts[i] = stripQueryFragment(p)
		}
	}
	return strings.Join(parts, ",")
}

// stripQueryFragment truncates s at the first '?' or '#', dropping
// any query string or fragment a URL may carry.
func stripQueryFragment(s string) string {
	if idx := strings.IndexAny(s, "?#"); idx >= 0 {
		return s[:idx]
	}
	return s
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
	if idx := strings.IndexAny(tail, "?#"); idx >= 0 {
		tail = tail[:idx]
	}
	if at := strings.LastIndex(authority, "@"); at >= 0 {
		authority = authority[at+1:]
	}
	if idx := strings.IndexAny(authority, "?#"); idx >= 0 {
		authority = authority[:idx]
	}
	return prefix + authority + tail
}

// drainGracePeriod bounds how long drainConn waits for a drain to
// complete before forcing the connection closed. It exceeds the
// connection's subscription drain timeout (10s, see
// connectJetStream) plus the library's publish-flush timeout (5s),
// so a normal drain finishes well within it.
var drainGracePeriod = 20 * time.Second

// drainConn gracefully drains the connection and waits for the
// drain to actually finish (the connection reaching CLOSED) before
// returning, so process exit cannot truncate pending messages or
// acknowledgments still being flushed. The wait is bounded by
// drainGracePeriod — independent of the (already cancelled)
// command context — after which the connection is explicitly
// closed and we still wait for closure before returning.
func drainConn(nc *nats.Conn) {
	if nc == nil || nc.IsClosed() {
		return
	}
	closedCh := nc.StatusChanged(nats.CLOSED)
	defer nc.RemoveStatusListener(closedCh)

	if err := nc.Drain(); err != nil {
		log.Printf("drain connection: %v", err)
	}
	if nc.IsClosed() {
		return
	}

	timer := time.NewTimer(drainGracePeriod)
	defer timer.Stop()
	select {
	case <-closedCh:
	case <-timer.C:
		log.Printf("drain timed out after %s; closing connection", drainGracePeriod)
		nc.Close()
		<-closedCh
	}
}

// validateStreamName rejects names the server would reject, so
// --stream fails fast at the command boundary with a clear error.
func validateStreamName(name string) error {
	if name == "" {
		return fmt.Errorf("invalid stream name: must not be empty")
	}
	for _, r := range name {
		if unicode.IsSpace(r) || unicode.IsControl(r) || strings.ContainsRune(".*>/\\", r) {
			return fmt.Errorf("invalid stream name %q: must not contain whitespace, '.', '*', '>', or path separators", name)
		}
	}
	return nil
}

// subjectTokens splits and syntax-checks a subject: non-empty, no
// whitespace/control characters, and no empty tokens.
func subjectTokens(subject string) ([]string, error) {
	if subject == "" {
		return nil, fmt.Errorf("subject must not be empty")
	}
	for _, r := range subject {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return nil, fmt.Errorf("invalid subject %q: must not contain whitespace or control characters", subject)
		}
	}
	tokens := strings.Split(subject, ".")
	for _, tok := range tokens {
		if tok == "" {
			return nil, fmt.Errorf("invalid subject %q: must not contain empty tokens", subject)
		}
	}
	return tokens, nil
}

// validatePublishSubject ensures subject can be published to:
// wildcards are only meaningful to subscribers, never publishers.
func validatePublishSubject(subject string) error {
	tokens, err := subjectTokens(subject)
	if err != nil {
		return err
	}
	for _, tok := range tokens {
		if tok == "*" || tok == ">" {
			return fmt.Errorf("invalid publish subject %q: wildcards are not allowed when publishing", subject)
		}
	}
	return nil
}

// validateSubscribeSubject ensures subject can be subscribed to:
// ">" is only valid as the final token.
func validateSubscribeSubject(subject string) error {
	tokens, err := subjectTokens(subject)
	if err != nil {
		return err
	}
	for i, tok := range tokens {
		if tok == ">" && i != len(tokens)-1 {
			return fmt.Errorf("invalid subscribe subject %q: '>' must be the final token", subject)
		}
	}
	return nil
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
	return ensureStreamSubjects(ctx, js, info.Config, desired)
}

func ensureStreamSubjects(ctx context.Context, js jetstream.JetStream, config jetstream.StreamConfig, desired []string) error {
	missing := missingStreamSubjects(desired, config.Subjects)
	if len(missing) == 0 {
		return nil
	}
	config.Subjects = append(append([]string{}, config.Subjects...), missing...)
	if _, err := js.UpdateStream(ctx, config); err != nil {
		return fmt.Errorf("update stream %q subjects %v: %w", config.Name, missing, err)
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
