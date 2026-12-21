package cmd

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"
)

// publishCmd represents the publish command
var publishCmd = &cobra.Command{
	Use:   "publish",
	Short: "Test JetStream publishing",
	Args:  cobra.NoArgs,
	RunE:  runPublishCmd,
}

// publishSubjectFlag backs the --subject flag of the publish command.
var publishSubjectFlag string

// publishIntervalFlag backs --interval (0 = random 1-5s).
var publishIntervalFlag time.Duration

// publishCountFlag backs --count (0 = publish until interrupted).
var publishCountFlag int

// publishMessageFlag backs --message ("" = timestamp message).
var publishMessageFlag string

// publishedSubject resolves the subject to publish to: the explicit
// override when given, otherwise "<stream>.subj".
func publishedSubject(stream, override string) string {
	if override != "" {
		return override
	}
	return stream + ".subj"
}

func init() {
	rootCmd.AddCommand(publishCmd)
	publishCmd.Flags().StringVar(&publishSubjectFlag, "subject", "",
		"subject to publish to (default: <stream>.subj; added to the stream's subjects if outside <stream>.*)")
	publishCmd.Flags().DurationVar(&publishIntervalFlag, "interval", 0,
		"interval between messages (default: random 1-5s, e.g. 500ms)")
	publishCmd.Flags().IntVar(&publishCountFlag, "count", 0,
		"number of messages to publish before exiting (0 = until interrupted)")
	publishCmd.Flags().StringVar(&publishMessageFlag, "message", "",
		"message payload template, may contain {seq} and {time} (default: \"Time 15:04:05\")")
}

func runPublishCmd(cmd *cobra.Command, args []string) error {
	if publishCountFlag < 0 {
		return fmt.Errorf("--count must be >= 0, got %d", publishCountFlag)
	}
	if publishIntervalFlag < 0 {
		return fmt.Errorf("--interval must be >= 0, got %s", publishIntervalFlag)
	}
	if err := validateStreamName(streamName); err != nil {
		return err
	}
	subject := publishedSubject(streamName, publishSubjectFlag)
	if err := validatePublishSubject(subject); err != nil {
		return err
	}

	ctx, stop := signalContext(cmd.Context())
	defer stop()

	nc, js, err := connectJetStream(ctx, resolvedServerURL())
	if err != nil {
		return shutdownResult(ctx, err)
	}
	defer drainConn(ctx, nc)
	log.Println("Connected to NATS")

	if err := ensureStreamWithSubject(ctx, js, streamName, subject); err != nil {
		return shutdownResult(ctx, err)
	}

	return shutdownResult(ctx, publishLoop(ctx, js, publishOptions{
		subject:  subject,
		count:    publishCountFlag,
		message:  publishMessageFlag,
		interval: publishIntervalFunc(publishIntervalFlag),
	}, log.Default()))
}

// randomInterval returns a random delay of 1-5 seconds.
func randomInterval() time.Duration {
	return time.Duration(1+rand.IntN(5)) * time.Second
}

// publishIntervalFunc returns a fixed-interval function when the
// --interval flag is set (> 0), otherwise the default random interval.
func publishIntervalFunc(d time.Duration) func() time.Duration {
	if d > 0 {
		return func() time.Duration { return d }
	}
	return randomInterval
}

// formatPublishMessage renders a message payload for sequence seq
// (1-based). An empty template keeps the original timestamp message;
// otherwise {seq} and {time} (RFC 3339) placeholders are substituted.
func formatPublishMessage(template string, seq int) string {
	if template == "" {
		return "Time " + time.Now().Format("15:04:05")
	}
	return strings.NewReplacer(
		"{seq}", strconv.Itoa(seq),
		"{time}", time.Now().Format(time.RFC3339),
	).Replace(template)
}

// publishOptions controls publishLoop.
type publishOptions struct {
	subject string
	// count is the number of messages to publish before returning
	// successfully; 0 means publish until ctx is cancelled.
	count int
	// message is the payload template (see formatPublishMessage).
	message string
	// interval supplies the delay before each message.
	interval func() time.Duration
}

// publishLoop publishes a message every interval.interval() until
// count messages have been published (when count > 0) or ctx is
// cancelled. A publish failure aborts the loop with the error
// instead of being silently dropped.
func publishLoop(ctx context.Context, js jetstream.JetStream, opts publishOptions, logger *log.Logger) error {
	published := 0
	for {
		if opts.count > 0 && published >= opts.count {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(opts.interval()):
		}

		msg := formatPublishMessage(opts.message, published+1)
		if _, err := js.Publish(ctx, opts.subject, []byte(msg)); err != nil {
			return shutdownResult(ctx, fmt.Errorf("publish to %q: %w", opts.subject, err))
		}
		published++
		logger.Println("Published: " + msg)
	}
}
