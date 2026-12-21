package cmd

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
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
}

func runPublishCmd(cmd *cobra.Command, args []string) error {
	ctx, stop := signalContext(cmd.Context())
	defer stop()

	nc, js, err := connectJetStream(resolvedServerURL())
	if err != nil {
		return err
	}
	defer drainConn(nc)
	log.Println("Connected to NATS")

	subject := publishedSubject(streamName, publishSubjectFlag)
	if err := ensureStreamWithSubject(ctx, js, streamName, subject); err != nil {
		return shutdownResult(ctx, err)
	}

	return shutdownResult(ctx, publishLoop(ctx, js, subject, log.Default(), randomInterval))
}

// randomInterval returns a random delay of 1-5 seconds.
func randomInterval() time.Duration {
	return time.Duration(1+rand.IntN(5)) * time.Second
}

// publishLoop publishes a timestamped message every interval() until
// ctx is cancelled. A publish failure aborts the loop with the error
// instead of being silently dropped.
func publishLoop(ctx context.Context, js jetstream.JetStream, subject string, logger *log.Logger, interval func() time.Duration) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(interval()):
		}

		msg := "Time " + time.Now().Format("15:04:05")
		if _, err := js.Publish(ctx, subject, []byte(msg)); err != nil {
			return shutdownResult(ctx, fmt.Errorf("publish to %q: %w", subject, err))
		}
		logger.Println("Published: " + msg)
	}
}
