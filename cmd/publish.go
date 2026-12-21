package cmd

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/spf13/cobra"
)

// publishCmd represents the publish command
var publishCmd = &cobra.Command{
	Use:   "publish",
	Short: "Test JetStream publishing",
	Args:  cobra.NoArgs,
	RunE:  runPublishCmd,
}

func init() {
	rootCmd.AddCommand(publishCmd)
}

func runPublishCmd(cmd *cobra.Command, args []string) error {
	ctx, stop := signalContext(cmd.Context())
	defer stop()

	nc, js, err := connectJetStream(defaultServerURL)
	if err != nil {
		return err
	}
	defer drainConn(nc)
	log.Println("Connected to NATS")

	if err := ensureStream(js, defaultStreamName); err != nil {
		return err
	}

	return publishLoop(ctx, js, defaultStreamName+".subj", log.Default(), randomInterval)
}

// randomInterval returns a random delay of 1-5 seconds.
func randomInterval() time.Duration {
	return time.Duration(1+rand.Intn(5)) * time.Second
}

// publishLoop publishes a timestamped message every interval() until
// ctx is cancelled. A publish failure aborts the loop with the error
// instead of being silently dropped.
func publishLoop(ctx context.Context, js nats.JetStreamContext, subject string, logger *log.Logger, interval func() time.Duration) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(interval()):
		}

		msg := "Time " + time.Now().Format("15:04:05")
		if _, err := js.Publish(subject, []byte(msg)); err != nil {
			return fmt.Errorf("publish to %q: %w", subject, err)
		}
		logger.Println("Published: " + msg)
	}
}
