package cmd

import (
	"context"
	"fmt"
	"io"
	"log"

	"github.com/nats-io/nats.go"
	"github.com/spf13/cobra"
)

// consumeCmd represents the consume command
var consumeCmd = &cobra.Command{
	Use:   "consume",
	Short: "Test JetStream consuming",
	Args:  cobra.NoArgs,
	RunE:  runConsumeCmd,
}

// consumeSubjectFlag backs the --subject flag of the consume command.
var consumeSubjectFlag string

// subscribedSubject resolves the subscription subject: the explicit
// override when given, otherwise "<stream>.*".
func subscribedSubject(stream, override string) string {
	if override != "" {
		return override
	}
	return stream + ".*"
}

func init() {
	rootCmd.AddCommand(consumeCmd)
	consumeCmd.Flags().StringVar(&consumeSubjectFlag, "subject", "",
		"subject to subscribe to (default: <stream>.*)")
}

func runConsumeCmd(cmd *cobra.Command, args []string) error {
	ctx, stop := signalContext(cmd.Context())
	defer stop()

	nc, js, err := connectJetStream(serverURL)
	if err != nil {
		return err
	}
	defer drainConn(nc)

	// Ensure the stream exists so consume can start before publish.
	if err := ensureStream(js, streamName); err != nil {
		return err
	}

	return consumeLoop(ctx, js, subscribedSubject(streamName, consumeSubjectFlag), cmd.OutOrStdout(), log.Default())
}

// consumeLoop subscribes to subject and prints received messages
// until ctx is cancelled, then unsubscribes.
func consumeLoop(ctx context.Context, js nats.JetStreamContext, subject string, out io.Writer, logger *log.Logger) error {
	sub, err := js.Subscribe(subject, func(m *nats.Msg) {
		fmt.Fprintf(out, "Received a JetStream message: %s - %s\n", string(m.Data), m.Subject)
		if err := m.Ack(); err != nil {
			logger.Printf("ack message on %q: %v", m.Subject, err)
		}
	})
	if err != nil {
		return fmt.Errorf("subscribe to %q: %w", subject, err)
	}
	defer func() {
		if err := sub.Unsubscribe(); err != nil {
			logger.Printf("unsubscribe from %q: %v", subject, err)
		}
	}()

	<-ctx.Done()
	return nil
}
