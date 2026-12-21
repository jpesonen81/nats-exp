package cmd

import (
	"context"
	"fmt"
	"io"
	"log"

	"github.com/nats-io/nats.go/jetstream"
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
		"subject to subscribe to (default: <stream>.*; added to the stream's subjects if outside <stream>.*)")
}

func runConsumeCmd(cmd *cobra.Command, args []string) error {
	ctx, stop := signalContext(cmd.Context())
	defer stop()

	nc, js, err := connectJetStream(resolvedServerURL())
	if err != nil {
		return err
	}
	defer drainConn(nc)

	subject := subscribedSubject(streamName, consumeSubjectFlag)

	// Ensure the stream exists (supporting the requested subject) so
	// consume can start before publish.
	if err := ensureStreamWithSubject(ctx, js, streamName, subject); err != nil {
		return shutdownResult(ctx, err)
	}

	return shutdownResult(ctx, consumeLoop(ctx, js, streamName, subject,
		cmd.OutOrStdout(), log.Default()))
}

// consumeLoop consumes messages from stream matching subject (as the
// consumer's filter subject) and prints them until ctx is cancelled.
func consumeLoop(ctx context.Context, js jetstream.JetStream, stream, subject string, out io.Writer, logger *log.Logger) error {
	cons, err := js.CreateOrUpdatePushConsumer(ctx, stream, jetstream.ConsumerConfig{
		DeliverSubject: js.Conn().NewInbox(),
		DeliverPolicy:  jetstream.DeliverAllPolicy,
		AckPolicy:      jetstream.AckExplicitPolicy,
		FilterSubject:  subject,
	})
	if err != nil {
		return shutdownResult(ctx, fmt.Errorf("create consumer on stream %q filtering %q: %w", stream, subject, err))
	}

	cc, err := cons.Consume(func(m jetstream.Msg) {
		fmt.Fprintf(out, "Received a JetStream message: %s - %s\n", string(m.Data()), m.Subject())
		if err := m.Ack(); err != nil {
			logger.Printf("ack message on %q: %v", m.Subject(), err)
		}
	})
	if err != nil {
		return shutdownResult(ctx, fmt.Errorf("consume from stream %q: %w", stream, err))
	}
	defer cc.Stop()

	<-ctx.Done()
	return nil
}
