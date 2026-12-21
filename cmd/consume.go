package cmd

import (
	"context"
	"fmt"
	"io"
	"log"
	"strings"
	"sync/atomic"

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

// consumeMaxMessagesFlag backs --max-messages (0 = until interrupted).
var consumeMaxMessagesFlag int

// consumeFromFlag backs --from (all|new|last).
var consumeFromFlag string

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
	consumeCmd.Flags().IntVar(&consumeMaxMessagesFlag, "max-messages", 0,
		"exit after receiving this many messages (0 = until interrupted)")
	consumeCmd.Flags().StringVar(&consumeFromFlag, "from", "all",
		"where to start delivering from: all, new, or last")
}

// parseDeliverFrom maps a --from value to a JetStream deliver policy.
func parseDeliverFrom(s string) (jetstream.DeliverPolicy, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "all":
		return jetstream.DeliverAllPolicy, nil
	case "new":
		return jetstream.DeliverNewPolicy, nil
	case "last":
		return jetstream.DeliverLastPolicy, nil
	default:
		return 0, fmt.Errorf("invalid --from %q: want all, new, or last", s)
	}
}

func runConsumeCmd(cmd *cobra.Command, args []string) error {
	if consumeMaxMessagesFlag < 0 {
		return fmt.Errorf("--max-messages must be >= 0, got %d", consumeMaxMessagesFlag)
	}
	policy, err := parseDeliverFrom(consumeFromFlag)
	if err != nil {
		return err
	}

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

	return shutdownResult(ctx, consumeLoop(ctx, js, consumeOptions{
		stream:        streamName,
		subject:       subject,
		maxMessages:   consumeMaxMessagesFlag,
		deliverPolicy: policy,
	}, cmd.OutOrStdout(), log.Default()))
}

// consumeOptions controls consumeLoop.
type consumeOptions struct {
	stream  string
	subject string
	// maxMessages is the number of messages to receive before
	// returning successfully; 0 means consume until ctx is cancelled.
	maxMessages int
	// deliverPolicy is where delivery starts (see parseDeliverFrom).
	deliverPolicy jetstream.DeliverPolicy
}

// consumeLoop consumes messages from opts.stream matching
// opts.subject (as the consumer's filter subject) and prints them
// until opts.maxMessages have been received (when > 0) or ctx is
// cancelled.
func consumeLoop(ctx context.Context, js jetstream.JetStream, opts consumeOptions, out io.Writer, logger *log.Logger) error {
	// doneCtx is cancelled either by the caller (shutdown) or by
	// the handler once maxMessages have been received.
	doneCtx, done := context.WithCancel(ctx)
	defer done()

	cons, err := js.CreateOrUpdatePushConsumer(doneCtx, opts.stream, jetstream.ConsumerConfig{
		DeliverSubject: js.Conn().NewInbox(),
		DeliverPolicy:  opts.deliverPolicy,
		AckPolicy:      jetstream.AckExplicitPolicy,
		FilterSubject:  opts.subject,
	})
	if err != nil {
		return shutdownResult(ctx, fmt.Errorf("create consumer on stream %q filtering %q: %w", opts.stream, opts.subject, err))
	}

	var received atomic.Int64
	cc, err := cons.Consume(func(m jetstream.Msg) {
		// Claim a slot atomically: deliveries already buffered when
		// the max is reached must not be printed beyond it.
		n := received.Add(1)
		if opts.maxMessages > 0 && n > int64(opts.maxMessages) {
			return
		}
		fmt.Fprintf(out, "Received a JetStream message: %s - %s\n", string(m.Data()), m.Subject())
		if err := m.Ack(); err != nil {
			logger.Printf("ack message on %q: %v", m.Subject(), err)
		}
		if opts.maxMessages > 0 && n >= int64(opts.maxMessages) {
			done()
		}
	})
	if err != nil {
		return shutdownResult(ctx, fmt.Errorf("consume from stream %q: %w", opts.stream, err))
	}
	defer cc.Stop()

	<-doneCtx.Done()
	return nil
}
