package cmd

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const swarmConsumerCleanupTimeout = 15 * time.Second

type swarmConsumerRef struct {
	stream string
	name   string
}

type swarmConsumerSet struct {
	runID string

	mu          sync.Mutex
	streamLocks map[string]*sync.Mutex
	created     map[swarmConsumerRef]struct{}
}

type swarmConsumerCleanupError struct {
	err error
}

func (e *swarmConsumerCleanupError) Error() string {
	return fmt.Sprintf("delete swarm-owned consumers: %v", e.err)
}

func (e *swarmConsumerCleanupError) Unwrap() error {
	return e.err
}

func newSwarmConsumerSet() (*swarmConsumerSet, error) {
	runID := make([]byte, 16)
	if _, err := rand.Read(runID); err != nil {
		return nil, fmt.Errorf("generate swarm consumer namespace: %w", err)
	}
	return &swarmConsumerSet{
		runID:       hex.EncodeToString(runID),
		streamLocks: make(map[string]*sync.Mutex),
		created:     make(map[swarmConsumerRef]struct{}),
	}, nil
}

func (s *swarmConsumerSet) consumerName(stream string, attempt uint64) string {
	hash := sha256.Sum256([]byte(stream))
	name := fmt.Sprintf("swarm-%s-%s", s.runID, hex.EncodeToString(hash[:]))
	if attempt > 0 {
		name += fmt.Sprintf("-%d", attempt)
	}
	return name
}

func (s *swarmConsumerSet) createOrGet(ctx context.Context, stream jetstream.Stream, streamName string, config jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	s.mu.Lock()
	streamLock := s.streamLocks[streamName]
	if streamLock == nil {
		streamLock = &sync.Mutex{}
		s.streamLocks[streamName] = streamLock
	}
	s.mu.Unlock()

	streamLock.Lock()
	defer streamLock.Unlock()

	for attempt := uint64(0); ; attempt++ {
		name := s.consumerName(streamName, attempt)
		consumer, err := stream.Consumer(ctx, name)
		if err == nil {
			s.mu.Lock()
			_, owned := s.created[swarmConsumerRef{stream: streamName, name: name}]
			s.mu.Unlock()
			if owned {
				return consumer, nil
			}
			continue
		}
		if !errors.Is(err, jetstream.ErrConsumerNotFound) {
			return nil, err
		}

		config.Durable = name
		consumer, err = stream.CreateConsumer(ctx, config)
		if errors.Is(err, jetstream.ErrConsumerExists) {
			continue
		}
		if err != nil {
			return nil, err
		}

		s.mu.Lock()
		s.created[swarmConsumerRef{stream: streamName, name: name}] = struct{}{}
		s.mu.Unlock()
		return consumer, nil
	}
}

func (s *swarmConsumerSet) cleanup(ctx context.Context, js jetstream.JetStream) error {
	s.mu.Lock()
	consumers := make([]swarmConsumerRef, 0, len(s.created))
	for consumer := range s.created {
		consumers = append(consumers, consumer)
	}
	s.mu.Unlock()
	sort.Slice(consumers, func(i, j int) bool {
		if consumers[i].stream == consumers[j].stream {
			return consumers[i].name < consumers[j].name
		}
		return consumers[i].stream < consumers[j].stream
	})

	var cleanupErrors []error
	for _, consumer := range consumers {
		stream, err := js.Stream(ctx, consumer.stream)
		if err != nil {
			cleanupErrors = append(cleanupErrors, fmt.Errorf("fetch stream %q for consumer cleanup: %w", consumer.stream, err))
			continue
		}
		if err := stream.DeleteConsumer(ctx, consumer.name); err != nil && !errors.Is(err, jetstream.ErrConsumerNotFound) {
			cleanupErrors = append(cleanupErrors, fmt.Errorf("delete consumer %q from stream %q: %w", consumer.name, consumer.stream, err))
		}
	}
	return errors.Join(cleanupErrors...)
}
