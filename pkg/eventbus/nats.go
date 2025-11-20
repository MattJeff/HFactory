package eventbus

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/saas-factory/saas-factory/pkg/eventstore"
)

const (
	// Stream configuration
	StreamName        = "EVENTS"
	StreamSubjects    = "events.>"
	ConsumerDurable   = "saas-factory"

	// Default configuration values
	DefaultMaxRetries = 3
	DefaultAckWait    = 30 * time.Second
	DefaultMaxDeliver = 5
)

// NATSEventBus implements EventBus using NATS JetStream
type NATSEventBus struct {
	nc          *nats.Conn
	js          nats.JetStreamContext
	handlers    map[string][]eventstore.EventHandler
	mu          sync.RWMutex
	subscriptions []*nats.Subscription
}

// NewNATSEventBus creates a new NATS-based event bus
func NewNATSEventBus(url string) (*NATSEventBus, error) {
	// Connect to NATS
	nc, err := nats.Connect(url,
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
		nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
			if err != nil {
				fmt.Printf("NATS disconnected: %v\n", err)
			}
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			fmt.Printf("NATS reconnected to %v\n", nc.ConnectedUrl())
		}),
		nats.ClosedHandler(func(nc *nats.Conn) {
			fmt.Printf("NATS connection closed\n")
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to NATS: %w", err)
	}

	// Create JetStream context
	js, err := nc.JetStream(
		nats.PublishAsyncMaxPending(256),
	)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("failed to create JetStream context: %w", err)
	}

	bus := &NATSEventBus{
		nc:       nc,
		js:       js,
		handlers: make(map[string][]eventstore.EventHandler),
	}

	// Create or update stream
	if err := bus.createStream(); err != nil {
		nc.Close()
		return nil, err
	}

	return bus, nil
}

// createStream creates or updates the JetStream stream for events
func (b *NATSEventBus) createStream() error {
	stream, err := b.js.StreamInfo(StreamName)

	streamConfig := &nats.StreamConfig{
		Name:        StreamName,
		Subjects:    []string{StreamSubjects},
		Retention:   nats.WorkQueuePolicy, // Events consumed by all consumers
		MaxAge:      7 * 24 * time.Hour,   // Keep events for 7 days
		MaxBytes:    10 * 1024 * 1024 * 1024, // 10GB max
		MaxMsgSize:  1 * 1024 * 1024,      // 1MB max message size
		Duplicates:  time.Minute,          // Dedup window
		NoAck:       false,
		Storage:     nats.FileStorage,     // Persistent storage
		Replicas:    1,                     // Number of replicas
		Compression: nats.S2Compression,   // Enable compression
	}

	if stream == nil {
		// Create new stream
		_, err = b.js.AddStream(streamConfig)
		if err != nil {
			return fmt.Errorf("failed to create stream: %w", err)
		}
		fmt.Printf("Created stream: %s\n", StreamName)
	} else {
		// Update existing stream
		_, err = b.js.UpdateStream(streamConfig)
		if err != nil {
			return fmt.Errorf("failed to update stream: %w", err)
		}
		fmt.Printf("Updated stream: %s\n", StreamName)
	}

	return nil
}

// Publish sends an event to all subscribers
func (b *NATSEventBus) Publish(ctx context.Context, event eventstore.Event) error {
	// Serialize event to JSON
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to serialize event: %w", err)
	}

	// Create subject based on aggregate type and event type
	subject := fmt.Sprintf("events.%s.%s", event.AggregateType, event.EventType)

	// Publish with JetStream (ensures durability)
	ack, err := b.js.PublishAsync(subject, data)
	if err != nil {
		return fmt.Errorf("failed to publish event: %w", err)
	}

	// Wait for acknowledgment with context
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ack.Ok():
		return nil
	case err := <-ack.Err():
		return fmt.Errorf("failed to publish event: %w", err)
	}
}

// PublishBatch sends multiple events
func (b *NATSEventBus) PublishBatch(ctx context.Context, events []eventstore.Event) error {
	// Publish events in parallel with error collection
	var wg sync.WaitGroup
	errChan := make(chan error, len(events))

	for _, event := range events {
		wg.Add(1)
		go func(e eventstore.Event) {
			defer wg.Done()
			if err := b.Publish(ctx, e); err != nil {
				errChan <- err
			}
		}(event)
	}

	// Wait for all publishes to complete
	wg.Wait()
	close(errChan)

	// Collect any errors
	var errs []error
	for err := range errChan {
		errs = append(errs, err)
	}

	if len(errs) > 0 {
		return fmt.Errorf("failed to publish %d events: %v", len(errs), errs[0])
	}

	return nil
}

// Subscribe registers a handler for events
func (b *NATSEventBus) Subscribe(ctx context.Context, handler eventstore.EventHandler) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Create consumer configuration
	consumerName := fmt.Sprintf("%s-%d", ConsumerDurable, len(b.subscriptions))
	consumerConfig := &nats.ConsumerConfig{
		Durable:         consumerName,
		Name:            consumerName,
		AckPolicy:       nats.AckExplicitPolicy,
		AckWait:         DefaultAckWait,
		MaxDeliver:      DefaultMaxDeliver,
		DeliverPolicy:   nats.DeliverAllPolicy,
		ReplayPolicy:    nats.ReplayInstantPolicy,
		MaxAckPending:   1000,
		HeadersOnly:     false,
	}

	// Create or update consumer
	_, err := b.js.AddConsumer(StreamName, consumerConfig)
	if err != nil {
		return fmt.Errorf("failed to create consumer: %w", err)
	}

	// Create subscription with handler
	sub, err := b.js.Subscribe(
		StreamSubjects,
		b.createMessageHandler(handler),
		nats.ManualAck(),
		nats.Durable(consumerName),
		nats.DeliverAll(),
		nats.AckWait(DefaultAckWait),
		nats.MaxDeliver(DefaultMaxDeliver),
		nats.Context(ctx),
	)
	if err != nil {
		return fmt.Errorf("failed to subscribe: %w", err)
	}

	b.subscriptions = append(b.subscriptions, sub)
	return nil
}

// SubscribeToStream subscribes to a specific stream pattern
func (b *NATSEventBus) SubscribeToStream(ctx context.Context, stream string, handler eventstore.EventHandler) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Create subject pattern for specific stream
	subject := fmt.Sprintf("events.%s.>", stream)

	// Create consumer for this specific stream
	consumerName := fmt.Sprintf("%s-%s-%d", ConsumerDurable, stream, len(b.subscriptions))
	consumerConfig := &nats.ConsumerConfig{
		Durable:         consumerName,
		Name:            consumerName,
		FilterSubject:   subject,
		AckPolicy:       nats.AckExplicitPolicy,
		AckWait:         DefaultAckWait,
		MaxDeliver:      DefaultMaxDeliver,
		DeliverPolicy:   nats.DeliverAllPolicy,
		ReplayPolicy:    nats.ReplayInstantPolicy,
	}

	// Create consumer
	_, err := b.js.AddConsumer(StreamName, consumerConfig)
	if err != nil {
		return fmt.Errorf("failed to create stream consumer: %w", err)
	}

	// Subscribe with filtered subject
	sub, err := b.js.Subscribe(
		subject,
		b.createMessageHandler(handler),
		nats.ManualAck(),
		nats.Durable(consumerName),
		nats.DeliverAll(),
		nats.Context(ctx),
	)
	if err != nil {
		return fmt.Errorf("failed to subscribe to stream: %w", err)
	}

	b.subscriptions = append(b.subscriptions, sub)
	return nil
}

// createMessageHandler wraps an EventHandler for NATS messages
func (b *NATSEventBus) createMessageHandler(handler eventstore.EventHandler) nats.MsgHandler {
	return func(msg *nats.Msg) {
		// Deserialize event
		var event eventstore.Event
		if err := json.Unmarshal(msg.Data, &event); err != nil {
			fmt.Printf("Failed to deserialize event: %v\n", err)
			msg.Nak() // Negative acknowledgment for retry
			return
		}

		// Check if handler processes this event type
		if !handler.HandlesEventType(event.EventType) {
			msg.Ack() // Acknowledge but don't process
			return
		}

		// Create context with timeout
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		// Process event with retry logic
		if err := b.processWithRetry(ctx, handler, event); err != nil {
			fmt.Printf("Failed to process event %s: %v\n", event.EventType, err)

			// Check if max retries reached
			metadata, _ := msg.Metadata()
			if metadata != nil && metadata.NumDelivered >= uint64(DefaultMaxDeliver) {
				// Move to dead letter queue or log
				fmt.Printf("Max retries reached for event %s, moving to DLQ\n", event.ID)
				msg.Term() // Terminate redelivery
			} else {
				msg.Nak() // Retry
			}
			return
		}

		// Acknowledge successful processing
		msg.Ack()
	}
}

// processWithRetry processes an event with retry logic
func (b *NATSEventBus) processWithRetry(ctx context.Context, handler eventstore.EventHandler, event eventstore.Event) error {
	maxRetries := 3
	backoff := time.Second

	for i := 0; i < maxRetries; i++ {
		if err := handler.Handle(ctx, event); err != nil {
			if i < maxRetries-1 {
				time.Sleep(backoff)
				backoff *= 2 // Exponential backoff
				continue
			}
			return err
		}
		return nil
	}

	return fmt.Errorf("max retries exceeded")
}

// Close closes the event bus and all subscriptions
func (b *NATSEventBus) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Unsubscribe all
	for _, sub := range b.subscriptions {
		if err := sub.Unsubscribe(); err != nil {
			fmt.Printf("Failed to unsubscribe: %v\n", err)
		}
	}

	// Close NATS connection
	b.nc.Close()
	return nil
}

// HealthCheck verifies the event bus is operational
func (b *NATSEventBus) HealthCheck() error {
	if !b.nc.IsConnected() {
		return fmt.Errorf("NATS not connected")
	}

	// Try to get stream info
	_, err := b.js.StreamInfo(StreamName)
	if err != nil {
		return fmt.Errorf("stream not accessible: %w", err)
	}

	return nil
}