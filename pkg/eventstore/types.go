package eventstore

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// Event represents a domain event in the system
type Event struct {
	// Unique identifier for this event
	ID uuid.UUID `json:"id" db:"id"`

	// Aggregate this event belongs to
	AggregateID   uuid.UUID `json:"aggregate_id" db:"aggregate_id"`
	AggregateType string    `json:"aggregate_type" db:"aggregate_type"`

	// Event metadata
	EventType string    `json:"event_type" db:"event_type"`
	EventData []byte    `json:"event_data" db:"event_data"`
	Metadata  []byte    `json:"metadata" db:"metadata"`
	Version   int64     `json:"version" db:"version"`
	Timestamp time.Time `json:"timestamp" db:"timestamp"`

	// User who triggered this event (optional)
	UserID *uuid.UUID `json:"user_id,omitempty" db:"user_id"`
}

// AggregateRoot represents an aggregate that can be rebuilt from events
type AggregateRoot interface {
	// GetID returns the aggregate's unique identifier
	GetID() uuid.UUID

	// GetVersion returns the current version of the aggregate
	GetVersion() int64

	// Apply applies an event to update the aggregate's state
	Apply(event Event) error

	// GetUncommittedEvents returns events that haven't been persisted yet
	GetUncommittedEvents() []Event

	// MarkEventsAsCommitted clears the uncommitted events
	MarkEventsAsCommitted()
}

// EventStore defines the interface for persisting and retrieving events
type EventStore interface {
	// SaveEvents stores multiple events atomically
	SaveEvents(ctx context.Context, events []Event) error

	// GetEvents retrieves all events for an aggregate
	GetEvents(ctx context.Context, aggregateID uuid.UUID) ([]Event, error)

	// GetEventsAfterVersion retrieves events after a specific version
	GetEventsAfterVersion(ctx context.Context, aggregateID uuid.UUID, version int64) ([]Event, error)

	// GetEventsByType retrieves events of a specific type
	GetEventsByType(ctx context.Context, eventType string, limit int) ([]Event, error)

	// GetEventStream creates a subscription to live events
	GetEventStream(ctx context.Context, fromPosition int64) (<-chan Event, error)

	// SaveSnapshot stores an aggregate snapshot for faster rebuilding
	SaveSnapshot(ctx context.Context, snapshot Snapshot) error

	// GetLatestSnapshot retrieves the most recent snapshot for an aggregate
	GetLatestSnapshot(ctx context.Context, aggregateID uuid.UUID) (*Snapshot, error)

	// GetAggregateEvents retrieves events with optional snapshot optimization
	GetAggregateEvents(ctx context.Context, aggregateID uuid.UUID) ([]Event, *Snapshot, error)
}

// Snapshot represents a point-in-time state of an aggregate
type Snapshot struct {
	ID            uuid.UUID `json:"id" db:"id"`
	AggregateID   uuid.UUID `json:"aggregate_id" db:"aggregate_id"`
	AggregateType string    `json:"aggregate_type" db:"aggregate_type"`
	Data          []byte    `json:"data" db:"data"`
	Version       int64     `json:"version" db:"version"`
	Timestamp     time.Time `json:"timestamp" db:"timestamp"`
}

// EventHandler processes events (for projections, sagas, etc.)
type EventHandler interface {
	// Handle processes a single event
	Handle(ctx context.Context, event Event) error

	// HandlesEventType returns true if this handler processes the given event type
	HandlesEventType(eventType string) bool
}

// EventBus publishes events to subscribers
type EventBus interface {
	// Publish sends an event to all subscribers
	Publish(ctx context.Context, event Event) error

	// PublishBatch sends multiple events
	PublishBatch(ctx context.Context, events []Event) error

	// Subscribe registers a handler for events
	Subscribe(ctx context.Context, handler EventHandler) error

	// SubscribeToStream subscribes to a specific stream
	SubscribeToStream(ctx context.Context, stream string, handler EventHandler) error
}

// EventSerializer handles event serialization/deserialization
type EventSerializer interface {
	// Serialize converts an event to bytes
	Serialize(event interface{}) ([]byte, error)

	// Deserialize converts bytes back to an event
	Deserialize(data []byte, eventType string) (interface{}, error)
}

// OptimisticLockError is returned when a version conflict occurs
type OptimisticLockError struct {
	AggregateID     uuid.UUID
	ExpectedVersion int64
	ActualVersion   int64
}

func (e OptimisticLockError) Error() string {
	return "optimistic lock error: version mismatch"
}

// EventStoreError represents a generic event store error
type EventStoreError struct {
	Op      string
	Err     error
	Message string
}

func (e EventStoreError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return e.Err.Error()
}

func (e EventStoreError) Unwrap() error {
	return e.Err
}