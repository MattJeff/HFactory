package actors

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Actor is the core abstraction for concurrent entities
type Actor interface {
	// ID returns the unique actor identifier
	ID() string

	// Receive processes incoming messages
	// This is the main behavior method that actors implement
	// It should be non-blocking and handle messages sequentially
	Receive(ctx context.Context, msg Message) error

	// PreStart is called before the actor starts processing messages
	PreStart(ctx context.Context) error

	// PostStop is called after the actor stops processing messages
	PostStop(ctx context.Context) error

	// PreRestart is called before the actor is restarted
	PreRestart(ctx context.Context, reason error) error

	// PostRestart is called after the actor has been restarted
	PostRestart(ctx context.Context) error
}

// BaseActor provides default implementations for Actor interface
// Embed this struct to create actors with default lifecycle behavior
type BaseActor struct {
	id string
}

// NewBaseActor creates a new base actor with generated ID
func NewBaseActor() BaseActor {
	return BaseActor{
		id: uuid.New().String(),
	}
}

// NewBaseActorWithID creates a new base actor with specified ID
func NewBaseActorWithID(id string) BaseActor {
	return BaseActor{
		id: id,
	}
}

// ID returns the actor's unique identifier
func (b *BaseActor) ID() string {
	return b.id
}

// PreStart default implementation (no-op)
func (b *BaseActor) PreStart(ctx context.Context) error {
	return nil
}

// PostStop default implementation (no-op)
func (b *BaseActor) PostStop(ctx context.Context) error {
	return nil
}

// PreRestart default implementation (no-op)
func (b *BaseActor) PreRestart(ctx context.Context, reason error) error {
	return nil
}

// PostRestart default implementation (no-op)
func (b *BaseActor) PostRestart(ctx context.Context) error {
	return nil
}

// Message is the communication unit between actors
type Message struct {
	// ID is the unique message identifier
	ID string `json:"id"`

	// From is the sender actor ID (can be empty for system messages)
	From string `json:"from,omitempty"`

	// To is the recipient actor ID
	To string `json:"to"`

	// Type identifies the message type for routing
	Type string `json:"type"`

	// Payload contains the message data
	Payload interface{} `json:"payload,omitempty"`

	// Timestamp is when the message was created
	Timestamp time.Time `json:"timestamp"`

	// Headers contains optional metadata
	Headers map[string]interface{} `json:"headers,omitempty"`

	// ReplyTo is used for request-response patterns (Ask)
	ReplyTo chan interface{} `json:"-"`
}

// NewMessage creates a new message
func NewMessage(from, to, msgType string, payload interface{}) Message {
	return Message{
		ID:        uuid.New().String(),
		From:      from,
		To:        to,
		Type:      msgType,
		Payload:   payload,
		Timestamp: time.Now(),
		Headers:   make(map[string]interface{}),
	}
}

// NewSystemMessage creates a system message (no sender)
func NewSystemMessage(to, msgType string, payload interface{}) Message {
	return Message{
		ID:        uuid.New().String(),
		To:        to,
		Type:      msgType,
		Payload:   payload,
		Timestamp: time.Now(),
		Headers: map[string]interface{}{
			"system": true,
		},
	}
}

// WithHeader adds a header to the message
func (m Message) WithHeader(key string, value interface{}) Message {
	if m.Headers == nil {
		m.Headers = make(map[string]interface{})
	}
	m.Headers[key] = value
	return m
}

// WithReplyChannel adds a reply channel for request-response pattern
func (m Message) WithReplyChannel(replyChan chan interface{}) Message {
	m.ReplyTo = replyChan
	return m
}

// IsSystemMessage checks if this is a system message
func (m Message) IsSystemMessage() bool {
	if m.Headers == nil {
		return false
	}
	sys, ok := m.Headers["system"]
	if !ok {
		return false
	}
	isSys, ok := sys.(bool)
	return ok && isSys
}

// Reply sends a response back through the reply channel
func (m Message) Reply(response interface{}) error {
	if m.ReplyTo == nil {
		return ErrInvalidMessage
	}

	select {
	case m.ReplyTo <- response:
		close(m.ReplyTo)
		return nil
	case <-time.After(5 * time.Second):
		return ErrTimeout
	}
}

// ActorRef is a reference to an actor that can be used to send messages
type ActorRef struct {
	id       string
	system   ActorSystem
	actor    Actor
	mailbox  *Mailbox
	state    ActorState
	parent   *ActorRef
	children []*ActorRef

	// Supervision
	directive   SupervisionDirective
	restarts    int
	lastRestart time.Time

	// Lifecycle
	ctx    context.Context
	cancel context.CancelFunc

	// Synchronization
	mu sync.RWMutex
}

// ID returns the actor's unique identifier
func (ref *ActorRef) ID() string {
	return ref.id
}

// Tell sends a message to the actor (fire-and-forget)
func (ref *ActorRef) Tell(msg Message) error {
	if ref.mailbox == nil {
		return ErrActorStopped
	}

	// Set the recipient
	msg.To = ref.id

	// Enqueue with a timeout
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	return ref.mailbox.Enqueue(ctx, msg)
}

// Ask sends a message and waits for a response
func (ref *ActorRef) Ask(msg Message, timeout time.Duration) (interface{}, error) {
	// Create reply channel
	replyChan := make(chan interface{}, 1)
	msg = msg.WithReplyChannel(replyChan)

	// Send message
	if err := ref.Tell(msg); err != nil {
		return nil, err
	}

	// Wait for response
	select {
	case response := <-replyChan:
		return response, nil
	case <-time.After(timeout):
		return nil, ErrTimeout
	}
}

// State returns the current actor state
func (ref *ActorRef) State() ActorState {
	return ref.state
}

// Stats returns actor statistics
func (ref *ActorRef) Stats() ActorStats {
	stats := ActorStats{
		ID:          ref.id,
		State:       ref.state,
		Restarts:    ref.restarts,
		LastRestart: ref.lastRestart,
	}

	if ref.mailbox != nil {
		stats.Mailbox = ref.mailbox.Stats()
	}

	if ref.parent != nil {
		stats.Supervisor = ref.parent.id
	}

	for _, child := range ref.children {
		stats.Children = append(stats.Children, child.id)
	}

	return stats
}