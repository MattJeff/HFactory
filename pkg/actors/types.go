package actors

import (
	"context"
	"fmt"
	"time"
)

// ActorState represents the current state of an actor
type ActorState int

const (
	// StateUninitialized - Actor has not been started yet
	StateUninitialized ActorState = iota
	// StateStarting - Actor is in the process of starting
	StateStarting
	// StateRunning - Actor is running and processing messages
	StateRunning
	// StateStopping - Actor is in the process of stopping
	StateStopping
	// StateStopped - Actor has been stopped
	StateStopped
	// StateRestarting - Actor is being restarted by supervisor
	StateRestarting
	// StateFailed - Actor has failed and cannot recover
	StateFailed
)

// String returns the string representation of the actor state
func (s ActorState) String() string {
	switch s {
	case StateUninitialized:
		return "uninitialized"
	case StateStarting:
		return "starting"
	case StateRunning:
		return "running"
	case StateStopping:
		return "stopping"
	case StateStopped:
		return "stopped"
	case StateRestarting:
		return "restarting"
	case StateFailed:
		return "failed"
	default:
		return "unknown"
	}
}

// SupervisionStrategy defines how to handle actor failures
type SupervisionStrategy int

const (
	// Resume - Continue processing with current state
	Resume SupervisionStrategy = iota
	// Restart - Restart the actor (most common)
	Restart
	// Stop - Stop the actor permanently
	Stop
	// Escalate - Let parent supervisor decide
	Escalate
)

// String returns the string representation of the supervision strategy
func (s SupervisionStrategy) String() string {
	switch s {
	case Resume:
		return "resume"
	case Restart:
		return "restart"
	case Stop:
		return "stop"
	case Escalate:
		return "escalate"
	default:
		return "unknown"
	}
}

// SupervisionDirective contains the supervision configuration
type SupervisionDirective struct {
	Strategy    SupervisionStrategy
	Delay       time.Duration // Delay before restart
	MaxRestarts int           // Max restarts within window
	Window      time.Duration // Time window for max restarts
}

// Default supervision strategies
var (
	// DefaultDirective - Default supervision strategy (restart with limits)
	DefaultDirective = SupervisionDirective{
		Strategy:    Restart,
		Delay:       100 * time.Millisecond,
		MaxRestarts: 3,
		Window:      1 * time.Minute,
	}

	// OneForOne - Only restart the failed actor
	OneForOne = SupervisionDirective{
		Strategy:    Restart,
		Delay:       100 * time.Millisecond,
		MaxRestarts: 3,
		Window:      1 * time.Minute,
	}

	// OneForAll - Restart all children if one fails
	OneForAll = SupervisionDirective{
		Strategy:    Restart,
		Delay:       500 * time.Millisecond,
		MaxRestarts: 3,
		Window:      1 * time.Minute,
	}

	// StopDirective - Stop the actor on failure
	StopDirective = SupervisionDirective{
		Strategy: Stop,
	}

	// EscalateDirective - Escalate to parent supervisor
	EscalateDirective = SupervisionDirective{
		Strategy: Escalate,
	}
)

// SystemConfig contains actor system configuration
type SystemConfig struct {
	// Name of the actor system
	Name string

	// Mailbox settings
	DefaultMailboxSize int           // Default mailbox size for actors
	MessageTimeout     time.Duration // Timeout for processing a single message

	// Supervision settings
	DefaultDirective SupervisionDirective // Default supervision directive

	// Performance settings
	WorkerPoolSize int // Number of worker goroutines

	// Monitoring
	EnableMetrics bool // Enable Prometheus metrics
	EnableTracing bool // Enable distributed tracing

	// Shutdown settings
	ShutdownTimeout time.Duration // Timeout for graceful shutdown
}

// DefaultSystemConfig returns a default system configuration
func DefaultSystemConfig() SystemConfig {
	return SystemConfig{
		Name:               "default",
		DefaultMailboxSize: 1000,
		MessageTimeout:     30 * time.Second,
		DefaultDirective:   DefaultDirective,
		WorkerPoolSize:     0, // 0 means NumCPU * 2
		EnableMetrics:      true,
		EnableTracing:      false,
		ShutdownTimeout:    30 * time.Second,
	}
}

// MailboxStats contains mailbox statistics
type MailboxStats struct {
	Size      int    // Configured size
	Depth     int    // Current number of messages
	Enqueued  uint64 // Total messages enqueued
	Processed uint64 // Total messages processed
	Dropped   uint64 // Total messages dropped
}

// ActorStats contains actor statistics
type ActorStats struct {
	ID          string
	State       ActorState
	Restarts    int
	LastRestart time.Time
	Mailbox     MailboxStats
	Children    []string
	Supervisor  string
}

// Common errors
var (
	// ErrActorNotFound is returned when an actor is not found
	ErrActorNotFound = fmt.Errorf("actor not found")

	// ErrActorAlreadyExists is returned when trying to spawn an actor with duplicate ID
	ErrActorAlreadyExists = fmt.Errorf("actor already exists")

	// ErrActorStopped is returned when trying to send to a stopped actor
	ErrActorStopped = fmt.Errorf("actor is stopped")

	// ErrMailboxFull is returned when the mailbox is full
	ErrMailboxFull = fmt.Errorf("mailbox is full")

	// ErrMailboxClosed is returned when the mailbox is closed
	ErrMailboxClosed = fmt.Errorf("mailbox is closed")

	// ErrMailboxNotRunning is returned when the mailbox is not running
	ErrMailboxNotRunning = fmt.Errorf("mailbox is not running")

	// ErrMailboxAlreadyRunning is returned when trying to start an already running mailbox
	ErrMailboxAlreadyRunning = fmt.Errorf("mailbox is already running")

	// ErrSystemShuttingDown is returned when the system is shutting down
	ErrSystemShuttingDown = fmt.Errorf("system is shutting down")

	// ErrInvalidMessage is returned when a message is invalid
	ErrInvalidMessage = fmt.Errorf("invalid message")

	// ErrTimeout is returned when an operation times out
	ErrTimeout = fmt.Errorf("operation timed out")
)

// ActorSystem is the runtime for actors
type ActorSystem interface {
	// Name returns the system name
	Name() string

	// Spawn creates and starts a new actor
	Spawn(actor Actor, opts ...SpawnOption) (*ActorRef, error)

	// Stop stops an actor
	Stop(actorID string) error

	// ActorOf returns an actor reference by ID
	ActorOf(actorID string) (*ActorRef, error)

	// Send sends a message to an actor
	Send(to string, msg Message) error

	// Broadcast sends a message to multiple actors
	Broadcast(actorIDs []string, msg Message) error

	// Shutdown gracefully shuts down the system
	Shutdown(ctx context.Context) error

	// Stats returns system statistics
	Stats() SystemStats
}

// SystemStats contains system-wide statistics
type SystemStats struct {
	Name         string
	ActiveActors int
	TotalSpawned uint64
	TotalStopped uint64
	Uptime       time.Duration
}

// SpawnOption is a function that configures actor spawning
type SpawnOption func(*spawnOptions)

// spawnOptions contains actor spawn configuration
type spawnOptions struct {
	id          string
	mailboxSize int
	supervisor  *ActorRef
	directive   SupervisionDirective
}

// WithID sets a custom actor ID
func WithID(id string) SpawnOption {
	return func(opts *spawnOptions) {
		opts.id = id
	}
}

// WithMailboxSize sets a custom mailbox size
func WithMailboxSize(size int) SpawnOption {
	return func(opts *spawnOptions) {
		opts.mailboxSize = size
	}
}

// WithSupervisor sets the supervisor for the actor
func WithSupervisor(supervisor *ActorRef) SpawnOption {
	return func(opts *spawnOptions) {
		opts.supervisor = supervisor
	}
}

// WithSupervisionDirective sets a custom supervision directive
func WithSupervisionDirective(directive SupervisionDirective) SpawnOption {
	return func(opts *spawnOptions) {
		opts.directive = directive
	}
}