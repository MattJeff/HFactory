package actors

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

// actorSystem is the concrete implementation of ActorSystem
type actorSystem struct {
	name   string
	config SystemConfig

	// Actor registry
	actors   sync.Map // map[string]*ActorRef
	actorsMu sync.RWMutex

	// Root supervisor
	root *ActorRef

	// Statistics
	totalSpawned uint64
	totalStopped uint64
	startTime    time.Time

	// Lifecycle
	ctx    context.Context
	cancel context.CancelFunc
	wg     *sync.WaitGroup

	// State
	mu            sync.RWMutex
	shuttingDown  bool
}

// NewActorSystem creates a new actor system
func NewActorSystem(name string, config SystemConfig) ActorSystem {
	if config.Name == "" {
		config.Name = name
	}

	// Set default worker pool size
	if config.WorkerPoolSize == 0 {
		config.WorkerPoolSize = runtime.NumCPU() * 2
	}

	ctx, cancel := context.WithCancel(context.Background())

	system := &actorSystem{
		name:      name,
		config:    config,
		ctx:       ctx,
		cancel:    cancel,
		wg:        &sync.WaitGroup{},
		startTime: time.Now(),
	}

	// Create root supervisor
	rootActor := &RootSupervisor{
		BaseActor: NewBaseActorWithID("root"),
		system:    system,
	}

	system.root = &ActorRef{
		id:        "root",
		system:    system,
		actor:     rootActor,
		state:     StateRunning,
		directive: OneForAll, // Root supervisor uses one-for-all strategy
		ctx:       ctx,
		cancel:    cancel,
	}

	// No mailbox for root supervisor (it doesn't process regular messages)
	// Root only handles supervision

	return system
}

// Name returns the system name
func (s *actorSystem) Name() string {
	return s.name
}

// Spawn creates and starts a new actor
func (s *actorSystem) Spawn(actor Actor, opts ...SpawnOption) (*ActorRef, error) {
	s.mu.RLock()
	if s.shuttingDown {
		s.mu.RUnlock()
		return nil, ErrSystemShuttingDown
	}
	s.mu.RUnlock()

	// Apply spawn options
	options := &spawnOptions{
		id:          actor.ID(),
		mailboxSize: s.config.DefaultMailboxSize,
		supervisor:  s.root,
		directive:   s.config.DefaultDirective,
	}

	for _, opt := range opts {
		opt(options)
	}

	// Generate ID if not provided
	if options.id == "" {
		options.id = uuid.New().String()
	}

	// Check if actor already exists
	if _, exists := s.actors.Load(options.id); exists {
		return nil, fmt.Errorf("%w: %s", ErrActorAlreadyExists, options.id)
	}

	// Create actor context
	ctx, cancel := context.WithCancel(s.ctx)

	// Create actor reference
	ref := &ActorRef{
		id:          options.id,
		system:      s,
		actor:       actor,
		state:       StateUninitialized,
		parent:      options.supervisor,
		directive:   options.directive,
		ctx:         ctx,
		cancel:      cancel,
		mu:          sync.RWMutex{},
		children:    make([]*ActorRef, 0),
		restarts:    0,
		lastRestart: time.Time{},
	}

	// Create mailbox
	ref.mailbox = NewMailbox(ref, options.mailboxSize, s.config.MessageTimeout)

	// Register actor
	s.actors.Store(options.id, ref)
	atomic.AddUint64(&s.totalSpawned, 1)

	// Add to supervisor's children
	if options.supervisor != nil {
		options.supervisor.addChild(ref)
	}

	// Start actor
	if err := ref.Start(); err != nil {
		s.actors.Delete(options.id)
		return nil, fmt.Errorf("failed to start actor %s: %w", options.id, err)
	}

	return ref, nil
}

// Stop stops an actor
func (s *actorSystem) Stop(actorID string) error {
	ref, err := s.ActorOf(actorID)
	if err != nil {
		return err
	}

	if err := ref.Stop(); err != nil {
		return fmt.Errorf("failed to stop actor %s: %w", actorID, err)
	}

	atomic.AddUint64(&s.totalStopped, 1)
	return nil
}

// ActorOf returns an actor reference by ID
func (s *actorSystem) ActorOf(actorID string) (*ActorRef, error) {
	if v, ok := s.actors.Load(actorID); ok {
		return v.(*ActorRef), nil
	}
	return nil, fmt.Errorf("%w: %s", ErrActorNotFound, actorID)
}

// Send sends a message to an actor
func (s *actorSystem) Send(to string, msg Message) error {
	ref, err := s.ActorOf(to)
	if err != nil {
		return err
	}

	return ref.Tell(msg)
}

// Broadcast sends a message to multiple actors
func (s *actorSystem) Broadcast(actorIDs []string, msg Message) error {
	var errors []error

	for _, id := range actorIDs {
		if err := s.Send(id, msg); err != nil {
			errors = append(errors, fmt.Errorf("failed to send to %s: %w", id, err))
		}
	}

	if len(errors) > 0 {
		return fmt.Errorf("broadcast failed: %v", errors)
	}

	return nil
}

// Shutdown gracefully shuts down the system
func (s *actorSystem) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		return nil
	}
	s.shuttingDown = true
	s.mu.Unlock()

	// Stop accepting new actors
	// Stop all actors except root (top-down)
	var actors []*ActorRef
	s.actors.Range(func(key, value interface{}) bool {
		ref := value.(*ActorRef)
		if ref.id != "root" {
			actors = append(actors, ref)
		}
		return true
	})

	// Stop actors in parallel with timeout
	stopCtx, cancel := context.WithTimeout(ctx, s.config.ShutdownTimeout)
	defer cancel()

	var wg sync.WaitGroup
	for _, ref := range actors {
		wg.Add(1)
		go func(r *ActorRef) {
			defer wg.Done()
			if err := r.StopWithContext(stopCtx); err != nil {
				fmt.Printf("Failed to stop actor %s during shutdown: %v\n", r.id, err)
			}
		}(ref)
	}

	// Wait for all actors to stop or timeout
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// All actors stopped successfully
	case <-stopCtx.Done():
		// Timeout - force shutdown
		fmt.Println("Shutdown timeout - forcing shutdown")
	}

	// Cancel system context
	s.cancel()

	// Wait for system goroutines
	s.wg.Wait()

	return nil
}

// Stats returns system statistics
func (s *actorSystem) Stats() SystemStats {
	activeActors := 0
	s.actors.Range(func(key, value interface{}) bool {
		activeActors++
		return true
	})

	return SystemStats{
		Name:         s.name,
		ActiveActors: activeActors,
		TotalSpawned: atomic.LoadUint64(&s.totalSpawned),
		TotalStopped: atomic.LoadUint64(&s.totalStopped),
		Uptime:       time.Since(s.startTime),
	}
}

// unregister removes an actor from the registry
func (s *actorSystem) unregister(actorID string) {
	s.actors.Delete(actorID)
}

// RootSupervisor is the root supervisor actor
type RootSupervisor struct {
	BaseActor
	system *actorSystem
}

// Receive handles system messages for the root supervisor
func (r *RootSupervisor) Receive(ctx context.Context, msg Message) error {
	// Root supervisor handles special system messages
	switch msg.Type {
	case "system.shutdown":
		return r.system.Shutdown(ctx)
	default:
		// Root doesn't process regular messages
		return nil
	}
}