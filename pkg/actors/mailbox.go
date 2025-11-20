package actors

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Mailbox is a message queue for an actor with backpressure support
type Mailbox struct {
	actor *ActorRef
	queue chan Message
	size  int

	// Metrics (atomic for lock-free access)
	enqueued  uint64
	processed uint64
	dropped   uint64

	// Lifecycle
	ctx    context.Context
	cancel context.CancelFunc
	wg     *sync.WaitGroup

	// State
	mu      sync.RWMutex
	running bool

	// Configuration
	messageTimeout time.Duration
}

// NewMailbox creates a new mailbox for an actor
func NewMailbox(actor *ActorRef, size int, messageTimeout time.Duration) *Mailbox {
	ctx, cancel := context.WithCancel(context.Background())
	return &Mailbox{
		actor:          actor,
		queue:          make(chan Message, size),
		size:           size,
		ctx:            ctx,
		cancel:         cancel,
		wg:             &sync.WaitGroup{},
		messageTimeout: messageTimeout,
	}
}

// Enqueue adds a message to the mailbox with backpressure
// Returns immediately if space available, blocks until timeout otherwise
func (m *Mailbox) Enqueue(ctx context.Context, msg Message) error {
	m.mu.RLock()
	if !m.running {
		m.mu.RUnlock()
		atomic.AddUint64(&m.dropped, 1)
		return ErrMailboxNotRunning
	}
	m.mu.RUnlock()

	// Try to enqueue with context timeout
	select {
	case m.queue <- msg:
		atomic.AddUint64(&m.enqueued, 1)
		return nil

	case <-ctx.Done():
		// Context cancelled (timeout or cancellation)
		atomic.AddUint64(&m.dropped, 1)
		return ctx.Err()

	case <-m.ctx.Done():
		// Mailbox is shutting down
		atomic.AddUint64(&m.dropped, 1)
		return ErrMailboxClosed
	}
}

// TryEnqueue attempts to enqueue a message without blocking
func (m *Mailbox) TryEnqueue(msg Message) error {
	m.mu.RLock()
	if !m.running {
		m.mu.RUnlock()
		atomic.AddUint64(&m.dropped, 1)
		return ErrMailboxNotRunning
	}
	m.mu.RUnlock()

	select {
	case m.queue <- msg:
		atomic.AddUint64(&m.enqueued, 1)
		return nil
	default:
		// Queue is full
		atomic.AddUint64(&m.dropped, 1)
		return ErrMailboxFull
	}
}

// Start begins processing messages
func (m *Mailbox) Start() error {
	m.mu.Lock()
	if m.running {
		m.mu.Unlock()
		return ErrMailboxAlreadyRunning
	}
	m.running = true
	m.mu.Unlock()

	m.wg.Add(1)
	go m.processLoop()

	return nil
}

// processLoop is the main message processing loop
func (m *Mailbox) processLoop() {
	defer m.wg.Done()
	defer m.recover()

	for {
		select {
		case msg := <-m.queue:
			m.processMessage(msg)

		case <-m.ctx.Done():
			// Process remaining messages during shutdown
			m.drainQueue()
			return
		}
	}
}

// processMessage handles a single message
func (m *Mailbox) processMessage(msg Message) {
	// Create timeout context for this message
	ctx, cancel := context.WithTimeout(m.ctx, m.messageTimeout)
	defer cancel()

	// Set up panic recovery for this message
	defer func() {
		if r := recover(); r != nil {
			m.handlePanic(r, msg)
		}
		atomic.AddUint64(&m.processed, 1)
	}()

	// Process the message
	if err := m.actor.actor.Receive(ctx, msg); err != nil {
		m.handleError(err, msg)
	}
}

// drainQueue processes remaining messages during shutdown
func (m *Mailbox) drainQueue() {
	// Give some time to drain
	deadline := time.Now().Add(5 * time.Second)

	for time.Now().Before(deadline) {
		select {
		case msg := <-m.queue:
			// Try to process with short timeout
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			m.actor.actor.Receive(ctx, msg)
			cancel()
			atomic.AddUint64(&m.processed, 1)

		default:
			// Queue is empty
			return
		}
	}
}

// Stop stops the mailbox gracefully
func (m *Mailbox) Stop(ctx context.Context) error {
	m.mu.Lock()
	if !m.running {
		m.mu.Unlock()
		return nil
	}
	m.running = false
	m.mu.Unlock()

	// Signal shutdown
	m.cancel()

	// Wait for processing to complete
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		// Force stop if context expires
		return ctx.Err()
	}
}

// handlePanic handles panics during message processing
func (m *Mailbox) handlePanic(r interface{}, msg Message) {
	err := fmt.Errorf("actor %s panicked processing message %s: %v", m.actor.id, msg.ID, r)
	m.handleError(err, msg)
}

// handleError handles errors during message processing
func (m *Mailbox) handleError(err error, msg Message) {
	// Notify supervisor about the error
	if m.actor.parent != nil {
		m.actor.parent.handleChildError(m.actor, err)
	} else {
		// No supervisor - log the error
		fmt.Printf("Actor %s error processing message %s: %v\n", m.actor.id, msg.ID, err)
	}
}

// recover handles panics in the process loop itself
func (m *Mailbox) recover() {
	if r := recover(); r != nil {
		fmt.Printf("Mailbox for actor %s crashed: %v\n", m.actor.id, r)
		// Notify supervisor about critical failure
		if m.actor.parent != nil {
			err := fmt.Errorf("mailbox crashed: %v", r)
			m.actor.parent.handleChildError(m.actor, err)
		}
	}
}

// Stats returns mailbox statistics
func (m *Mailbox) Stats() MailboxStats {
	return MailboxStats{
		Size:      m.size,
		Depth:     len(m.queue),
		Enqueued:  atomic.LoadUint64(&m.enqueued),
		Processed: atomic.LoadUint64(&m.processed),
		Dropped:   atomic.LoadUint64(&m.dropped),
	}
}

// Depth returns the current number of messages in the mailbox
func (m *Mailbox) Depth() int {
	return len(m.queue)
}

// IsRunning returns whether the mailbox is running
func (m *Mailbox) IsRunning() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.running
}

// Clear removes all messages from the mailbox
func (m *Mailbox) Clear() int {
	count := 0
	for {
		select {
		case <-m.queue:
			count++
		default:
			return count
		}
	}
}