package actors

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Start starts the actor and begins processing messages
func (ref *ActorRef) Start() error {
	ref.mu.Lock()
	defer ref.mu.Unlock()

	// Check if already running
	if ref.state == StateRunning {
		return fmt.Errorf("actor %s is already running", ref.id)
	}

	// Update state
	ref.state = StateStarting

	// Call PreStart hook
	if err := ref.actor.PreStart(ref.ctx); err != nil {
		ref.state = StateFailed
		return fmt.Errorf("PreStart failed for actor %s: %w", ref.id, err)
	}

	// Start mailbox
	if err := ref.mailbox.Start(); err != nil {
		ref.state = StateFailed
		return fmt.Errorf("failed to start mailbox for actor %s: %w", ref.id, err)
	}

	// Update state to running
	ref.state = StateRunning

	// Start monitoring goroutine
	go ref.monitor()

	return nil
}

// Stop stops the actor gracefully
func (ref *ActorRef) Stop() error {
	return ref.StopWithContext(context.Background())
}

// StopWithContext stops the actor with a context for timeout control
func (ref *ActorRef) StopWithContext(ctx context.Context) error {
	ref.mu.Lock()

	// Check if already stopped
	if ref.state == StateStopped || ref.state == StateFailed {
		ref.mu.Unlock()
		return nil
	}

	// Update state
	ref.state = StateStopping
	ref.mu.Unlock()

	// Stop children first (bottom-up)
	for _, child := range ref.children {
		if err := child.StopWithContext(ctx); err != nil {
			fmt.Printf("Failed to stop child %s of actor %s: %v\n", child.id, ref.id, err)
		}
	}

	// Stop mailbox (processes remaining messages)
	if ref.mailbox != nil {
		if err := ref.mailbox.Stop(ctx); err != nil {
			fmt.Printf("Failed to stop mailbox for actor %s: %v\n", ref.id, err)
		}
	}

	// Call PostStop hook
	if err := ref.actor.PostStop(ctx); err != nil {
		fmt.Printf("PostStop failed for actor %s: %v\n", ref.id, err)
	}

	// Cancel context
	if ref.cancel != nil {
		ref.cancel()
	}

	// Update state
	ref.mu.Lock()
	ref.state = StateStopped
	ref.mu.Unlock()

	// Remove from parent's children
	if ref.parent != nil {
		ref.parent.removeChild(ref)
	}

	// Remove from system registry
	if ref.system != nil {
		ref.system.(*actorSystem).unregister(ref.id)
	}

	return nil
}

// Restart restarts the actor
func (ref *ActorRef) Restart(reason error) error {
	ref.mu.Lock()

	// Check restart policy
	if !ref.canRestart() {
		ref.mu.Unlock()
		// Cannot restart - stop permanently
		return ref.Stop()
	}

	// Update restart counter
	ref.restarts++
	ref.lastRestart = time.Now()

	// Update state
	ref.state = StateRestarting
	ref.mu.Unlock()

	// Call PreRestart hook
	if err := ref.actor.PreRestart(ref.ctx, reason); err != nil {
		fmt.Printf("PreRestart failed for actor %s: %v\n", ref.id, err)
	}

	// Stop mailbox
	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ref.mailbox.Stop(stopCtx); err != nil {
		fmt.Printf("Failed to stop mailbox during restart for actor %s: %v\n", ref.id, err)
	}

	// Apply restart delay
	if ref.directive.Delay > 0 {
		time.Sleep(ref.directive.Delay)
	}

	// Create new mailbox
	ref.mailbox = NewMailbox(ref, ref.mailbox.size, ref.mailbox.messageTimeout)

	// Start mailbox
	if err := ref.mailbox.Start(); err != nil {
		ref.mu.Lock()
		ref.state = StateFailed
		ref.mu.Unlock()
		return fmt.Errorf("failed to restart mailbox for actor %s: %w", ref.id, err)
	}

	// Call PostRestart hook
	if err := ref.actor.PostRestart(ref.ctx); err != nil {
		fmt.Printf("PostRestart failed for actor %s: %v\n", ref.id, err)
	}

	// Update state
	ref.mu.Lock()
	ref.state = StateRunning
	ref.mu.Unlock()

	return nil
}

// canRestart checks if the actor can be restarted based on the supervision directive
func (ref *ActorRef) canRestart() bool {
	// Check if restart strategy allows restarts
	if ref.directive.Strategy != Restart {
		return false
	}

	now := time.Now()

	// Reset counter if outside the time window
	if now.Sub(ref.lastRestart) > ref.directive.Window {
		ref.restarts = 0
	}

	// Check if under max restarts
	return ref.restarts < ref.directive.MaxRestarts
}

// monitor monitors the actor for failures
func (ref *ActorRef) monitor() {
	// This goroutine monitors the actor's health
	// In a full implementation, this would check for deadlocks,
	// memory leaks, and other issues
}

// handleChildError handles errors from child actors
func (ref *ActorRef) handleChildError(child *ActorRef, err error) {
	ref.mu.Lock()
	directive := ref.directive
	ref.mu.Unlock()

	switch directive.Strategy {
	case Resume:
		// Log and continue
		fmt.Printf("Actor %s resuming after child %s error: %v\n", ref.id, child.id, err)

	case Restart:
		// Restart the failed child
		if err := child.Restart(err); err != nil {
			fmt.Printf("Failed to restart child %s: %v\n", child.id, err)
			// Escalate to parent if restart fails
			if ref.parent != nil {
				ref.parent.handleChildError(ref, fmt.Errorf("child %s restart failed: %w", child.id, err))
			}
		}

	case Stop:
		// Stop the failed child
		if err := child.Stop(); err != nil {
			fmt.Printf("Failed to stop child %s: %v\n", child.id, err)
		}

	case Escalate:
		// Escalate to parent supervisor
		if ref.parent != nil {
			ref.parent.handleChildError(child, err)
		} else {
			// No parent - stop the child
			child.Stop()
		}
	}
}

// addChild adds a child actor
func (ref *ActorRef) addChild(child *ActorRef) {
	ref.mu.Lock()
	defer ref.mu.Unlock()

	// Check if child already exists
	for _, c := range ref.children {
		if c.id == child.id {
			return
		}
	}

	ref.children = append(ref.children, child)
}

// removeChild removes a child actor
func (ref *ActorRef) removeChild(child *ActorRef) {
	ref.mu.Lock()
	defer ref.mu.Unlock()

	for i, c := range ref.children {
		if c.id == child.id {
			// Remove from slice
			ref.children = append(ref.children[:i], ref.children[i+1:]...)
			return
		}
	}
}

// ActorRef implementation with proper locking
type actorRefImpl struct {
	*ActorRef
	mu sync.RWMutex
}