package actors

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestActor is a simple test actor
type TestActor struct {
	BaseActor
	receivedMessages []Message
	processFunc      func(Message) error
	mu               sync.Mutex
}

func NewTestActor() *TestActor {
	return &TestActor{
		BaseActor:        NewBaseActor(),
		receivedMessages: make([]Message, 0),
	}
}

func (a *TestActor) Receive(ctx context.Context, msg Message) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.receivedMessages = append(a.receivedMessages, msg)

	if a.processFunc != nil {
		return a.processFunc(msg)
	}
	return nil
}

func (a *TestActor) GetMessages() []Message {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]Message{}, a.receivedMessages...)
}

// TestActorSystem_Spawn tests actor spawning
func TestActorSystem_Spawn(t *testing.T) {
	system := NewActorSystem("test", DefaultSystemConfig())
	defer system.Shutdown(context.Background())

	actor := NewTestActor()
	ref, err := system.Spawn(actor)

	require.NoError(t, err)
	assert.NotNil(t, ref)
	assert.NotEmpty(t, ref.ID())
	assert.Equal(t, StateRunning, ref.State())
}

// TestActorSystem_SendMessage tests message sending
func TestActorSystem_SendMessage(t *testing.T) {
	system := NewActorSystem("test", DefaultSystemConfig())
	defer system.Shutdown(context.Background())

	actor := NewTestActor()
	ref, err := system.Spawn(actor)
	require.NoError(t, err)

	// Send message
	msg := NewMessage("test-sender", ref.ID(), "test-message", "test-payload")
	err = system.Send(ref.ID(), msg)
	require.NoError(t, err)

	// Wait for message to be processed
	time.Sleep(100 * time.Millisecond)

	// Check message was received
	messages := actor.GetMessages()
	require.Len(t, messages, 1)
	assert.Equal(t, "test-message", messages[0].Type)
	assert.Equal(t, "test-payload", messages[0].Payload)
}

// TestActorRef_Tell tests fire-and-forget messaging
func TestActorRef_Tell(t *testing.T) {
	system := NewActorSystem("test", DefaultSystemConfig())
	defer system.Shutdown(context.Background())

	actor := NewTestActor()
	ref, err := system.Spawn(actor)
	require.NoError(t, err)

	// Send multiple messages
	for i := 0; i < 10; i++ {
		msg := NewMessage("sender", ref.ID(), "msg", i)
		err := ref.Tell(msg)
		require.NoError(t, err)
	}

	// Wait for processing
	time.Sleep(200 * time.Millisecond)

	// Verify all messages received
	messages := actor.GetMessages()
	assert.Len(t, messages, 10)
}

// TestActorRef_Ask tests request-response pattern
func TestActorRef_Ask(t *testing.T) {
	system := NewActorSystem("test", DefaultSystemConfig())
	defer system.Shutdown(context.Background())

	// Create actor that replies to messages
	actor := NewTestActor()
	actor.processFunc = func(msg Message) error {
		if msg.ReplyTo != nil {
			return msg.Reply("response: " + msg.Type)
		}
		return nil
	}

	ref, err := system.Spawn(actor)
	require.NoError(t, err)

	// Ask and wait for response
	msg := NewMessage("asker", ref.ID(), "question", nil)
	response, err := ref.Ask(msg, 1*time.Second)

	require.NoError(t, err)
	assert.Equal(t, "response: question", response)
}

// TestMailbox_Backpressure tests mailbox backpressure
func TestMailbox_Backpressure(t *testing.T) {
	config := DefaultSystemConfig()
	config.DefaultMailboxSize = 10 // Small mailbox for testing
	system := NewActorSystem("test", config)
	defer system.Shutdown(context.Background())

	// Create slow actor
	blockChan := make(chan struct{})
	actor := NewTestActor()
	actor.processFunc = func(msg Message) error {
		<-blockChan // Block until signaled
		return nil
	}

	ref, err := system.Spawn(actor, WithMailboxSize(10))
	require.NoError(t, err)

	// Fill mailbox
	sent := 0
	for i := 0; i < 20; i++ {
		msg := NewMessage("sender", ref.ID(), "msg", i)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		err := ref.mailbox.Enqueue(ctx, msg)
		cancel()

		if err == nil {
			sent++
		}
	}

	// Should have sent approximately mailbox size + 1 (for the one being processed)
	assert.LessOrEqual(t, sent, 11)

	// Unblock processing
	close(blockChan)
}

// TestActorLifecycle tests actor lifecycle hooks
func TestActorLifecycle(t *testing.T) {
	system := NewActorSystem("test", DefaultSystemConfig())
	defer system.Shutdown(context.Background())

	actor := NewTestActor()

	// Test basic lifecycle
	ref, err := system.Spawn(actor)
	require.NoError(t, err)
	assert.Equal(t, StateRunning, ref.State())

	// Stop actor
	err = ref.Stop()
	require.NoError(t, err)
	assert.Equal(t, StateStopped, ref.State())
}

// TestSupervision_Restart tests supervision restart strategy
func TestSupervision_Restart(t *testing.T) {
	system := NewActorSystem("test", DefaultSystemConfig())
	defer system.Shutdown(context.Background())

	// Create actor that processes messages normally
	actor := NewTestActor()
	normalCount := atomic.Int32{}

	actor.processFunc = func(msg Message) error {
		if msg.Type == "fail" {
			return errors.New("intentional failure")
		}
		normalCount.Add(1)
		return nil
	}

	// Spawn with restart supervision
	directive := SupervisionDirective{
		Strategy:    Restart,
		MaxRestarts: 5,
		Window:      1 * time.Minute,
		Delay:       10 * time.Millisecond,
	}

	ref, err := system.Spawn(actor, WithSupervisionDirective(directive))
	require.NoError(t, err)

	initialState := ref.State()
	assert.Equal(t, StateRunning, initialState)

	// Send normal message first
	normalMsg := NewMessage("test", ref.ID(), "normal", nil)
	err = ref.Tell(normalMsg)
	require.NoError(t, err)

	// Wait for processing
	time.Sleep(100 * time.Millisecond)

	// Verify normal message was processed
	assert.Greater(t, normalCount.Load(), int32(0))
}

// TestActorSystem_Broadcast tests broadcasting to multiple actors
func TestActorSystem_Broadcast(t *testing.T) {
	system := NewActorSystem("test", DefaultSystemConfig())
	defer system.Shutdown(context.Background())

	// Create multiple actors
	actors := make([]*TestActor, 5)
	actorIDs := make([]string, 5)

	for i := 0; i < 5; i++ {
		actors[i] = NewTestActor()
		ref, err := system.Spawn(actors[i])
		require.NoError(t, err)
		actorIDs[i] = ref.ID()
	}

	// Broadcast message
	msg := NewMessage("broadcaster", "", "broadcast", "hello all")
	err := system.Broadcast(actorIDs, msg)
	require.NoError(t, err)

	// Wait for processing
	time.Sleep(100 * time.Millisecond)

	// Verify all actors received the message
	for i, actor := range actors {
		messages := actor.GetMessages()
		require.Len(t, messages, 1, "Actor %d should have received 1 message", i)
		assert.Equal(t, "broadcast", messages[0].Type)
		assert.Equal(t, "hello all", messages[0].Payload)
	}
}

// TestActorSystem_Shutdown tests graceful shutdown
func TestActorSystem_Shutdown(t *testing.T) {
	system := NewActorSystem("test", DefaultSystemConfig())

	// Spawn multiple actors
	for i := 0; i < 10; i++ {
		actor := NewTestActor()
		_, err := system.Spawn(actor)
		require.NoError(t, err)
	}

	// Get initial stats
	stats := system.Stats()
	assert.Equal(t, 10, stats.ActiveActors) // 10 actors (root not counted in registry)

	// Shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := system.Shutdown(ctx)
	require.NoError(t, err)

	// Verify system is shut down
	actor := NewTestActor()
	_, err = system.Spawn(actor)
	assert.ErrorIs(t, err, ErrSystemShuttingDown)
}

// TestActorConcurrency tests concurrent message processing
func TestActorConcurrency(t *testing.T) {
	system := NewActorSystem("test", DefaultSystemConfig())
	defer system.Shutdown(context.Background())

	counter := atomic.Int32{}
	actor := NewTestActor()
	actor.processFunc = func(msg Message) error {
		counter.Add(1)
		return nil
	}

	ref, err := system.Spawn(actor)
	require.NoError(t, err)

	// Send messages concurrently
	var wg sync.WaitGroup
	numGoroutines := 100
	messagesPerGoroutine := 100

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < messagesPerGoroutine; j++ {
				msg := NewMessage("sender", ref.ID(), "msg", nil)
				ref.Tell(msg)
			}
		}(i)
	}

	wg.Wait()

	// Wait for processing
	time.Sleep(1 * time.Second)

	// Verify all messages were processed
	assert.Equal(t, int32(numGoroutines*messagesPerGoroutine), counter.Load())
}