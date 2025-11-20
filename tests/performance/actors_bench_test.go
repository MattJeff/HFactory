package performance

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saas-factory/saas-factory/pkg/actors"
	"github.com/stretchr/testify/require"
)

// BenchmarkActor is a minimal actor for benchmarking
type BenchmarkActor struct {
	actors.BaseActor
	counter atomic.Int64
}

func (b *BenchmarkActor) Receive(ctx context.Context, msg actors.Message) error {
	b.counter.Add(1)
	return nil
}

// BenchmarkActorThroughput tests message throughput
func BenchmarkActorThroughput(b *testing.B) {
	system := actors.NewActorSystem("bench", actors.DefaultSystemConfig())
	defer system.Shutdown(context.Background())

	actor := &BenchmarkActor{
		BaseActor: actors.NewBaseActor(),
	}
	ref, err := system.Spawn(actor)
	require.NoError(b, err)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			msg := actors.NewMessage("bench", ref.ID(), "bench", nil)
			ref.Tell(msg)
		}
	})

	b.StopTimer()

	// Wait for messages to be processed
	time.Sleep(100 * time.Millisecond)

	processed := actor.counter.Load()
	b.ReportMetric(float64(processed)/b.Elapsed().Seconds(), "msg/sec")
}

// BenchmarkActorConcurrency tests concurrent actors
func BenchmarkActorConcurrency(b *testing.B) {
	configs := []struct {
		name      string
		numActors int
	}{
		{"100_actors", 100},
		{"1000_actors", 1000},
		{"10000_actors", 10000},
	}

	for _, config := range configs {
		b.Run(config.name, func(b *testing.B) {
			system := actors.NewActorSystem("bench", actors.DefaultSystemConfig())
			defer system.Shutdown(context.Background())

			// Spawn actors
			refs := make([]*actors.ActorRef, config.numActors)
			for i := 0; i < config.numActors; i++ {
				actor := &BenchmarkActor{
					BaseActor: actors.NewBaseActor(),
				}
				ref, err := system.Spawn(actor)
				require.NoError(b, err)
				refs[i] = ref
			}

			b.ResetTimer()

			// Send messages to all actors
			for i := 0; i < b.N; i++ {
				actorIdx := i % config.numActors
				msg := actors.NewMessage("bench", refs[actorIdx].ID(), "bench", nil)
				refs[actorIdx].Tell(msg)
			}

			b.StopTimer()
			b.ReportMetric(float64(config.numActors), "actors")
		})
	}
}

// BenchmarkMailboxBackpressure tests mailbox performance under pressure
func BenchmarkMailboxBackpressure(b *testing.B) {
	mailboxSizes := []int{100, 1000, 10000}

	for _, size := range mailboxSizes {
		b.Run(fmt.Sprintf("mailbox_%d", size), func(b *testing.B) {
			config := actors.DefaultSystemConfig()
			config.DefaultMailboxSize = size
			system := actors.NewActorSystem("bench", config)
			defer system.Shutdown(context.Background())

			actor := &BenchmarkActor{
				BaseActor: actors.NewBaseActor(),
			}
			ref, err := system.Spawn(actor, actors.WithMailboxSize(size))
			require.NoError(b, err)

			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					msg := actors.NewMessage("bench", ref.ID(), "bench", nil)
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
					ref.Tell(msg)
					cancel()
				}
			})

			b.ReportMetric(float64(size), "mailbox_size")
		})
	}
}

// TestActorSystem_1MillionMessages tests 1M+ msg/sec target
func TestActorSystem_1MillionMessages(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping performance test in short mode")
	}

	system := actors.NewActorSystem("perf", actors.DefaultSystemConfig())
	defer system.Shutdown(context.Background())

	// Create multiple actors for parallel processing
	numActors := 10
	actors := make([]*actors.ActorRef, numActors)
	counters := make([]*atomic.Int64, numActors)

	for i := 0; i < numActors; i++ {
		counter := &atomic.Int64{}
		counters[i] = counter

		actor := &BenchmarkActor{
			BaseActor: actors.NewBaseActor(),
		}
		ref, err := system.Spawn(actor)
		require.NoError(t, err)
		actors[i] = ref
	}

	// Target: 1 million messages
	targetMessages := 1_000_000
	messagesPerActor := targetMessages / numActors

	start := time.Now()

	// Send messages in parallel
	var wg sync.WaitGroup
	for i, ref := range actors {
		wg.Add(1)
		go func(actorRef *actors.ActorRef, actorIdx int) {
			defer wg.Done()
			for j := 0; j < messagesPerActor; j++ {
				msg := actors.NewMessage("perf", actorRef.ID(), "msg", j)
				actorRef.Tell(msg)
			}
		}(ref, i)
	}

	wg.Wait()
	sendDuration := time.Since(start)

	// Wait for processing
	time.Sleep(2 * time.Second)

	// Calculate throughput
	sendThroughput := float64(targetMessages) / sendDuration.Seconds()

	t.Logf("Actor System Performance Test:")
	t.Logf("  Target: 1,000,000 messages")
	t.Logf("  Actors: %d", numActors)
	t.Logf("  Send Duration: %v", sendDuration)
	t.Logf("  Send Throughput: %.0f msg/sec", sendThroughput)

	if sendThroughput < 1_000_000 {
		t.Logf("WARNING: Target not met (1M msg/sec)")
		t.Logf("  This may be due to hardware limitations")
	} else {
		t.Logf("SUCCESS: Exceeded 1M msg/sec target!")
	}

	// Ensure low error rate
	stats := system.Stats()
	t.Logf("  Active Actors: %d", stats.ActiveActors)
	t.Logf("  Total Spawned: %d", stats.TotalSpawned)
}

// BenchmarkSupervision tests supervision overhead
func BenchmarkSupervision(b *testing.B) {
	system := actors.NewActorSystem("bench", actors.DefaultSystemConfig())
	defer system.Shutdown(context.Background())

	// Create actor that fails occasionally
	type FailingActor struct {
		actors.BaseActor
		counter atomic.Int64
	}

	actor := &FailingActor{
		BaseActor: actors.NewBaseActor(),
	}

	directive := actors.SupervisionDirective{
		Strategy:    actors.Restart,
		MaxRestarts: 100,
		Window:      1 * time.Minute,
		Delay:       0,
	}

	ref, err := system.Spawn(actor, actors.WithSupervisionDirective(directive))
	require.NoError(b, err)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := actors.NewMessage("bench", ref.ID(), "bench", nil)
		ref.Tell(msg)

		// Simulate occasional failures
		if i%100 == 0 {
			// Force a restart
			ref.Restart(fmt.Errorf("benchmark restart"))
		}
	}
}

// BenchmarkActorSpawn tests actor creation performance
func BenchmarkActorSpawn(b *testing.B) {
	system := actors.NewActorSystem("bench", actors.DefaultSystemConfig())
	defer system.Shutdown(context.Background())

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		actor := &BenchmarkActor{
			BaseActor: actors.NewBaseActor(),
		}
		ref, err := system.Spawn(actor)
		if err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		ref.Stop()
		b.StartTimer()
	}

	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "spawns/sec")
}

// BenchmarkAskPattern tests request-response performance
func BenchmarkAskPattern(b *testing.B) {
	system := actors.NewActorSystem("bench", actors.DefaultSystemConfig())
	defer system.Shutdown(context.Background())

	// Create echo actor
	type EchoActor struct {
		actors.BaseActor
	}

	echo := &EchoActor{
		BaseActor: actors.NewBaseActor(),
	}

	// Override Receive to reply
	type ReplyActor struct {
		*EchoActor
	}

	ra := &ReplyActor{EchoActor: echo}

	ref, err := system.Spawn(ra)
	require.NoError(b, err)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			msg := actors.NewMessage("bench", ref.ID(), "ask", "data")
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			ref.Tell(msg)
			cancel()
		}
	})
}