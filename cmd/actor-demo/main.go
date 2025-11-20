package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/saas-factory/saas-factory/pkg/actors"
)

// WorkerActor processes work items
type WorkerActor struct {
	actors.BaseActor
	id        string
	processed atomic.Int64
}

func NewWorkerActor(id string) *WorkerActor {
	return &WorkerActor{
		BaseActor: actors.NewBaseActorWithID(id),
		id:        id,
	}
}

func (w *WorkerActor) Receive(ctx context.Context, msg actors.Message) error {
	switch msg.Type {
	case "work":
		// Simulate work
		time.Sleep(time.Duration(rand.Intn(10)) * time.Millisecond)
		w.processed.Add(1)

		// Occasionally fail to demonstrate supervision
		if rand.Float32() < 0.01 { // 1% failure rate
			return fmt.Errorf("worker %s encountered an error", w.id)
		}

		// Reply if asked
		if msg.ReplyTo != nil {
			return msg.Reply(fmt.Sprintf("processed by %s", w.id))
		}

	case "stats":
		if msg.ReplyTo != nil {
			return msg.Reply(w.processed.Load())
		}
	}

	return nil
}

func (w *WorkerActor) PreStart(ctx context.Context) error {
	fmt.Printf("👷 Worker %s starting\n", w.id)
	return nil
}

func (w *WorkerActor) PostStop(ctx context.Context) error {
	fmt.Printf("💤 Worker %s stopped (processed %d messages)\n", w.id, w.processed.Load())
	return nil
}

func (w *WorkerActor) PreRestart(ctx context.Context, reason error) error {
	fmt.Printf("🔄 Worker %s restarting due to: %v\n", w.id, reason)
	return nil
}

// SupervisorActor manages workers
type SupervisorActor struct {
	actors.BaseActor
	workers []*actors.ActorRef
	system  actors.ActorSystem
}

func NewSupervisorActor(system actors.ActorSystem) *SupervisorActor {
	return &SupervisorActor{
		BaseActor: actors.NewBaseActorWithID("supervisor"),
		system:    system,
		workers:   make([]*actors.ActorRef, 0),
	}
}

func (s *SupervisorActor) Receive(ctx context.Context, msg actors.Message) error {
	switch msg.Type {
	case "spawn-workers":
		count := msg.Payload.(int)
		for i := 0; i < count; i++ {
			workerID := fmt.Sprintf("worker-%d", i)
			worker := NewWorkerActor(workerID)

			// Spawn with supervision
			directive := actors.SupervisionDirective{
				Strategy:    actors.Restart,
				MaxRestarts: 5,
				Window:      1 * time.Minute,
				Delay:       100 * time.Millisecond,
			}

			ref, err := s.system.Spawn(worker,
				actors.WithSupervisionDirective(directive),
				actors.WithSupervisor(s.getSelfRef()))

			if err != nil {
				return fmt.Errorf("failed to spawn worker: %w", err)
			}

			s.workers = append(s.workers, ref)
		}
		fmt.Printf("✅ Spawned %d workers\n", count)

	case "distribute-work":
		// Distribute work among workers
		workItems := msg.Payload.(int)
		for i := 0; i < workItems; i++ {
			worker := s.workers[i%len(s.workers)]
			workMsg := actors.NewMessage("supervisor", worker.ID(), "work", i)
			worker.Tell(workMsg)
		}
		fmt.Printf("📤 Distributed %d work items\n", workItems)

	case "collect-stats":
		totalProcessed := int64(0)
		for _, worker := range s.workers {
			statsMsg := actors.NewMessage("supervisor", worker.ID(), "stats", nil)
			if result, err := worker.Ask(statsMsg, 1*time.Second); err == nil {
				if count, ok := result.(int64); ok {
					totalProcessed += count
				}
			}
		}
		fmt.Printf("📊 Total processed: %d messages\n", totalProcessed)
	}

	return nil
}

func (s *SupervisorActor) getSelfRef() *actors.ActorRef {
	ref, _ := s.system.ActorOf("supervisor")
	return ref
}

// MonitorActor displays system statistics
type MonitorActor struct {
	actors.BaseActor
	system actors.ActorSystem
}

func NewMonitorActor(system actors.ActorSystem) *MonitorActor {
	return &MonitorActor{
		BaseActor: actors.NewBaseActorWithID("monitor"),
		system:    system,
	}
}

func (m *MonitorActor) Receive(ctx context.Context, msg actors.Message) error {
	if msg.Type == "tick" {
		stats := m.system.Stats()
		fmt.Printf("\n📈 System Stats:\n")
		fmt.Printf("   Active Actors: %d\n", stats.ActiveActors)
		fmt.Printf("   Total Spawned: %d\n", stats.TotalSpawned)
		fmt.Printf("   Total Stopped: %d\n", stats.TotalStopped)
		fmt.Printf("   Uptime: %v\n", stats.Uptime)
		fmt.Printf("   -------------------\n")
	}
	return nil
}

func main() {
	fmt.Println("🏗️ Actor System Demo")
	fmt.Println("====================")

	// Create actor system
	config := actors.DefaultSystemConfig()
	config.Name = "demo-system"
	config.DefaultMailboxSize = 1000
	config.EnableMetrics = true

	system := actors.NewActorSystem("demo", config)

	// Create supervisor
	supervisor := NewSupervisorActor(system)
	supervisorRef, err := system.Spawn(supervisor)
	if err != nil {
		log.Fatal("Failed to spawn supervisor:", err)
	}

	// Create monitor
	monitor := NewMonitorActor(system)
	monitorRef, err := system.Spawn(monitor)
	if err != nil {
		log.Fatal("Failed to spawn monitor:", err)
	}

	// Spawn workers via supervisor
	fmt.Println("\n📦 Spawning workers...")
	spawnMsg := actors.NewMessage("main", supervisorRef.ID(), "spawn-workers", 10)
	if err := supervisorRef.Tell(spawnMsg); err != nil {
		log.Fatal("Failed to spawn workers:", err)
	}

	time.Sleep(500 * time.Millisecond)

	// Start monitoring
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			tickMsg := actors.NewMessage("timer", monitorRef.ID(), "tick", nil)
			monitorRef.Tell(tickMsg)
		}
	}()

	// Simulate workload
	fmt.Println("\n🚀 Starting workload simulation...")
	go func() {
		for i := 0; i < 5; i++ {
			time.Sleep(2 * time.Second)

			// Distribute work
			workMsg := actors.NewMessage("main", supervisorRef.ID(), "distribute-work", 100)
			supervisorRef.Tell(workMsg)

			// Collect stats after work
			time.Sleep(1 * time.Second)
			statsMsg := actors.NewMessage("main", supervisorRef.ID(), "collect-stats", nil)
			supervisorRef.Tell(statsMsg)
		}
	}()

	// Demonstrate Ask pattern
	fmt.Println("\n🔄 Testing Ask pattern...")
	go func() {
		time.Sleep(3 * time.Second)

		// Get a worker reference
		workerRef, err := system.ActorOf("worker-0")
		if err == nil {
			askMsg := actors.NewMessage("demo", workerRef.ID(), "work", "test-ask")
			response, err := workerRef.Ask(askMsg, 1*time.Second)
			if err == nil {
				fmt.Printf("✉️ Ask response: %v\n", response)
			}
		}
	}()

	// Demonstrate crash and supervision
	fmt.Println("\n💥 Simulating failures (1% failure rate)...")
	fmt.Println("   Watch for automatic restarts!")

	// Wait for interrupt signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	fmt.Println("\n✅ System running. Press Ctrl+C to stop...")
	<-sigChan

	// Graceful shutdown
	fmt.Println("\n🛑 Shutting down gracefully...")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := system.Shutdown(ctx); err != nil {
		log.Printf("Shutdown error: %v", err)
	}

	fmt.Println("👋 Demo completed!")
}