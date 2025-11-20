package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/saas-factory/saas-factory/internal/domain"
	"github.com/saas-factory/saas-factory/internal/infrastructure/projections"
	"github.com/saas-factory/saas-factory/pkg/eventbus"
	"github.com/saas-factory/saas-factory/pkg/eventstore"
	"github.com/shopspring/decimal"
)

func main() {
	log.Println("🏗️ SaaS Factory Orchestrator Starting...")

	// Load configuration from environment
	dbURL := getEnv("POSTGRES_URL", "postgres://event_store:changeme@localhost:5432/event_store?sslmode=disable")
	natsURL := getEnv("NATS_URL", "nats://localhost:4222")

	// Connect to database
	log.Println("Connecting to PostgreSQL...")
	db, err := sqlx.Connect("postgres", dbURL)
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer db.Close()

	// Create event store
	log.Println("Initializing Event Store...")
	store, err := eventstore.NewPostgresEventStore(db)
	if err != nil {
		log.Fatalf("Failed to create event store: %v", err)
	}

	// Connect to NATS
	log.Println("Connecting to NATS...")
	bus, err := eventbus.NewNATSEventBus(natsURL)
	if err != nil {
		log.Fatalf("Failed to connect to NATS: %v", err)
	}
	defer bus.Close()

	// Create projections
	log.Println("Setting up projections...")
	opportunityProjection, err := projections.NewOpportunitySummaryProjection(db)
	if err != nil {
		log.Fatalf("Failed to create opportunity projection: %v", err)
	}

	// Create projector
	projector := projections.NewProjector(store, bus, db)
	if err := projector.RegisterProjection(opportunityProjection); err != nil {
		log.Fatalf("Failed to register projection: %v", err)
	}

	// Create context with cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start projector
	go func() {
		log.Println("Starting projector...")
		if err := projector.Start(ctx); err != nil {
			log.Printf("Projector error: %v", err)
		}
	}()

	// Create event handler for monitoring
	handler := &orchestratorEventHandler{
		eventBus: bus,
		store:    store,
	}

	// Subscribe to events
	log.Println("Subscribing to events...")
	if err := bus.Subscribe(ctx, handler); err != nil {
		log.Fatalf("Failed to subscribe to events: %v", err)
	}

	// Demo: Start a daily cycle
	go func() {
		time.Sleep(2 * time.Second)
		log.Println("📊 Starting demo daily cycle...")

		cycleID := uuid.New()
		startEvent := eventstore.Event{
			ID:            uuid.New(),
			AggregateID:   cycleID,
			AggregateType: "DailyCycle",
			EventType:     domain.EventDailyCycleStarted,
			EventData:     createDailyCycleStartedEvent(cycleID),
			Version:       1,
			Timestamp:     time.Now(),
		}

		if err := store.SaveEvents(ctx, []eventstore.Event{startEvent}); err != nil {
			log.Printf("Failed to save daily cycle event: %v", err)
			return
		}

		if err := bus.Publish(ctx, startEvent); err != nil {
			log.Printf("Failed to publish daily cycle event: %v", err)
			return
		}

		log.Printf("✅ Daily cycle %s started with budget €50,000", cycleID)

		// Simulate trend discovery after 3 seconds
		time.Sleep(3 * time.Second)
		trendID := uuid.New()
		trendEvent := eventstore.Event{
			ID:            uuid.New(),
			AggregateID:   trendID,
			AggregateType: "Trend",
			EventType:     domain.EventTrendDiscovered,
			EventData:     createTrendDiscoveredEvent(trendID, cycleID),
			Version:       1,
			Timestamp:     time.Now(),
		}

		if err := store.SaveEvents(ctx, []eventstore.Event{trendEvent}); err != nil {
			log.Printf("Failed to save trend event: %v", err)
			return
		}

		if err := bus.Publish(ctx, trendEvent); err != nil {
			log.Printf("Failed to publish trend event: %v", err)
			return
		}

		log.Printf("🔍 Trend discovered: AI-powered code review tools (Score: 87.5)")
	}()

	// Setup graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	log.Println("✅ Orchestrator ready! Press Ctrl+C to stop.")
	log.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")

	// Wait for shutdown signal
	<-sigChan
	log.Println("\n📛 Shutting down gracefully...")

	// Stop projector
	projector.Stop()

	// Cancel context
	cancel()

	// Give goroutines time to finish
	time.Sleep(2 * time.Second)

	log.Println("👋 Orchestrator stopped. Goodbye!")
}

// orchestratorEventHandler handles events for the orchestrator
type orchestratorEventHandler struct {
	eventBus eventstore.EventBus
	store    eventstore.EventStore
}

func (h *orchestratorEventHandler) Handle(ctx context.Context, event eventstore.Event) error {
	log.Printf("📥 Event received: %s (Aggregate: %s, Version: %d)",
		event.EventType, event.AggregateID, event.Version)

	// Handle different event types
	switch event.EventType {
	case domain.EventTrendDiscovered:
		log.Println("   → Trend Hunter found something interesting!")
		// Trigger Problem Miner...

	case domain.EventProblemExtracted:
		log.Println("   → Problem Miner extracted a problem!")
		// Trigger Market Analyzer...

	case domain.EventOpportunityValidated:
		log.Println("   🎯 Opportunity validated! Ready for auto-validation.")
		// Trigger auto-validation...

	case domain.EventOpportunityRejected:
		log.Println("   ❌ Opportunity rejected. Moving to next.")
	}

	return nil
}

func (h *orchestratorEventHandler) HandlesEventType(eventType string) bool {
	// Handle all events for monitoring
	return true
}

// Helper functions
func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func createDailyCycleStartedEvent(cycleID uuid.UUID) []byte {
	event := domain.DailyCycleStarted{
		CycleID:   cycleID,
		Budget:    decimal.NewFromInt(50000),
		Topics:    []string{"SaaS", "AI", "Developer Tools"},
		StartedAt: time.Now(),
		StartedBy: uuid.New(),
	}
	data, _ := json.Marshal(event)
	return data
}

func createTrendDiscoveredEvent(trendID, cycleID uuid.UUID) []byte {
	event := domain.TrendDiscovered{
		TrendID:     trendID,
		CycleID:     cycleID,
		Topic:       "AI-powered code review",
		Description: "Growing demand for AI tools that automatically review code quality",
		Source:      "Reddit",
		Score:       87.5,
		Signals: []domain.Signal{
			{
				Type:    "post",
				Content: "We need better automated code review tools",
				Author:  "dev_user_123",
				URL:     "https://reddit.com/r/programming/...",
				Metrics: domain.Metrics{
					Views:    15000,
					Likes:    450,
					Comments: 89,
				},
			},
		},
		DiscoveredAt: time.Now(),
	}
	data, _ := json.Marshal(event)
	return data
}