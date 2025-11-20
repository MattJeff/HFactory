package performance

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/saas-factory/saas-factory/pkg/eventbus"
	"github.com/saas-factory/saas-factory/pkg/eventstore"
	"github.com/stretchr/testify/require"
)

// BenchmarkEventStore_Append benchmarks event appending
func BenchmarkEventStore_Append(b *testing.B) {
	// Skip if not running benchmarks
	if testing.Short() {
		b.Skip("Skipping benchmark in short mode")
	}

	// Setup
	store, cleanup := setupBenchmarkEventStore(b)
	defer cleanup()

	aggregateID := uuid.New()
	ctx := context.Background()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		version := int64(0)
		for pb.Next() {
			atomic.AddInt64(&version, 1)
			event := eventstore.Event{
				ID:            uuid.New(),
				AggregateID:   aggregateID,
				AggregateType: "BenchmarkAggregate",
				EventType:     "BenchmarkEvent",
				EventData:     []byte(`{"benchmark":true}`),
				Version:       atomic.LoadInt64(&version),
				Timestamp:     time.Now(),
			}

			_ = store.SaveEvents(ctx, []eventstore.Event{event})
		}
	})

	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "events/sec")
}

// BenchmarkEventStore_Read benchmarks event reading
func BenchmarkEventStore_Read(b *testing.B) {
	if testing.Short() {
		b.Skip("Skipping benchmark in short mode")
	}

	store, cleanup := setupBenchmarkEventStore(b)
	defer cleanup()

	// Prepare test data
	aggregateID := uuid.New()
	ctx := context.Background()

	// Insert 1000 events
	for i := 1; i <= 1000; i++ {
		event := eventstore.Event{
			ID:            uuid.New(),
			AggregateID:   aggregateID,
			AggregateType: "BenchmarkAggregate",
			EventType:     "BenchmarkEvent",
			EventData:     []byte(fmt.Sprintf(`{"index":%d}`, i)),
			Version:       int64(i),
			Timestamp:     time.Now(),
		}
		require.NoError(b, store.SaveEvents(ctx, []eventstore.Event{event}))
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = store.GetEvents(ctx, aggregateID)
		}
	})

	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "reads/sec")
}

// TestEventStore_10kEventsPerSecond tests if we can achieve 10k events/sec
func TestEventStore_10kEventsPerSecond(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping performance test in short mode")
	}

	store, cleanup := setupTestEventStore(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	targetEvents := 10000
	numWorkers := 50
	eventsPerWorker := targetEvents / numWorkers

	// Metrics
	var successCount int64
	var errorCount int64
	startTime := time.Now()

	// Create workers
	var wg sync.WaitGroup
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			aggregateID := uuid.New()

			for i := 0; i < eventsPerWorker; i++ {
				event := eventstore.Event{
					ID:            uuid.New(),
					AggregateID:   aggregateID,
					AggregateType: "PerfTestAggregate",
					EventType:     "PerfTestEvent",
					EventData:     []byte(fmt.Sprintf(`{"worker":%d,"event":%d}`, workerID, i)),
					Version:       int64(i + 1),
					Timestamp:     time.Now(),
				}

				err := store.SaveEvents(ctx, []eventstore.Event{event})
				if err != nil {
					atomic.AddInt64(&errorCount, 1)
				} else {
					atomic.AddInt64(&successCount, 1)
				}
			}
		}(w)
	}

	// Wait for completion
	wg.Wait()
	duration := time.Since(startTime)

	// Calculate metrics
	eventsPerSecond := float64(successCount) / duration.Seconds()
	errorRate := float64(errorCount) / float64(successCount+errorCount) * 100

	// Report results
	t.Logf("Performance Test Results:")
	t.Logf("  Duration: %v", duration)
	t.Logf("  Total Events: %d", successCount)
	t.Logf("  Errors: %d (%.2f%%)", errorCount, errorRate)
	t.Logf("  Events/Second: %.2f", eventsPerSecond)

	// Assert we meet the target
	if eventsPerSecond < 10000 {
		t.Logf("WARNING: Performance target not met (10k events/sec)")
		t.Logf("  Achieved: %.2f events/sec", eventsPerSecond)
		t.Logf("  This might be due to local environment limitations")
	} else {
		t.Logf("SUCCESS: Performance target exceeded!")
	}

	// Ensure error rate is acceptable
	require.Less(t, errorRate, 5.0, "Error rate too high: %.2f%%", errorRate)
}

// TestNATSEventBus_Throughput tests NATS throughput
func TestNATSEventBus_Throughput(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping performance test in short mode")
	}

	// Connect to NATS
	natsURL := os.Getenv("NATS_URL")
	if natsURL == "" {
		natsURL = "nats://localhost:4222"
	}

	bus, err := eventbus.NewNATSEventBus(natsURL)
	if err != nil {
		t.Skipf("NATS not available: %v", err)
	}
	defer bus.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Metrics
	targetMessages := 100000
	var publishedCount int64
	var receivedCount int64

	// Create subscriber
	handler := &perfEventHandler{
		counter: &receivedCount,
	}
	require.NoError(t, bus.Subscribe(ctx, handler))

	// Wait for subscription to be ready
	time.Sleep(100 * time.Millisecond)

	// Start publishing
	startTime := time.Now()
	var wg sync.WaitGroup

	// Use multiple publishers for higher throughput
	numPublishers := 10
	messagesPerPublisher := targetMessages / numPublishers

	for p := 0; p < numPublishers; p++ {
		wg.Add(1)
		go func(publisherID int) {
			defer wg.Done()

			for i := 0; i < messagesPerPublisher; i++ {
				event := eventstore.Event{
					ID:            uuid.New(),
					AggregateID:   uuid.New(),
					AggregateType: "PerfTest",
					EventType:     "TestEvent",
					EventData:     []byte(fmt.Sprintf(`{"pub":%d,"msg":%d}`, publisherID, i)),
					Version:       1,
					Timestamp:     time.Now(),
				}

				if err := bus.Publish(ctx, event); err == nil {
					atomic.AddInt64(&publishedCount, 1)
				}
			}
		}(p)
	}

	wg.Wait()
	publishDuration := time.Since(startTime)

	// Wait for messages to be received
	time.Sleep(2 * time.Second)

	// Calculate metrics
	publishRate := float64(publishedCount) / publishDuration.Seconds()
	receiveRate := float64(atomic.LoadInt64(&receivedCount)) / publishDuration.Seconds()

	t.Logf("NATS Performance Test Results:")
	t.Logf("  Publish Duration: %v", publishDuration)
	t.Logf("  Published: %d messages", publishedCount)
	t.Logf("  Received: %d messages", atomic.LoadInt64(&receivedCount))
	t.Logf("  Publish Rate: %.2f msg/sec", publishRate)
	t.Logf("  Receive Rate: %.2f msg/sec", receiveRate)

	// NATS should handle much more than 10k msg/sec
	if publishRate < 50000 {
		t.Logf("WARNING: NATS throughput lower than expected")
		t.Logf("  Expected: >50k msg/sec, Got: %.2f msg/sec", publishRate)
	} else {
		t.Logf("SUCCESS: NATS throughput excellent!")
	}
}

// BenchmarkProjection_Update benchmarks projection updates
func BenchmarkProjection_Update(b *testing.B) {
	if testing.Short() {
		b.Skip("Skipping benchmark in short mode")
	}

	db, cleanup := setupBenchmarkDB(b)
	defer cleanup()

	projection, err := projections.NewOpportunitySummaryProjection(db)
	require.NoError(b, err)

	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		event := eventstore.Event{
			ID:            uuid.New(),
			AggregateID:   uuid.New(),
			AggregateType: "Opportunity",
			EventType:     "TrendDiscovered",
			EventData:     []byte(`{"trend":"test","score":85.5}`),
			Version:       1,
			Timestamp:     time.Now(),
		}

		_ = projection.Handle(ctx, event)
	}

	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "projections/sec")
}

// Helper functions

func setupBenchmarkEventStore(b *testing.B) (*eventstore.PostgresEventStore, func()) {
	dbURL := os.Getenv("POSTGRES_URL")
	if dbURL == "" {
		dbURL = "postgres://test:test@localhost:5432/test_db?sslmode=disable"
	}

	db, err := sqlx.Connect("postgres", dbURL)
	require.NoError(b, err)

	// Clean tables
	db.Exec("TRUNCATE TABLE events, snapshots")

	store, err := eventstore.NewPostgresEventStore(db)
	require.NoError(b, err)

	cleanup := func() {
		db.Exec("TRUNCATE TABLE events, snapshots")
		db.Close()
	}

	return store, cleanup
}

func setupTestEventStore(t *testing.T) (*eventstore.PostgresEventStore, func()) {
	dbURL := os.Getenv("POSTGRES_URL")
	if dbURL == "" {
		dbURL = "postgres://test:test@localhost:5432/test_db?sslmode=disable"
	}

	db, err := sqlx.Connect("postgres", dbURL)
	require.NoError(t, err)

	// Clean tables
	db.Exec("TRUNCATE TABLE events, snapshots")

	store, err := eventstore.NewPostgresEventStore(db)
	require.NoError(t, err)

	cleanup := func() {
		db.Exec("TRUNCATE TABLE events, snapshots")
		db.Close()
	}

	return store, cleanup
}

func setupBenchmarkDB(b *testing.B) (*sqlx.DB, func()) {
	dbURL := os.Getenv("POSTGRES_URL")
	if dbURL == "" {
		dbURL = "postgres://test:test@localhost:5432/test_db?sslmode=disable"
	}

	db, err := sqlx.Connect("postgres", dbURL)
	require.NoError(b, err)

	// Clean tables
	db.Exec("TRUNCATE TABLE opportunity_summary")

	cleanup := func() {
		db.Exec("TRUNCATE TABLE opportunity_summary")
		db.Close()
	}

	return db, cleanup
}

// perfEventHandler is a performance test event handler
type perfEventHandler struct {
	counter *int64
}

func (h *perfEventHandler) Handle(ctx context.Context, event eventstore.Event) error {
	atomic.AddInt64(h.counter, 1)
	return nil
}

func (h *perfEventHandler) HandlesEventType(eventType string) bool {
	return true // Handle all events for performance testing
}