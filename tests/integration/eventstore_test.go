// +build integration

package integration

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/saas-factory/saas-factory/internal/domain"
	"github.com/saas-factory/saas-factory/internal/infrastructure/projections"
	"github.com/saas-factory/saas-factory/pkg/eventbus"
	"github.com/saas-factory/saas-factory/pkg/eventstore"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

// EventStoreTestSuite runs integration tests for event store
type EventStoreTestSuite struct {
	suite.Suite
	db         *sqlx.DB
	eventStore *eventstore.PostgresEventStore
	eventBus   *eventbus.NATSEventBus
	ctx        context.Context
	cancel     context.CancelFunc
}

// SetupSuite runs once before all tests
func (s *EventStoreTestSuite) SetupSuite() {
	// Get database connection from environment
	dbURL := os.Getenv("POSTGRES_URL")
	if dbURL == "" {
		dbURL = "postgres://test:test@localhost:5432/test_db?sslmode=disable"
	}

	// Connect to database
	db, err := sqlx.Connect("postgres", dbURL)
	require.NoError(s.T(), err)
	s.db = db

	// Create event store
	eventStore, err := eventstore.NewPostgresEventStore(db)
	require.NoError(s.T(), err)
	s.eventStore = eventStore

	// Connect to NATS (optional for integration tests)
	natsURL := os.Getenv("NATS_URL")
	if natsURL == "" {
		natsURL = "nats://localhost:4222"
	}

	eventBus, err := eventbus.NewNATSEventBus(natsURL)
	if err != nil {
		s.T().Logf("NATS not available, skipping event bus tests: %v", err)
	}
	s.eventBus = eventBus

	// Create context
	s.ctx, s.cancel = context.WithTimeout(context.Background(), 5*time.Minute)
}

// TearDownSuite runs once after all tests
func (s *EventStoreTestSuite) TearDownSuite() {
	s.cancel()

	// Clean up test data
	s.db.Exec("TRUNCATE TABLE events, snapshots, projections, opportunity_summary")

	// Close connections
	if s.eventBus != nil {
		s.eventBus.Close()
	}
	s.db.Close()
}

// TestSaveAndRetrieveEvents tests basic event store operations
func (s *EventStoreTestSuite) TestSaveAndRetrieveEvents() {
	aggregateID := uuid.New()

	// Create events
	events := []eventstore.Event{
		{
			AggregateID:   aggregateID,
			AggregateType: "Opportunity",
			EventType:     domain.EventTrendDiscovered,
			EventData:     s.createTrendEventData(),
			Version:       1,
		},
		{
			AggregateID:   aggregateID,
			AggregateType: "Opportunity",
			EventType:     domain.EventProblemExtracted,
			EventData:     s.createProblemEventData(),
			Version:       2,
		},
	}

	// Save events
	err := s.eventStore.SaveEvents(s.ctx, events)
	require.NoError(s.T(), err)

	// Retrieve events
	retrievedEvents, err := s.eventStore.GetEvents(s.ctx, aggregateID)
	require.NoError(s.T(), err)
	assert.Len(s.T(), retrievedEvents, 2)

	// Verify order
	assert.Equal(s.T(), int64(1), retrievedEvents[0].Version)
	assert.Equal(s.T(), int64(2), retrievedEvents[1].Version)
}

// TestOptimisticLocking tests version conflict detection
func (s *EventStoreTestSuite) TestOptimisticLocking() {
	aggregateID := uuid.New()

	// Save first event
	event1 := eventstore.Event{
		AggregateID:   aggregateID,
		AggregateType: "Opportunity",
		EventType:     "Created",
		EventData:     []byte(`{"test":"data"}`),
		Version:       1,
	}
	err := s.eventStore.SaveEvents(s.ctx, []eventstore.Event{event1})
	require.NoError(s.T(), err)

	// Try to save conflicting events concurrently
	var wg sync.WaitGroup
	errors := make(chan error, 2)

	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(version int64) {
			defer wg.Done()
			event := eventstore.Event{
				AggregateID:   aggregateID,
				AggregateType: "Opportunity",
				EventType:     "Updated",
				EventData:     []byte(fmt.Sprintf(`{"update":%d}`, version)),
				Version:       2, // Same version - conflict!
			}
			err := s.eventStore.SaveEvents(s.ctx, []eventstore.Event{event})
			if err != nil {
				errors <- err
			}
		}(int64(i))
	}

	wg.Wait()
	close(errors)

	// At least one should fail with optimistic lock error
	foundOptimisticLockError := false
	for err := range errors {
		if _, ok := err.(*eventstore.OptimisticLockError); ok {
			foundOptimisticLockError = true
			break
		}
	}
	assert.True(s.T(), foundOptimisticLockError, "Expected optimistic lock error")
}

// TestSnapshotting tests snapshot save and retrieval
func (s *EventStoreTestSuite) TestSnapshotting() {
	aggregateID := uuid.New()

	// Save events
	for i := 1; i <= 10; i++ {
		event := eventstore.Event{
			AggregateID:   aggregateID,
			AggregateType: "Opportunity",
			EventType:     "Updated",
			EventData:     []byte(fmt.Sprintf(`{"update":%d}`, i)),
			Version:       int64(i),
		}
		err := s.eventStore.SaveEvents(s.ctx, []eventstore.Event{event})
		require.NoError(s.T(), err)
	}

	// Create and save snapshot at version 5
	snapshot := eventstore.Snapshot{
		AggregateID:   aggregateID,
		AggregateType: "Opportunity",
		Data:          []byte(`{"state":"snapshot at version 5"}`),
		Version:       5,
	}
	err := s.eventStore.SaveSnapshot(s.ctx, snapshot)
	require.NoError(s.T(), err)

	// Get latest snapshot
	retrievedSnapshot, err := s.eventStore.GetLatestSnapshot(s.ctx, aggregateID)
	require.NoError(s.T(), err)
	require.NotNil(s.T(), retrievedSnapshot)
	assert.Equal(s.T(), int64(5), retrievedSnapshot.Version)

	// Get events with snapshot optimization
	events, snap, err := s.eventStore.GetAggregateEvents(s.ctx, aggregateID)
	require.NoError(s.T(), err)
	require.NotNil(s.T(), snap)
	assert.Equal(s.T(), int64(5), snap.Version)
	// Should only return events after snapshot
	assert.Equal(s.T(), 5, len(events))
	assert.Equal(s.T(), int64(6), events[0].Version)
}

// TestProjectionUpdate tests projection updates from events
func (s *EventStoreTestSuite) TestProjectionUpdate() {
	// Create projection
	projection, err := projections.NewOpportunitySummaryProjection(s.db)
	require.NoError(s.T(), err)

	// Create projector
	projector := projections.NewProjector(s.eventStore, s.eventBus, s.db)
	err = projector.RegisterProjection(projection)
	require.NoError(s.T(), err)

	// Create and save events
	cycleID := uuid.New()
	trendID := uuid.New()

	trendEvent := eventstore.Event{
		AggregateID:   trendID,
		AggregateType: "Trend",
		EventType:     domain.EventTrendDiscovered,
		EventData:     s.createTrendEventDataWithIDs(trendID, cycleID),
		Version:       1,
	}

	err = s.eventStore.SaveEvents(s.ctx, []eventstore.Event{trendEvent})
	require.NoError(s.T(), err)

	// Process event through projection
	err = projection.Handle(s.ctx, trendEvent)
	require.NoError(s.T(), err)

	// Verify projection was updated
	var count int
	err = s.db.Get(&count, "SELECT COUNT(*) FROM opportunity_summary WHERE id = $1", trendID)
	require.NoError(s.T(), err)
	assert.Equal(s.T(), 1, count)
}

// TestEventBusIntegration tests event publishing and subscription
func (s *EventStoreTestSuite) TestEventBusIntegration() {
	if s.eventBus == nil {
		s.T().Skip("NATS not available")
	}

	// Create a test handler
	received := make(chan eventstore.Event, 1)
	handler := &testEventHandler{
		handleFunc: func(ctx context.Context, event eventstore.Event) error {
			received <- event
			return nil
		},
		eventTypes: []string{domain.EventTrendDiscovered},
	}

	// Subscribe to events
	err := s.eventBus.Subscribe(s.ctx, handler)
	require.NoError(s.T(), err)

	// Give subscription time to establish
	time.Sleep(100 * time.Millisecond)

	// Publish event
	event := eventstore.Event{
		ID:            uuid.New(),
		AggregateID:   uuid.New(),
		AggregateType: "Trend",
		EventType:     domain.EventTrendDiscovered,
		EventData:     s.createTrendEventData(),
		Version:       1,
		Timestamp:     time.Now(),
	}

	err = s.eventBus.Publish(s.ctx, event)
	require.NoError(s.T(), err)

	// Wait for event to be received
	select {
	case receivedEvent := <-received:
		assert.Equal(s.T(), event.ID, receivedEvent.ID)
		assert.Equal(s.T(), event.EventType, receivedEvent.EventType)
	case <-time.After(5 * time.Second):
		s.T().Fatal("Timeout waiting for event")
	}
}

// TestConcurrentEventAppend tests concurrent event appending
func (s *EventStoreTestSuite) TestConcurrentEventAppend() {
	aggregateID := uuid.New()
	numGoroutines := 10
	eventsPerGoroutine := 10

	var wg sync.WaitGroup
	errors := make(chan error, numGoroutines)

	// Spawn goroutines to append events concurrently
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(routineID int) {
			defer wg.Done()

			for j := 0; j < eventsPerGoroutine; j++ {
				// Get current version
				events, err := s.eventStore.GetEvents(s.ctx, aggregateID)
				if err != nil && err != sql.ErrNoRows {
					errors <- err
					continue
				}

				nextVersion := int64(len(events) + 1)

				event := eventstore.Event{
					AggregateID:   aggregateID,
					AggregateType: "TestAggregate",
					EventType:     "TestEvent",
					EventData:     []byte(fmt.Sprintf(`{"routine":%d,"event":%d}`, routineID, j)),
					Version:       nextVersion,
				}

				err = s.eventStore.SaveEvents(s.ctx, []eventstore.Event{event})
				if err != nil {
					if _, ok := err.(*eventstore.OptimisticLockError); ok {
						// Retry on optimistic lock error
						j--
						time.Sleep(time.Millisecond * 10)
						continue
					}
					errors <- err
				}
			}
		}(i)
	}

	wg.Wait()
	close(errors)

	// Check for unexpected errors
	for err := range errors {
		s.T().Errorf("Unexpected error: %v", err)
	}

	// Verify total events
	events, err := s.eventStore.GetEvents(s.ctx, aggregateID)
	require.NoError(s.T(), err)
	assert.Equal(s.T(), numGoroutines*eventsPerGoroutine, len(events))

	// Verify sequential versions
	for i, event := range events {
		assert.Equal(s.T(), int64(i+1), event.Version)
	}
}

// TestEventReplay tests event replay functionality
func (s *EventStoreTestSuite) TestEventReplay() {
	// Create projector
	projector := projections.NewProjector(s.eventStore, s.eventBus, s.db)

	// Create test aggregate with events
	aggregateID := uuid.New()
	for i := 1; i <= 5; i++ {
		event := eventstore.Event{
			AggregateID:   aggregateID,
			AggregateType: "TestAggregate",
			EventType:     "StateChanged",
			EventData:     []byte(fmt.Sprintf(`{"state":%d}`, i)),
			Version:       int64(i),
		}
		err := s.eventStore.SaveEvents(s.ctx, []eventstore.Event{event})
		require.NoError(s.T(), err)
	}

	// Replay events
	replayedCount := 0
	err := projector.ReplayEventsForAggregate(s.ctx, aggregateID, func(event eventstore.Event) error {
		replayedCount++
		assert.Equal(s.T(), int64(replayedCount), event.Version)
		return nil
	})

	require.NoError(s.T(), err)
	assert.Equal(s.T(), 5, replayedCount)
}

// Helper methods
func (s *EventStoreTestSuite) createTrendEventData() []byte {
	trend := domain.TrendDiscovered{
		TrendID:     uuid.New(),
		CycleID:     uuid.New(),
		Topic:       "Test Trend",
		Description: "Test Description",
		Source:      "Reddit",
		Score:       85.5,
		DiscoveredAt: time.Now(),
	}
	data, _ := json.Marshal(trend)
	return data
}

func (s *EventStoreTestSuite) createTrendEventDataWithIDs(trendID, cycleID uuid.UUID) []byte {
	trend := domain.TrendDiscovered{
		TrendID:     trendID,
		CycleID:     cycleID,
		Topic:       "Test Trend",
		Description: "Test Description",
		Source:      "Reddit",
		Score:       85.5,
		DiscoveredAt: time.Now(),
	}
	data, _ := json.Marshal(trend)
	return data
}

func (s *EventStoreTestSuite) createProblemEventData() []byte {
	problem := domain.ProblemExtracted{
		ProblemID:   uuid.New(),
		TrendID:     uuid.New(),
		Title:       "Test Problem",
		Description: "Problem Description",
		PainLevel:   8,
		Frequency:   "daily",
		ExtractedAt: time.Now(),
	}
	data, _ := json.Marshal(problem)
	return data
}

// testEventHandler is a test implementation of EventHandler
type testEventHandler struct {
	handleFunc func(ctx context.Context, event eventstore.Event) error
	eventTypes []string
}

func (h *testEventHandler) Handle(ctx context.Context, event eventstore.Event) error {
	return h.handleFunc(ctx, event)
}

func (h *testEventHandler) HandlesEventType(eventType string) bool {
	for _, t := range h.eventTypes {
		if t == eventType {
			return true
		}
	}
	return false
}

// TestSuite runs the event store test suite
func TestEventStoreSuite(t *testing.T) {
	// Skip if not running integration tests
	if testing.Short() {
		t.Skip("Skipping integration tests in short mode")
	}

	suite.Run(t, new(EventStoreTestSuite))
}