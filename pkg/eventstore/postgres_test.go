package eventstore

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPostgresEventStore_SaveEvents(t *testing.T) {
	tests := []struct {
		name          string
		events        []Event
		setupMock     func(sqlmock.Sqlmock)
		expectedError bool
		errorType     error
	}{
		{
			name: "successful single event save",
			events: []Event{
				{
					ID:            uuid.New(),
					AggregateID:   uuid.New(),
					AggregateType: "Opportunity",
					EventType:     "OpportunityCreated",
					EventData:     []byte(`{"name":"Test"}`),
					Version:       1,
					Timestamp:     time.Now(),
				},
			},
			setupMock: func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin()

				// Expect version check
				mock.ExpectQuery("SELECT MAX\\(version\\) FROM events").
					WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(nil))

				// Expect insert
				mock.ExpectExec("INSERT INTO events").
					WillReturnResult(sqlmock.NewResult(1, 1))

				mock.ExpectCommit()
			},
			expectedError: false,
		},
		{
			name: "optimistic lock error",
			events: []Event{
				{
					ID:            uuid.New(),
					AggregateID:   uuid.New(),
					AggregateType: "Opportunity",
					EventType:     "OpportunityUpdated",
					EventData:     []byte(`{"update":"data"}`),
					Version:       2,
					Timestamp:     time.Now(),
				},
			},
			setupMock: func(mock sqlmock.Sqlmock) {
				mock.ExpectBegin()

				// Version mismatch
				mock.ExpectQuery("SELECT MAX\\(version\\) FROM events").
					WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(5))

				mock.ExpectRollback()
			},
			expectedError: true,
			errorType:     &OptimisticLockError{},
		},
		{
			name:          "empty events slice",
			events:        []Event{},
			setupMock:     func(mock sqlmock.Sqlmock) {},
			expectedError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()

			sqlxDB := sqlx.NewDb(db, "postgres")
			store := &PostgresEventStore{
				db:         sqlxDB,
				serializer: &JSONEventSerializer{},
			}

			tt.setupMock(mock)

			err = store.SaveEvents(context.Background(), tt.events)

			if tt.expectedError {
				assert.Error(t, err)
				if tt.errorType != nil {
					assert.IsType(t, tt.errorType, err)
				}
			} else {
				assert.NoError(t, err)
			}

			assert.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestPostgresEventStore_GetEvents(t *testing.T) {
	aggregateID := uuid.New()
	now := time.Now()

	tests := []struct {
		name          string
		aggregateID   uuid.UUID
		setupMock     func(sqlmock.Sqlmock)
		expectedCount int
		expectedError bool
	}{
		{
			name:        "retrieve events successfully",
			aggregateID: aggregateID,
			setupMock: func(mock sqlmock.Sqlmock) {
				rows := sqlmock.NewRows([]string{
					"id", "aggregate_id", "aggregate_type", "event_type",
					"event_data", "metadata", "version", "timestamp", "user_id",
				}).
					AddRow(
						uuid.New(), aggregateID, "Opportunity", "Created",
						[]byte(`{"test":"data"}`), []byte(`{}`), 1, now, nil,
					).
					AddRow(
						uuid.New(), aggregateID, "Opportunity", "Updated",
						[]byte(`{"update":"data"}`), []byte(`{}`), 2, now, nil,
					)

				mock.ExpectQuery("SELECT .+ FROM events WHERE aggregate_id").
					WithArgs(aggregateID).
					WillReturnRows(rows)
			},
			expectedCount: 2,
			expectedError: false,
		},
		{
			name:        "no events found",
			aggregateID: aggregateID,
			setupMock: func(mock sqlmock.Sqlmock) {
				rows := sqlmock.NewRows([]string{
					"id", "aggregate_id", "aggregate_type", "event_type",
					"event_data", "metadata", "version", "timestamp", "user_id",
				})

				mock.ExpectQuery("SELECT .+ FROM events WHERE aggregate_id").
					WithArgs(aggregateID).
					WillReturnRows(rows)
			},
			expectedCount: 0,
			expectedError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()

			sqlxDB := sqlx.NewDb(db, "postgres")
			store := &PostgresEventStore{
				db:         sqlxDB,
				serializer: &JSONEventSerializer{},
			}

			tt.setupMock(mock)

			events, err := store.GetEvents(context.Background(), tt.aggregateID)

			if tt.expectedError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Len(t, events, tt.expectedCount)
			}

			assert.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestPostgresEventStore_SaveSnapshot(t *testing.T) {
	snapshot := Snapshot{
		ID:            uuid.New(),
		AggregateID:   uuid.New(),
		AggregateType: "Opportunity",
		Data:          []byte(`{"state":"snapshot"}`),
		Version:       10,
		Timestamp:     time.Now(),
	}

	tests := []struct {
		name          string
		snapshot      Snapshot
		setupMock     func(sqlmock.Sqlmock)
		expectedError bool
	}{
		{
			name:     "save snapshot successfully",
			snapshot: snapshot,
			setupMock: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("INSERT INTO snapshots").
					WillReturnResult(sqlmock.NewResult(1, 1))
			},
			expectedError: false,
		},
		{
			name:     "update existing snapshot",
			snapshot: snapshot,
			setupMock: func(mock sqlmock.Sqlmock) {
				mock.ExpectExec("INSERT INTO snapshots").
					WillReturnResult(sqlmock.NewResult(1, 1))
			},
			expectedError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()

			sqlxDB := sqlx.NewDb(db, "postgres")
			store := &PostgresEventStore{
				db:         sqlxDB,
				serializer: &JSONEventSerializer{},
			}

			tt.setupMock(mock)

			err = store.SaveSnapshot(context.Background(), tt.snapshot)

			if tt.expectedError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}

			assert.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestJSONEventSerializer(t *testing.T) {
	serializer := &JSONEventSerializer{}

	t.Run("serialize and deserialize", func(t *testing.T) {
		// Test data
		testEvent := struct {
			ID   string `json:"id"`
			Name string `json:"name"`
			Age  int    `json:"age"`
		}{
			ID:   "test-123",
			Name: "Test Event",
			Age:  42,
		}

		// Serialize
		data, err := serializer.Serialize(testEvent)
		require.NoError(t, err)
		assert.NotEmpty(t, data)

		// Deserialize
		result, err := serializer.Deserialize(data, "TestEvent")
		require.NoError(t, err)

		// Verify
		resultMap, ok := result.(map[string]interface{})
		require.True(t, ok)
		assert.Equal(t, "test-123", resultMap["id"])
		assert.Equal(t, "Test Event", resultMap["name"])
		assert.Equal(t, float64(42), resultMap["age"]) // JSON numbers are float64
	})

	t.Run("serialize nil", func(t *testing.T) {
		data, err := serializer.Serialize(nil)
		require.NoError(t, err)
		assert.Equal(t, []byte("null"), data)
	})

	t.Run("deserialize invalid JSON", func(t *testing.T) {
		_, err := serializer.Deserialize([]byte("invalid json"), "TestEvent")
		assert.Error(t, err)
	})
}

func TestOptimisticLockError(t *testing.T) {
	err := OptimisticLockError{
		AggregateID:     uuid.New(),
		ExpectedVersion: 5,
		ActualVersion:   7,
	}

	assert.Equal(t, "optimistic lock error: version mismatch", err.Error())
}

func TestEventStoreError(t *testing.T) {
	t.Run("with message", func(t *testing.T) {
		err := EventStoreError{
			Op:      "SaveEvents",
			Message: "custom error message",
		}
		assert.Equal(t, "custom error message", err.Error())
	})

	t.Run("with wrapped error", func(t *testing.T) {
		wrappedErr := assert.AnError
		err := EventStoreError{
			Op:  "GetEvents",
			Err: wrappedErr,
		}
		assert.Equal(t, wrappedErr.Error(), err.Error())
		assert.Equal(t, wrappedErr, err.Unwrap())
	})
}

// BenchmarkPostgresEventStore_SaveEvents benchmarks event saving
func BenchmarkPostgresEventStore_SaveEvents(b *testing.B) {
	// This would require a real database connection for accurate benchmarking
	// Skipping for mock tests
	b.Skip("Requires real database connection")
}

// Helper function to create test events
func createTestEvents(count int, aggregateID uuid.UUID) []Event {
	events := make([]Event, count)
	for i := 0; i < count; i++ {
		events[i] = Event{
			ID:            uuid.New(),
			AggregateID:   aggregateID,
			AggregateType: "TestAggregate",
			EventType:     "TestEvent",
			EventData:     []byte(fmt.Sprintf(`{"index":%d}`, i)),
			Version:       int64(i + 1),
			Timestamp:     time.Now(),
		}
	}
	return events
}

// Helper function to create test data
func createTestData() ([]byte, error) {
	data := map[string]interface{}{
		"id":        uuid.New().String(),
		"name":      "Test",
		"value":     123,
		"timestamp": time.Now().Unix(),
	}
	return json.Marshal(data)
}