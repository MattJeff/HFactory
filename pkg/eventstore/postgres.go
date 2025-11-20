package eventstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
)

// PostgresEventStore implements EventStore using PostgreSQL with TimescaleDB
type PostgresEventStore struct {
	db         *sqlx.DB
	serializer EventSerializer
}

// NewPostgresEventStore creates a new PostgreSQL-backed event store
func NewPostgresEventStore(db *sqlx.DB) (*PostgresEventStore, error) {
	store := &PostgresEventStore{
		db:         db,
		serializer: &JSONEventSerializer{},
	}

	if err := store.createTables(); err != nil {
		return nil, fmt.Errorf("failed to create tables: %w", err)
	}

	return store, nil
}

// createTables creates the event store tables if they don't exist
func (s *PostgresEventStore) createTables() error {
	schema := `
	-- Create events table
	CREATE TABLE IF NOT EXISTS events (
		id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
		aggregate_id UUID NOT NULL,
		aggregate_type VARCHAR(255) NOT NULL,
		event_type VARCHAR(255) NOT NULL,
		event_data JSONB NOT NULL,
		metadata JSONB,
		version BIGINT NOT NULL,
		timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		user_id UUID,

		-- Ensure version uniqueness per aggregate
		CONSTRAINT unique_aggregate_version UNIQUE (aggregate_id, version)
	);

	-- Create hypertable for time-series optimization (TimescaleDB)
	SELECT create_hypertable('events', 'timestamp',
		chunk_time_interval => INTERVAL '1 day',
		if_not_exists => TRUE
	);

	-- Indexes for common queries
	CREATE INDEX IF NOT EXISTS idx_events_aggregate_id ON events(aggregate_id);
	CREATE INDEX IF NOT EXISTS idx_events_event_type ON events(event_type);
	CREATE INDEX IF NOT EXISTS idx_events_timestamp ON events(timestamp DESC);
	CREATE INDEX IF NOT EXISTS idx_events_aggregate_version ON events(aggregate_id, version);
	CREATE INDEX IF NOT EXISTS idx_events_user_id ON events(user_id) WHERE user_id IS NOT NULL;

	-- GIN index for JSONB queries
	CREATE INDEX IF NOT EXISTS idx_events_data_gin ON events USING gin(event_data);
	CREATE INDEX IF NOT EXISTS idx_events_metadata_gin ON events USING gin(metadata);

	-- Create snapshots table
	CREATE TABLE IF NOT EXISTS snapshots (
		id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
		aggregate_id UUID NOT NULL,
		aggregate_type VARCHAR(255) NOT NULL,
		data JSONB NOT NULL,
		version BIGINT NOT NULL,
		timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),

		-- Only keep latest snapshot per aggregate
		CONSTRAINT unique_aggregate_snapshot UNIQUE (aggregate_id)
	);

	-- Indexes for snapshots
	CREATE INDEX IF NOT EXISTS idx_snapshots_aggregate_id ON snapshots(aggregate_id);
	CREATE INDEX IF NOT EXISTS idx_snapshots_timestamp ON snapshots(timestamp DESC);

	-- Create event streams table for subscriptions
	CREATE TABLE IF NOT EXISTS event_streams (
		stream_name VARCHAR(255) PRIMARY KEY,
		position BIGINT NOT NULL DEFAULT 0,
		updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	);

	-- Create projections table for read models
	CREATE TABLE IF NOT EXISTS projections (
		projection_name VARCHAR(255) PRIMARY KEY,
		last_processed_position BIGINT NOT NULL DEFAULT 0,
		last_processed_timestamp TIMESTAMPTZ,
		state JSONB,
		updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	);
	`

	// Execute schema creation
	if _, err := s.db.Exec(schema); err != nil {
		// Check if error is because TimescaleDB is not installed
		if err.Error() == `pq: function "create_hypertable" does not exist` {
			// Fallback to regular PostgreSQL without hypertable
			schemaWithoutTimescale := `
			-- Create events table
			CREATE TABLE IF NOT EXISTS events (
				id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
				aggregate_id UUID NOT NULL,
				aggregate_type VARCHAR(255) NOT NULL,
				event_type VARCHAR(255) NOT NULL,
				event_data JSONB NOT NULL,
				metadata JSONB,
				version BIGINT NOT NULL,
				timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
				user_id UUID,

				CONSTRAINT unique_aggregate_version UNIQUE (aggregate_id, version)
			);

			-- Indexes for common queries
			CREATE INDEX IF NOT EXISTS idx_events_aggregate_id ON events(aggregate_id);
			CREATE INDEX IF NOT EXISTS idx_events_event_type ON events(event_type);
			CREATE INDEX IF NOT EXISTS idx_events_timestamp ON events(timestamp DESC);
			CREATE INDEX IF NOT EXISTS idx_events_aggregate_version ON events(aggregate_id, version);
			CREATE INDEX IF NOT EXISTS idx_events_user_id ON events(user_id) WHERE user_id IS NOT NULL;
			CREATE INDEX IF NOT EXISTS idx_events_data_gin ON events USING gin(event_data);
			CREATE INDEX IF NOT EXISTS idx_events_metadata_gin ON events USING gin(metadata);

			-- Create snapshots table
			CREATE TABLE IF NOT EXISTS snapshots (
				id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
				aggregate_id UUID NOT NULL,
				aggregate_type VARCHAR(255) NOT NULL,
				data JSONB NOT NULL,
				version BIGINT NOT NULL,
				timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),

				CONSTRAINT unique_aggregate_snapshot UNIQUE (aggregate_id)
			);

			CREATE INDEX IF NOT EXISTS idx_snapshots_aggregate_id ON snapshots(aggregate_id);
			CREATE INDEX IF NOT EXISTS idx_snapshots_timestamp ON snapshots(timestamp DESC);

			-- Create event streams table
			CREATE TABLE IF NOT EXISTS event_streams (
				stream_name VARCHAR(255) PRIMARY KEY,
				position BIGINT NOT NULL DEFAULT 0,
				updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
			);

			-- Create projections table
			CREATE TABLE IF NOT EXISTS projections (
				projection_name VARCHAR(255) PRIMARY KEY,
				last_processed_position BIGINT NOT NULL DEFAULT 0,
				last_processed_timestamp TIMESTAMPTZ,
				state JSONB,
				updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
			);
			`
			_, err = s.db.Exec(schemaWithoutTimescale)
		}
		return err
	}

	return nil
}

// SaveEvents stores multiple events atomically with optimistic locking
func (s *PostgresEventStore) SaveEvents(ctx context.Context, events []Event) error {
	if len(events) == 0 {
		return nil
	}

	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return &EventStoreError{Op: "SaveEvents", Err: err}
	}
	defer tx.Rollback()

	// Group events by aggregate for version checking
	aggregateVersions := make(map[uuid.UUID]int64)
	for _, event := range events {
		if currentVersion, exists := aggregateVersions[event.AggregateID]; !exists || event.Version > currentVersion {
			aggregateVersions[event.AggregateID] = event.Version
		}
	}

	// Check current versions for optimistic locking
	for aggregateID, expectedVersion := range aggregateVersions {
		var currentVersion sql.NullInt64
		err := tx.GetContext(ctx, &currentVersion,
			`SELECT MAX(version) FROM events WHERE aggregate_id = $1`,
			aggregateID)
		if err != nil {
			return &EventStoreError{Op: "SaveEvents", Err: err}
		}

		// Check version conflict
		actualVersion := int64(0)
		if currentVersion.Valid {
			actualVersion = currentVersion.Int64
		}

		// Expected version should be actualVersion + 1 for the first new event
		firstEventVersion := expectedVersion - int64(len(events)) + 1
		if firstEventVersion != actualVersion+1 {
			return &OptimisticLockError{
				AggregateID:     aggregateID,
				ExpectedVersion: firstEventVersion - 1,
				ActualVersion:   actualVersion,
			}
		}
	}

	// Insert events
	query := `
		INSERT INTO events (
			id, aggregate_id, aggregate_type, event_type,
			event_data, metadata, version, timestamp, user_id
		) VALUES (
			:id, :aggregate_id, :aggregate_type, :event_type,
			:event_data, :metadata, :version, :timestamp, :user_id
		)
	`

	for _, event := range events {
		if event.ID == uuid.Nil {
			event.ID = uuid.New()
		}
		if event.Timestamp.IsZero() {
			event.Timestamp = time.Now()
		}

		_, err := tx.NamedExecContext(ctx, query, event)
		if err != nil {
			return &EventStoreError{
				Op:  "SaveEvents",
				Err: err,
				Message: fmt.Sprintf("failed to insert event %s: %v", event.EventType, err),
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return &EventStoreError{Op: "SaveEvents", Err: err}
	}

	return nil
}

// GetEvents retrieves all events for an aggregate
func (s *PostgresEventStore) GetEvents(ctx context.Context, aggregateID uuid.UUID) ([]Event, error) {
	var events []Event
	query := `
		SELECT id, aggregate_id, aggregate_type, event_type,
		       event_data, metadata, version, timestamp, user_id
		FROM events
		WHERE aggregate_id = $1
		ORDER BY version ASC
	`

	err := s.db.SelectContext(ctx, &events, query, aggregateID)
	if err != nil {
		return nil, &EventStoreError{Op: "GetEvents", Err: err}
	}

	return events, nil
}

// GetEventsAfterVersion retrieves events after a specific version
func (s *PostgresEventStore) GetEventsAfterVersion(ctx context.Context, aggregateID uuid.UUID, version int64) ([]Event, error) {
	var events []Event
	query := `
		SELECT id, aggregate_id, aggregate_type, event_type,
		       event_data, metadata, version, timestamp, user_id
		FROM events
		WHERE aggregate_id = $1 AND version > $2
		ORDER BY version ASC
	`

	err := s.db.SelectContext(ctx, &events, query, aggregateID, version)
	if err != nil {
		return nil, &EventStoreError{Op: "GetEventsAfterVersion", Err: err}
	}

	return events, nil
}

// GetEventsByType retrieves events of a specific type
func (s *PostgresEventStore) GetEventsByType(ctx context.Context, eventType string, limit int) ([]Event, error) {
	var events []Event
	query := `
		SELECT id, aggregate_id, aggregate_type, event_type,
		       event_data, metadata, version, timestamp, user_id
		FROM events
		WHERE event_type = $1
		ORDER BY timestamp DESC
		LIMIT $2
	`

	err := s.db.SelectContext(ctx, &events, query, eventType, limit)
	if err != nil {
		return nil, &EventStoreError{Op: "GetEventsByType", Err: err}
	}

	return events, nil
}

// GetEventStream creates a subscription to live events
func (s *PostgresEventStore) GetEventStream(ctx context.Context, fromPosition int64) (<-chan Event, error) {
	eventChan := make(chan Event, 100)

	go func() {
		defer close(eventChan)

		// Poll for new events every 100ms
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()

		lastPosition := fromPosition

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				// Fetch new events
				var events []Event
				query := `
					SELECT id, aggregate_id, aggregate_type, event_type,
					       event_data, metadata, version, timestamp, user_id,
					       ROW_NUMBER() OVER (ORDER BY timestamp, id) as position
					FROM events
					WHERE ROW_NUMBER() OVER (ORDER BY timestamp, id) > $1
					ORDER BY timestamp, id
					LIMIT 100
				`

				// Use a simpler query that works without window functions in WHERE
				query = `
					WITH numbered_events AS (
						SELECT id, aggregate_id, aggregate_type, event_type,
						       event_data, metadata, version, timestamp, user_id,
						       ROW_NUMBER() OVER (ORDER BY timestamp, id) as position
						FROM events
					)
					SELECT * FROM numbered_events
					WHERE position > $1
					ORDER BY position
					LIMIT 100
				`

				if err := s.db.SelectContext(ctx, &events, query, lastPosition); err != nil {
					continue // Log error in production
				}

				for _, event := range events {
					select {
					case eventChan <- event:
						lastPosition++
					case <-ctx.Done():
						return
					}
				}
			}
		}
	}()

	return eventChan, nil
}

// SaveSnapshot stores an aggregate snapshot
func (s *PostgresEventStore) SaveSnapshot(ctx context.Context, snapshot Snapshot) error {
	if snapshot.ID == uuid.Nil {
		snapshot.ID = uuid.New()
	}
	if snapshot.Timestamp.IsZero() {
		snapshot.Timestamp = time.Now()
	}

	query := `
		INSERT INTO snapshots (id, aggregate_id, aggregate_type, data, version, timestamp)
		VALUES (:id, :aggregate_id, :aggregate_type, :data, :version, :timestamp)
		ON CONFLICT (aggregate_id)
		DO UPDATE SET
			data = EXCLUDED.data,
			version = EXCLUDED.version,
			timestamp = EXCLUDED.timestamp
	`

	_, err := s.db.NamedExecContext(ctx, query, snapshot)
	if err != nil {
		return &EventStoreError{Op: "SaveSnapshot", Err: err}
	}

	return nil
}

// GetLatestSnapshot retrieves the most recent snapshot for an aggregate
func (s *PostgresEventStore) GetLatestSnapshot(ctx context.Context, aggregateID uuid.UUID) (*Snapshot, error) {
	var snapshot Snapshot
	query := `
		SELECT id, aggregate_id, aggregate_type, data, version, timestamp
		FROM snapshots
		WHERE aggregate_id = $1
	`

	err := s.db.GetContext(ctx, &snapshot, query, aggregateID)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, &EventStoreError{Op: "GetLatestSnapshot", Err: err}
	}

	return &snapshot, nil
}

// GetAggregateEvents retrieves events with optional snapshot optimization
func (s *PostgresEventStore) GetAggregateEvents(ctx context.Context, aggregateID uuid.UUID) ([]Event, *Snapshot, error) {
	// Try to get snapshot first
	snapshot, err := s.GetLatestSnapshot(ctx, aggregateID)
	if err != nil {
		return nil, nil, err
	}

	// Get events after snapshot
	var events []Event
	if snapshot != nil {
		events, err = s.GetEventsAfterVersion(ctx, aggregateID, snapshot.Version)
	} else {
		events, err = s.GetEvents(ctx, aggregateID)
	}

	if err != nil {
		return nil, nil, err
	}

	return events, snapshot, nil
}

// JSONEventSerializer implements EventSerializer using JSON
type JSONEventSerializer struct{}

// Serialize converts an event to JSON bytes
func (s *JSONEventSerializer) Serialize(event interface{}) ([]byte, error) {
	return json.Marshal(event)
}

// Deserialize converts JSON bytes back to an event
func (s *JSONEventSerializer) Deserialize(data []byte, eventType string) (interface{}, error) {
	var result interface{}
	err := json.Unmarshal(data, &result)
	return result, err
}