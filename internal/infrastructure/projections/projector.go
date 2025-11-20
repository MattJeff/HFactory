package projections

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/saas-factory/saas-factory/internal/domain"
	"github.com/saas-factory/saas-factory/pkg/eventstore"
)

// Projector manages projections and event replay
type Projector struct {
	eventStore eventstore.EventStore
	eventBus   eventstore.EventBus
	db         *sqlx.DB
	handlers   map[string]ProjectionHandler
	mu         sync.RWMutex
	running    bool
	cancel     context.CancelFunc
}

// ProjectionHandler handles events for a specific projection
type ProjectionHandler interface {
	// Name returns the projection name
	Name() string

	// Handle processes an event to update the projection
	Handle(ctx context.Context, event eventstore.Event) error

	// Reset clears the projection (for rebuild)
	Reset(ctx context.Context) error

	// GetLastProcessedPosition returns the last processed event position
	GetLastProcessedPosition(ctx context.Context) (int64, error)

	// SavePosition saves the last processed position
	SavePosition(ctx context.Context, position int64) error
}

// NewProjector creates a new projection manager
func NewProjector(eventStore eventstore.EventStore, eventBus eventstore.EventBus, db *sqlx.DB) *Projector {
	return &Projector{
		eventStore: eventStore,
		eventBus:   eventBus,
		db:         db,
		handlers:   make(map[string]ProjectionHandler),
	}
}

// RegisterProjection registers a projection handler
func (p *Projector) RegisterProjection(handler ProjectionHandler) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	name := handler.Name()
	if _, exists := p.handlers[name]; exists {
		return fmt.Errorf("projection %s already registered", name)
	}

	p.handlers[name] = handler
	return nil
}

// Start begins processing events for all projections
func (p *Projector) Start(ctx context.Context) error {
	p.mu.Lock()
	if p.running {
		p.mu.Unlock()
		return fmt.Errorf("projector already running")
	}
	p.running = true

	ctx, cancel := context.WithCancel(ctx)
	p.cancel = cancel
	p.mu.Unlock()

	// Start a goroutine for each projection
	var wg sync.WaitGroup
	for name, handler := range p.handlers {
		wg.Add(1)
		go func(projName string, h ProjectionHandler) {
			defer wg.Done()
			if err := p.runProjection(ctx, projName, h); err != nil {
				fmt.Printf("Projection %s error: %v\n", projName, err)
			}
		}(name, handler)
	}

	// Wait for all projections to complete
	wg.Wait()
	return nil
}

// Stop stops processing events
func (p *Projector) Stop() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.running && p.cancel != nil {
		p.cancel()
		p.running = false
	}
}

// runProjection processes events for a single projection
func (p *Projector) runProjection(ctx context.Context, name string, handler ProjectionHandler) error {
	// Get last processed position
	position, err := handler.GetLastProcessedPosition(ctx)
	if err != nil {
		return fmt.Errorf("failed to get last position: %w", err)
	}

	// Subscribe to live events starting from position
	eventStream, err := p.eventStore.GetEventStream(ctx, position)
	if err != nil {
		return fmt.Errorf("failed to get event stream: %w", err)
	}

	// Process events
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case event, ok := <-eventStream:
			if !ok {
				return fmt.Errorf("event stream closed")
			}

			// Process event
			if err := handler.Handle(ctx, event); err != nil {
				fmt.Printf("Failed to handle event in projection %s: %v\n", name, err)
				continue
			}

			// Save position
			position++
			if err := handler.SavePosition(ctx, position); err != nil {
				fmt.Printf("Failed to save position for projection %s: %v\n", name, err)
			}
		}
	}
}

// RebuildProjection rebuilds a specific projection from the beginning
func (p *Projector) RebuildProjection(ctx context.Context, name string) error {
	p.mu.RLock()
	handler, exists := p.handlers[name]
	p.mu.RUnlock()

	if !exists {
		return fmt.Errorf("projection %s not found", name)
	}

	// Reset projection
	if err := handler.Reset(ctx); err != nil {
		return fmt.Errorf("failed to reset projection: %w", err)
	}

	// Get all events from the beginning
	eventStream, err := p.eventStore.GetEventStream(ctx, 0)
	if err != nil {
		return fmt.Errorf("failed to get event stream: %w", err)
	}

	// Process all events
	position := int64(0)
	for event := range eventStream {
		if err := handler.Handle(ctx, event); err != nil {
			return fmt.Errorf("failed to handle event: %w", err)
		}
		position++

		// Save position periodically (every 100 events)
		if position%100 == 0 {
			if err := handler.SavePosition(ctx, position); err != nil {
				return fmt.Errorf("failed to save position: %w", err)
			}
		}
	}

	// Save final position
	if err := handler.SavePosition(ctx, position); err != nil {
		return fmt.Errorf("failed to save final position: %w", err)
	}

	fmt.Printf("Rebuilt projection %s with %d events\n", name, position)
	return nil
}

// ReplayEventsForAggregate replays all events for a specific aggregate
func (p *Projector) ReplayEventsForAggregate(ctx context.Context, aggregateID uuid.UUID, handler func(event eventstore.Event) error) error {
	// Get all events for the aggregate
	events, snapshot, err := p.eventStore.GetAggregateEvents(ctx, aggregateID)
	if err != nil {
		return fmt.Errorf("failed to get aggregate events: %w", err)
	}

	// If snapshot exists, start from snapshot state
	if snapshot != nil {
		fmt.Printf("Starting from snapshot at version %d\n", snapshot.Version)
		// Handler can process snapshot if needed
	}

	// Replay all events
	for _, event := range events {
		if err := handler(event); err != nil {
			return fmt.Errorf("failed to replay event %s: %w", event.EventType, err)
		}
	}

	fmt.Printf("Replayed %d events for aggregate %s\n", len(events), aggregateID)
	return nil
}

// OpportunitySummaryProjection handles the opportunity summary read model
type OpportunitySummaryProjection struct {
	db *sqlx.DB
}

// NewOpportunitySummaryProjection creates a new opportunity summary projection
func NewOpportunitySummaryProjection(db *sqlx.DB) (*OpportunitySummaryProjection, error) {
	proj := &OpportunitySummaryProjection{db: db}

	// Create table if not exists
	schema := `
	CREATE TABLE IF NOT EXISTS opportunity_summary (
		id UUID PRIMARY KEY,
		cycle_id UUID NOT NULL,
		trend_topic VARCHAR(255),
		problem_title VARCHAR(255),
		market_size_tam DECIMAL(15,2),
		market_size_currency VARCHAR(10),
		final_score DECIMAL(5,2),
		status VARCHAR(50),
		created_at TIMESTAMPTZ NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,

		-- JSON fields for detailed data
		trend_data JSONB,
		problem_data JSONB,
		market_data JSONB,
		financial_data JSONB,
		tech_data JSONB,
		gtm_data JSONB,
		validation_data JSONB
	);

	CREATE INDEX IF NOT EXISTS idx_opportunity_summary_cycle ON opportunity_summary(cycle_id);
	CREATE INDEX IF NOT EXISTS idx_opportunity_summary_score ON opportunity_summary(final_score DESC);
	CREATE INDEX IF NOT EXISTS idx_opportunity_summary_status ON opportunity_summary(status);
	CREATE INDEX IF NOT EXISTS idx_opportunity_summary_created ON opportunity_summary(created_at DESC);
	`

	if _, err := db.Exec(schema); err != nil {
		return nil, fmt.Errorf("failed to create opportunity_summary table: %w", err)
	}

	return proj, nil
}

// Name returns the projection name
func (p *OpportunitySummaryProjection) Name() string {
	return "opportunity_summary"
}

// Handle processes an event to update the projection
func (p *OpportunitySummaryProjection) Handle(ctx context.Context, event eventstore.Event) error {
	switch event.EventType {
	case domain.EventTrendDiscovered:
		return p.handleTrendDiscovered(ctx, event)
	case domain.EventProblemExtracted:
		return p.handleProblemExtracted(ctx, event)
	case domain.EventMarketAnalyzed:
		return p.handleMarketAnalyzed(ctx, event)
	case domain.EventFinancialsProjected:
		return p.handleFinancialsProjected(ctx, event)
	case domain.EventTechDesignCompleted:
		return p.handleTechDesignCompleted(ctx, event)
	case domain.EventGTMStrategyDefined:
		return p.handleGTMStrategyDefined(ctx, event)
	case domain.EventOpportunityValidated:
		return p.handleOpportunityValidated(ctx, event)
	case domain.EventOpportunityRejected:
		return p.handleOpportunityRejected(ctx, event)
	case domain.EventValidationCompleted:
		return p.handleValidationCompleted(ctx, event)
	}
	return nil
}

// Reset clears the projection
func (p *OpportunitySummaryProjection) Reset(ctx context.Context) error {
	_, err := p.db.ExecContext(ctx, "TRUNCATE TABLE opportunity_summary")
	return err
}

// GetLastProcessedPosition returns the last processed event position
func (p *OpportunitySummaryProjection) GetLastProcessedPosition(ctx context.Context) (int64, error) {
	var position int64
	err := p.db.GetContext(ctx, &position,
		`SELECT COALESCE(last_processed_position, 0)
		 FROM projections WHERE projection_name = $1`,
		p.Name())
	if err != nil {
		// If no record exists, start from 0
		return 0, nil
	}
	return position, nil
}

// SavePosition saves the last processed position
func (p *OpportunitySummaryProjection) SavePosition(ctx context.Context, position int64) error {
	_, err := p.db.ExecContext(ctx,
		`INSERT INTO projections (projection_name, last_processed_position, updated_at)
		 VALUES ($1, $2, $3)
		 ON CONFLICT (projection_name)
		 DO UPDATE SET last_processed_position = $2, updated_at = $3`,
		p.Name(), position, time.Now())
	return err
}

// Event handlers for OpportunitySummaryProjection
func (p *OpportunitySummaryProjection) handleTrendDiscovered(ctx context.Context, event eventstore.Event) error {
	var trend domain.TrendDiscovered
	if err := json.Unmarshal(event.EventData, &trend); err != nil {
		return err
	}

	trendData, _ := json.Marshal(trend)

	_, err := p.db.ExecContext(ctx,
		`INSERT INTO opportunity_summary (id, cycle_id, trend_topic, trend_data, status, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $6)
		 ON CONFLICT (id) DO UPDATE SET
		 trend_topic = $3, trend_data = $4, updated_at = $6`,
		trend.TrendID, trend.CycleID, trend.Topic, trendData, "discovering", time.Now())
	return err
}

func (p *OpportunitySummaryProjection) handleProblemExtracted(ctx context.Context, event eventstore.Event) error {
	var problem domain.ProblemExtracted
	if err := json.Unmarshal(event.EventData, &problem); err != nil {
		return err
	}

	problemData, _ := json.Marshal(problem)

	// Update opportunity with problem data
	_, err := p.db.ExecContext(ctx,
		`UPDATE opportunity_summary
		 SET problem_title = $1, problem_data = $2, status = $3, updated_at = $4
		 WHERE id = $5`,
		problem.Title, problemData, "analyzing", time.Now(), problem.ProblemID)
	return err
}

func (p *OpportunitySummaryProjection) handleMarketAnalyzed(ctx context.Context, event eventstore.Event) error {
	var market domain.MarketAnalyzed
	if err := json.Unmarshal(event.EventData, &market); err != nil {
		return err
	}

	marketData, _ := json.Marshal(market)

	_, err := p.db.ExecContext(ctx,
		`UPDATE opportunity_summary
		 SET market_size_tam = $1, market_size_currency = $2, market_data = $3, updated_at = $4
		 WHERE id = $5`,
		market.MarketSize.TAM, market.MarketSize.Currency, marketData, time.Now(), market.OpportunityID)
	return err
}

func (p *OpportunitySummaryProjection) handleFinancialsProjected(ctx context.Context, event eventstore.Event) error {
	var financial domain.FinancialsProjected
	if err := json.Unmarshal(event.EventData, &financial); err != nil {
		return err
	}

	financialData, _ := json.Marshal(financial)

	_, err := p.db.ExecContext(ctx,
		`UPDATE opportunity_summary
		 SET financial_data = $1, updated_at = $2
		 WHERE id = $3`,
		financialData, time.Now(), financial.OpportunityID)
	return err
}

func (p *OpportunitySummaryProjection) handleTechDesignCompleted(ctx context.Context, event eventstore.Event) error {
	var tech domain.TechDesignCompleted
	if err := json.Unmarshal(event.EventData, &tech); err != nil {
		return err
	}

	techData, _ := json.Marshal(tech)

	_, err := p.db.ExecContext(ctx,
		`UPDATE opportunity_summary
		 SET tech_data = $1, updated_at = $2
		 WHERE id = $3`,
		techData, time.Now(), tech.OpportunityID)
	return err
}

func (p *OpportunitySummaryProjection) handleGTMStrategyDefined(ctx context.Context, event eventstore.Event) error {
	var gtm domain.GTMStrategyDefined
	if err := json.Unmarshal(event.EventData, &gtm); err != nil {
		return err
	}

	gtmData, _ := json.Marshal(gtm)

	_, err := p.db.ExecContext(ctx,
		`UPDATE opportunity_summary
		 SET gtm_data = $1, status = $2, updated_at = $3
		 WHERE id = $4`,
		gtmData, "scoring", time.Now(), gtm.OpportunityID)
	return err
}

func (p *OpportunitySummaryProjection) handleOpportunityValidated(ctx context.Context, event eventstore.Event) error {
	var validation domain.OpportunityValidated
	if err := json.Unmarshal(event.EventData, &validation); err != nil {
		return err
	}

	_, err := p.db.ExecContext(ctx,
		`UPDATE opportunity_summary
		 SET final_score = $1, status = $2, updated_at = $3
		 WHERE id = $4`,
		validation.FinalScore, "validated", time.Now(), validation.OpportunityID)
	return err
}

func (p *OpportunitySummaryProjection) handleOpportunityRejected(ctx context.Context, event eventstore.Event) error {
	var rejection domain.OpportunityRejected
	if err := json.Unmarshal(event.EventData, &rejection); err != nil {
		return err
	}

	_, err := p.db.ExecContext(ctx,
		`UPDATE opportunity_summary
		 SET final_score = $1, status = $2, updated_at = $3
		 WHERE id = $4`,
		rejection.Score, "rejected", time.Now(), rejection.OpportunityID)
	return err
}

func (p *OpportunitySummaryProjection) handleValidationCompleted(ctx context.Context, event eventstore.Event) error {
	var validation domain.ValidationCompleted
	if err := json.Unmarshal(event.EventData, &validation); err != nil {
		return err
	}

	validationData, _ := json.Marshal(validation)
	status := "validation_failed"
	if validation.Success {
		status = "validation_success"
	}

	_, err := p.db.ExecContext(ctx,
		`UPDATE opportunity_summary
		 SET validation_data = $1, status = $2, updated_at = $3
		 WHERE id = $4`,
		validationData, status, time.Now(), validation.OpportunityID)
	return err
}