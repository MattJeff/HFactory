package domain

import (
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

// Base event types
const (
	// Orchestrator events
	EventDailyCycleStarted   = "DailyCycleStarted"
	EventDailyCycleCompleted = "DailyCycleCompleted"
	EventBudgetAllocated     = "BudgetAllocated"
	EventAgentTaskAssigned   = "AgentTaskAssigned"
	EventAgentTaskCompleted  = "AgentTaskCompleted"

	// Research events
	EventTrendDiscovered      = "TrendDiscovered"
	EventProblemExtracted     = "ProblemExtracted"
	EventMarketAnalyzed       = "MarketAnalyzed"
	EventFinancialsProjected  = "FinancialsProjected"
	EventTechDesignCompleted  = "TechDesignCompleted"
	EventGTMStrategyDefined   = "GTMStrategyDefined"
	EventOpportunityValidated = "OpportunityValidated"
	EventOpportunityRejected  = "OpportunityRejected"

	// Validation events
	EventValidationStarted    = "ValidationStarted"
	EventLandingPageGenerated = "LandingPageGenerated"
	EventLandingPageDeployed  = "LandingPageDeployed"
	EventAdsCampaignCreated   = "AdsCampaignCreated"
	EventAdsCampaignLaunched  = "AdsCampaignLaunched"
	EventMetricsCollected     = "MetricsCollected"
	EventValidationCompleted  = "ValidationCompleted"

	// SaaS events
	EventSaaSConceptCreated   = "SaaSConceptCreated"
	EventSaaSValidated        = "SaaSValidated"
	EventSaaSDevelopmentStarted = "SaaSDevelopmentStarted"
	EventSaaSDeployed         = "SaaSDeployed"
	EventSaaSLaunched         = "SaaSLaunched"
	EventSaaSRevenuGenerated  = "SaaSRevenueGenerated"
)

// DailyCycleStarted is emitted when a new daily cycle begins
type DailyCycleStarted struct {
	CycleID   uuid.UUID       `json:"cycle_id"`
	Budget    decimal.Decimal `json:"budget"`
	Topics    []string        `json:"topics"`
	StartedAt time.Time       `json:"started_at"`
	StartedBy uuid.UUID       `json:"started_by"`
}

// DailyCycleCompleted is emitted when a daily cycle finishes
type DailyCycleCompleted struct {
	CycleID               uuid.UUID       `json:"cycle_id"`
	OpportunitiesFound    int             `json:"opportunities_found"`
	OpportunitiesValidated int            `json:"opportunities_validated"`
	TotalCost             decimal.Decimal `json:"total_cost"`
	CompletedAt           time.Time       `json:"completed_at"`
}

// TrendDiscovered is emitted when the Trend Hunter finds a trend
type TrendDiscovered struct {
	TrendID     uuid.UUID  `json:"trend_id"`
	CycleID     uuid.UUID  `json:"cycle_id"`
	Topic       string     `json:"topic"`
	Description string     `json:"description"`
	Source      string     `json:"source"` // Reddit, Twitter, GitHub, etc.
	Signals     []Signal   `json:"signals"`
	Score       float64    `json:"score"` // 0-100
	DiscoveredAt time.Time `json:"discovered_at"`
}

// Signal represents a data point supporting a trend
type Signal struct {
	Type      string    `json:"type"` // post, comment, star, fork, etc.
	Content   string    `json:"content"`
	Author    string    `json:"author"`
	URL       string    `json:"url"`
	Timestamp time.Time `json:"timestamp"`
	Metrics   Metrics   `json:"metrics"`
}

// Metrics for a signal
type Metrics struct {
	Views     int `json:"views,omitempty"`
	Likes     int `json:"likes,omitempty"`
	Comments  int `json:"comments,omitempty"`
	Shares    int `json:"shares,omitempty"`
	Stars     int `json:"stars,omitempty"`
	Forks     int `json:"forks,omitempty"`
}

// ProblemExtracted is emitted when the Problem Miner extracts a problem
type ProblemExtracted struct {
	ProblemID   uuid.UUID `json:"problem_id"`
	TrendID     uuid.UUID `json:"trend_id"`
	Title       string    `json:"title"`
	Description string    `json:"description"`
	PainLevel   int       `json:"pain_level"` // 1-10
	Frequency   string    `json:"frequency"`  // daily, weekly, monthly
	AffectedUsers int     `json:"affected_users"`
	ExtractedAt time.Time `json:"extracted_at"`
}

// MarketAnalyzed is emitted when the Market Analyzer completes analysis
type MarketAnalyzed struct {
	OpportunityID   uuid.UUID         `json:"opportunity_id"`
	ProblemID       uuid.UUID         `json:"problem_id"`
	MarketSize      MarketSize        `json:"market_size"`
	Competition     []Competitor      `json:"competition"`
	GrowthRate      float64           `json:"growth_rate"` // Annual %
	EntryDifficulty int               `json:"entry_difficulty"` // 1-10
	AnalyzedAt      time.Time         `json:"analyzed_at"`
}

// MarketSize represents TAM, SAM, SOM
type MarketSize struct {
	TAM decimal.Decimal `json:"tam"` // Total Addressable Market
	SAM decimal.Decimal `json:"sam"` // Serviceable Addressable Market
	SOM decimal.Decimal `json:"som"` // Serviceable Obtainable Market
	Currency string     `json:"currency"`
}

// Competitor information
type Competitor struct {
	Name       string          `json:"name"`
	URL        string          `json:"url"`
	Revenue    decimal.Decimal `json:"revenue,omitempty"`
	Users      int             `json:"users,omitempty"`
	Strengths  []string        `json:"strengths"`
	Weaknesses []string        `json:"weaknesses"`
}

// FinancialsProjected is emitted when the Financial Projector completes
type FinancialsProjected struct {
	OpportunityID uuid.UUID       `json:"opportunity_id"`
	Pricing       PricingModel    `json:"pricing"`
	UnitEconomics UnitEconomics   `json:"unit_economics"`
	Projections   []Projection    `json:"projections"`
	BreakEvenMonths int           `json:"break_even_months"`
	ProjectedAt   time.Time       `json:"projected_at"`
}

// PricingModel for the SaaS
type PricingModel struct {
	Model    string          `json:"model"` // subscription, usage, tiered
	Tiers    []PricingTier   `json:"tiers"`
	Currency string          `json:"currency"`
}

// PricingTier represents a pricing level
type PricingTier struct {
	Name     string          `json:"name"`
	Price    decimal.Decimal `json:"price"`
	Period   string          `json:"period"` // monthly, yearly
	Features []string        `json:"features"`
	Limits   map[string]int  `json:"limits"`
}

// UnitEconomics for the SaaS
type UnitEconomics struct {
	CAC      decimal.Decimal `json:"cac"`       // Customer Acquisition Cost
	LTV      decimal.Decimal `json:"ltv"`       // Lifetime Value
	ARPU     decimal.Decimal `json:"arpu"`      // Average Revenue Per User
	ChurnRate float64        `json:"churn_rate"` // Monthly %
	Margin   float64         `json:"margin"`     // Gross margin %
}

// Projection for future revenue
type Projection struct {
	Month    int             `json:"month"`
	Users    int             `json:"users"`
	Revenue  decimal.Decimal `json:"revenue"`
	Costs    decimal.Decimal `json:"costs"`
	Profit   decimal.Decimal `json:"profit"`
}

// TechDesignCompleted is emitted when the Tech Architect completes design
type TechDesignCompleted struct {
	OpportunityID uuid.UUID    `json:"opportunity_id"`
	Architecture  Architecture `json:"architecture"`
	TechStack     TechStack    `json:"tech_stack"`
	Timeline      Timeline     `json:"timeline"`
	Complexity    int          `json:"complexity"` // 1-10
	DesignedAt    time.Time    `json:"designed_at"`
}

// Architecture design
type Architecture struct {
	Type        string   `json:"type"` // monolith, microservices, serverless
	Components  []string `json:"components"`
	Databases   []string `json:"databases"`
	Integrations []string `json:"integrations"`
}

// TechStack for implementation
type TechStack struct {
	Languages  []string `json:"languages"`
	Frameworks []string `json:"frameworks"`
	Databases  []string `json:"databases"`
	Cloud      string   `json:"cloud"`
	Tools      []string `json:"tools"`
}

// Timeline for development
type Timeline struct {
	MVP      int `json:"mvp_weeks"`
	V1       int `json:"v1_weeks"`
	FullProduct int `json:"full_product_weeks"`
}

// GTMStrategyDefined is emitted when the GTM Strategist completes
type GTMStrategyDefined struct {
	OpportunityID uuid.UUID   `json:"opportunity_id"`
	Strategy      GTMStrategy `json:"strategy"`
	Channels      []Channel   `json:"channels"`
	LaunchPlan    LaunchPlan  `json:"launch_plan"`
	Budget        decimal.Decimal `json:"budget"`
	DefinedAt     time.Time   `json:"defined_at"`
}

// GTMStrategy go-to-market strategy
type GTMStrategy struct {
	Positioning   string   `json:"positioning"`
	TargetPersona Persona  `json:"target_persona"`
	ValueProp     string   `json:"value_proposition"`
	Differentiators []string `json:"differentiators"`
}

// Persona target customer
type Persona struct {
	Title       string   `json:"title"`
	Industry    string   `json:"industry"`
	CompanySize string   `json:"company_size"`
	PainPoints  []string `json:"pain_points"`
	Goals       []string `json:"goals"`
}

// Channel for marketing
type Channel struct {
	Name     string          `json:"name"`
	Type     string          `json:"type"` // paid, organic, referral
	Budget   decimal.Decimal `json:"budget"`
	Timeline string          `json:"timeline"`
	Metrics  []string        `json:"metrics"`
}

// LaunchPlan for the SaaS
type LaunchPlan struct {
	PreLaunch  []string `json:"pre_launch"`
	Launch     []string `json:"launch"`
	PostLaunch []string `json:"post_launch"`
	Timeline   int      `json:"days"`
}

// OpportunityValidated is emitted when the Master Scorer approves
type OpportunityValidated struct {
	OpportunityID uuid.UUID       `json:"opportunity_id"`
	FinalScore    float64         `json:"final_score"` // 0-100
	Scores        DetailedScores  `json:"scores"`
	Recommendation string         `json:"recommendation"`
	NextSteps     []string        `json:"next_steps"`
	ValidatedAt   time.Time       `json:"validated_at"`
}

// DetailedScores breakdown
type DetailedScores struct {
	Market      float64 `json:"market"`       // 0-100
	Problem     float64 `json:"problem"`      // 0-100
	Solution    float64 `json:"solution"`     // 0-100
	Financial   float64 `json:"financial"`    // 0-100
	Technical   float64 `json:"technical"`    // 0-100
	GTM         float64 `json:"gtm"`          // 0-100
	Risk        float64 `json:"risk"`         // 0-100
	Overall     float64 `json:"overall"`      // 0-100
}

// OpportunityRejected is emitted when the Master Scorer rejects
type OpportunityRejected struct {
	OpportunityID uuid.UUID `json:"opportunity_id"`
	Reason        string    `json:"reason"`
	Score         float64   `json:"score"`
	Weaknesses    []string  `json:"weaknesses"`
	RejectedAt    time.Time `json:"rejected_at"`
}

// ValidationStarted is emitted when auto-validation begins
type ValidationStarted struct {
	ValidationID  uuid.UUID       `json:"validation_id"`
	OpportunityID uuid.UUID       `json:"opportunity_id"`
	Budget        decimal.Decimal `json:"budget"`
	Duration      int             `json:"duration_hours"`
	StartedAt     time.Time       `json:"started_at"`
}

// LandingPageGenerated is emitted when landing pages are created
type LandingPageGenerated struct {
	ValidationID uuid.UUID      `json:"validation_id"`
	Pages        []LandingPage  `json:"pages"`
	GeneratedAt  time.Time      `json:"generated_at"`
}

// LandingPage details
type LandingPage struct {
	ID       uuid.UUID `json:"id"`
	Variant  string    `json:"variant"` // A, B, C
	URL      string    `json:"url"`
	Headline string    `json:"headline"`
	CTA      string    `json:"cta"`
	Features []string  `json:"features"`
}

// ValidationCompleted is emitted when validation finishes
type ValidationCompleted struct {
	ValidationID  uuid.UUID       `json:"validation_id"`
	OpportunityID uuid.UUID       `json:"opportunity_id"`
	Success       bool            `json:"success"`
	Metrics       ValidationMetrics `json:"metrics"`
	Decision      string          `json:"decision"` // proceed, pivot, abandon
	CompletedAt   time.Time       `json:"completed_at"`
}

// ValidationMetrics from the validation campaign
type ValidationMetrics struct {
	Visitors    int             `json:"visitors"`
	SignUps     int             `json:"sign_ups"`
	ConversionRate float64      `json:"conversion_rate"`
	CAC         decimal.Decimal `json:"cac"`
	Intent      float64         `json:"intent_score"` // 0-100
	Feedback    []string        `json:"feedback"`
}