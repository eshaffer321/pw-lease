package broker

import (
	"time"

	"pw-lease/internal/timing"
)

const (
	DefaultLeaseTTL          = 5 * time.Minute
	DefaultMaxBatchSize      = 8
	DefaultMaxAttempts       = 3
	DefaultFailFastThreshold = 3
	DefaultFailFastMinShards = 2
	DefaultRetryAfterMs      = 1500
	TailShrinkRatio          = 0.30
	MinBatchBudgetMs         = 20_000
	MaxBatchBudgetMs         = 90_000
	MaxTimingSnapshots       = 100
)

// RunSpecInput defines one spec registered when creating a run.
type RunSpecInput struct {
	File        string `json:"file"`
	ExecPath    string `json:"exec_path,omitempty"`
	Project     string `json:"project,omitempty"`
	TestCount   int    `json:"test_count,omitempty"`
	EstimatedMs int64  `json:"estimated_ms,omitempty"`
	Quarantined bool   `json:"quarantined,omitempty"`
}

// CreateRunRequest registers a run manifest with the broker (idempotent by RunID).
type CreateRunRequest struct {
	RunID             string         `json:"run_id"`
	Project           string         `json:"project,omitempty"`
	Specs             []RunSpecInput `json:"specs"`
	ShardTotal        int            `json:"shard_total,omitempty"`
	MaxBatchSize      int            `json:"max_batch_size,omitempty"`
	LeaseTTLSeconds   int            `json:"lease_ttl_seconds,omitempty"`
	MaxAttempts       int            `json:"max_attempts,omitempty"`
	FailFastThreshold int            `json:"fail_fast_threshold,omitempty"`
	FailFastMinShards int            `json:"fail_fast_min_shards,omitempty"`
}

// CreateRunResponse returns registration status and initial run summary.
type CreateRunResponse struct {
	Created bool       `json:"created"`
	Summary RunSummary `json:"summary"`
}

// LeaseRequest asks the broker for the next adaptive batch of specs.
type LeaseRequest struct {
	WorkerID       string `json:"worker_id"`
	MaxBatchSize   int    `json:"max_batch_size,omitempty"`
	AllowEarlyExit bool   `json:"allow_early_exit,omitempty"`
}

// LeasedSpec represents one spec assigned in a lease batch.
type LeasedSpec struct {
	File        string `json:"file"`
	ExecPath    string `json:"exec_path"`
	Project     string `json:"project,omitempty"`
	TestCount   int    `json:"test_count"`
	EstimatedMs int64  `json:"estimated_ms"`
	Attempt     int    `json:"attempt"`
}

// LeaseResponse returns assigned specs, or done/halted/wait directives.
type LeaseResponse struct {
	LeaseID            string       `json:"lease_id,omitempty"`
	WorkerID           string       `json:"worker_id,omitempty"`
	Specs              []LeasedSpec `json:"specs"`
	ExpiresAt          time.Time    `json:"expires_at,omitempty"`
	Done               bool         `json:"done"`
	Halted             bool         `json:"halted,omitempty"`
	HaltReason         string       `json:"halt_reason,omitempty"`
	RetryAfterMs       int          `json:"retry_after_ms,omitempty"`
	RemainingSpecs     int          `json:"remaining_specs"`
	RemainingWorkRatio float64      `json:"remaining_work_ratio"`
	BatchSizeChosen    int          `json:"batch_size_chosen"`
}

// SpecResultInput reports the outcome of one spec inside a completed lease batch.
type SpecResultInput struct {
	File           string   `json:"file"`
	Project        string   `json:"project,omitempty"`
	Status         string   `json:"status"` // passed, failed, flaky, skipped, unexecuted
	DurationMs     int64    `json:"duration_ms"`
	Retries        int      `json:"retries,omitempty"`
	Quarantined    bool     `json:"quarantined,omitempty"`
	ErrorMessage   string   `json:"error_message,omitempty"`
	ErrorSignature string   `json:"error_signature,omitempty"`
	TracePaths     []string `json:"trace_paths,omitempty"`
}

// CompleteRequest reports execution outcomes for an active lease.
type CompleteRequest struct {
	LeaseID         string            `json:"lease_id"`
	WorkerID        string            `json:"worker_id"`
	Results         []SpecResultInput `json:"results"`
	BatchWallMs     int64             `json:"batch_wall_ms,omitempty"`
	StatsDurationMs int64             `json:"stats_duration_ms,omitempty"`
	SpawnOverheadMs int64             `json:"spawn_overhead_ms,omitempty"`
}

// CompleteResponse acknowledges completion and indicates whether circuit breaker tripped.
type CompleteResponse struct {
	Accepted      int    `json:"accepted"`
	Released      int    `json:"released"`
	Ignored       int    `json:"ignored"`
	Halted        bool   `json:"halted,omitempty"`
	HaltReason    string `json:"halt_reason,omitempty"`
	RemainingWork int    `json:"remaining_specs"`
}

// WorkerStats aggregates execution and batch-spawn overhead metrics per worker shard.
type WorkerStats struct {
	WorkerID        string    `json:"worker_id"`
	Batches         int       `json:"batches"`
	SpecsCompleted  int       `json:"specs_completed"`
	BatchWallMs     int64     `json:"batch_wall_ms"`
	ExecDurationMs  int64     `json:"exec_duration_ms"`
	SpawnOverheadMs int64     `json:"spawn_overhead_ms"`
	WallSpanMs      int64     `json:"wall_span_ms"`
	FirstSeenAt     time.Time `json:"first_seen_at"`
	LastSeenAt      time.Time `json:"last_seen_at"`
}

// FailedSpecSummary captures a failed spec in the run summary.
type FailedSpecSummary struct {
	File           string   `json:"file"`
	Project        string   `json:"project,omitempty"`
	WorkerID       string   `json:"worker_id,omitempty"`
	Attempts       int      `json:"attempts"`
	DurationMs     int64    `json:"duration_ms"`
	Retries        int      `json:"retries"`
	Quarantined    bool     `json:"quarantined,omitempty"`
	ErrorMessage   string   `json:"error_message,omitempty"`
	ErrorSignature string   `json:"error_signature,omitempty"`
	TracePaths     []string `json:"trace_paths,omitempty"`
}

// RunSummary exposes live and final orchestration metrics for a run.
type RunSummary struct {
	RunID           string               `json:"run_id"`
	Project         string               `json:"project,omitempty"`
	Status          string               `json:"status"` // running, completed, halted
	CreatedAt       time.Time            `json:"created_at"`
	UpdatedAt       time.Time            `json:"updated_at"`
	FinishedAt      *time.Time           `json:"finished_at,omitempty"`
	WallDurationMs  int64                `json:"wall_duration_ms"`
	TotalSpecs      int                  `json:"total_specs"`
	PendingSpecs    int                  `json:"pending_specs"`
	LeasedSpecs     int                  `json:"leased_specs"`
	PassedSpecs     int                  `json:"passed_specs"`
	FailedSpecs     int                  `json:"failed_specs"`
	FlakySpecs      int                  `json:"flaky_specs"`
	SkippedSpecs    int                  `json:"skipped_specs"`
	ReclaimedLeases int                  `json:"reclaimed_leases"`
	Halted          bool                 `json:"halted"`
	HaltReason      string               `json:"halt_reason,omitempty"`
	HaltSignature   string               `json:"halt_signature,omitempty"`
	Workers         []WorkerStats        `json:"workers,omitempty"`
	WorkerSkew      *timing.SplitMetrics `json:"worker_skew,omitempty"`
	Failures        []FailedSpecSummary  `json:"failures,omitempty"`
}

// TimingUpdateRequest pushes EWMA duration observations to the broker (used by `pw-lease split`).
type TimingUpdateRequest struct {
	Observations []timing.Observation `json:"observations"`
}

// TimingUpdateResponse confirms EWMA update.
type TimingUpdateResponse struct {
	Updated int `json:"updated"`
}
