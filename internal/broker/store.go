package broker

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/eshaffer321/pw-lease/internal/pw"
	"github.com/eshaffer321/pw-lease/internal/timing"
)

var (
	ErrRunNotFound  = errors.New("run not found")
	ErrInvalidInput = errors.New("invalid request input")
)

type specState string

const (
	statePending   specState = "pending"
	stateLeased    specState = "leased"
	stateCompleted specState = "completed"
)

type trackedSpec struct {
	File           string    `json:"file"`
	ExecPath       string    `json:"exec_path"`
	Project        string    `json:"project,omitempty"`
	TestCount      int       `json:"test_count"`
	EstimatedMs    int64     `json:"estimated_ms"`
	Quarantined    bool      `json:"quarantined,omitempty"`
	State          specState `json:"state"`
	Attempts       int       `json:"attempts"`
	LeaseID        string    `json:"lease_id,omitempty"`
	LeaseWorker    string    `json:"lease_worker,omitempty"`
	LeaseExpiresAt time.Time `json:"lease_expires_at,omitempty"`

	// Outcome fields populated when State == stateCompleted.
	OutcomeStatus  string   `json:"outcome_status,omitempty"`
	DurationMs     int64    `json:"duration_ms,omitempty"`
	Retries        int      `json:"retries,omitempty"`
	ErrorMessage   string   `json:"error_message,omitempty"`
	ErrorSignature string   `json:"error_signature,omitempty"`
	TracePaths     []string `json:"trace_paths,omitempty"`
	CompletedBy    string   `json:"completed_by,omitempty"`
}

type runState struct {
	RunID             string                     `json:"run_id"`
	Project           string                     `json:"project,omitempty"`
	ShardTotal        int                        `json:"shard_total"`
	MaxBatchSize      int                        `json:"max_batch_size"`
	LeaseTTL          time.Duration              `json:"lease_ttl"`
	MaxAttempts       int                        `json:"max_attempts"`
	FailFastThreshold int                        `json:"fail_fast_threshold"`
	FailFastMinShards int                        `json:"fail_fast_min_shards"`
	TotalEstimatedMs  int64                      `json:"total_estimated_ms"`
	CreatedAt         time.Time                  `json:"created_at"`
	UpdatedAt         time.Time                  `json:"updated_at"`
	FinishedAt        *time.Time                 `json:"finished_at,omitempty"`
	ReclaimedLeases   int                        `json:"reclaimed_leases"`
	CircuitTripped    bool                       `json:"circuit_tripped"`
	CircuitReason     string                     `json:"circuit_reason,omitempty"`
	CircuitSignature  string                     `json:"circuit_signature,omitempty"`
	Specs             []*trackedSpec             `json:"specs"`
	Workers           map[string]*WorkerStats    `json:"workers"`
	SigSpecs          map[string]map[string]bool `json:"sig_specs"`
	SigWorkers        map[string]map[string]bool `json:"sig_workers"`
}

type frozenTimingSnapshot struct {
	CreatedAt time.Time       `json:"created_at"`
	Snapshot  timing.Snapshot `json:"snapshot"`
}

type persistedState struct {
	Version         int                             `json:"version"`
	Runs            map[string]*runState            `json:"runs"`
	Timings         timing.Snapshot                 `json:"timings"`
	TimingSnapshots map[string]frozenTimingSnapshot `json:"timing_snapshots,omitempty"`
}

// StoreConfig configures broker persistence and defaults.
type StoreConfig struct {
	StateFile         string
	TimingsFile       string
	DefaultLeaseTTL   time.Duration
	FailFastThreshold int
	FailFastMinShards int
	Clock             func() time.Time
}

// Store manages all active and historical runs plus EWMA timings with optional JSON persistence.
type Store struct {
	mu                sync.Mutex
	stateFile         string
	timingsFile       string
	defaultLeaseTTL   time.Duration
	failFastThreshold int
	failFastMinShards int
	now               func() time.Time
	runs              map[string]*runState
	timings           *timing.Store
	timingSnapshots   map[string]frozenTimingSnapshot
}

// NewStore creates a broker Store, loading any existing persisted state and timings files.
func NewStore(cfg StoreConfig) (*Store, error) {
	leaseTTL := cfg.DefaultLeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = DefaultLeaseTTL
	}
	ffThresh := cfg.FailFastThreshold
	if ffThresh <= 0 {
		ffThresh = DefaultFailFastThreshold
	}
	ffMinShards := cfg.FailFastMinShards
	if ffMinShards <= 0 {
		ffMinShards = DefaultFailFastMinShards
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	ts, err := timing.LoadFile(cfg.TimingsFile, timing.DefaultAlpha)
	if err != nil {
		return nil, fmt.Errorf("load timings file: %w", err)
	}

	s := &Store{
		stateFile:         cfg.StateFile,
		timingsFile:       cfg.TimingsFile,
		defaultLeaseTTL:   leaseTTL,
		failFastThreshold: ffThresh,
		failFastMinShards: ffMinShards,
		now:               clock,
		runs:              make(map[string]*runState),
		timings:           ts,
		timingSnapshots:   make(map[string]frozenTimingSnapshot),
	}

	if cfg.StateFile != "" {
		if err := s.loadStateFile(cfg.StateFile); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *Store) loadStateFile(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read broker state file %s: %w", path, err)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil
	}
	var ps persistedState
	if err := json.Unmarshal(data, &ps); err != nil {
		return fmt.Errorf("unmarshal broker state file %s: %w", path, err)
	}
	if ps.Runs != nil {
		for id, r := range ps.Runs {
			if r.Workers == nil {
				r.Workers = make(map[string]*WorkerStats)
			}
			if r.SigSpecs == nil {
				r.SigSpecs = make(map[string]map[string]bool)
			}
			if r.SigWorkers == nil {
				r.SigWorkers = make(map[string]map[string]bool)
			}
			s.runs[id] = r
		}
	}
	if len(ps.Timings.Specs) > 0 {
		s.timings.MergeSnapshot(ps.Timings)
	}
	if ps.TimingSnapshots != nil {
		for id, snap := range ps.TimingSnapshots {
			s.timingSnapshots[id] = snap
		}
	}
	return nil
}

func (s *Store) persistLocked() error {
	if s.timingsFile != "" {
		if err := s.timings.SaveFile(s.timingsFile); err != nil {
			return err
		}
	}
	if s.stateFile != "" {
		ps := persistedState{
			Version:         1,
			Runs:            s.runs,
			Timings:         s.timings.Snapshot(),
			TimingSnapshots: s.timingSnapshots,
		}
		data, err := json.MarshalIndent(ps, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal broker state: %w", err)
		}
		data = append(data, '\n')
		if err := timing.WriteFileAtomic(s.stateFile, data, 0o644); err != nil {
			return err
		}
	}
	return nil
}

// CreateRun registers a new run idempotently. If the run already exists, it returns the existing summary.
func (s *Store) CreateRun(req CreateRunRequest) (CreateRunResponse, error) {
	runID := strings.TrimSpace(req.RunID)
	if runID == "" {
		return CreateRunResponse{}, fmt.Errorf("%w: run_id is required", ErrInvalidInput)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now().UTC()
	if existing, ok := s.runs[runID]; ok {
		s.reclaimExpiredLocked(existing, now)
		return CreateRunResponse{
			Created: false,
			Summary: s.buildSummaryLocked(existing, now),
		}, nil
	}

	leaseTTL := s.defaultLeaseTTL
	if req.LeaseTTLSeconds > 0 {
		leaseTTL = time.Duration(req.LeaseTTLSeconds) * time.Second
	}
	maxBatch := req.MaxBatchSize
	if maxBatch <= 0 {
		maxBatch = DefaultMaxBatchSize
	}
	maxAttempts := req.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = DefaultMaxAttempts
	}
	ffThresh := req.FailFastThreshold
	if ffThresh <= 0 {
		ffThresh = s.failFastThreshold
	}
	ffMinShards := req.FailFastMinShards
	if ffMinShards <= 0 {
		ffMinShards = s.failFastMinShards
	}
	shardTotal := req.ShardTotal
	if shardTotal <= 0 {
		shardTotal = 1
	}

	seen := make(map[string]bool, len(req.Specs))
	specs := make([]*trackedSpec, 0, len(req.Specs))
	var totalEst int64

	for _, in := range req.Specs {
		file := pw.NormalizeSpecFile(in.File)
		if file == "" {
			continue
		}
		proj := strings.TrimSpace(in.Project)
		if proj == "" {
			proj = strings.TrimSpace(req.Project)
		}
		dedupeKey := timing.TimingKey(proj, file)
		if seen[dedupeKey] {
			continue
		}
		seen[dedupeKey] = true

		execPath := pw.NormalizeSpecFile(in.ExecPath)
		if execPath == "" {
			execPath = file
		}

		est := in.EstimatedMs
		if est <= 0 {
			est, _ = s.timings.EstimateMs(proj, file)
		}
		if est <= 0 {
			est = timing.DefaultSpecDurationMs
		}
		totalEst += est

		specs = append(specs, &trackedSpec{
			File:        file,
			ExecPath:    execPath,
			Project:     proj,
			TestCount:   in.TestCount,
			EstimatedMs: est,
			Quarantined: in.Quarantined,
			State:       statePending,
		})
	}

	// Pre-sort longest-first deterministically.
	sort.Slice(specs, func(i, j int) bool {
		if specs[i].EstimatedMs != specs[j].EstimatedMs {
			return specs[i].EstimatedMs > specs[j].EstimatedMs
		}
		if specs[i].TestCount != specs[j].TestCount {
			return specs[i].TestCount > specs[j].TestCount
		}
		return specs[i].File < specs[j].File
	})

	rs := &runState{
		RunID:             runID,
		Project:           strings.TrimSpace(req.Project),
		ShardTotal:        shardTotal,
		MaxBatchSize:      maxBatch,
		LeaseTTL:          leaseTTL,
		MaxAttempts:       maxAttempts,
		FailFastThreshold: ffThresh,
		FailFastMinShards: ffMinShards,
		TotalEstimatedMs:  totalEst,
		CreatedAt:         now,
		UpdatedAt:         now,
		Specs:             specs,
		Workers:           make(map[string]*WorkerStats),
		SigSpecs:          make(map[string]map[string]bool),
		SigWorkers:        make(map[string]map[string]bool),
	}
	if len(specs) == 0 {
		finished := now
		rs.FinishedAt = &finished
	}

	s.runs[runID] = rs
	if err := s.persistLocked(); err != nil {
		return CreateRunResponse{}, err
	}
	return CreateRunResponse{
		Created: true,
		Summary: s.buildSummaryLocked(rs, now),
	}, nil
}

// Lease assigns the next longest-first adaptive batch of specs to a worker.
func (s *Store) Lease(runID string, req LeaseRequest) (LeaseResponse, error) {
	workerID := strings.TrimSpace(req.WorkerID)
	if workerID == "" {
		return LeaseResponse{}, fmt.Errorf("%w: worker_id is required", ErrInvalidInput)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	rs, ok := s.runs[runID]
	if !ok {
		return LeaseResponse{}, ErrRunNotFound
	}

	now := s.now().UTC()
	reclaimed := s.reclaimExpiredLocked(rs, now)

	// Record worker presence.
	ws := s.ensureWorkerLocked(rs, workerID, now)
	ws.LastSeenAt = now

	pending, leased, pendingWork := countWorkLocked(rs)
	ratio := workRatio(pendingWork, rs.TotalEstimatedMs, pending, len(rs.Specs))

	// Systemic fail-fast circuit breaker check.
	if rs.CircuitTripped {
		if reclaimed {
			_ = s.persistLocked()
		}
		return LeaseResponse{
			WorkerID:           workerID,
			Specs:              []LeasedSpec{},
			Done:               true,
			Halted:             true,
			HaltReason:         rs.CircuitReason,
			RemainingSpecs:     pending,
			RemainingWorkRatio: ratio,
		}, nil
	}

	if pending == 0 {
		if leased == 0 {
			if rs.FinishedAt == nil {
				fin := now
				rs.FinishedAt = &fin
				rs.UpdatedAt = now
			}
			_ = s.persistLocked()
			return LeaseResponse{
				WorkerID:           workerID,
				Specs:              []LeasedSpec{},
				Done:               true,
				RemainingSpecs:     0,
				RemainingWorkRatio: 0,
			}, nil
		}
		if reclaimed {
			_ = s.persistLocked()
		}
		if req.AllowEarlyExit {
			return LeaseResponse{
				WorkerID:           workerID,
				Specs:              []LeasedSpec{},
				Done:               true,
				RemainingSpecs:     0,
				RemainingWorkRatio: 0,
			}, nil
		}
		return LeaseResponse{
			WorkerID:           workerID,
			Specs:              []LeasedSpec{},
			Done:               false,
			RetryAfterMs:       DefaultRetryAfterMs,
			RemainingSpecs:     0,
			RemainingWorkRatio: 0,
		}, nil
	}

	maxBatch := rs.MaxBatchSize
	if req.MaxBatchSize > 0 && req.MaxBatchSize < maxBatch {
		maxBatch = req.MaxBatchSize
	}
	countCap := computeGuidedCountCap(maxBatch, pending, rs.ShardTotal)
	budgetMs := computeGuidedBatchBudgetMs(pendingWork, rs.ShardTotal)

	// Duration-budgeted guided self-scheduling (rs.Specs is already sorted longest-first):
	// Always lease at least 1 spec, then pack additional pending specs while within budgetMs and countCap.
	leaseID := newLeaseID()
	expiresAt := now.Add(rs.LeaseTTL)
	assigned := make([]LeasedSpec, 0, countCap)
	var batchEstMs int64

	for _, sp := range rs.Specs {
		if sp.State != statePending {
			continue
		}
		if len(assigned) > 0 && (len(assigned) >= countCap || batchEstMs+sp.EstimatedMs > budgetMs) {
			break
		}
		sp.State = stateLeased
		sp.Attempts++
		sp.LeaseID = leaseID
		sp.LeaseWorker = workerID
		sp.LeaseExpiresAt = expiresAt
		batchEstMs += sp.EstimatedMs
		assigned = append(assigned, LeasedSpec{
			File:        sp.File,
			ExecPath:    sp.ExecPath,
			Project:     sp.Project,
			TestCount:   sp.TestCount,
			EstimatedMs: sp.EstimatedMs,
			Attempt:     sp.Attempts,
		})
		if len(assigned) >= countCap {
			break
		}
	}

	rs.UpdatedAt = now
	if err := s.persistLocked(); err != nil {
		return LeaseResponse{}, err
	}

	remPending, _, remWork := countWorkLocked(rs)
	return LeaseResponse{
		LeaseID:            leaseID,
		WorkerID:           workerID,
		Specs:              assigned,
		ExpiresAt:          expiresAt,
		Done:               false,
		RemainingSpecs:     remPending,
		RemainingWorkRatio: workRatio(remWork, rs.TotalEstimatedMs, remPending, len(rs.Specs)),
		BatchSizeChosen:    len(assigned),
	}, nil
}

// Complete marks leased specs completed, updates EWMA timings, releases any unexecuted partial-batch specs,
// and evaluates the systemic fail-fast circuit breaker.
func (s *Store) Complete(runID string, req CompleteRequest) (CompleteResponse, error) {
	if strings.TrimSpace(req.LeaseID) == "" || strings.TrimSpace(req.WorkerID) == "" {
		return CompleteResponse{}, fmt.Errorf("%w: lease_id and worker_id are required", ErrInvalidInput)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	rs, ok := s.runs[runID]
	if !ok {
		return CompleteResponse{}, ErrRunNotFound
	}

	now := s.now().UTC()
	ws := s.ensureWorkerLocked(rs, req.WorkerID, now)
	ws.LastSeenAt = now
	ws.Batches++
	ws.BatchWallMs += req.BatchWallMs
	ws.ExecDurationMs += req.StatsDurationMs
	ws.SpawnOverheadMs += req.SpawnOverheadMs

	// Map specs currently held by this LeaseID.
	leasedByFile := make(map[string]*trackedSpec)
	for _, sp := range rs.Specs {
		if sp.State == stateLeased && sp.LeaseID == req.LeaseID {
			leasedByFile[timing.TimingKey(sp.Project, sp.File)] = sp
			leasedByFile[sp.File] = sp
		}
	}

	resp := CompleteResponse{}
	handled := make(map[*trackedSpec]bool)
	var obs []timing.Observation

	for _, res := range req.Results {
		file := pw.NormalizeSpecFile(res.File)
		proj := strings.TrimSpace(res.Project)
		if proj == "" {
			proj = rs.Project
		}
		sp := leasedByFile[timing.TimingKey(proj, file)]
		if sp == nil {
			sp = leasedByFile[file]
		}
		if sp == nil {
			resp.Ignored++
			continue
		}
		if handled[sp] {
			continue
		}
		handled[sp] = true

		if res.Status == "unexecuted" {
			// Immediately release back to pending without penalizing crash attempts.
			sp.State = statePending
			sp.LeaseID = ""
			sp.LeaseWorker = ""
			sp.LeaseExpiresAt = time.Time{}
			if sp.Attempts > 0 {
				sp.Attempts--
			}
			resp.Released++
			continue
		}

		sp.State = stateCompleted
		sp.LeaseID = ""
		sp.LeaseWorker = ""
		sp.LeaseExpiresAt = time.Time{}
		sp.CompletedBy = req.WorkerID
		sp.OutcomeStatus = normalizeOutcomeStatus(res.Status)
		sp.DurationMs = res.DurationMs
		sp.Retries = res.Retries
		if res.Quarantined {
			sp.Quarantined = true
		}
		sp.ErrorMessage = strings.TrimSpace(res.ErrorMessage)
		sp.TracePaths = append([]string(nil), res.TracePaths...)

		sig := strings.TrimSpace(res.ErrorSignature)
		if sig == "" && sp.ErrorMessage != "" {
			sig = pw.ErrorSignature(sp.ErrorMessage)
		}
		sp.ErrorSignature = sig

		ws.SpecsCompleted++
		resp.Accepted++

		obs = append(obs, timing.Observation{
			File:       sp.File,
			Project:    sp.Project,
			DurationMs: sp.DurationMs,
			Status:     sp.OutcomeStatus,
		})

		// Evaluate systemic fail-fast circuit breaker on non-quarantined failures.
		if sp.OutcomeStatus == "failed" && !sp.Quarantined && sig != "" {
			if rs.SigSpecs[sig] == nil {
				rs.SigSpecs[sig] = make(map[string]bool)
			}
			if rs.SigWorkers[sig] == nil {
				rs.SigWorkers[sig] = make(map[string]bool)
			}
			rs.SigSpecs[sig][sp.File] = true
			rs.SigWorkers[sig][req.WorkerID] = true

			if !rs.CircuitTripped &&
				len(rs.SigSpecs[sig]) >= rs.FailFastThreshold &&
				len(rs.SigWorkers[sig]) >= rs.FailFastMinShards {
				rs.CircuitTripped = true
				rs.CircuitSignature = sig
				rs.CircuitReason = fmt.Sprintf(
					"systemic fail-fast triggered: %d distinct specs failed across %d shards with signature %s",
					len(rs.SigSpecs[sig]), len(rs.SigWorkers[sig]), sig,
				)
			}
		}
	}

	// Release any specs in this lease that were omitted from results (e.g. Playwright stopped early on maxFailures: 1).
	for _, sp := range rs.Specs {
		if sp.State == stateLeased && sp.LeaseID == req.LeaseID && !handled[sp] {
			sp.State = statePending
			sp.LeaseID = ""
			sp.LeaseWorker = ""
			sp.LeaseExpiresAt = time.Time{}
			if sp.Attempts > 0 {
				sp.Attempts--
			}
			resp.Released++
		}
	}

	if len(obs) > 0 {
		s.timings.RecordBatch(obs)
	}

	pending, leased, _ := countWorkLocked(rs)
	if (pending == 0 && leased == 0) || rs.CircuitTripped {
		if rs.FinishedAt == nil {
			fin := now
			rs.FinishedAt = &fin
		}
	}
	rs.UpdatedAt = now

	if err := s.persistLocked(); err != nil {
		return CompleteResponse{}, err
	}

	resp.Halted = rs.CircuitTripped
	resp.HaltReason = rs.CircuitReason
	resp.RemainingWork = pending
	return resp, nil
}

// Summary returns live or final metrics for a run.
func (s *Store) Summary(runID string) (RunSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	rs, ok := s.runs[runID]
	if !ok {
		return RunSummary{}, ErrRunNotFound
	}
	now := s.now().UTC()
	if s.reclaimExpiredLocked(rs, now) {
		_ = s.persistLocked()
	}
	return s.buildSummaryLocked(rs, now), nil
}

// TimingsSnapshot returns the current EWMA timings snapshot.
func (s *Store) TimingsSnapshot() timing.Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.timings.Snapshot()
}

// TimingsSnapshotForRun returns a frozen EWMA timings snapshot for runID.
// The snapshot is captured on the first request for runID, persisted in broker state,
// and returned identically to all subsequent shards of that run so static LPT partitions
// never drift mid-run. When runID is empty, the current live snapshot is returned.
func (s *Store) TimingsSnapshotForRun(runID string) (timing.Snapshot, error) {
	id := strings.TrimSpace(runID)
	s.mu.Lock()
	defer s.mu.Unlock()
	if id == "" {
		return s.timings.Snapshot(), nil
	}
	if frozen, ok := s.timingSnapshots[id]; ok {
		return cloneTimingSnapshot(frozen.Snapshot), nil
	}
	snap := s.timings.Snapshot()
	s.timingSnapshots[id] = frozenTimingSnapshot{
		CreatedAt: s.now().UTC(),
		Snapshot:  snap,
	}
	s.pruneTimingSnapshotsLocked()
	if err := s.persistLocked(); err != nil {
		return timing.Snapshot{}, err
	}
	return cloneTimingSnapshot(snap), nil
}

func (s *Store) pruneTimingSnapshotsLocked() {
	if len(s.timingSnapshots) <= MaxTimingSnapshots {
		return
	}
	type entry struct {
		id        string
		createdAt time.Time
	}
	items := make([]entry, 0, len(s.timingSnapshots))
	for id, v := range s.timingSnapshots {
		items = append(items, entry{id: id, createdAt: v.CreatedAt})
	}
	sort.Slice(items, func(i, j int) bool {
		if !items[i].createdAt.Equal(items[j].createdAt) {
			return items[i].createdAt.Before(items[j].createdAt)
		}
		return items[i].id < items[j].id
	})
	excess := len(items) - MaxTimingSnapshots
	for i := 0; i < excess; i++ {
		delete(s.timingSnapshots, items[i].id)
	}
}

func cloneTimingSnapshot(in timing.Snapshot) timing.Snapshot {
	cp := in
	if in.Specs != nil {
		cp.Specs = make(map[string]timing.SpecTiming, len(in.Specs))
		for k, v := range in.Specs {
			cp.Specs[k] = v
		}
	}
	return cp
}

// RecordTimings ingests external EWMA observations (e.g. from `pw-lease split`).
func (s *Store) RecordTimings(observations []timing.Observation) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.timings.RecordBatch(observations)
	if err := s.persistLocked(); err != nil {
		return 0, err
	}
	return len(observations), nil
}

func (s *Store) reclaimExpiredLocked(rs *runState, now time.Time) bool {
	changed := false
	for _, sp := range rs.Specs {
		if sp.State != stateLeased {
			continue
		}
		if !sp.LeaseExpiresAt.IsZero() && now.After(sp.LeaseExpiresAt) {
			changed = true
			rs.ReclaimedLeases++
			prevWorker := sp.LeaseWorker
			sp.LeaseID = ""
			sp.LeaseWorker = ""
			sp.LeaseExpiresAt = time.Time{}

			if sp.Attempts >= rs.MaxAttempts {
				sp.State = stateCompleted
				sp.OutcomeStatus = "failed"
				sp.CompletedBy = prevWorker
				sp.ErrorMessage = fmt.Sprintf("lease TTL expired after %d attempts (last worker: %s)", sp.Attempts, prevWorker)
				sp.ErrorSignature = pw.ErrorSignature(sp.ErrorMessage)
			} else {
				sp.State = statePending
			}
		}
	}
	if changed {
		rs.UpdatedAt = now
	}
	return changed
}

func (s *Store) ensureWorkerLocked(rs *runState, workerID string, now time.Time) *WorkerStats {
	ws, ok := rs.Workers[workerID]
	if !ok {
		ws = &WorkerStats{
			WorkerID:    workerID,
			FirstSeenAt: now,
			LastSeenAt:  now,
		}
		rs.Workers[workerID] = ws
	}
	return ws
}

func (s *Store) buildSummaryLocked(rs *runState, now time.Time) RunSummary {
	sum := RunSummary{
		RunID:           rs.RunID,
		Project:         rs.Project,
		CreatedAt:       rs.CreatedAt,
		UpdatedAt:       rs.UpdatedAt,
		FinishedAt:      rs.FinishedAt,
		TotalSpecs:      len(rs.Specs),
		ReclaimedLeases: rs.ReclaimedLeases,
		Halted:          rs.CircuitTripped,
		HaltReason:      rs.CircuitReason,
		HaltSignature:   rs.CircuitSignature,
	}

	for _, sp := range rs.Specs {
		switch sp.State {
		case statePending:
			sum.PendingSpecs++
		case stateLeased:
			sum.LeasedSpecs++
		case stateCompleted:
			switch sp.OutcomeStatus {
			case "failed":
				sum.FailedSpecs++
				sum.Failures = append(sum.Failures, FailedSpecSummary{
					File:           sp.File,
					Project:        sp.Project,
					WorkerID:       sp.CompletedBy,
					Attempts:       sp.Attempts,
					DurationMs:     sp.DurationMs,
					Retries:        sp.Retries,
					Quarantined:    sp.Quarantined,
					ErrorMessage:   sp.ErrorMessage,
					ErrorSignature: sp.ErrorSignature,
					TracePaths:     sp.TracePaths,
				})
			case "flaky":
				sum.FlakySpecs++
			case "skipped":
				sum.SkippedSpecs++
			default:
				sum.PassedSpecs++
			}
		}
	}

	switch {
	case rs.CircuitTripped:
		sum.Status = "halted"
	case sum.PendingSpecs == 0 && sum.LeasedSpecs == 0:
		sum.Status = "completed"
	default:
		sum.Status = "running"
	}

	endTime := now
	if rs.FinishedAt != nil {
		endTime = *rs.FinishedAt
	}
	if endTime.After(rs.CreatedAt) {
		sum.WallDurationMs = endTime.Sub(rs.CreatedAt).Milliseconds()
	}

	workers := make([]WorkerStats, 0, len(rs.Workers))
	workerDurations := make([]int64, 0, len(rs.Workers))
	for _, ws := range rs.Workers {
		cp := *ws
		if cp.LastSeenAt.After(cp.FirstSeenAt) {
			cp.WallSpanMs = cp.LastSeenAt.Sub(cp.FirstSeenAt).Milliseconds()
		}
		workers = append(workers, cp)
		dur := cp.BatchWallMs
		if dur <= 0 {
			dur = cp.WallSpanMs
		}
		workerDurations = append(workerDurations, dur)
	}
	sort.Slice(workers, func(i, j int) bool {
		return workers[i].WorkerID < workers[j].WorkerID
	})
	sum.Workers = workers
	if len(workerDurations) > 0 {
		skew := timing.ComputeDurationMetrics(workerDurations, sum.PassedSpecs+sum.FailedSpecs+sum.FlakySpecs+sum.SkippedSpecs)
		sum.WorkerSkew = &skew
	}

	return sum
}

func countWorkLocked(rs *runState) (pending, leased int, pendingWork int64) {
	for _, sp := range rs.Specs {
		switch sp.State {
		case statePending:
			pending++
			pendingWork += sp.EstimatedMs
		case stateLeased:
			leased++
		}
	}
	return pending, leased, pendingWork
}

func workRatio(pendingWork, totalWork int64, pendingCount, totalCount int) float64 {
	if totalWork > 0 {
		return float64(pendingWork) / float64(totalWork)
	}
	if totalCount > 0 {
		return float64(pendingCount) / float64(totalCount)
	}
	return 0
}

// computeGuidedBatchBudgetMs computes the duration-budgeted guided self-scheduling cap:
// clamp(remainingWorkMs / (shardTotal * 2), 20s, 90s).
func computeGuidedBatchBudgetMs(remainingWorkMs int64, shardTotal int) int64 {
	if shardTotal < 1 {
		shardTotal = 1
	}
	budget := remainingWorkMs / int64(shardTotal*2)
	if budget < MinBatchBudgetMs {
		return MinBatchBudgetMs
	}
	if budget > MaxBatchBudgetMs {
		return MaxBatchBudgetMs
	}
	return budget
}

// computeGuidedCountCap computes min(maxBatch, max(1, pendingCount/shardTotal)).
func computeGuidedCountCap(maxBatch, pendingCount, shardTotal int) int {
	if maxBatch < 1 {
		maxBatch = 1
	}
	if shardTotal < 1 {
		shardTotal = 1
	}
	fairShare := pendingCount / shardTotal
	if fairShare < 1 {
		fairShare = 1
	}
	capVal := maxBatch
	if fairShare < capVal {
		capVal = fairShare
	}
	if pendingCount < capVal {
		capVal = pendingCount
	}
	if capVal < 1 {
		return 1
	}
	return capVal
}

func normalizeOutcomeStatus(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "failed", "unexpected", "timedout", "timed_out":
		return "failed"
	case "flaky":
		return "flaky"
	case "skipped":
		return "skipped"
	default:
		return "passed"
	}
}

func newLeaseID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "lease-" + hex.EncodeToString(b[:])
}
