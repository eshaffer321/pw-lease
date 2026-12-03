package timing

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultAlpha is the smoothing factor for EWMA duration updates (0 < alpha <= 1).
	DefaultAlpha = 0.3
	// DefaultSpecDurationMs is the cold-start fallback when no historical timings exist.
	DefaultSpecDurationMs int64 = 15000
)

// SpecTiming stores historical EWMA duration and reliability counts for one spec.
type SpecTiming struct {
	Key       string    `json:"key"`
	File      string    `json:"file"`
	Project   string    `json:"project,omitempty"`
	EWMAMs    float64   `json:"ewma_ms"`
	LastMs    int64     `json:"last_ms"`
	Samples   int       `json:"samples"`
	FlakyRuns int       `json:"flaky_runs,omitempty"`
	FailRuns  int       `json:"fail_runs,omitempty"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Observation records a single measured execution of a spec.
type Observation struct {
	File       string `json:"file"`
	Project    string `json:"project,omitempty"`
	DurationMs int64  `json:"duration_ms"`
	Status     string `json:"status,omitempty"` // passed, failed, flaky, skipped
}

// Snapshot is the on-disk / wire JSON representation of EWMA timings.
type Snapshot struct {
	Version   int                   `json:"version"`
	Alpha     float64               `json:"alpha"`
	UpdatedAt time.Time             `json:"updated_at"`
	Specs     map[string]SpecTiming `json:"specs"`
}

// Store is a thread-safe EWMA timing registry with atomic JSON file persistence.
type Store struct {
	mu        sync.RWMutex
	alpha     float64
	defaultMs int64
	specs     map[string]SpecTiming
}

// NewStore creates an in-memory EWMA timing store.
func NewStore(alpha float64) *Store {
	if alpha <= 0 || alpha > 1 {
		alpha = DefaultAlpha
	}
	return &Store{
		alpha:     alpha,
		defaultMs: DefaultSpecDurationMs,
		specs:     make(map[string]SpecTiming),
	}
}

// LoadFile loads an EWMA timing JSON file. If the file does not exist, an empty store is returned.
func LoadFile(path string, alpha float64) (*Store, error) {
	s := NewStore(alpha)
	if strings.TrimSpace(path) == "" {
		return s, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return s, nil
		}
		return nil, fmt.Errorf("read timings file %s: %w", path, err)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return s, nil
	}
	var snap Snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return nil, fmt.Errorf("parse timings file %s: %w", path, err)
	}
	if snap.Alpha > 0 && snap.Alpha <= 1 && alpha <= 0 {
		s.alpha = snap.Alpha
	}
	for k, v := range snap.Specs {
		if v.Key == "" {
			v.Key = k
		}
		s.specs[k] = v
	}
	return s, nil
}

// SaveFile atomically writes the EWMA timings snapshot to path via temp file + rename.
func (s *Store) SaveFile(path string) error {
	if strings.TrimSpace(path) == "" {
		return nil
	}
	snap := s.Snapshot()
	data, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal timings snapshot: %w", err)
	}
	data = append(data, '\n')
	return WriteFileAtomic(path, data, 0o644)
}

// Snapshot returns a deep-copied serializable view of the store.
func (s *Store) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make(map[string]SpecTiming, len(s.specs))
	for k, v := range s.specs {
		out[k] = v
	}
	return Snapshot{
		Version:   1,
		Alpha:     s.alpha,
		UpdatedAt: time.Now().UTC(),
		Specs:     out,
	}
}

// MergeSnapshot imports timing records from a remote Snapshot (e.g. broker GET /v1/timings).
func (s *Store) MergeSnapshot(snap Snapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, incoming := range snap.Specs {
		if existing, ok := s.specs[k]; !ok || incoming.UpdatedAt.After(existing.UpdatedAt) || incoming.Samples > existing.Samples {
			if incoming.Key == "" {
				incoming.Key = k
			}
			s.specs[k] = incoming
		}
	}
}

// Record updates the EWMA timing for one spec observation.
func (s *Store) Record(obs Observation) SpecTiming {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recordLocked(obs, time.Now().UTC())
}

// RecordBatch updates EWMA timings for a batch of observations.
func (s *Store) RecordBatch(observations []Observation) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	for _, obs := range observations {
		s.recordLocked(obs, now)
	}
}

func (s *Store) recordLocked(obs Observation, now time.Time) SpecTiming {
	file := normalizeFile(obs.File)
	proj := strings.TrimSpace(obs.Project)
	if file == "" {
		return SpecTiming{}
	}
	// Skip recording 0ms purely skipped specs so they don't drag EWMA down to zero.
	if obs.Status == "skipped" && obs.DurationMs <= 0 {
		return s.specs[TimingKey(proj, file)]
	}
	dur := obs.DurationMs
	if dur < 1 {
		dur = 1
	}

	k := TimingKey(proj, file)
	cur, exists := s.specs[k]
	if !exists {
		cur = SpecTiming{
			Key:     k,
			File:    file,
			Project: proj,
			EWMAMs:  float64(dur),
		}
	} else {
		cur.EWMAMs = s.alpha*float64(dur) + (1.0-s.alpha)*cur.EWMAMs
	}
	cur.LastMs = dur
	cur.Samples++
	if obs.Status == "flaky" {
		cur.FlakyRuns++
	} else if obs.Status == "failed" {
		cur.FailRuns++
	}
	cur.UpdatedAt = now
	s.specs[k] = cur
	return cur
}

// EstimateMs returns the best duration estimate in ms for (project, file).
// Lookup priority: exact "project::file" -> unscoped "file" -> any project matching "file" -> median of known specs -> DefaultSpecDurationMs.
func (s *Store) EstimateMs(project, file string) (int64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	normFile := normalizeFile(file)
	proj := strings.TrimSpace(project)

	if proj != "" {
		if st, ok := s.specs[TimingKey(proj, normFile)]; ok && st.EWMAMs > 0 {
			return int64(math.Round(st.EWMAMs)), true
		}
	}
	if st, ok := s.specs[normFile]; ok && st.EWMAMs > 0 {
		return int64(math.Round(st.EWMAMs)), true
	}
	// Cross-project fallback if the same file was timed under another project.
	var matchedSum float64
	var matchedCount int
	for _, st := range s.specs {
		if st.File == normFile && st.EWMAMs > 0 {
			matchedSum += st.EWMAMs
			matchedCount++
		}
	}
	if matchedCount > 0 {
		return int64(math.Round(matchedSum / float64(matchedCount))), true
	}
	return s.medianKnownLocked(), false
}

// MedianKnownMs returns the median EWMA duration across known specs, or DefaultSpecDurationMs if empty.
func (s *Store) MedianKnownMs() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.medianKnownLocked()
}

func (s *Store) medianKnownLocked() int64 {
	if len(s.specs) == 0 {
		return s.defaultMs
	}
	vals := make([]float64, 0, len(s.specs))
	for _, v := range s.specs {
		if v.EWMAMs > 0 {
			vals = append(vals, v.EWMAMs)
		}
	}
	if len(vals) == 0 {
		return s.defaultMs
	}
	sort.Float64s(vals)
	mid := len(vals) / 2
	if len(vals)%2 == 1 {
		return int64(math.Round(vals[mid]))
	}
	return int64(math.Round((vals[mid-1] + vals[mid]) / 2.0))
}

// TimingKey builds the canonical map key for a (project, file) pair.
func TimingKey(project, file string) string {
	file = normalizeFile(file)
	project = strings.TrimSpace(project)
	if project == "" {
		return file
	}
	return project + "::" + file
}

func normalizeFile(p string) string {
	p = strings.TrimSpace(p)
	p = strings.ReplaceAll(p, "\\", "/")
	return strings.TrimPrefix(p, "./")
}

// WriteFileAtomic writes data to a temporary file in the same directory, fsyncs, and renames it into place.
func WriteFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".pw-lease-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp file in %s: %w", dir, err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temp file: %w", err)
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rename %s -> %s: %w", tmpPath, path, err)
	}
	cleanup = false
	return nil
}
