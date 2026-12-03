package timing

import (
	"fmt"
	"math"
	"sort"
)

// SpecItem is one schedulable unit fed into LPT bin-packing.
type SpecItem struct {
	File        string `json:"file"`
	ExecPath    string `json:"exec_path"`
	Project     string `json:"project,omitempty"`
	TestCount   int    `json:"test_count"`
	EstimatedMs int64  `json:"estimated_ms"`
	HasHistory  bool   `json:"has_history"`
}

// ShardAssignment holds the specs assigned to a 1-based shard index.
type ShardAssignment struct {
	Index       int        `json:"index"` // 1-based (1..N)
	Specs       []SpecItem `json:"specs"`
	EstimatedMs int64      `json:"estimated_ms"`
}

// SplitMetrics quantifies predicted balance and straggler skew across shards.
type SplitMetrics struct {
	ShardTotal       int     `json:"shard_total"`
	SpecCount        int     `json:"spec_count"`
	TotalEstimatedMs int64   `json:"total_estimated_ms"`
	MinShardMs       int64   `json:"min_shard_ms"`
	MaxShardMs       int64   `json:"max_shard_ms"`
	MedianShardMs    int64   `json:"median_shard_ms"`
	MeanShardMs      float64 `json:"mean_shard_ms"`
	SkewMs           int64   `json:"skew_ms"`       // MaxShardMs - MedianShardMs
	SkewPct          float64 `json:"skew_pct"`      // (Max - Median) / Max * 100
	IdleWasteMs      int64   `json:"idle_waste_ms"` // sum(MaxShardMs - shard_i)
}

// SplitPlan is the deterministic output of LPT (or baseline) sharding.
type SplitPlan struct {
	Algorithm string            `json:"algorithm"`
	Shards    []ShardAssignment `json:"shards"`
	Metrics   SplitMetrics      `json:"metrics"`
}

// PackLPT performs deterministic Longest-Processing-Time-First bin-packing across shardTotal bins.
// All shards computing PackLPT over the same inputs produce the exact same partition with zero coordination.
func PackLPT(items []SpecItem, shardTotal int) (*SplitPlan, error) {
	if shardTotal < 1 {
		return nil, fmt.Errorf("shardTotal must be >= 1, got %d", shardTotal)
	}

	sorted := make([]SpecItem, len(items))
	copy(sorted, items)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].EstimatedMs != sorted[j].EstimatedMs {
			return sorted[i].EstimatedMs > sorted[j].EstimatedMs
		}
		if sorted[i].TestCount != sorted[j].TestCount {
			return sorted[i].TestCount > sorted[j].TestCount
		}
		return sorted[i].File < sorted[j].File
	})

	shards := make([]ShardAssignment, shardTotal)
	for i := range shards {
		shards[i].Index = i + 1
	}

	for _, item := range sorted {
		// Find lightest shard (tie-break by lowest shard index for determinism).
		best := 0
		for i := 1; i < shardTotal; i++ {
			if shards[i].EstimatedMs < shards[best].EstimatedMs {
				best = i
			}
		}
		shards[best].Specs = append(shards[best].Specs, item)
		shards[best].EstimatedMs += item.EstimatedMs
	}

	return &SplitPlan{
		Algorithm: "lpt",
		Shards:    shards,
		Metrics:   ComputeMetrics(shards),
	}, nil
}

// PackRoundRobin simulates naive count-based round-robin sharding (for benchmark skew comparisons).
func PackRoundRobin(items []SpecItem, shardTotal int) (*SplitPlan, error) {
	if shardTotal < 1 {
		return nil, fmt.Errorf("shardTotal must be >= 1, got %d", shardTotal)
	}

	sorted := make([]SpecItem, len(items))
	copy(sorted, items)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].File < sorted[j].File
	})

	shards := make([]ShardAssignment, shardTotal)
	for i := range shards {
		shards[i].Index = i + 1
	}
	for idx, item := range sorted {
		b := idx % shardTotal
		shards[b].Specs = append(shards[b].Specs, item)
		shards[b].EstimatedMs += item.EstimatedMs
	}

	return &SplitPlan{
		Algorithm: "round-robin",
		Shards:    shards,
		Metrics:   ComputeMetrics(shards),
	}, nil
}

// Shard returns the 1-based shard assignment.
func (p *SplitPlan) Shard(index int) (ShardAssignment, error) {
	if index < 1 || index > len(p.Shards) {
		return ShardAssignment{}, fmt.Errorf("shard index %d out of range [1, %d]", index, len(p.Shards))
	}
	return p.Shards[index-1], nil
}

// ComputeMetrics calculates max/min/median/skew/idle-waste across shard totals.
func ComputeMetrics(shards []ShardAssignment) SplitMetrics {
	m := SplitMetrics{ShardTotal: len(shards)}
	if len(shards) == 0 {
		return m
	}

	totals := make([]int64, len(shards))
	for i, s := range shards {
		totals[i] = s.EstimatedMs
		m.TotalEstimatedMs += s.EstimatedMs
		m.SpecCount += len(s.Specs)
	}
	return ComputeDurationMetrics(totals, m.SpecCount)
}

// ComputeDurationMetrics computes balance and straggler skew over raw shard durations (in ms).
func ComputeDurationMetrics(durationsMs []int64, specCount int) SplitMetrics {
	n := len(durationsMs)
	m := SplitMetrics{
		ShardTotal: n,
		SpecCount:  specCount,
	}
	if n == 0 {
		return m
	}

	sorted := make([]int64, n)
	copy(sorted, durationsMs)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	var total int64
	for _, d := range sorted {
		total += d
	}

	m.TotalEstimatedMs = total
	m.MinShardMs = sorted[0]
	m.MaxShardMs = sorted[n-1]
	m.MeanShardMs = float64(total) / float64(n)
	if n%2 == 1 {
		m.MedianShardMs = sorted[n/2]
	} else {
		m.MedianShardMs = (sorted[n/2-1] + sorted[n/2]) / 2
	}
	m.SkewMs = m.MaxShardMs - m.MedianShardMs
	if m.MaxShardMs > 0 {
		m.SkewPct = math.Round((float64(m.SkewMs)/float64(m.MaxShardMs))*1000) / 10
	}
	for _, d := range sorted {
		m.IdleWasteMs += m.MaxShardMs - d
	}
	return m
}
