package timing

import (
	"fmt"
	"math"
	"path/filepath"
	"testing"
)

func TestEWMAStoreUpdateAndPersistence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "timings.json")

	s := NewStore(0.3)
	// First sample sets EWMA directly.
	st1 := s.Record(Observation{File: "documents/sign.spec.ts", Project: "ui", DurationMs: 10000, Status: "passed"})
	if st1.EWMAMs != 10000 || st1.Samples != 1 {
		t.Fatalf("unexpected first record: %+v", st1)
	}
	// Second sample applies 0.3 * 20000 + 0.7 * 10000 = 13000.
	st2 := s.Record(Observation{File: "documents/sign.spec.ts", Project: "ui", DurationMs: 20000, Status: "flaky"})
	if math.Abs(st2.EWMAMs-13000) > 0.01 || st2.FlakyRuns != 1 || st2.Samples != 2 {
		t.Fatalf("unexpected second record: %+v", st2)
	}

	// Skipped spec (0ms or >0ms from beforeEach) should not skew duration.
	s.Record(Observation{File: "documents/sign.spec.ts", Project: "ui", DurationMs: 0, Status: "skipped"})
	s.Record(Observation{File: "documents/sign.spec.ts", Project: "ui", DurationMs: 50, Status: "skipped"})
	est, ok := s.EstimateMs("ui", "documents/sign.spec.ts")
	if !ok || est != 13000 {
		t.Fatalf("expected 13000, got %d (ok=%v)", est, ok)
	}

	// Unknown spec falls back to median of known specs (13000).
	unknownEst, known := s.EstimateMs("ui", "brand-new.spec.ts")
	if known || unknownEst != 13000 {
		t.Fatalf("expected unknown spec fallback to median 13000, got %d (known=%v)", unknownEst, known)
	}

	if err := s.SaveFile(path); err != nil {
		t.Fatalf("SaveFile: %v", err)
	}

	reloaded, err := LoadFile(path, 0.3)
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	est2, ok := reloaded.EstimateMs("ui", "documents/sign.spec.ts")
	if !ok || est2 != 13000 {
		t.Fatalf("expected reloaded estimate 13000, got %d (ok=%v)", est2, ok)
	}
}

func TestPackLPTBeatsRoundRobinSkew(t *testing.T) {
	// Realistic heavy-tailed suite (like documenso's 213 specs across 6 shards):
	// Several slow 60s-120s PDF signing specs clustered at the same alphabetical modulo indices
	// plus ~180 quick 3s-10s specs.
	var items []SpecItem
	for i := 0; i < 60; i++ {
		dur := int64(4000 + (i%5)*1000)
		// Cluster heavy specs on indices divisible by 6 (worst-case for naive round-robin).
		if i%6 == 0 {
			dur = int64(90000 - i*500)
		}
		items = append(items, SpecItem{
			File:        fmt.Sprintf("spec-%03d.spec.ts", i),
			ExecPath:    fmt.Sprintf("tests/spec-%03d.spec.ts", i),
			Project:     "ui",
			TestCount:   3,
			EstimatedMs: dur,
			HasHistory:  true,
		})
	}

	lptPlan, err := PackLPT(items, 6)
	if err != nil {
		t.Fatalf("PackLPT: %v", err)
	}
	rrPlan, err := PackRoundRobin(items, 6)
	if err != nil {
		t.Fatalf("PackRoundRobin: %v", err)
	}

	if lptPlan.Metrics.SpecCount != len(items) {
		t.Fatalf("LPT dropped specs: got %d, want %d", lptPlan.Metrics.SpecCount, len(items))
	}
	if lptPlan.Metrics.SkewPct >= 10.0 {
		t.Fatalf("expected LPT skew < 10%%, got %.1f%% (max=%d med=%d)", lptPlan.Metrics.SkewPct, lptPlan.Metrics.MaxShardMs, lptPlan.Metrics.MedianShardMs)
	}
	if rrPlan.Metrics.SkewPct <= 50.0 {
		t.Fatalf("expected naive round-robin heavy skew > 50%% in adversarial test, got %.1f%%", rrPlan.Metrics.SkewPct)
	}
	if lptPlan.Metrics.MaxShardMs >= rrPlan.Metrics.MaxShardMs/2 {
		t.Fatalf("expected LPT max shard (%d) to dramatically beat round-robin (%d)", lptPlan.Metrics.MaxShardMs, rrPlan.Metrics.MaxShardMs)
	}
	if lptPlan.Metrics.IdleWasteMs >= rrPlan.Metrics.IdleWasteMs/5 {
		t.Fatalf("expected LPT idle waste (%d) << round-robin (%d)", lptPlan.Metrics.IdleWasteMs, rrPlan.Metrics.IdleWasteMs)
	}

	// Determinism check: identical inputs produce identical shard 1..6 lists.
	lptPlan2, _ := PackLPT(items, 6)
	for i := 1; i <= 6; i++ {
		s1, _ := lptPlan.Shard(i)
		s2, _ := lptPlan2.Shard(i)
		if len(s1.Specs) != len(s2.Specs) {
			t.Fatalf("non-deterministic shard %d length", i)
		}
		for k := range s1.Specs {
			if s1.Specs[k].File != s2.Specs[k].File {
				t.Fatalf("non-deterministic shard %d spec %d: %s vs %s", i, k, s1.Specs[k].File, s2.Specs[k].File)
			}
		}
	}
}
