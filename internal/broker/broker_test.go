package broker

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type handlerTransport struct {
	handler http.Handler
}

func (ht handlerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	ht.handler.ServeHTTP(rec, req)
	return rec.Result(), nil
}

func TestLongestFirstAndAdaptiveTailShrinking(t *testing.T) {
	store, err := NewStore(StoreConfig{})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	// 20 specs with equal 10s estimates -> 200s total work.
	// Final 30% is <= 60s remaining (<= 6 specs).
	specs := make([]RunSpecInput, 20)
	for i := 0; i < 20; i++ {
		specs[i] = RunSpecInput{
			File:        fmt.Sprintf("spec-%02d.spec.ts", i),
			EstimatedMs: int64((i + 1) * 1000), // 1s..20s -> total 210s
		}
	}

	_, err = store.CreateRun(CreateRunRequest{
		RunID:        "run-shrink",
		Specs:        specs,
		ShardTotal:   2,
		MaxBatchSize: 4,
	})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	// First lease should be longest-first (spec-19, spec-18, spec-17, spec-16) and batch size 4.
	l1, err := store.Lease("run-shrink", LeaseRequest{WorkerID: "shard-1"})
	if err != nil {
		t.Fatalf("Lease 1: %v", err)
	}
	if len(l1.Specs) != 4 {
		t.Fatalf("expected initial batch size 4, got %d", len(l1.Specs))
	}
	if l1.Specs[0].File != "spec-19.spec.ts" || l1.Specs[3].File != "spec-16.spec.ts" {
		t.Fatalf("expected longest-first order spec-19..spec-16, got %+v", l1.Specs)
	}

	// Drain until remaining work ratio drops into final 30%, verifying batch size shrinks to 1.
	sawTailBatchOfOne := false
	for step := 0; step < 30; step++ {
		l, err := store.Lease("run-shrink", LeaseRequest{WorkerID: "shard-2"})
		if err != nil {
			t.Fatalf("Lease step %d: %v", step, err)
		}
		if l.Done {
			break
		}
		if len(l.Specs) == 0 {
			// Complete shard-1's first lease so run can finish.
			var results []SpecResultInput
			for _, sp := range l1.Specs {
				results = append(results, SpecResultInput{File: sp.File, Status: "passed", DurationMs: sp.EstimatedMs})
			}
			if _, err := store.Complete("run-shrink", CompleteRequest{LeaseID: l1.LeaseID, WorkerID: "shard-1", Results: results}); err != nil {
				t.Fatalf("Complete l1: %v", err)
			}
			continue
		}
		// Before leasing this batch, if ratio was already <= 0.30 (so after leasing it's even smaller),
		// batch size must be 1. Verify directly via computeAdaptiveBatchSize invariant too.
		if l.RemainingWorkRatio <= TailShrinkRatio && len(l.Specs) == 1 {
			sawTailBatchOfOne = true
		}

		var results []SpecResultInput
		for _, sp := range l.Specs {
			results = append(results, SpecResultInput{File: sp.File, Status: "passed", DurationMs: sp.EstimatedMs})
		}
		if _, err := store.Complete("run-shrink", CompleteRequest{LeaseID: l.LeaseID, WorkerID: "shard-2", Results: results}); err != nil {
			t.Fatalf("Complete step %d: %v", step, err)
		}
	}

	if !sawTailBatchOfOne {
		t.Fatalf("expected tail-shrinking batch size of 1 in final 30%% of remaining work")
	}

	// Direct boundary check on adaptive batch formula.
	if b := computeAdaptiveBatchSize(6, 50, 4, 0.30); b != 1 {
		t.Fatalf("expected batch size 1 at exactly 30%% remaining work, got %d", b)
	}
	if b := computeAdaptiveBatchSize(6, 50, 4, 0.15); b != 1 {
		t.Fatalf("expected batch size 1 at 15%% remaining work, got %d", b)
	}
	if b := computeAdaptiveBatchSize(6, 50, 4, 1.00); b != 6 {
		t.Fatalf("expected batch size 6 at 100%% remaining work, got %d", b)
	}
}

func TestLeaseTTLCrashRecoveryAndPoisonPillCap(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	store, err := NewStore(StoreConfig{
		Clock:           clock,
		DefaultLeaseTTL: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	_, err = store.CreateRun(CreateRunRequest{
		RunID:       "run-crash",
		ShardTotal:  2,
		MaxAttempts: 2,
		Specs: []RunSpecInput{
			{File: "heavy.spec.ts", EstimatedMs: 20000},
			{File: "poison.spec.ts", EstimatedMs: 10000},
		},
	})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	// Worker 1 leases heavy.spec.ts and crashes (never calls Complete).
	l1, err := store.Lease("run-crash", LeaseRequest{WorkerID: "shard-1", MaxBatchSize: 1})
	if err != nil || len(l1.Specs) != 1 || l1.Specs[0].File != "heavy.spec.ts" {
		t.Fatalf("unexpected lease 1: %+v err=%v", l1, err)
	}

	// Worker 2 takes poison.spec.ts and also crashes.
	l2, err := store.Lease("run-crash", LeaseRequest{WorkerID: "shard-2", MaxBatchSize: 1})
	if err != nil || len(l2.Specs) != 1 || l2.Specs[0].File != "poison.spec.ts" {
		t.Fatalf("unexpected lease 2: %+v err=%v", l2, err)
	}

	// While leases are active, Worker 3 gets RetryAfterMs (Done=false) so tail crash recovery stays alive.
	lWait, err := store.Lease("run-crash", LeaseRequest{WorkerID: "shard-3"})
	if err != nil || lWait.Done || len(lWait.Specs) != 0 || lWait.RetryAfterMs <= 0 {
		t.Fatalf("expected wait response while leases in-flight, got %+v err=%v", lWait, err)
	}

	// Advance clock past TTL (31s): both leases must be reclaimed!
	now = now.Add(31 * time.Second)
	l3, err := store.Lease("run-crash", LeaseRequest{WorkerID: "shard-3", MaxBatchSize: 1})
	if err != nil || len(l3.Specs) != 1 || l3.Specs[0].File != "heavy.spec.ts" || l3.Specs[0].Attempt != 2 {
		t.Fatalf("expected reclaimed heavy.spec.ts attempt 2, got %+v err=%v", l3, err)
	}

	// Worker 3 completes heavy.spec.ts; stale Worker 1 completion must be ignored!
	stale, err := store.Complete("run-crash", CompleteRequest{
		LeaseID:  l1.LeaseID,
		WorkerID: "shard-1",
		Results:  []SpecResultInput{{File: "heavy.spec.ts", Status: "failed", DurationMs: 999}},
	})
	if err != nil || stale.Ignored != 1 || stale.Accepted != 0 {
		t.Fatalf("expected stale completion ignored, got %+v err=%v", stale, err)
	}

	okComp, err := store.Complete("run-crash", CompleteRequest{
		LeaseID:  l3.LeaseID,
		WorkerID: "shard-3",
		Results:  []SpecResultInput{{File: "heavy.spec.ts", Status: "passed", DurationMs: 18500}},
	})
	if err != nil || okComp.Accepted != 1 {
		t.Fatalf("expected shard-3 completion accepted, got %+v err=%v", okComp, err)
	}

	// Worker 3 leases poison.spec.ts (attempt 2) and crashes again -> exceeds MaxAttempts=2 -> fails permanently!
	l4, err := store.Lease("run-crash", LeaseRequest{WorkerID: "shard-3", MaxBatchSize: 1})
	if err != nil || len(l4.Specs) != 1 || l4.Specs[0].File != "poison.spec.ts" || l4.Specs[0].Attempt != 2 {
		t.Fatalf("expected poison.spec.ts attempt 2, got %+v err=%v", l4, err)
	}

	now = now.Add(31 * time.Second)
	lDone, err := store.Lease("run-crash", LeaseRequest{WorkerID: "shard-3"})
	if err != nil || !lDone.Done {
		t.Fatalf("expected run done after poison spec hit max attempts, got %+v err=%v", lDone, err)
	}

	sum, err := store.Summary("run-crash")
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if sum.PassedSpecs != 1 || sum.FailedSpecs != 1 || sum.ReclaimedLeases != 3 {
		t.Fatalf("unexpected crash recovery summary: %+v", sum)
	}
}

func TestSystemicFailFastCircuitBreaker(t *testing.T) {
	store, err := NewStore(StoreConfig{
		FailFastThreshold: 3,
		FailFastMinShards: 2,
	})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	specs := []RunSpecInput{
		{File: "s1.spec.ts", EstimatedMs: 15000},
		{File: "s2.spec.ts", EstimatedMs: 14000},
		{File: "z-quarantined.spec.ts", EstimatedMs: 13000, Quarantined: true},
		{File: "s3.spec.ts", EstimatedMs: 12000},
		{File: "s4.spec.ts", EstimatedMs: 11000},
		{File: "s5.spec.ts", EstimatedMs: 10000},
	}
	_, err = store.CreateRun(CreateRunRequest{
		RunID:        "run-cb",
		Specs:        specs,
		ShardTotal:   3,
		MaxBatchSize: 1,
	})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	// Failure 1 (s1) & 2 (s2) on shard-1 with same systemic DB error (different ports/UUIDs).
	l1, _ := store.Lease("run-cb", LeaseRequest{WorkerID: "shard-1", MaxBatchSize: 1})
	c1, _ := store.Complete("run-cb", CompleteRequest{
		LeaseID:  l1.LeaseID,
		WorkerID: "shard-1",
		Results: []SpecResultInput{{
			File:         l1.Specs[0].File,
			Status:       "failed",
			DurationMs:   2000,
			ErrorMessage: "Error: connect ECONNREFUSED 127.0.0.1:5432 req 11111111-2222-3333-4444-555555555555",
		}},
	})
	if c1.Halted {
		t.Fatalf("should not halt after 1 failure")
	}

	l2, _ := store.Lease("run-cb", LeaseRequest{WorkerID: "shard-1", MaxBatchSize: 1})
	c2, _ := store.Complete("run-cb", CompleteRequest{
		LeaseID:  l2.LeaseID,
		WorkerID: "shard-1",
		Results: []SpecResultInput{{
			File:         l2.Specs[0].File,
			Status:       "failed",
			DurationMs:   2100,
			ErrorMessage: "Error: connect ECONNREFUSED 127.0.0.1:5433 req aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
		}},
	})
	if c2.Halted {
		t.Fatalf("should not halt after 2 failures on 1 shard")
	}

	// Quarantined failure (z-quarantined.spec.ts) on shard-2 must NOT trip circuit breaker!
	l3, _ := store.Lease("run-cb", LeaseRequest{WorkerID: "shard-2", MaxBatchSize: 1})
	if l3.Specs[0].File != "z-quarantined.spec.ts" {
		t.Fatalf("expected z-quarantined.spec.ts next, got %s", l3.Specs[0].File)
	}
	c3, _ := store.Complete("run-cb", CompleteRequest{
		LeaseID:  l3.LeaseID,
		WorkerID: "shard-2",
		Results: []SpecResultInput{{
			File:         l3.Specs[0].File,
			Status:       "failed",
			DurationMs:   2100,
			ErrorMessage: "Error: connect ECONNREFUSED 127.0.0.1:5432",
		}},
	})
	if c3.Halted {
		t.Fatalf("quarantined spec must not trip fail-fast circuit breaker")
	}

	// 3rd distinct non-quarantined spec (s3) fails on shard-2 -> >=3 specs across >=2 shards -> TRIP!
	l4, _ := store.Lease("run-cb", LeaseRequest{WorkerID: "shard-2", MaxBatchSize: 1})
	c4, _ := store.Complete("run-cb", CompleteRequest{
		LeaseID:  l4.LeaseID,
		WorkerID: "shard-2",
		Results: []SpecResultInput{{
			File:         l4.Specs[0].File,
			Status:       "failed",
			DurationMs:   2200,
			ErrorMessage: "Error: connect ECONNREFUSED 127.0.0.1:5439",
		}},
	})
	if !c4.Halted {
		t.Fatalf("expected circuit breaker to trip after 3 distinct specs across 2 shards (spec=%s)", l4.Specs[0].File)
	}

	// Subsequent lease on shard-3 must immediately halt without leasing remaining specs.
	l5, err := store.Lease("run-cb", LeaseRequest{WorkerID: "shard-3"})
	if err != nil {
		t.Fatalf("Lease after halt: %v", err)
	}
	if !l5.Halted || !l5.Done || len(l5.Specs) != 0 {
		t.Fatalf("expected halted/done empty lease, got %+v", l5)
	}
}

func TestPartialBatchReleaseOnMaxFailures(t *testing.T) {
	store, _ := NewStore(StoreConfig{})
	_, _ = store.CreateRun(CreateRunRequest{
		RunID:        "run-partial",
		ShardTotal:   1,
		MaxBatchSize: 3,
		Specs: []RunSpecInput{
			{File: "a.spec.ts", EstimatedMs: 5000},
			{File: "b.spec.ts", EstimatedMs: 5000},
			{File: "c.spec.ts", EstimatedMs: 5000},
		},
	})

	l1, _ := store.Lease("run-partial", LeaseRequest{WorkerID: "shard-1", MaxBatchSize: 3})
	if len(l1.Specs) != 3 {
		t.Fatalf("expected 3 leased specs, got %d", len(l1.Specs))
	}

	// Simulate Playwright aborting after a.spec.ts failed (maxFailures: 1), omitting b and c.
	comp, err := store.Complete("run-partial", CompleteRequest{
		LeaseID:  l1.LeaseID,
		WorkerID: "shard-1",
		Results:  []SpecResultInput{{File: "a.spec.ts", Status: "failed", DurationMs: 3000, ErrorMessage: "boom"}},
	})
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if comp.Accepted != 1 || comp.Released != 2 {
		t.Fatalf("expected 1 accepted & 2 released, got %+v", comp)
	}

	// Another worker should immediately be able to lease the 2 released specs with Attempt == 1.
	l2, _ := store.Lease("run-partial", LeaseRequest{WorkerID: "shard-2", MaxBatchSize: 2})
	if len(l2.Specs) == 0 || l2.Specs[0].Attempt != 1 {
		t.Fatalf("expected released spec immediately re-leasable at attempt 1, got %+v", l2)
	}
}

func TestHTTPBrokerConcurrencyAndPersistenceReload(t *testing.T) {
	dir := t.TempDir()
	stateFile := filepath.Join(dir, "state.json")
	timingsFile := filepath.Join(dir, "timings.json")

	store, err := NewStore(StoreConfig{
		StateFile:   stateFile,
		TimingsFile: timingsFile,
	})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	client := &Client{
		BaseURL: "http://broker.local",
		HTTPClient: &http.Client{
			Transport: handlerTransport{handler: NewHandler(store)},
		},
	}
	ctx := context.Background()

	specs := make([]RunSpecInput, 24)
	for i := range specs {
		specs[i] = RunSpecInput{
			File:        fmt.Sprintf("suite/spec-%02d.spec.ts", i),
			Project:     "ui",
			EstimatedMs: int64(2000 + i*500),
		}
	}

	// Concurrent idempotent CreateRun from 4 shards.
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			_, err := client.CreateRun(ctx, CreateRunRequest{
				RunID:        "gha-999-1",
				Project:      "ui",
				Specs:        specs,
				ShardTotal:   4,
				MaxBatchSize: 3,
			})
			if err != nil {
				t.Errorf("worker %d CreateRun: %v", id, err)
			}
		}(w)
	}
	wg.Wait()

	// 4 concurrent workers drain all 24 specs -> every spec executed exactly once.
	executed := make(map[string]int)
	var mu sync.Mutex
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			wid := fmt.Sprintf("shard-%d", id+1)
			for {
				lease, err := client.Lease(ctx, "gha-999-1", LeaseRequest{WorkerID: wid})
				if err != nil {
					t.Errorf("%s Lease: %v", wid, err)
					return
				}
				if lease.Done {
					return
				}
				if len(lease.Specs) == 0 {
					time.Sleep(5 * time.Millisecond)
					continue
				}
				var results []SpecResultInput
				for _, sp := range lease.Specs {
					mu.Lock()
					executed[sp.File]++
					mu.Unlock()
					results = append(results, SpecResultInput{
						File:       sp.File,
						Project:    sp.Project,
						Status:     "passed",
						DurationMs: sp.EstimatedMs + 100,
					})
				}
				if _, err := client.Complete(ctx, "gha-999-1", CompleteRequest{
					LeaseID:         lease.LeaseID,
					WorkerID:        wid,
					Results:         results,
					BatchWallMs:     1000,
					StatsDurationMs: 800,
					SpawnOverheadMs: 200,
				}); err != nil {
					t.Errorf("%s Complete: %v", wid, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	if len(executed) != 24 {
		t.Fatalf("expected 24 unique specs executed, got %d", len(executed))
	}
	for f, c := range executed {
		if c != 1 {
			t.Fatalf("spec %s executed %d times (want 1)", f, c)
		}
	}

	sum, err := client.Summary(ctx, "gha-999-1")
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if sum.Status != "completed" || sum.PassedSpecs != 24 || sum.PendingSpecs != 0 {
		t.Fatalf("unexpected summary: %+v", sum)
	}

	// Reload from disk into a fresh Store and verify runs + EWMA timings survived restart.
	reloaded, err := NewStore(StoreConfig{
		StateFile:   stateFile,
		TimingsFile: timingsFile,
	})
	if err != nil {
		t.Fatalf("reload NewStore: %v", err)
	}
	sum2, err := reloaded.Summary("gha-999-1")
	if err != nil || sum2.PassedSpecs != 24 {
		t.Fatalf("reloaded summary mismatch: %+v err=%v", sum2, err)
	}
	snap := reloaded.TimingsSnapshot()
	if len(snap.Specs) < 24 {
		t.Fatalf("expected >=24 EWMA timing entries after reload, got %d", len(snap.Specs))
	}
}

func TestBearerAuthMiddleware(t *testing.T) {
	store, err := NewStore(StoreConfig{})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	handler := NewHandlerWithAuth(store, "super-secret-token")

	// /healthz must remain accessible without auth for GCP health checks.
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected /healthz 200 without auth, got %d", rec.Code)
	}

	// Unauthenticated client must get 401 on /v1/timings.
	unauthClient := &Client{
		BaseURL:    "https://broker.local",
		HTTPClient: &http.Client{Transport: handlerTransport{handler: handler}},
	}
	if _, err := unauthClient.GetTimings(context.Background()); err == nil || !containsSubstring(err.Error(), "401") {
		t.Fatalf("expected 401 error without token, got %v", err)
	}

	// Refuses to send bearer token over cleartext http:// to non-loopback host by default.
	cleartextClient := &Client{
		BaseURL:    "http://broker.example:8080",
		AuthToken:  "super-secret-token",
		HTTPClient: &http.Client{Transport: handlerTransport{handler: handler}},
	}
	if _, err := cleartextClient.GetTimings(context.Background()); err == nil || !containsSubstring(err.Error(), "insecure") {
		t.Fatalf("expected insecure transport refusal for http:// non-loopback, got %v", err)
	}

	// Refuses HTTPS -> HTTP downgrade redirect when sending bearer token.
	redirectHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://broker.example/v1/timings", http.StatusFound)
	})
	redirectClient := &Client{
		BaseURL:    "https://broker.example",
		AuthToken:  "super-secret-token",
		HTTPClient: &http.Client{Transport: handlerTransport{handler: redirectHandler}},
	}
	if _, err := redirectClient.GetTimings(context.Background()); err == nil || !containsSubstring(err.Error(), "redirect") {
		t.Fatalf("expected HTTPS->HTTP redirect refusal, got %v", err)
	}

	// Wrong token over HTTPS must get 401.
	badClient := &Client{
		BaseURL:    "https://broker.local",
		AuthToken:  "wrong-token",
		HTTPClient: &http.Client{Transport: handlerTransport{handler: handler}},
	}
	if _, err := badClient.GetTimings(context.Background()); err == nil || !containsSubstring(err.Error(), "401") {
		t.Fatalf("expected 401 error with wrong token, got %v", err)
	}

	// Valid token succeeds over HTTPS and loopback HTTP.
	for _, baseURL := range []string{"https://broker.local", "http://127.0.0.1:8080", "http://localhost:8080"} {
		okClient := &Client{
			BaseURL:    baseURL,
			AuthToken:  "super-secret-token",
			HTTPClient: &http.Client{Transport: handlerTransport{handler: handler}},
		}
		if _, err := okClient.GetTimings(context.Background()); err != nil {
			t.Fatalf("expected authorized GetTimings to succeed for %s, got %v", baseURL, err)
		}
	}
}

func containsSubstring(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexString(s, sub) >= 0)
}

func indexString(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
