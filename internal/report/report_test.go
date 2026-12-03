package report

import (
	"archive/zip"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeMiniTraceZip(t *testing.T, zipPath string) {
	t.Helper()
	f, err := os.Create(zipPath)
	if err != nil {
		t.Fatalf("create zip: %v", err)
	}
	zw := zip.NewWriter(f)
	tw, _ := zw.Create("trace.trace")
	_, _ = tw.Write([]byte(strings.Join([]string{
		`{"type":"context-options","browserName":"chromium","title":"upload fails"}`,
		`{"type":"before","callId":"c1","startTime":10,"apiName":"locator.click","title":"Click Upload"}`,
		`{"type":"after","callId":"c1","endTime":5010,"error":{"name":"TimeoutError","message":"locator.click: Timeout 5000ms exceeded"}}`,
		`{"type":"console","messageType":"error","text":"Uncaught Error: upload failed"}`,
	}, "\n") + "\n"))
	nw, _ := zw.Create("trace.network")
	_, _ = nw.Write([]byte(`{"type":"resource-snapshot","snapshot":{"time":90,"request":{"method":"POST","url":"http://localhost:3000/api/upload"},"response":{"status":500,"content":{"mimeType":"application/json","text":"{\"error\":\"disk full\"}"}}}}` + "\n"))
	_ = zw.Close()
	_ = f.Close()
}

func TestAggregateReportsAndRenderPRMarkdown(t *testing.T) {
	dir := t.TempDir()
	traceZip := filepath.Join(dir, "upload-trace.zip")
	writeMiniTraceZip(t, traceZip)

	shard1 := filepath.Join(dir, "shard-1.json")
	shard2 := filepath.Join(dir, "shard-2.json")

	// Shard 1 has a failing test with trace.zip + shared dependency project pass.
	s1JSON := `{
		"config": {
			"rootDir": "/repo/tests",
			"projects": [
				{"name": "setup"},
				{"name": "ui", "dependencies": ["setup"]}
			]
		},
		"stats": {"duration": 62000},
		"suites": [
			{"title": "setup.ts", "file": "setup.ts", "specs": [{"title": "seed db", "file": "setup.ts", "tests": [{"projectName": "setup", "status": "expected", "results": [{"status": "passed", "duration": 2000}]}]}]},
			{"title": "upload.spec.ts", "file": "upload.spec.ts", "specs": [{"title": "uploads PDF", "file": "upload.spec.ts", "line": 31, "tests": [{"projectName": "ui", "status": "unexpected", "results": [{"status": "failed", "duration": 15000, "retry": 1, "error": {"message": "Timeout 5000ms exceeded"}, "attachments": [{"name": "trace", "contentType": "application/zip", "path": "` + filepath.ToSlash(traceZip) + `"}]}]}]}]}
		]
	}`

	// Shard 2 has a flaky test + duplicate setup pass (should be deduped!).
	s2JSON := `{
		"config": {
			"rootDir": "/repo/tests",
			"projects": [
				{"name": "setup"},
				{"name": "ui", "dependencies": ["setup"]}
			]
		},
		"stats": {"duration": 58000},
		"suites": [
			{"title": "setup.ts", "file": "setup.ts", "specs": [{"title": "seed db", "file": "setup.ts", "tests": [{"projectName": "setup", "status": "expected", "results": [{"status": "passed", "duration": 2000}]}]}]},
			{"title": "sign.spec.ts", "file": "sign.spec.ts", "specs": [{"title": "signs PDF", "file": "sign.spec.ts", "line": 12, "tests": [{"projectName": "ui", "status": "flaky", "results": [{"status": "failed", "duration": 6000, "retry": 0}, {"status": "passed", "duration": 4000, "retry": 1}]}]}]}
		]
	}`

	if err := os.WriteFile(shard1, []byte(s1JSON), 0o644); err != nil {
		t.Fatalf("write shard1: %v", err)
	}
	if err := os.WriteFile(shard2, []byte(s2JSON), 0o644); err != nil {
		t.Fatalf("write shard2: %v", err)
	}

	agg, err := Aggregate(AggregateOptions{
		ReportPaths: []string{shard1, shard2},
	})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}

	// Setup should be counted once (deduped), plus 1 failure + 1 flaky = 3 total tests.
	if agg.PassedTests != 1 || agg.FailedTests != 1 || agg.FlakyTests != 1 || agg.Status != "failed" {
		t.Fatalf("unexpected counts: passed=%d failed=%d flaky=%d status=%s", agg.PassedTests, agg.FailedTests, agg.FlakyTests, agg.Status)
	}
	if len(agg.Failures) != 1 || !agg.Failures[0].TraceParsed {
		t.Fatalf("expected 1 parsed trace failure, got %+v", agg.Failures)
	}
	if agg.ShardSkew == nil || agg.ShardSkew.ShardTotal != 2 {
		t.Fatalf("expected shard skew metrics for 2 shards")
	}

	md := RenderPRMarkdown(agg, AggregateOptions{})
	for _, want := range []string{
		DefaultMarker,
		"FAILED",
		"Shard Balance (2 shards)",
		"upload.spec.ts:31",
		"Click Upload",
		"POST http://localhost:3000/api/upload",
		"disk full",
		"Flaky Tests (1 passed on retry)",
		"sign.spec.ts:12",
	} {
		if !strings.Contains(md, want) {
			t.Fatalf("rendered PR markdown missing %q:\n%s", want, md)
		}
	}
}

type handlerRoundTripper struct {
	handler http.Handler
}

func (h handlerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	return rec.Result(), nil
}

func TestUpsertPRCommentCreateAndUpdate(t *testing.T) {
	var comments []map[string]any
	var postCount, patchCount int

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/issues/42/comments"):
			_ = json.NewEncoder(w).Encode(comments)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/issues/42/comments"):
			postCount++
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			c := map[string]any{"id": int64(101), "body": body["body"], "html_url": "https://github.com/org/repo/pull/42#issuecomment-101"}
			comments = append(comments, c)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(c)
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/issues/comments/101"):
			patchCount++
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			comments[0]["body"] = body["body"]
			_ = json.NewEncoder(w).Encode(comments[0])
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	cfg := GitHubCommentConfig{
		Token:      "test-token",
		Repo:       "org/repo",
		PRNumber:   42,
		APIBaseURL: "https://api.github.local",
		HTTPClient: &http.Client{Transport: handlerRoundTripper{handler: handler}},
	}

	// First call creates comment.
	r1, err := UpsertPRComment(context.Background(), cfg, DefaultMarker+"\nRun 1")
	if err != nil || r1.Updated || r1.ID != 101 || postCount != 1 {
		t.Fatalf("first upsert failed: res=%+v err=%v postCount=%d", r1, err, postCount)
	}

	// Second call finds marker and patches comment 101 in-place.
	r2, err := UpsertPRComment(context.Background(), cfg, DefaultMarker+"\nRun 2")
	if err != nil || !r2.Updated || r2.ID != 101 || patchCount != 1 {
		t.Fatalf("second upsert failed: res=%+v err=%v patchCount=%d", r2, err, patchCount)
	}
}

func TestResolveTracePathCrossRunnerArtifacts(t *testing.T) {
	dir := t.TempDir()
	shard1Trace := filepath.Join(dir, "artifacts", "shard-1", "test-results", "workspaces-onboarding-retry1", "trace.zip")
	if err := os.MkdirAll(filepath.Dir(shard1Trace), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	writeMiniTraceZip(t, shard1Trace)

	// Unique match across artifacts resolves cleanly.
	runnerTracePath := "/home/runner/work/dub/dub/apps/web/test-results/workspaces-onboarding-retry1/trace.zip"
	got := resolveTracePath(runnerTracePath, filepath.Join(dir, "reports"), filepath.Join(dir, "artifacts"))
	if got != shard1Trace {
		t.Fatalf("expected resolved trace %q, got %q", shard1Trace, got)
	}

	// Add a second shard with the same trace slug: report inside shard-2 must resolve shard-2's trace,
	// while an unrelated report directory must reject the ambiguous match.
	shard2Trace := filepath.Join(dir, "artifacts", "shard-2", "test-results", "workspaces-onboarding-retry1", "trace.zip")
	if err := os.MkdirAll(filepath.Dir(shard2Trace), 0o755); err != nil {
		t.Fatalf("mkdir shard2: %v", err)
	}
	writeMiniTraceZip(t, shard2Trace)

	gotScoped := resolveTracePath(runnerTracePath, filepath.Join(dir, "artifacts", "shard-2", "pw-lease-reports"), filepath.Join(dir, "artifacts"))
	if gotScoped != shard2Trace {
		t.Fatalf("expected artifact-scoped match %q, got %q", shard2Trace, gotScoped)
	}

	gotAmbiguous := resolveTracePath(runnerTracePath, filepath.Join(dir, "unrelated-reports"), filepath.Join(dir, "artifacts"))
	if gotAmbiguous != "" {
		t.Fatalf("expected empty result for ambiguous trace match, got %q", gotAmbiguous)
	}
}

func TestAggregateExplicitDependencyProjectsDeduplication(t *testing.T) {
	dir := t.TempDir()
	shard1 := filepath.Join(dir, "shard-1.json")
	shard2 := filepath.Join(dir, "shard-2.json")

	// Simulates Playwright JSONReporter omitting `dependencies` from config.projects.
	s1 := `{"config":{"rootDir":"/repo/tests","projects":[{"name":"workspace-setup"},{"name":"ui"}]},"stats":{"duration":1000},"suites":[{"title":"auth.setup.ts","file":"auth.setup.ts","specs":[{"title":"login","file":"auth.setup.ts","tests":[{"projectName":"workspace-setup","status":"expected","results":[{"status":"passed","duration":500}]}]}]},{"title":"a.spec.ts","file":"a.spec.ts","specs":[{"title":"a","file":"a.spec.ts","tests":[{"projectName":"ui","status":"expected","results":[{"status":"passed","duration":500}]}]}]}]}`
	s2 := `{"config":{"rootDir":"/repo/tests","projects":[{"name":"workspace-setup"},{"name":"ui"}]},"stats":{"duration":1000},"suites":[{"title":"auth.setup.ts","file":"auth.setup.ts","specs":[{"title":"login","file":"auth.setup.ts","tests":[{"projectName":"workspace-setup","status":"expected","results":[{"status":"passed","duration":500}]}]}]},{"title":"b.spec.ts","file":"b.spec.ts","specs":[{"title":"b","file":"b.spec.ts","tests":[{"projectName":"ui","status":"expected","results":[{"status":"passed","duration":500}]}]}]}]}`
	_ = os.WriteFile(shard1, []byte(s1), 0o644)
	_ = os.WriteFile(shard2, []byte(s2), 0o644)

	// Without DependencyProjects, setup runs on both shards -> 4 passed.
	aggRaw, err := Aggregate(AggregateOptions{ReportPaths: []string{shard1, shard2}})
	if err != nil || aggRaw.PassedTests != 4 {
		t.Fatalf("expected 4 passed without explicit dependency-projects, got %+v err=%v", aggRaw, err)
	}
	// With DependencyProjects=["workspace-setup"], setup pass is deduplicated -> 3 passed.
	aggDedup, err := Aggregate(AggregateOptions{
		ReportPaths:        []string{shard1, shard2},
		DependencyProjects: []string{"workspace-setup"},
	})
	if err != nil || aggDedup.PassedTests != 3 {
		t.Fatalf("expected 3 passed with DependencyProjects, got %+v err=%v", aggDedup, err)
	}
}
