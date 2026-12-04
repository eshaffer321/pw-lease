package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/eshaffer321/pw-lease/internal/broker"
	"github.com/eshaffer321/pw-lease/internal/timing"
)

type cliHandlerTransport struct {
	handler http.Handler
}

func (c cliHandlerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	c.handler.ServeHTTP(rec, req)
	return rec.Result(), nil
}

func createFakePlaywrightScript(t *testing.T, dir string, traceZip string) string {
	t.Helper()
	scriptPath := filepath.Join(dir, "fake-pw.sh")
	script := `#!/bin/sh
# Supports both --list discovery and executing any subset of specs.
IS_LIST=0
for arg in "$@"; do
  if [ "$arg" = "--list" ]; then
    IS_LIST=1
  fi
done

if [ "$IS_LIST" = "1" ]; then
  cat > "$PLAYWRIGHT_JSON_OUTPUT_NAME" <<'EOF'
{
  "config": {"rootDir": "` + dir + `/tests"},
  "suites": [
    {"title": "slow.spec.ts", "file": "slow.spec.ts", "specs": [{"title": "slow flow", "file": "slow.spec.ts", "tests": [{"projectName": "ui"}]}]},
    {"title": "med.spec.ts", "file": "med.spec.ts", "specs": [{"title": "med flow", "file": "med.spec.ts", "tests": [{"projectName": "ui"}]}]},
    {"title": "fast.spec.ts", "file": "fast.spec.ts", "specs": [{"title": "fast flow", "file": "fast.spec.ts", "tests": [{"projectName": "ui"}]}]},
    {"title": "fail.spec.ts", "file": "fail.spec.ts", "specs": [{"title": "failing flow", "file": "fail.spec.ts", "line": 19, "tests": [{"projectName": "ui"}]}]}
  ]
}
EOF
  exit 0
fi

SUITES=""
EXIT_CODE=0
for arg in "$@"; do
  case "$arg" in
    *slow.spec.ts)
      [ -n "$SUITES" ] && SUITES="$SUITES,"
      SUITES="$SUITES{\"title\":\"slow.spec.ts\",\"file\":\"slow.spec.ts\",\"specs\":[{\"title\":\"slow flow\",\"file\":\"slow.spec.ts\",\"tests\":[{\"projectName\":\"ui\",\"status\":\"expected\",\"results\":[{\"status\":\"passed\",\"duration\":40000,\"retry\":0}]}]}]}"
      ;;
    *med.spec.ts)
      [ -n "$SUITES" ] && SUITES="$SUITES,"
      SUITES="$SUITES{\"title\":\"med.spec.ts\",\"file\":\"med.spec.ts\",\"specs\":[{\"title\":\"med flow\",\"file\":\"med.spec.ts\",\"tests\":[{\"projectName\":\"ui\",\"status\":\"expected\",\"results\":[{\"status\":\"passed\",\"duration\":20000,\"retry\":0}]}]}]}"
      ;;
    *fast.spec.ts)
      [ -n "$SUITES" ] && SUITES="$SUITES,"
      SUITES="$SUITES{\"title\":\"fast.spec.ts\",\"file\":\"fast.spec.ts\",\"specs\":[{\"title\":\"fast flow\",\"file\":\"fast.spec.ts\",\"tests\":[{\"projectName\":\"ui\",\"status\":\"expected\",\"results\":[{\"status\":\"passed\",\"duration\":5000,\"retry\":0}]}]}]}"
      ;;
    *fail.spec.ts)
      EXIT_CODE=1
      [ -n "$SUITES" ] && SUITES="$SUITES,"
      SUITES="$SUITES{\"title\":\"fail.spec.ts\",\"file\":\"fail.spec.ts\",\"specs\":[{\"title\":\"failing flow\",\"file\":\"fail.spec.ts\",\"line\":19,\"tests\":[{\"projectName\":\"ui\",\"status\":\"unexpected\",\"results\":[{\"status\":\"failed\",\"duration\":7000,\"retry\":1,\"error\":{\"message\":\"expect(locator).toBeVisible() failed\"},\"attachments\":[{\"name\":\"trace\",\"contentType\":\"application/zip\",\"path\":\"` + filepath.ToSlash(traceZip) + `\"}]}]}]}]}"
      ;;
  esac
done

cat > "$PLAYWRIGHT_JSON_OUTPUT_NAME" <<EOF
{"config":{"rootDir":"` + dir + `/tests"},"stats":{"duration":1234},"suites":[$SUITES]}
EOF
exit $EXIT_CODE
`
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake-pw.sh: %v", err)
	}
	return scriptPath
}

func createMiniZip(t *testing.T, path string) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create zip: %v", err)
	}
	zw := zip.NewWriter(f)
	tw, _ := zw.Create("trace.trace")
	_, _ = tw.Write([]byte(strings.Join([]string{
		`{"type":"context-options","browserName":"chromium","title":"failing flow"}`,
		`{"type":"before","callId":"c1","startTime":100,"apiName":"locator.click","title":"Click Submit"}`,
		`{"type":"after","callId":"c1","endTime":5100,"error":{"name":"AssertionError","message":"expect(locator).toBeVisible() failed"}}`,
	}, "\n") + "\n"))
	nw, _ := zw.Create("trace.network")
	_, _ = nw.Write([]byte(`{"type":"resource-snapshot","snapshot":{"time":80,"request":{"method":"POST","url":"http://localhost:3000/api/submit"},"response":{"status":503,"content":{"mimeType":"application/json","text":"{\"error\":\"unavailable\"}"}}}}` + "\n"))
	_ = zw.Close()
	_ = f.Close()
}

func TestEndToEndCLIDiscoverSplitRunParseTraceReport(t *testing.T) {
	dir := t.TempDir()
	traceZip := filepath.Join(dir, "trace.zip")
	createMiniZip(t, traceZip)
	fakePW := createFakePlaywrightScript(t, dir, traceZip)

	// 1. Seed timings file so LPT puts slow.spec.ts on shard 1 and med+fast+fail on shard 2.
	timingsFile := filepath.Join(dir, "timings.json")
	ts := timing.NewStore(0.3)
	ts.Record(timing.Observation{File: "slow.spec.ts", Project: "ui", DurationMs: 40000})
	ts.Record(timing.Observation{File: "med.spec.ts", Project: "ui", DurationMs: 20000})
	ts.Record(timing.Observation{File: "fast.spec.ts", Project: "ui", DurationMs: 5000})
	ts.Record(timing.Observation{File: "fail.spec.ts", Project: "ui", DurationMs: 7000})
	if err := ts.SaveFile(timingsFile); err != nil {
		t.Fatalf("SaveFile timings: %v", err)
	}

	// 2. Test `discover`
	manifestFile := filepath.Join(dir, "manifest.json")
	var out, errOut bytes.Buffer
	code := runCLI(context.Background(), []string{
		"discover",
		"--pw-cmd", fakePW,
		"--work-dir", dir,
		"--project", "ui",
		"--out", manifestFile,
	}, &out, &errOut)
	if code != 0 {
		t.Fatalf("discover failed (code %d): %s", code, errOut.String())
	}

	// 3. Test `split --exec` for shard 1/2 (should pass with slow.spec.ts) and shard 2/2 (should fail with fail.spec.ts).
	report1 := filepath.Join(dir, "reports", "split-1.json")
	report2 := filepath.Join(dir, "reports", "split-2.json")

	out.Reset()
	errOut.Reset()
	code = runCLI(context.Background(), []string{
		"split",
		"--shard", "1/2",
		"--manifest", manifestFile,
		"--timings", timingsFile,
		"--pw-cmd", fakePW,
		"--work-dir", dir,
		"--project", "ui",
		"--report-out", report1,
		"--exec",
	}, &out, &errOut)
	if code != 0 {
		t.Fatalf("split shard 1/2 expected exit 0, got %d: %s", code, errOut.String())
	}

	out.Reset()
	errOut.Reset()
	code = runCLI(context.Background(), []string{
		"split",
		"--shard", "2/2",
		"--manifest", manifestFile,
		"--timings", timingsFile,
		"--pw-cmd", fakePW,
		"--work-dir", dir,
		"--project", "ui",
		"--report-out", report2,
		"--exec",
	}, &out, &errOut)
	if code != 1 {
		t.Fatalf("split shard 2/2 expected exit 1 (contains fail.spec.ts), got %d: %s", code, errOut.String())
	}

	// 4. Test `parse-trace <trace.zip>` in both markdown and json formats (<2 KB).
	out.Reset()
	errOut.Reset()
	code = runCLI(context.Background(), []string{
		"parse-trace", traceZip, "--format", "json", "--retries", "1",
	}, &out, &errOut)
	if code != 0 {
		t.Fatalf("parse-trace failed (%d): %s", code, errOut.String())
	}
	if out.Len() > 2048 {
		t.Fatalf("parse-trace json exceeded 2KB: %d", out.Len())
	}

	// 5. Test `broker` + `run --auto-discover` end-to-end!
	store, err := broker.NewStore(broker.StoreConfig{})
	if err != nil {
		t.Fatalf("broker.NewStore: %v", err)
	}
	prevTransport := broker.DefaultTransport
	broker.DefaultTransport = cliHandlerTransport{handler: broker.NewHandler(store)}
	defer func() { broker.DefaultTransport = prevTransport }()
	brokerURL := "http://broker.local"

	runReportDir := filepath.Join(dir, "run-reports")
	out.Reset()
	errOut.Reset()
	code = runCLI(context.Background(), []string{
		"run",
		"--broker", brokerURL,
		"--run-id", "e2e-run-1",
		"--worker-id", "shard-1",
		"--auto-discover",
		"--shard-total", "1",
		"--max-batch-size", "2",
		"--pw-cmd", fakePW,
		"--work-dir", dir,
		"--project", "ui",
		"--report-dir", runReportDir,
	}, &out, &errOut)
	if code != 1 {
		t.Fatalf("run expected exit 1 because fail.spec.ts fails, got %d: %s", code, errOut.String())
	}
	if strings.Contains(errOut.String(), "run auto-register error") || strings.Contains(errOut.String(), "run lease error") {
		t.Fatalf("run hit broker transport error: %s", errOut.String())
	}

	sum, err := store.Summary("e2e-run-1")
	if err != nil {
		t.Fatalf("broker Summary: %v", err)
	}
	if sum.PassedSpecs != 3 || sum.FailedSpecs != 1 || sum.Status != "completed" {
		t.Fatalf("unexpected run summary: %+v", sum)
	}

	// 6. Test `report` aggregating split reports + broker summary into PR Markdown + JSON.
	summaryMD := filepath.Join(dir, "pr-summary.md")
	summaryJSON := filepath.Join(dir, "pr-summary.json")
	out.Reset()
	errOut.Reset()
	code = runCLI(context.Background(), []string{
		"report",
		"--reports", filepath.Join(dir, "reports", "split-*.json"),
		"--broker", brokerURL,
		"--run-id", "e2e-run-1",
		"--out", summaryMD,
		"--json-out", summaryJSON,
	}, &out, &errOut)
	if code != 0 {
		t.Fatalf("report failed (%d): %s", code, errOut.String())
	}

	mdBytes, err := os.ReadFile(summaryMD)
	if err != nil {
		t.Fatalf("read summary.md: %v", err)
	}
	md := string(mdBytes)
	for _, want := range []string{
		"<!-- pw-lease-summary -->",
		"FAILED",
		"fail.spec.ts:19",
		"Click Submit",
		"503",
		"Shard Balance (2 shards)",
		"Broker Telemetry (`e2e-run-1`)",
	} {
		if !strings.Contains(md, want) {
			t.Fatalf("PR summary missing %q:\n%s", want, md)
		}
	}

	var parsedJSON map[string]any
	jb, _ := os.ReadFile(summaryJSON)
	if err := json.Unmarshal(jb, &parsedJSON); err != nil {
		t.Fatalf("invalid summary JSON: %v", err)
	}
	if fmt.Sprint(parsedJSON["failed_tests"]) != "1" || fmt.Sprint(parsedJSON["passed_tests"]) != "3" {
		t.Fatalf("unexpected summary JSON counts: %v", parsedJSON)
	}
}

func TestCLIBearerAuthTokenFlagAndEnv(t *testing.T) {
	dir := t.TempDir()
	traceZip := filepath.Join(dir, "trace.zip")
	createMiniZip(t, traceZip)
	fakePW := createFakePlaywrightScript(t, dir, traceZip)

	store, err := broker.NewStore(broker.StoreConfig{})
	if err != nil {
		t.Fatalf("broker.NewStore: %v", err)
	}
	prevTransport := broker.DefaultTransport
	broker.DefaultTransport = cliHandlerTransport{handler: broker.NewHandlerWithAuth(store, "ci-secret-123")}
	defer func() { broker.DefaultTransport = prevTransport }()

	// Without token, `discover --broker` fails with 401.
	var out, errOut bytes.Buffer
	code := runCLI(context.Background(), []string{
		"discover",
		"--pw-cmd", fakePW,
		"--work-dir", dir,
		"--project", "ui",
		"--broker", "https://broker.local",
		"--run-id", "auth-run-1",
	}, &out, &errOut)
	if code == 0 || !strings.Contains(errOut.String(), "401") {
		t.Fatalf("expected 401 failure without auth token, code=%d stderr=%s", code, errOut.String())
	}

	// With PW_LEASE_TOKEN env var, `discover --broker` succeeds over HTTPS.
	t.Setenv("PW_LEASE_TOKEN", "ci-secret-123")
	out.Reset()
	errOut.Reset()
	code = runCLI(context.Background(), []string{
		"discover",
		"--pw-cmd", fakePW,
		"--work-dir", dir,
		"--project", "ui",
		"--broker", "https://broker.local",
		"--run-id", "auth-run-1",
	}, &out, &errOut)
	if code != 0 {
		t.Fatalf("expected discover with PW_LEASE_TOKEN to succeed, code=%d stderr=%s", code, errOut.String())
	}

	// With explicit --auth-token flag overriding env, `run` executes cleanly.
	t.Setenv("PW_LEASE_TOKEN", "wrong-env-token")
	out.Reset()
	errOut.Reset()
	code = runCLI(context.Background(), []string{
		"run",
		"--broker", "https://broker.local",
		"--auth-token", "ci-secret-123",
		"--run-id", "auth-run-1",
		"--worker-id", "shard-auth",
		"--pw-cmd", fakePW,
		"--work-dir", dir,
		"--project", "ui",
	}, &out, &errOut)
	if code != 1 {
		t.Fatalf("expected run exit 1 (from fail.spec.ts, not auth error), got %d: %s", code, errOut.String())
	}
	if strings.Contains(errOut.String(), "401") {
		t.Fatalf("run hit unexpected 401 with valid --auth-token: %s", errOut.String())
	}
}

func TestCLISplitFrozenRunIDFromGitHubEnv(t *testing.T) {
	dir := t.TempDir()
	traceZip := filepath.Join(dir, "trace.zip")
	createMiniZip(t, traceZip)
	fakePW := createFakePlaywrightScript(t, dir, traceZip)

	store, err := broker.NewStore(broker.StoreConfig{})
	if err != nil {
		t.Fatalf("broker.NewStore: %v", err)
	}
	// Seed initial timings: slow=40s, med=20s, fast=5s, fail=7s.
	_, err = store.RecordTimings([]timing.Observation{
		{File: "slow.spec.ts", Project: "ui", DurationMs: 40_000, Status: "passed"},
		{File: "med.spec.ts", Project: "ui", DurationMs: 20_000, Status: "passed"},
		{File: "fast.spec.ts", Project: "ui", DurationMs: 5_000, Status: "passed"},
		{File: "fail.spec.ts", Project: "ui", DurationMs: 7_000, Status: "passed"},
	})
	if err != nil {
		t.Fatalf("RecordTimings: %v", err)
	}

	prevTransport := broker.DefaultTransport
	broker.DefaultTransport = cliHandlerTransport{handler: broker.NewHandler(store)}
	defer func() { broker.DefaultTransport = prevTransport }()

	t.Setenv("GITHUB_RUN_ID", "47299999")
	t.Setenv("GITHUB_RUN_ATTEMPT", "1")

	var out1, err1 bytes.Buffer
	code := runCLI(context.Background(), []string{
		"split",
		"--shard", "1/2",
		"--broker", "http://broker.local",
		"--pw-cmd", fakePW,
		"--work-dir", dir,
		"--project", "ui",
	}, &out1, &err1)
	if code != 0 {
		t.Fatalf("split 1/2 failed (%d): %s", code, err1.String())
	}

	// Mutate live timings dramatically before shard 2/2 runs.
	_, err = store.RecordTimings([]timing.Observation{
		{File: "fast.spec.ts", Project: "ui", DurationMs: 90_000, Status: "passed"},
		{File: "slow.spec.ts", Project: "ui", DurationMs: 1_000, Status: "passed"},
	})
	if err != nil {
		t.Fatalf("RecordTimings mid-run: %v", err)
	}

	var out2, err2 bytes.Buffer
	code = runCLI(context.Background(), []string{
		"split",
		"--shard", "2/2",
		"--broker", "http://broker.local",
		"--pw-cmd", fakePW,
		"--work-dir", dir,
		"--project", "ui",
	}, &out2, &err2)
	if code != 0 {
		t.Fatalf("split 2/2 failed (%d): %s", code, err2.String())
	}

	seen := make(map[string]int)
	for _, line := range append(strings.Fields(out1.String()), strings.Fields(out2.String())...) {
		seen[line]++
	}
	if len(seen) != 4 {
		t.Fatalf("expected 4 unique specs across shards 1/2 + 2/2, got %v (shard1=%q shard2=%q)", seen, out1.String(), out2.String())
	}
	for spec, count := range seen {
		if count != 1 {
			t.Fatalf("spec %s assigned %d times across frozen split shards", spec, count)
		}
	}
}

func TestCLIReportUpdateTimings(t *testing.T) {
	dir := t.TempDir()
	reportsDir := filepath.Join(dir, "reports")
	if err := os.MkdirAll(reportsDir, 0o755); err != nil {
		t.Fatalf("mkdir reports: %v", err)
	}

	rep1 := filepath.Join(reportsDir, "shard-1.json")
	rep2 := filepath.Join(reportsDir, "shard-2.json")
	if err := os.WriteFile(rep1, []byte(`{
  "config": {"rootDir": "/repo/tests"},
  "stats": {"duration": 40000},
  "suites": [
    {"title": "slow.spec.ts", "file": "slow.spec.ts", "specs": [{"title": "slow flow", "file": "slow.spec.ts", "tests": [{"projectName": "ui", "status": "expected", "results": [{"status": "passed", "duration": 40000, "retry": 0}]}]}]}
  ]
}`), 0o644); err != nil {
		t.Fatalf("write rep1: %v", err)
	}
	if err := os.WriteFile(rep2, []byte(`{
  "config": {"rootDir": "/repo/tests"},
  "stats": {"duration": 25000},
  "suites": [
    {"title": "fast.spec.ts", "file": "fast.spec.ts", "specs": [{"title": "fast flow", "file": "fast.spec.ts", "tests": [{"projectName": "ui", "status": "expected", "results": [{"status": "passed", "duration": 5000, "retry": 0}]}]}]},
    {"title": "med.spec.ts", "file": "med.spec.ts", "specs": [{"title": "med flow", "file": "med.spec.ts", "tests": [{"projectName": "ui", "status": "flaky", "results": [{"status": "failed", "duration": 10000, "retry": 0}, {"status": "passed", "duration": 10000, "retry": 1}]}]}]}
  ]
}`), 0o644); err != nil {
		t.Fatalf("write rep2: %v", err)
	}

	// 1. Seed pre-existing timings file with slow.spec.ts (20s) + an unrelated spec to verify merge & EWMA update.
	timingsPath := filepath.Join(dir, "cache", "timings.json")
	seed := timing.NewStore(0.3)
	seed.Record(timing.Observation{File: "slow.spec.ts", Project: "ui", DurationMs: 20_000, Status: "passed"})
	seed.Record(timing.Observation{File: "legacy.spec.ts", Project: "ui", DurationMs: 12_000, Status: "passed"})
	if err := seed.SaveFile(timingsPath); err != nil {
		t.Fatalf("seed SaveFile: %v", err)
	}

	var out, errOut bytes.Buffer
	code := runCLI(context.Background(), []string{
		"report",
		"--reports", filepath.Join(reportsDir, "shard-*.json"),
		"--update-timings", timingsPath,
		"--alpha", "0.3",
	}, &out, &errOut)
	if code != 0 {
		t.Fatalf("report --update-timings failed (%d): %s", code, errOut.String())
	}

	reloaded, err := timing.LoadFile(timingsPath, 0.3)
	if err != nil {
		t.Fatalf("LoadFile updated timings: %v", err)
	}
	snap := reloaded.Snapshot()

	// slow.spec.ts: 0.3*40000 + 0.7*20000 = 26000ms, 2 samples.
	slowKey := timing.TimingKey("ui", "slow.spec.ts")
	slow, ok := snap.Specs[slowKey]
	if !ok || slow.Samples != 2 || int64(slow.EWMAMs) != 26_000 {
		t.Fatalf("expected slow.spec.ts EWMA=26000 samples=2, got %+v (ok=%v)", slow, ok)
	}
	// fast.spec.ts & med.spec.ts added from shard-2.json.
	fast, ok := snap.Specs[timing.TimingKey("ui", "fast.spec.ts")]
	if !ok || fast.Samples != 1 || int64(fast.EWMAMs) != 5_000 {
		t.Fatalf("expected fast.spec.ts EWMA=5000 samples=1, got %+v (ok=%v)", fast, ok)
	}
	med, ok := snap.Specs[timing.TimingKey("ui", "med.spec.ts")]
	if !ok || med.Samples != 1 || med.FlakyRuns != 1 || int64(med.EWMAMs) != 20_000 {
		t.Fatalf("expected med.spec.ts EWMA=20000 flaky=1, got %+v (ok=%v)", med, ok)
	}
	// legacy.spec.ts preserved.
	if _, ok := snap.Specs[timing.TimingKey("ui", "legacy.spec.ts")]; !ok {
		t.Fatalf("expected pre-existing legacy.spec.ts to be preserved")
	}

	// 2. Also verify creating a brand-new timings file when the path does not yet exist.
	freshPath := filepath.Join(dir, "new-dir", "timings.json")
	out.Reset()
	errOut.Reset()
	code = runCLI(context.Background(), []string{
		"report",
		"--reports", filepath.Join(reportsDir, "shard-*.json"),
		"--update-timings", freshPath,
	}, &out, &errOut)
	if code != 0 {
		t.Fatalf("report --update-timings (new file) failed (%d): %s", code, errOut.String())
	}
	fresh, err := timing.LoadFile(freshPath, 0.3)
	if err != nil {
		t.Fatalf("LoadFile fresh timings: %v", err)
	}
	if len(fresh.Snapshot().Specs) != 3 {
		t.Fatalf("expected 3 specs in fresh timings file, got %d", len(fresh.Snapshot().Specs))
	}
}
