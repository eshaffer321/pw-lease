package pw

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestExtractManifestAndDependencies(t *testing.T) {
	// Simulates dubinc/dub chained project dependencies:
	// workspace-setup -> workspaces -> chromium-workspace
	raw := `{
		"config": {
			"rootDir": "/repo/apps/web/tests",
			"projects": [
				{"id": "workspace-setup", "name": "workspace-setup", "testDir": "/repo/apps/web/tests"},
				{"id": "workspaces", "name": "workspaces", "testDir": "/repo/apps/web/tests", "dependencies": ["workspace-setup"]},
				{"id": "chromium-workspace", "name": "chromium-workspace", "testDir": "/repo/apps/web/tests", "dependencies": ["workspaces"]}
			]
		},
		"suites": [
			{
				"title": "workspace.setup.ts",
				"file": "workspace.setup.ts",
				"specs": [
					{"title": "create workspace", "file": "workspace.setup.ts", "tests": [{"projectName": "workspace-setup"}]}
				]
			},
			{
				"title": "links/create.spec.ts",
				"file": "links/create.spec.ts",
				"specs": [
					{"title": "creates link", "file": "links/create.spec.ts", "tests": [{"projectName": "chromium-workspace"}]},
					{"title": "edits link", "file": "links/create.spec.ts", "tests": [{"projectName": "chromium-workspace"}]}
				]
			},
			{
				"title": "workspaces/settings.spec.ts",
				"file": "workspaces/settings.spec.ts",
				"specs": [
					{"title": "updates workspace", "file": "workspaces/settings.spec.ts", "tests": [{"projectName": "workspaces"}]}
				]
			}
		]
	}`

	rep, err := ParseJSONReportBytes([]byte("ExperimentalWarning: foo\n" + raw + "\n"))
	if err != nil {
		t.Fatalf("ParseJSONReportBytes failed: %v", err)
	}

	m := ExtractManifest(rep, "/repo/apps/web")
	if m.TotalSpecs != 3 {
		t.Fatalf("expected 3 specs, got %d", m.TotalSpecs)
	}
	if m.TotalTests != 4 {
		t.Fatalf("expected 4 tests, got %d", m.TotalTests)
	}
	if len(m.DependencyProjects) != 2 {
		t.Fatalf("expected 2 dependency projects (workspace-setup, workspaces), got %v", m.DependencyProjects)
	}

	shardable := m.ShardableSpecs(true)
	if len(shardable) != 1 || shardable[0].File != "links/create.spec.ts" {
		t.Fatalf("expected only leaf spec links/create.spec.ts to be shardable, got %+v", shardable)
	}
	if shardable[0].ExecPath != "tests/links/create.spec.ts" {
		t.Fatalf("expected ExecPath tests/links/create.spec.ts, got %q", shardable[0].ExecPath)
	}

	all := m.ShardableSpecs(false)
	if len(all) != 3 {
		t.Fatalf("expected all 3 specs when skipDependencies=false, got %d", len(all))
	}
}

func TestExtractSpecOutcomesRetriesFlakyAndErrors(t *testing.T) {
	// Simulates documenso/documenso ui project with retries: 4, trace: retain-on-failure.
	raw := `{
		"config": {"rootDir": "/repo/packages/app-tests/tests"},
		"stats": {"duration": 22500, "expected": 1, "unexpected": 1, "flaky": 1, "skipped": 0},
		"suites": [
			{
				"title": "documents/sign.spec.ts",
				"file": "documents/sign.spec.ts",
				"suites": [
					{
						"title": "Signing flow",
						"file": "documents/sign.spec.ts",
						"specs": [
							{
								"title": "signs PDF document",
								"file": "documents/sign.spec.ts",
								"line": 42,
								"tests": [
									{
										"projectName": "ui",
										"status": "flaky",
										"results": [
											{
												"status": "failed",
												"duration": 8000,
												"retry": 0,
												"error": {"message": "\u001b[31mTimeoutError: waiting for button\u001b[0m"},
												"attachments": [{"name": "trace", "contentType": "application/zip", "path": "/tmp/retry0/trace.zip"}]
											},
											{
												"status": "passed",
												"duration": 5000,
												"retry": 1
											}
										]
									}
								]
							}
						]
					}
				]
			},
			{
				"title": "documents/upload.spec.ts",
				"file": "documents/upload.spec.ts",
				"specs": [
					{
						"title": "uploads PDF",
						"file": "documents/upload.spec.ts",
						"line": 18,
						"tests": [
							{
								"projectName": "ui",
								"status": "unexpected",
								"results": [
									{
										"status": "failed",
										"duration": 4500,
										"retry": 0,
										"error": {"message": "Error: connect ECONNREFUSED 127.0.0.1:3000"},
										"attachments": [{"name": "trace", "contentType": "application/zip", "path": "/tmp/upload0/trace.zip"}]
									},
									{
										"status": "failed",
										"duration": 4700,
										"retry": 1,
										"error": {"message": "Error: connect ECONNREFUSED 127.0.0.1:3001", "location": {"file": "documents/upload.spec.ts", "line": 25}},
										"attachments": [{"name": "trace", "contentType": "application/zip", "path": "/tmp/upload1/trace.zip"}]
									}
								]
							}
						]
					}
				]
			}
		]
	}`

	rep, err := ParseJSONReportBytes([]byte(raw))
	if err != nil {
		t.Fatalf("ParseJSONReportBytes: %v", err)
	}
	outcomes := ExtractSpecOutcomes(rep)
	if len(outcomes) != 2 {
		t.Fatalf("expected 2 spec outcomes, got %d", len(outcomes))
	}

	sign := outcomes[0]
	if sign.File != "documents/sign.spec.ts" || sign.Status != "flaky" || sign.DurationMs != 13000 || sign.RetryCount != 1 {
		t.Fatalf("unexpected sign outcome: %+v", sign)
	}
	if len(sign.FlakyTests) != 1 || sign.FlakyTests[0].Title != "Signing flow › signs PDF document" {
		t.Fatalf("unexpected flaky tests: %+v", sign.FlakyTests)
	}

	upload := outcomes[1]
	if upload.File != "documents/upload.spec.ts" || upload.Status != "failed" || upload.DurationMs != 9200 || upload.RetryCount != 1 {
		t.Fatalf("unexpected upload outcome: %+v", upload)
	}
	if len(upload.Failures) != 1 || upload.Failures[0].Line != 25 || upload.Failures[0].TracePath != "/tmp/upload1/trace.zip" {
		t.Fatalf("unexpected failures: %+v", upload.Failures)
	}
}

func TestErrorSignatureNormalizesDynamicTokens(t *testing.T) {
	sig1 := ErrorSignature("\x1b[31mError: connect ECONNREFUSED 127.0.0.1:3000 request 550e8400-e29b-41d4-a716-446655440000 after 5012ms\x1b[0m")
	sig2 := ErrorSignature("page.goto: net::ERR_CONNECTION_REFUSED at http://localhost:8888/documents")
	if sig1 == "" || sig1 != sig2 {
		t.Fatalf("expected identical systemic connection_refused signatures, got %q vs %q", sig1, sig2)
	}

	// Non-systemic errors with dynamic URLs, UUIDs, and durations still normalize cleanly.
	gen1 := ErrorSignature("Error: API failed at http://localhost:3000/api/doc/123 req 550e8400-e29b-41d4-a716-446655440000 after 5012ms")
	gen2 := ErrorSignature("Error: API failed at http://localhost:8888/api/doc/999 req 11111111-2222-3333-4444-555555555555 after 4990ms")
	if gen1 == "" || gen1 != gen2 {
		t.Fatalf("expected identical normalized generic signatures, got %q vs %q", gen1, gen2)
	}

	sig3 := ErrorSignature("Error: expect(locator).toBeVisible() failed")
	if sig3 == sig1 || sig3 == gen1 {
		t.Fatalf("distinct errors must produce different signatures")
	}
}

func TestDiscoverAndRunSpecsPreservesEnv(t *testing.T) {
	dir := t.TempDir()
	fakePW := filepath.Join(dir, "fake-pw.sh")
	script := `#!/bin/sh
if [ "$NODE_OPTIONS" != "--import tsx" ]; then
  echo "missing NODE_OPTIONS" >&2
  exit 2
fi
if [ "$2" = "--list" ]; then
  cat > "$PLAYWRIGHT_JSON_OUTPUT_NAME" <<'EOF'
{"config":{"rootDir":"` + dir + `/tests"},"suites":[{"title":"a.spec.ts","file":"a.spec.ts","specs":[{"title":"t1","file":"a.spec.ts","tests":[{"projectName":"ui"}]}]}]}
EOF
  exit 0
fi
cat > "$PLAYWRIGHT_JSON_OUTPUT_NAME" <<'EOF'
{"config":{"rootDir":"` + dir + `/tests"},"stats":{"duration":120},"suites":[{"title":"a.spec.ts","file":"a.spec.ts","specs":[{"title":"t1","file":"a.spec.ts","tests":[{"projectName":"ui","status":"expected","results":[{"status":"passed","duration":120,"retry":0}]}]}]}]}
EOF
echo "ran args: $*"
exit 0
`
	if err := os.WriteFile(fakePW, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake-pw.sh: %v", err)
	}

	cfg := RunnerConfig{
		CommandPrefix: []string{fakePW},
		WorkDir:       dir,
		Project:       "ui",
		Env:           []string{"NODE_OPTIONS=--import tsx"},
	}

	manifest, _, err := Discover(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Discover failed: %v", err)
	}
	if manifest.TotalSpecs != 1 || manifest.Specs[0].ExecPath != "tests/a.spec.ts" {
		t.Fatalf("unexpected manifest: %+v", manifest)
	}

	reportOut := filepath.Join(dir, "out", "report.json")
	var outBuf strings.Builder
	cfg.Stdout = &outBuf
	res, err := RunSpecs(context.Background(), cfg, []string{"tests/a.spec.ts"}, reportOut)
	if err != nil {
		t.Fatalf("RunSpecs failed: %v", err)
	}
	if res.ExitCode != 0 || len(res.SpecOutcomes) != 1 || res.SpecOutcomes[0].DurationMs != 120 {
		t.Fatalf("unexpected RunResult: %+v", res)
	}
	if !strings.Contains(outBuf.String(), "--reporter=list,json") || !strings.Contains(outBuf.String(), "--project=ui") {
		t.Fatalf("expected reporter and project flags in command output, got %q", outBuf.String())
	}
}

func TestPlaywright152Compatibility(t *testing.T) {
	// Real Playwright v1.52 JSONReporter omits `dependencies` from config.projects
	// and places failing line info in result.errorLocation.
	raw := `{
		"config": {
			"rootDir": "/repo/apps/web/playwright",
			"projects": [
				{"id": "workspace-setup", "name": "workspace-setup", "testDir": "/repo/apps/web/playwright"},
				{"id": "workspaces", "name": "workspaces", "testDir": "/repo/apps/web/playwright/workspaces"},
				{"id": "chromium-workspace", "name": "chromium-workspace", "testDir": "/repo/apps/web/playwright"}
			]
		},
		"stats": {"duration": 15000, "expected": 2, "unexpected": 1, "flaky": 0, "skipped": 0},
		"suites": [
			{
				"title": "workspaces/auth.setup.ts",
				"file": "workspaces/auth.setup.ts",
				"specs": [
					{"title": "sign up new user", "file": "workspaces/auth.setup.ts", "line": 11, "tests": [{"projectName": "workspace-setup", "status": "expected", "results": [{"status": "passed", "duration": 3000}]}]}
				]
			},
			{
				"title": "workspaces/onboarding-dub-links.spec.ts",
				"file": "workspaces/onboarding-dub-links.spec.ts",
				"specs": [
					{"title": "complete workspace onboarding", "file": "workspaces/onboarding-dub-links.spec.ts", "line": 8, "tests": [{"projectName": "workspaces", "status": "unexpected", "results": [{"status": "failed", "duration": 9000, "retry": 1, "error": {"message": "expect(locator).toBeVisible() failed"}, "errorLocation": {"file": "/repo/apps/web/playwright/workspaces/onboarding-dub-links.spec.ts", "line": 44, "column": 5}}]}]}
				]
			}
		]
	}`

	rep, err := ParseJSONReportBytes([]byte(raw))
	if err != nil {
		t.Fatalf("ParseJSONReportBytes: %v", err)
	}

	m := ExtractManifest(rep, "/repo/apps/web")
	// Without explicit dependencies in config.projects, filename conventions alone must NOT drop projects.
	if len(m.DependencyProjects) != 0 || len(m.ShardableSpecs(true)) != 2 {
		t.Fatalf("expected no guessed dependency projects by default, got deps=%v shardable=%+v", m.DependencyProjects, m.ShardableSpecs(true))
	}
	// Opt-in MarkDependencyProjects marks workspace-setup cleanly.
	m.MarkDependencyProjects([]string{"workspace-setup"})
	if len(m.DependencyProjects) != 1 || m.DependencyProjects[0] != "workspace-setup" {
		t.Fatalf("expected explicit workspace-setup dependency project, got %v", m.DependencyProjects)
	}
	shardable := m.ShardableSpecs(true)
	if len(shardable) != 1 || shardable[0].ExecPath != "playwright/workspaces/onboarding-dub-links.spec.ts" {
		t.Fatalf("unexpected shardable specs: %+v", shardable)
	}

	outcomes := ExtractSpecOutcomes(rep)
	var foundFail bool
	for _, o := range outcomes {
		if o.File == "workspaces/onboarding-dub-links.spec.ts" {
			foundFail = true
			if len(o.Failures) != 1 || o.Failures[0].Line != 44 {
				t.Fatalf("expected failure line 44 from result.errorLocation, got %+v", o.Failures)
			}
		}
	}
	if !foundFail {
		t.Fatalf("expected onboarding failure outcome")
	}

	// Verify a newer retry error without location clears an earlier retry's location (falls back to spec line).
	retryRaw := `{
		"config": {"rootDir": "/repo/apps/web/playwright"},
		"suites": [{
			"title": "a.spec.ts", "file": "a.spec.ts",
			"specs": [{
				"title": "flaky fail", "file": "a.spec.ts", "line": 10,
				"tests": [{
					"projectName": "api", "status": "unexpected",
					"results": [
						{"status": "failed", "duration": 100, "retry": 0, "error": {"message": "first", "location": {"file": "a.spec.ts", "line": 44}}},
						{"status": "failed", "duration": 100, "retry": 1, "error": {"message": "second without location"}}
					]
				}]
			}]
		}]
	}`
	retryRep, err := ParseJSONReportBytes([]byte(retryRaw))
	if err != nil {
		t.Fatalf("ParseJSONReportBytes retry: %v", err)
	}
	retryOut := ExtractSpecOutcomes(retryRep)
	if len(retryOut) != 1 || len(retryOut[0].Failures) != 1 || retryOut[0].Failures[0].Line != 10 {
		t.Fatalf("expected fallback to spec line 10 when retry 1 error has no location, got %+v", retryOut)
	}

	// Verify RunnerConfig.Projects passes repeated --project flags and sets PLAYWRIGHT_JSON_OUTPUT_FILE.
	dir := t.TempDir()
	fakePW := filepath.Join(dir, "fake-pw-multi.sh")
	script := `#!/bin/sh
if [ -z "$PLAYWRIGHT_JSON_OUTPUT_FILE" ] || [ "$PLAYWRIGHT_JSON_OUTPUT_FILE" != "$PLAYWRIGHT_JSON_OUTPUT_NAME" ]; then
  echo "missing or mismatched PLAYWRIGHT_JSON_OUTPUT_FILE" >&2
  exit 2
fi
cat > "$PLAYWRIGHT_JSON_OUTPUT_FILE" <<'EOF'
{"config":{"rootDir":"` + dir + `/playwright"},"stats":{"duration":50},"suites":[]}
EOF
echo "args: $*"
`
	if err := os.WriteFile(fakePW, []byte(script), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}
	var out strings.Builder
	res, err := RunSpecs(context.Background(), RunnerConfig{
		CommandPrefix: []string{fakePW},
		WorkDir:       dir,
		Projects:      []string{"workspaces", "chromium-workspace"},
		Stdout:        &out,
	}, []string{"playwright/workspaces/billing-trial.spec.ts"}, filepath.Join(dir, "rep.json"))
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("RunSpecs failed: err=%v res=%+v", err, res)
	}
	if !strings.Contains(out.String(), "--project=workspaces") || !strings.Contains(out.String(), "--project=chromium-workspace") {
		t.Fatalf("expected repeated --project flags, got %q", out.String())
	}
}
