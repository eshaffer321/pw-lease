package pw

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// RunnerConfig controls how Playwright CLI commands are executed without modifying playwright.config.ts.
type RunnerConfig struct {
	// CommandPrefix is the command used to invoke Playwright, e.g. ["npx", "playwright"] or ["pnpm", "exec", "playwright"].
	CommandPrefix []string
	// WorkDir is the working directory for Playwright execution (defaults to current directory).
	WorkDir string
	// Project optionally scopes execution via `--project=<Project>`.
	Project string
	// Projects optionally scopes execution via repeated `--project=<p>` flags (merged with Project).
	Projects []string
	// Grep optionally scopes execution via `--grep=<Grep>`.
	Grep string
	// Reporter overrides the `--reporter` flag passed during test execution (defaults to "list,json").
	Reporter string
	// ExtraArgs are forwarded verbatim to `playwright test`.
	ExtraArgs []string
	// Env adds extra environment variables on top of os.Environ() (preserving NODE_OPTIONS, NODE_ENV, etc.).
	Env []string
	// Stdout/Stderr destinations for live test output (defaults to os.Stdout / os.Stderr).
	Stdout io.Writer
	Stderr io.Writer
}

// RunResult captures the raw outcome and timing telemetry of a single Playwright invocation.
type RunResult struct {
	ExitCode       int
	WallDuration   time.Duration
	StatsDuration  time.Duration // report.Stats.Duration (actual Playwright test-runner duration)
	SpawnOverhead  time.Duration // WallDuration - StatsDuration (clamped >= 0)
	ReportPath     string
	Report         *JSONReport
	SpecOutcomes   []SpecOutcome
	CommandDisplay string
}

// ParseCommandPrefix splits a command string like "npx playwright" or "pnpm exec playwright" into tokens.
func ParseCommandPrefix(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return []string{"npx", "playwright"}
	}
	// Simple shell-like split honoring single and double quotes.
	var args []string
	var cur strings.Builder
	var quote rune
	for _, r := range raw {
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
		case r == '\'' || r == '"':
			quote = r
		case r == ' ' || r == '\t':
			if cur.Len() > 0 {
				args = append(args, cur.String())
				cur.Reset()
			}
		default:
			cur.WriteRune(r)
		}
	}
	if cur.Len() > 0 {
		args = append(args, cur.String())
	}
	if len(args) == 0 {
		return []string{"npx", "playwright"}
	}
	return args
}

// Discover runs `playwright test --list --reporter=json` and returns a clean spec Manifest.
func Discover(ctx context.Context, cfg RunnerConfig) (*Manifest, *JSONReport, error) {
	tmpDir, err := os.MkdirTemp("", "pw-lease-discover-*")
	if err != nil {
		return nil, nil, fmt.Errorf("create temp dir for discover: %w", err)
	}
	defer os.RemoveAll(tmpDir)
	reportFile := filepath.Join(tmpDir, "list.json")

	prefix := cfg.CommandPrefix
	if len(prefix) == 0 {
		prefix = []string{"npx", "playwright"}
	}

	args := append([]string{}, prefix[1:]...)
	args = append(args, "test", "--list", "--reporter=json")
	for _, p := range cfg.effectiveProjects() {
		args = append(args, "--project="+p)
	}
	if cfg.Grep != "" {
		args = append(args, "--grep="+cfg.Grep)
	}
	args = append(args, cfg.ExtraArgs...)

	cmd := exec.CommandContext(ctx, prefix[0], args...)
	cmd.Dir = cfg.WorkDir
	cmd.Env = mergeEnv(os.Environ(), cfg.Env, jsonOutputEnvVars(reportFile)...)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return nil, nil, fmt.Errorf("playwright discover failed (%s %s): %w\nstderr: %s",
			prefix[0], strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}

	var rep *JSONReport
	if data, readErr := os.ReadFile(reportFile); readErr == nil && len(bytes.TrimSpace(data)) > 0 {
		rep, err = ParseJSONReportBytes(data)
		if err != nil {
			return nil, nil, fmt.Errorf("parse discover report file: %w", err)
		}
	} else {
		rep, err = ParseJSONReportBytes(stdout.Bytes())
		if err != nil {
			return nil, nil, fmt.Errorf("parse discover stdout: %w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
		}
	}

	cwd := cfg.WorkDir
	if cwd == "" {
		cwd, _ = os.Getwd()
	}
	absCwd, err := filepath.Abs(cwd)
	if err == nil {
		cwd = absCwd
	}

	return ExtractManifest(rep, cwd), rep, nil
}

// RunSpecs invokes `playwright test <specs...>` ONCE with `--reporter=list,json` and
// `PLAYWRIGHT_JSON_OUTPUT_NAME=<reportOut>`, requiring zero edits to playwright.config.ts.
// If reportOut is empty, a temporary JSON report file is created and cleaned up after parsing.
func RunSpecs(ctx context.Context, cfg RunnerConfig, specPaths []string, reportOut string) (*RunResult, error) {
	cleanupReport := false
	reportPath := reportOut
	if reportPath == "" {
		tmpDir, err := os.MkdirTemp("", "pw-lease-run-*")
		if err != nil {
			return nil, fmt.Errorf("create temp dir for run report: %w", err)
		}
		defer os.RemoveAll(tmpDir)
		reportPath = filepath.Join(tmpDir, "report.json")
		cleanupReport = true
	} else {
		if err := os.MkdirAll(filepath.Dir(reportPath), 0o755); err != nil {
			return nil, fmt.Errorf("create report directory: %w", err)
		}
		absPath, err := filepath.Abs(reportPath)
		if err == nil {
			reportPath = absPath
		}
	}

	prefix := cfg.CommandPrefix
	if len(prefix) == 0 {
		prefix = []string{"npx", "playwright"}
	}
	reporter := cfg.Reporter
	if reporter == "" {
		reporter = "list,json"
	}

	args := append([]string{}, prefix[1:]...)
	args = append(args, "test", "--reporter="+reporter)
	for _, p := range cfg.effectiveProjects() {
		args = append(args, "--project="+p)
	}
	if cfg.Grep != "" {
		args = append(args, "--grep="+cfg.Grep)
	}
	args = append(args, cfg.ExtraArgs...)
	args = append(args, specPaths...)

	cmd := exec.CommandContext(ctx, prefix[0], args...)
	cmd.Dir = cfg.WorkDir
	cmd.Env = mergeEnv(os.Environ(), cfg.Env, jsonOutputEnvVars(reportPath)...)

	if cfg.Stdout != nil {
		cmd.Stdout = cfg.Stdout
	} else {
		cmd.Stdout = os.Stdout
	}
	if cfg.Stderr != nil {
		cmd.Stderr = cfg.Stderr
	} else {
		cmd.Stderr = os.Stderr
	}

	start := time.Now()
	runErr := cmd.Run()
	wall := time.Since(start)

	exitCode := 0
	if runErr != nil {
		var exitErr *exec.ExitError
		if errors.As(runErr, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			return nil, fmt.Errorf("execute playwright (%s): %w", prefix[0], runErr)
		}
	}

	res := &RunResult{
		ExitCode:       exitCode,
		WallDuration:   wall,
		CommandDisplay: prefix[0] + " " + strings.Join(args, " "),
	}
	if !cleanupReport {
		res.ReportPath = reportPath
	}

	if rep, parseErr := ParseJSONReport(reportPath); parseErr == nil {
		res.Report = rep
		res.SpecOutcomes = ExtractSpecOutcomes(rep)
		res.StatsDuration = time.Duration(rep.Stats.Duration * float64(time.Millisecond))
		if wall > res.StatsDuration {
			res.SpawnOverhead = wall - res.StatsDuration
		}
	} else if exitCode == 0 {
		// If Playwright exited 0 but produced no JSON report, bubble up the parse error.
		return res, fmt.Errorf("playwright exited 0 but report could not be parsed: %w", parseErr)
	}

	return res, nil
}

func (cfg RunnerConfig) effectiveProjects() []string {
	seen := make(map[string]bool)
	var out []string
	add := func(raw string) {
		p := strings.TrimSpace(raw)
		if p == "" || seen[p] {
			return
		}
		seen[p] = true
		out = append(out, p)
	}
	add(cfg.Project)
	for _, p := range cfg.Projects {
		add(p)
	}
	return out
}

// jsonOutputEnvVars sets all Playwright JSON reporter path env vars so Playwright >=1.44
// (which prioritizes PLAYWRIGHT_JSON_OUTPUT_FILE) and older versions (PLAYWRIGHT_JSON_OUTPUT_NAME)
// both write deterministically to reportPath regardless of pre-existing CI env vars.
func jsonOutputEnvVars(reportPath string) []string {
	return []string{
		"PLAYWRIGHT_JSON_OUTPUT_FILE=" + reportPath,
		"PLAYWRIGHT_JSON_OUTPUT_NAME=" + reportPath,
		"PLAYWRIGHT_JSON_OUTPUT_DIR=" + filepath.Dir(reportPath),
	}
}

func mergeEnv(base []string, extra []string, overrides ...string) []string {
	merged := make([]string, 0, len(base)+len(extra)+len(overrides))
	overrideKeys := make(map[string]struct{}, len(overrides))
	for _, ov := range overrides {
		if k, _, ok := strings.Cut(ov, "="); ok {
			overrideKeys[k] = struct{}{}
		}
	}
	for _, kv := range base {
		if k, _, ok := strings.Cut(kv, "="); ok {
			if _, drop := overrideKeys[k]; drop {
				continue
			}
		}
		merged = append(merged, kv)
	}
	for _, kv := range extra {
		if k, _, ok := strings.Cut(kv, "="); ok {
			if _, drop := overrideKeys[k]; drop {
				continue
			}
		}
		merged = append(merged, kv)
	}
	merged = append(merged, overrides...)
	return merged
}
