package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/eshaffer321/pw-lease/internal/broker"
	"github.com/eshaffer321/pw-lease/internal/pw"
	"github.com/eshaffer321/pw-lease/internal/report"
	"github.com/eshaffer321/pw-lease/internal/timing"
	"github.com/eshaffer321/pw-lease/internal/trace"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	os.Exit(runCLI(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func runCLI(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}

	sub := args[0]
	rest := args[1:]

	switch sub {
	case "discover":
		return cmdDiscover(ctx, rest, stdout, stderr)
	case "split":
		return cmdSplit(ctx, rest, stdout, stderr)
	case "broker":
		return cmdBroker(ctx, rest, stdout, stderr)
	case "run":
		return cmdRun(ctx, rest, stdout, stderr)
	case "parse-trace":
		return cmdParseTrace(ctx, rest, stdout, stderr)
	case "report":
		return cmdReport(ctx, rest, stdout, stderr)
	case "-h", "--help", "help":
		printUsage(stdout)
		return 0
	default:
		fmt.Fprintf(stderr, "pw-lease: unknown subcommand %q\n\n", sub)
		printUsage(stderr)
		return 2
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, `pw-lease — Playwright duration splitting, dynamic leasing & <2 KB trace triage

Usage:
  pw-lease <subcommand> [flags] [-- <extra playwright args...>]

Subcommands:
  discover      Discover specs via playwright --list --reporter=json (optionally register run)
  split         1-shot LPT duration bin-packer (print or execute playwright test once per shard)
  broker        Start lightweight HTTP+JSON lease server with crash recovery & fail-fast
  run           Multi-batch dynamic lease worker looping against broker
  parse-trace   Stream a Playwright trace.zip and emit a deterministic <2 KB Failure Packet
  report        Aggregate JSON reports + trace packets into one GitHub PR Markdown summary

Run "pw-lease <subcommand> -h" for flags.`)
}

func defaultPlaywrightCmd() string {
	if v := strings.TrimSpace(os.Getenv("PW_LEASE_PLAYWRIGHT_CMD")); v != "" {
		return v
	}
	return "npx playwright"
}

func defaultRunID() string {
	id := strings.TrimSpace(os.Getenv("GITHUB_RUN_ID"))
	if id == "" {
		return ""
	}
	if att := strings.TrimSpace(os.Getenv("GITHUB_RUN_ATTEMPT")); att != "" {
		return id + "-" + att
	}
	return id
}

func defaultAuthToken() string {
	return strings.TrimSpace(os.Getenv("PW_LEASE_TOKEN"))
}

// stringListFlag allows repeating a flag (e.g. --project=workspaces --project=chromium-workspace).
type stringListFlag []string

func (s *stringListFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringListFlag) Set(val string) error {
	v := strings.TrimSpace(val)
	if v != "" {
		*s = append(*s, v)
	}
	return nil
}

func (s stringListFlag) Single() string {
	if len(s) == 1 {
		return s[0]
	}
	return ""
}

func splitDoubleDash(args []string) (flagArgs, extraArgs []string) {
	for i, a := range args {
		if a == "--" {
			return args[:i], args[i+1:]
		}
	}
	return args, nil
}

func cmdDiscover(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flagArgs, extraArgs := splitDoubleDash(args)

	fs := flag.NewFlagSet("discover", flag.ContinueOnError)
	fs.SetOutput(stderr)
	pwCmd := fs.String("pw-cmd", defaultPlaywrightCmd(), "Playwright command prefix (e.g. 'npx playwright' or 'pnpm exec playwright')")
	workDir := fs.String("work-dir", "", "Working directory for Playwright command")
	var projects stringListFlag
	fs.Var(&projects, "project", "Playwright --project filter (repeatable)")
	grep := fs.String("grep", "", "Playwright --grep filter")
	outPath := fs.String("out", "", "Write JSON manifest to file instead of stdout")
	skipDeps := fs.Bool("skip-dependencies", true, "Exclude pure dependency/teardown project specs when registering with broker")
	var depProjects stringListFlag
	fs.Var(&depProjects, "dependency-projects", "Explicit dependency project names to mark when JSON reporter omits dependencies (repeatable/comma-separated)")
	brokerURL := fs.String("broker", "", "Optional broker URL to register the discovered run via POST /v1/runs")
	authToken := fs.String("auth-token", defaultAuthToken(), "Optional bearer token for broker auth (defaults to PW_LEASE_TOKEN)")
	allowInsecure := fs.Bool("allow-insecure-http", false, "Allow sending --auth-token over non-loopback http:// (not recommended outside private networks)")
	runID := fs.String("run-id", defaultRunID(), "Run ID when registering with --broker")
	shardTotal := fs.Int("shard-total", 1, "Planned shard count when registering with --broker")
	maxBatch := fs.Int("max-batch-size", broker.DefaultMaxBatchSize, "Max batch size when registering with --broker")
	leaseTTL := fs.Duration("lease-ttl", broker.DefaultLeaseTTL, "Lease TTL when registering with --broker")
	ffThresh := fs.Int("fail-fast-threshold", broker.DefaultFailFastThreshold, "Fail-fast distinct spec threshold")
	ffMinShards := fs.Int("fail-fast-min-shards", broker.DefaultFailFastMinShards, "Fail-fast minimum distinct shards")

	if err := fs.Parse(flagArgs); err != nil {
		return 2
	}
	extraArgs = append(fs.Args(), extraArgs...)

	singleProject := projects.Single()
	cfg := pw.RunnerConfig{
		CommandPrefix: pw.ParseCommandPrefix(*pwCmd),
		WorkDir:       *workDir,
		Projects:      projects,
		Grep:          *grep,
		ExtraArgs:     extraArgs,
	}

	manifest, _, err := pw.Discover(ctx, cfg)
	if err != nil {
		fmt.Fprintf(stderr, "discover error: %v\n", err)
		return 1
	}
	manifest.MarkDependencyProjects(depProjects)

	if *brokerURL != "" {
		if strings.TrimSpace(*runID) == "" {
			fmt.Fprintln(stderr, "discover error: --run-id is required when --broker is set")
			return 2
		}
		shardable := manifest.ShardableSpecs(*skipDeps)
		specs := make([]broker.RunSpecInput, 0, len(shardable))
		for _, s := range shardable {
			specs = append(specs, broker.RunSpecInput{
				File:      s.File,
				ExecPath:  s.ExecPath,
				Project:   firstNonEmpty(s.Project, singleProject),
				TestCount: s.TestCount,
			})
		}
		client := broker.NewClientWithToken(*brokerURL, *authToken)
		client.AllowInsecureHTTP = *allowInsecure
		resp, err := client.CreateRun(ctx, broker.CreateRunRequest{
			RunID:             *runID,
			Project:           singleProject,
			Specs:             specs,
			ShardTotal:        *shardTotal,
			MaxBatchSize:      *maxBatch,
			LeaseTTLSeconds:   int(leaseTTL.Seconds()),
			FailFastThreshold: *ffThresh,
			FailFastMinShards: *ffMinShards,
		})
		if err != nil {
			fmt.Fprintf(stderr, "discover broker register error: %v\n", err)
			return 1
		}
		fmt.Fprintf(stderr, "registered run %s on %s (created=%v, specs=%d)\n", *runID, *brokerURL, resp.Created, resp.Summary.TotalSpecs)
	}

	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		fmt.Fprintf(stderr, "marshal manifest: %v\n", err)
		return 1
	}
	data = append(data, '\n')

	if *outPath != "" {
		if err := timing.WriteFileAtomic(*outPath, data, 0o644); err != nil {
			fmt.Fprintf(stderr, "write manifest: %v\n", err)
			return 1
		}
		fmt.Fprintf(stderr, "wrote manifest (%d specs, %d tests) to %s\n", manifest.TotalSpecs, manifest.TotalTests, *outPath)
		return 0
	}

	_, _ = stdout.Write(data)
	return 0
}

func cmdSplit(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flagArgs, extraArgs := splitDoubleDash(args)

	fs := flag.NewFlagSet("split", flag.ContinueOnError)
	fs.SetOutput(stderr)
	shardSpec := fs.String("shard", "", "Playwright-style shard selector 'i/N' (e.g. 1/6)")
	shardIndex := fs.Int("shard-index", 0, "1-based shard index (1..N)")
	shardTotal := fs.Int("shard-total", 0, "Total number of shards (N)")
	timingsPath := fs.String("timings", "", "Path to local EWMA timings JSON file (read + updated when --exec)")
	brokerURL := fs.String("broker", "", "Optional broker URL to fetch/update EWMA timings")
	runID := fs.String("run-id", defaultRunID(), "Run ID for frozen per-run timing snapshot on broker (defaults to GITHUB_RUN_ID-GITHUB_RUN_ATTEMPT)")
	authToken := fs.String("auth-token", defaultAuthToken(), "Optional bearer token for broker auth (defaults to PW_LEASE_TOKEN)")
	allowInsecure := fs.Bool("allow-insecure-http", false, "Allow sending --auth-token over non-loopback http://")
	manifestPath := fs.String("manifest", "", "Pre-discovered manifest JSON file (auto-discovers if omitted)")
	pwCmd := fs.String("pw-cmd", defaultPlaywrightCmd(), "Playwright command prefix")
	workDir := fs.String("work-dir", "", "Working directory for Playwright")
	var projects stringListFlag
	fs.Var(&projects, "project", "Playwright --project filter (repeatable)")
	grep := fs.String("grep", "", "Playwright --grep filter")
	reporter := fs.String("reporter", "list,json", "Playwright --reporter value during --exec")
	reportOut := fs.String("report-out", "", "Save Playwright JSON report to this path during --exec")
	skipDeps := fs.Bool("skip-dependencies", true, "Exclude pure dependency/teardown project specs from bin-packing")
	var depProjects stringListFlag
	fs.Var(&depProjects, "dependency-projects", "Explicit dependency project names to exclude when JSON reporter omits dependencies (repeatable/comma-separated)")
	execMode := fs.Bool("exec", false, "Execute playwright test once with assigned specs and update EWMA timings")
	format := fs.String("format", "lines", "Output format when not using --exec: lines, args, or json")
	alpha := fs.Float64("alpha", timing.DefaultAlpha, "EWMA smoothing factor (0 < alpha <= 1)")

	if err := fs.Parse(flagArgs); err != nil {
		return 2
	}
	extraArgs = append(fs.Args(), extraArgs...)

	idx, total, err := resolveShardFlags(*shardSpec, *shardIndex, *shardTotal)
	if err != nil {
		fmt.Fprintf(stderr, "split error: %v\n", err)
		return 2
	}

	singleProject := projects.Single()
	cfg := pw.RunnerConfig{
		CommandPrefix: pw.ParseCommandPrefix(*pwCmd),
		WorkDir:       *workDir,
		Projects:      projects,
		Grep:          *grep,
		Reporter:      *reporter,
		ExtraArgs:     extraArgs,
		Stdout:        stdout,
		Stderr:        stderr,
	}

	// 1. Load or discover spec manifest.
	var manifest *pw.Manifest
	if *manifestPath != "" {
		raw, readErr := os.ReadFile(*manifestPath)
		if readErr != nil {
			fmt.Fprintf(stderr, "split error: read manifest %s: %v\n", *manifestPath, readErr)
			return 1
		}
		manifest = &pw.Manifest{}
		if err := json.Unmarshal(raw, manifest); err != nil {
			fmt.Fprintf(stderr, "split error: parse manifest %s: %v\n", *manifestPath, err)
			return 1
		}
	} else {
		manifest, _, err = pw.Discover(ctx, cfg)
		if err != nil {
			fmt.Fprintf(stderr, "split discover error: %v\n", err)
			return 1
		}
	}

	manifest.MarkDependencyProjects(depProjects)

	// 2. Load EWMA timings from local file and/or broker.
	tStore, err := timing.LoadFile(*timingsPath, *alpha)
	if err != nil {
		fmt.Fprintf(stderr, "split error: load timings: %v\n", err)
		return 1
	}
	var bClient *broker.Client
	if *brokerURL != "" {
		bClient = broker.NewClientWithToken(*brokerURL, *authToken)
		bClient.AllowInsecureHTTP = *allowInsecure
		snap, err := bClient.GetTimingsForRun(ctx, *runID)
		if err != nil {
			fmt.Fprintf(stderr, "split warning: failed to fetch timings from broker %s (continuing with local/default): %v\n", *brokerURL, err)
		} else {
			tStore.MergeSnapshot(snap)
		}
	}

	// 3. Build SpecItems and run deterministic LPT bin-packing.
	shardable := manifest.ShardableSpecs(*skipDeps)
	items := make([]timing.SpecItem, 0, len(shardable))
	knownCount := 0
	for _, s := range shardable {
		proj := firstNonEmpty(s.Project, singleProject)
		est, known := tStore.EstimateMs(proj, s.File)
		if known {
			knownCount++
		}
		execPath := s.ExecPath
		if execPath == "" {
			execPath = s.File
		}
		items = append(items, timing.SpecItem{
			File:        s.File,
			ExecPath:    execPath,
			Project:     proj,
			TestCount:   s.TestCount,
			EstimatedMs: est,
			HasHistory:  known,
		})
	}

	plan, err := timing.PackLPT(items, total)
	if err != nil {
		fmt.Fprintf(stderr, "split error: %v\n", err)
		return 1
	}
	rrPlan, _ := timing.PackRoundRobin(items, total)

	var assigned timing.ShardAssignment
	if idx > 0 {
		assigned, err = plan.Shard(idx)
		if err != nil {
			fmt.Fprintf(stderr, "split error: %v\n", err)
			return 2
		}
		fmt.Fprintf(stderr, "pw-lease split shard %d/%d: %d/%d specs (est %.1fs; history %d/%d; LPT skew %.1f%% vs round-robin %.1f%%)\n",
			idx, total, len(assigned.Specs), len(items), float64(assigned.EstimatedMs)/1000.0,
			knownCount, len(items), plan.Metrics.SkewPct, rrPlan.Metrics.SkewPct)
	}

	if !*execMode {
		switch *format {
		case "json":
			var out any = plan
			if idx > 0 {
				out = map[string]any{
					"shard":               assigned,
					"metrics":             plan.Metrics,
					"round_robin_metrics": rrPlan.Metrics,
				}
			}
			enc := json.NewEncoder(stdout)
			enc.SetIndent("", "  ")
			_ = enc.Encode(out)
		case "args":
			if idx == 0 {
				fmt.Fprintln(stderr, "split error: --shard or --shard-index required for --format=args")
				return 2
			}
			paths := make([]string, len(assigned.Specs))
			for i, s := range assigned.Specs {
				paths[i] = s.ExecPath
			}
			fmt.Fprintln(stdout, strings.Join(paths, " "))
		default:
			if idx == 0 {
				fmt.Fprintln(stderr, "split error: --shard or --shard-index required (or use --format=json for full plan)")
				return 2
			}
			for _, s := range assigned.Specs {
				fmt.Fprintln(stdout, s.ExecPath)
			}
		}
		return 0
	}

	if idx == 0 {
		fmt.Fprintln(stderr, "split error: --shard or --shard-index is required with --exec")
		return 2
	}

	// Handle shard with 0 specs cleanly (e.g. N > spec count).
	if len(assigned.Specs) == 0 {
		fmt.Fprintf(stderr, "pw-lease split shard %d/%d has 0 assigned specs; skipping playwright invocation\n", idx, total)
		if *reportOut != "" {
			emptyRep := []byte(`{"config":{},"suites":[],"errors":[],"stats":{"duration":0,"expected":0,"skipped":0,"unexpected":0,"flaky":0}}` + "\n")
			if err := timing.WriteFileAtomic(*reportOut, emptyRep, 0o644); err != nil {
				fmt.Fprintf(stderr, "write empty report: %v\n", err)
				return 1
			}
		}
		return 0
	}

	specPaths := make([]string, len(assigned.Specs))
	for i, s := range assigned.Specs {
		specPaths[i] = s.ExecPath
	}

	res, err := pw.RunSpecs(ctx, cfg, specPaths, *reportOut)
	if err != nil {
		fmt.Fprintf(stderr, "split exec error: %v\n", err)
		return 1
	}

	fmt.Fprintf(stderr, "pw-lease split shard %d/%d finished: exit=%d wall=%.2fs stats=%.2fs overhead=%.2fs\n",
		idx, total, res.ExitCode, res.WallDuration.Seconds(), res.StatsDuration.Seconds(), res.SpawnOverhead.Seconds())

	// Update EWMA timings from observed JSON report.
	if len(res.SpecOutcomes) > 0 {
		obs := make([]timing.Observation, 0, len(res.SpecOutcomes))
		for _, o := range res.SpecOutcomes {
			obs = append(obs, timing.Observation{
				File:       o.File,
				Project:    firstNonEmpty(o.Project, singleProject),
				DurationMs: o.DurationMs,
				Status:     o.Status,
			})
		}
		if *timingsPath != "" {
			// Reload right before saving to minimize lost updates if local runs overlap.
			latest, loadErr := timing.LoadFile(*timingsPath, *alpha)
			if loadErr == nil {
				tStore = latest
			}
			tStore.RecordBatch(obs)
			if saveErr := tStore.SaveFile(*timingsPath); saveErr != nil {
				fmt.Fprintf(stderr, "split warning: failed saving timings to %s: %v\n", *timingsPath, saveErr)
			}
		}
		if bClient != nil {
			if _, postErr := bClient.PostTimings(ctx, obs); postErr != nil {
				fmt.Fprintf(stderr, "split warning: failed posting timings to broker: %v\n", postErr)
			}
		}
	}

	return res.ExitCode
}

func cmdBroker(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("broker", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", ":8080", "HTTP listen address")
	authToken := fs.String("auth-token", defaultAuthToken(), "Optional bearer token required on /v1/* endpoints (defaults to PW_LEASE_TOKEN)")
	stateFile := fs.String("state-file", "", "Optional JSON file path for broker run + timing persistence")
	timingsFile := fs.String("timings-file", "", "Optional JSON file path for EWMA timings persistence")
	leaseTTL := fs.Duration("default-lease-ttl", broker.DefaultLeaseTTL, "Default lease TTL for crash recovery")
	ffThresh := fs.Int("fail-fast-threshold", broker.DefaultFailFastThreshold, "Distinct failed specs to trip fail-fast")
	ffMinShards := fs.Int("fail-fast-min-shards", broker.DefaultFailFastMinShards, "Distinct shards required to trip fail-fast")

	if err := fs.Parse(args); err != nil {
		return 2
	}

	store, err := broker.NewStore(broker.StoreConfig{
		StateFile:         *stateFile,
		TimingsFile:       *timingsFile,
		DefaultLeaseTTL:   *leaseTTL,
		FailFastThreshold: *ffThresh,
		FailFastMinShards: *ffMinShards,
	})
	if err != nil {
		fmt.Fprintf(stderr, "broker init error: %v\n", err)
		return 1
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           broker.NewHandlerWithAuth(store, *authToken),
		ReadHeaderTimeout: 10 * time.Second,
	}

	authState := "disabled"
	if strings.TrimSpace(*authToken) != "" {
		authState = "enabled"
	}

	errCh := make(chan error, 1)
	go func() {
		fmt.Fprintf(stderr, "pw-lease broker listening on %s (auth=%s, state=%q, timings=%q)\n", *addr, authState, *stateFile, *timingsFile)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		return 0
	case err := <-errCh:
		if err != nil {
			fmt.Fprintf(stderr, "broker server error: %v\n", err)
			return 1
		}
		return 0
	}
}

func cmdRun(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flagArgs, extraArgs := splitDoubleDash(args)

	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	brokerURL := fs.String("broker", "", "Broker HTTP base URL (required)")
	authToken := fs.String("auth-token", defaultAuthToken(), "Optional bearer token for broker auth (defaults to PW_LEASE_TOKEN)")
	allowInsecure := fs.Bool("allow-insecure-http", false, "Allow sending --auth-token over non-loopback http://")
	runID := fs.String("run-id", defaultRunID(), "Run ID (defaults to GITHUB_RUN_ID-GITHUB_RUN_ATTEMPT)")
	workerID := fs.String("worker-id", defaultWorkerID(), "Unique shard/worker identifier")
	maxBatch := fs.Int("max-batch-size", 0, "Optional worker batch size cap (0 = broker default)")
	allowEarlyExit := fs.Bool("allow-early-exit", false, "Exit immediately when pending==0 even if other shards still hold leases")
	autoDiscover := fs.Bool("auto-discover", false, "Run discovery and idempotently register run with broker before leasing")
	shardTotal := fs.Int("shard-total", 1, "Shard total (used with --auto-discover)")
	leaseTTL := fs.Duration("lease-ttl", broker.DefaultLeaseTTL, "Lease TTL (used with --auto-discover)")
	ffThresh := fs.Int("fail-fast-threshold", broker.DefaultFailFastThreshold, "Fail-fast threshold (used with --auto-discover)")
	ffMinShards := fs.Int("fail-fast-min-shards", broker.DefaultFailFastMinShards, "Fail-fast min shards (used with --auto-discover)")
	skipDeps := fs.Bool("skip-dependencies", true, "Exclude pure dependency/teardown project specs during --auto-discover")
	var depProjects stringListFlag
	fs.Var(&depProjects, "dependency-projects", "Explicit dependency project names to exclude during --auto-discover (repeatable/comma-separated)")
	pwCmd := fs.String("pw-cmd", defaultPlaywrightCmd(), "Playwright command prefix")
	workDir := fs.String("work-dir", "", "Working directory for Playwright")
	var projects stringListFlag
	fs.Var(&projects, "project", "Playwright --project filter (repeatable)")
	grep := fs.String("grep", "", "Playwright --grep filter")
	reporter := fs.String("reporter", "list,json", "Playwright --reporter flag")
	reportDir := fs.String("report-dir", "", "Optional directory to save per-batch JSON reports")

	if err := fs.Parse(flagArgs); err != nil {
		return 2
	}
	extraArgs = append(fs.Args(), extraArgs...)

	if strings.TrimSpace(*brokerURL) == "" || strings.TrimSpace(*runID) == "" {
		fmt.Fprintln(stderr, "run error: --broker and --run-id are required")
		return 2
	}

	singleProject := projects.Single()
	client := broker.NewClientWithToken(*brokerURL, *authToken)
	client.AllowInsecureHTTP = *allowInsecure
	cfg := pw.RunnerConfig{
		CommandPrefix: pw.ParseCommandPrefix(*pwCmd),
		WorkDir:       *workDir,
		Projects:      projects,
		Grep:          *grep,
		Reporter:      *reporter,
		ExtraArgs:     extraArgs,
		Stdout:        stdout,
		Stderr:        stderr,
	}

	if *autoDiscover {
		manifest, _, err := pw.Discover(ctx, cfg)
		if err != nil {
			fmt.Fprintf(stderr, "run auto-discover error: %v\n", err)
			return 1
		}
		manifest.MarkDependencyProjects(depProjects)
		shardable := manifest.ShardableSpecs(*skipDeps)
		specs := make([]broker.RunSpecInput, 0, len(shardable))
		for _, s := range shardable {
			specs = append(specs, broker.RunSpecInput{
				File:      s.File,
				ExecPath:  s.ExecPath,
				Project:   firstNonEmpty(s.Project, singleProject),
				TestCount: s.TestCount,
			})
		}
		_, err = client.CreateRun(ctx, broker.CreateRunRequest{
			RunID:             *runID,
			Project:           singleProject,
			Specs:             specs,
			ShardTotal:        *shardTotal,
			MaxBatchSize:      *maxBatch,
			LeaseTTLSeconds:   int(leaseTTL.Seconds()),
			FailFastThreshold: *ffThresh,
			FailFastMinShards: *ffMinShards,
		})
		if err != nil {
			fmt.Fprintf(stderr, "run auto-register error: %v\n", err)
			return 1
		}
	}

	batchNum := 0
	anyFailed := false

	for {
		if ctx.Err() != nil {
			return 130
		}

		lease, err := client.Lease(ctx, *runID, broker.LeaseRequest{
			WorkerID:       *workerID,
			MaxBatchSize:   *maxBatch,
			AllowEarlyExit: *allowEarlyExit,
		})
		if err != nil {
			fmt.Fprintf(stderr, "run lease error: %v\n", err)
			return 1
		}
		if lease.Halted {
			fmt.Fprintf(stderr, "pw-lease run [%s] HALTED: %s\n", *workerID, lease.HaltReason)
			return 1
		}
		if lease.Done {
			fmt.Fprintf(stderr, "pw-lease run [%s] finished (%d batches)\n", *workerID, batchNum)
			if anyFailed {
				return 1
			}
			return 0
		}
		if len(lease.Specs) == 0 {
			wait := time.Duration(lease.RetryAfterMs) * time.Millisecond
			if wait <= 0 {
				wait = time.Second
			}
			select {
			case <-ctx.Done():
				return 130
			case <-time.After(wait):
			}
			continue
		}

		batchNum++
		specPaths := make([]string, len(lease.Specs))
		for i, sp := range lease.Specs {
			specPaths[i] = firstNonEmpty(sp.ExecPath, sp.File)
		}

		var batchReportOut string
		if *reportDir != "" {
			safeWorker := strings.NewReplacer("/", "_", " ", "_", ":", "_").Replace(*workerID)
			batchReportOut = filepath.Join(*reportDir, fmt.Sprintf("%s-batch-%03d.json", safeWorker, batchNum))
		}

		fmt.Fprintf(stderr, "pw-lease run [%s] batch #%d: leased %d spec(s) (rem=%d, ratio=%.2f)\n",
			*workerID, batchNum, len(lease.Specs), lease.RemainingSpecs, lease.RemainingWorkRatio)

		res, err := pw.RunSpecs(ctx, cfg, specPaths, batchReportOut)
		if err != nil {
			fmt.Fprintf(stderr, "run exec error: %v\n", err)
			return 1
		}
		if res.ExitCode != 0 {
			anyFailed = true
		}

		results := buildBatchBrokerResults(lease.Specs, res, singleProject)
		comp, err := client.Complete(ctx, *runID, broker.CompleteRequest{
			LeaseID:         lease.LeaseID,
			WorkerID:        *workerID,
			Results:         results,
			BatchWallMs:     res.WallDuration.Milliseconds(),
			StatsDurationMs: res.StatsDuration.Milliseconds(),
			SpawnOverheadMs: res.SpawnOverhead.Milliseconds(),
		})
		if err != nil {
			fmt.Fprintf(stderr, "run complete error: %v\n", err)
			return 1
		}
		fmt.Fprintf(stderr, "pw-lease run [%s] batch #%d complete: exit=%d wall=%.2fs overhead=%.2fs accepted=%d released=%d\n",
			*workerID, batchNum, res.ExitCode, res.WallDuration.Seconds(), res.SpawnOverhead.Seconds(), comp.Accepted, comp.Released)

		if comp.Halted {
			fmt.Fprintf(stderr, "pw-lease run [%s] HALTED after batch #%d: %s\n", *workerID, batchNum, comp.HaltReason)
			return 1
		}
	}
}

func buildBatchBrokerResults(leased []broker.LeasedSpec, res *pw.RunResult, defaultProject string) []broker.SpecResultInput {
	// If Playwright crashed without producing a JSON report, mark leased specs failed so they don't loop infinitely.
	if res.Report == nil {
		status := "passed"
		errMsg := ""
		if res.ExitCode != 0 {
			status = "failed"
			errMsg = fmt.Sprintf("playwright exited with code %d without producing a JSON report", res.ExitCode)
		}
		out := make([]broker.SpecResultInput, 0, len(leased))
		for _, sp := range leased {
			out = append(out, broker.SpecResultInput{
				File:         sp.File,
				Project:      firstNonEmpty(sp.Project, defaultProject),
				Status:       status,
				DurationMs:   res.WallDuration.Milliseconds() / int64(max(1, len(leased))),
				ErrorMessage: errMsg,
			})
		}
		return out
	}

	// Map executed outcomes to the leased specs. Any leased spec omitted from the report
	// (e.g. aborted early by maxFailures: 1) is intentionally left out so the broker immediately
	// releases it back to pending.
	leasedFiles := make(map[string]broker.LeasedSpec, len(leased))
	for _, sp := range leased {
		leasedFiles[sp.File] = sp
	}

	var out []broker.SpecResultInput
	matched := make(map[string]bool)
	for _, o := range res.SpecOutcomes {
		sp, ok := leasedFiles[o.File]
		if !ok {
			continue
		}
		matched[o.File] = true
		out = append(out, broker.SpecResultInput{
			File:           sp.File,
			Project:        firstNonEmpty(o.Project, sp.Project, defaultProject),
			Status:         o.Status,
			DurationMs:     o.DurationMs,
			Retries:        o.RetryCount,
			ErrorMessage:   o.ErrorMessage,
			ErrorSignature: o.ErrorSignature,
			TracePaths:     o.TracePaths,
		})
	}

	// If exitCode == 0 and a leased spec had 0 tests matched (e.g. filtered out by --grep), mark skipped.
	if res.ExitCode == 0 {
		for _, sp := range leased {
			if !matched[sp.File] {
				out = append(out, broker.SpecResultInput{
					File:       sp.File,
					Project:    firstNonEmpty(sp.Project, defaultProject),
					Status:     "skipped",
					DurationMs: 0,
				})
			}
		}
	}
	return out
}

func cmdParseTrace(_ context.Context, args []string, stdout, stderr io.Writer) int {
	// Support both `parse-trace <trace.zip> [flags]` and `parse-trace [flags] <trace.zip>`.
	var positionalZip string
	flagArgs := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		positionalZip = args[0]
		flagArgs = args[1:]
	}

	fs := flag.NewFlagSet("parse-trace", flag.ContinueOnError)
	fs.SetOutput(stderr)
	format := fs.String("format", "markdown", "Output format: markdown, json, or both")
	maxBytes := fs.Int("max-bytes", trace.DefaultMaxPacketBytes, "Maximum packet byte size (default 2048)")
	testTitle := fs.String("test-title", "", "Override failing test title")
	filePath := fs.String("file", "", "Override spec file path")
	lineNum := fs.Int("line", 0, "Override failing line number")
	project := fs.String("project", "", "Playwright project name")
	retries := fs.Int("retries", 0, "Retry count for this test")
	flaky := fs.Bool("flaky", false, "Mark test as flaky")
	errMsg := fs.String("error", "", "Override primary error message")
	traceURL := fs.String("trace-url", "", "Optional trace viewer URL")

	if err := fs.Parse(flagArgs); err != nil {
		return 2
	}
	if positionalZip == "" && fs.NArg() > 0 {
		positionalZip = fs.Arg(0)
	}
	if positionalZip == "" {
		fmt.Fprintln(stderr, "parse-trace error: path to trace.zip is required")
		return 2
	}

	pt, err := trace.ParseZipFile(positionalZip)
	if err != nil {
		fmt.Fprintf(stderr, "parse-trace error: %v\n", err)
		return 1
	}

	pkt := trace.BuildPacket(pt, trace.PacketOptions{
		TestTitle:    *testTitle,
		File:         *filePath,
		Line:         *lineNum,
		Project:      *project,
		Retries:      *retries,
		Flaky:        *flaky,
		ErrorMessage: *errMsg,
		TraceURL:     *traceURL,
		MaxBytes:     *maxBytes,
	})

	switch strings.ToLower(strings.TrimSpace(*format)) {
	case "markdown", "md":
		_, _ = io.WriteString(stdout, pkt.RenderMarkdown(*maxBytes))
	case "json":
		jb, err := pkt.RenderJSON(*maxBytes)
		if err != nil {
			fmt.Fprintf(stderr, "parse-trace json error: %v\n", err)
			return 1
		}
		_, _ = stdout.Write(append(jb, '\n'))
	case "both":
		md := pkt.RenderMarkdown(*maxBytes)
		jb, err := pkt.RenderJSON(*maxBytes)
		if err != nil {
			fmt.Fprintf(stderr, "parse-trace json error: %v\n", err)
			return 1
		}
		var rawPacket json.RawMessage = jb
		out := map[string]any{
			"markdown":       md,
			"markdown_bytes": len(md),
			"json_bytes":     len(jb),
			"packet":         rawPacket,
		}
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(out)
	default:
		fmt.Fprintf(stderr, "parse-trace error: unknown --format %q (use markdown, json, or both)\n", *format)
		return 2
	}
	return 0
}

func cmdReport(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("report", flag.ContinueOnError)
	fs.SetOutput(stderr)
	reportsFlag := fs.String("reports", "", "Comma-separated Playwright JSON report paths or glob patterns")
	traceBaseDir := fs.String("trace-base-dir", "", "Optional base directory for resolving relative trace.zip paths")
	var depProjects stringListFlag
	fs.Var(&depProjects, "dependency-projects", "Explicit dependency project names to deduplicate across shards (repeatable/comma-separated)")
	outPath := fs.String("out", "", "Write PR Markdown summary to file (prints to stdout if empty)")
	jsonOut := fs.String("json-out", "", "Optional path to write structured aggregated JSON summary")
	updateTimings := fs.String("update-timings", "", "Optional path to EWMA timings JSON file to load, update from aggregated reports, and atomically save")
	alpha := fs.Float64("alpha", timing.DefaultAlpha, "EWMA smoothing factor when using --update-timings (0 < alpha <= 1)")
	brokerURL := fs.String("broker", "", "Optional broker URL to fetch run summary telemetry")
	authToken := fs.String("auth-token", defaultAuthToken(), "Optional bearer token for broker auth (defaults to PW_LEASE_TOKEN)")
	allowInsecure := fs.Bool("allow-insecure-http", false, "Allow sending --auth-token over non-loopback http://")
	runID := fs.String("run-id", defaultRunID(), "Run ID when fetching telemetry from --broker")
	brokerSummaryFile := fs.String("broker-summary", "", "Optional local JSON file containing a broker RunSummary")
	maxPktBytes := fs.Int("max-packet-bytes", trace.DefaultMaxPacketBytes, "Max bytes per failure packet (default 2048)")
	maxFailures := fs.Int("max-failure-packets", report.DefaultMaxFailurePackets, "Max failure packets rendered in PR comment")
	title := fs.String("title", report.DefaultTitle, "PR summary heading title")
	marker := fs.String("marker", report.DefaultMarker, "Hidden HTML comment marker for idempotent PR comment updates")
	postPR := fs.Bool("post-pr", false, "Post or update GitHub PR comment using GITHUB_TOKEN")
	ghRepo := fs.String("github-repo", "", "GitHub repository owner/repo (auto-detected from GITHUB_REPOSITORY)")
	prNum := fs.Int("pr", 0, "GitHub Pull Request number (auto-detected from GITHUB_REF / GITHUB_EVENT_PATH)")
	ghToken := fs.String("github-token", "", "GitHub token (defaults to GITHUB_TOKEN env var)")
	ghAPIURL := fs.String("github-api-url", report.DefaultGitHubAPIURL, "GitHub REST API base URL")

	if err := fs.Parse(args); err != nil {
		return 2
	}

	reportPaths, err := expandReportPatterns(*reportsFlag, fs.Args())
	if err != nil {
		fmt.Fprintf(stderr, "report error: %v\n", err)
		return 2
	}

	var brokerSum *broker.RunSummary
	if *brokerSummaryFile != "" {
		raw, err := os.ReadFile(*brokerSummaryFile)
		if err != nil {
			fmt.Fprintf(stderr, "report error: read broker summary: %v\n", err)
			return 1
		}
		var s broker.RunSummary
		if err := json.Unmarshal(raw, &s); err != nil {
			fmt.Fprintf(stderr, "report error: parse broker summary: %v\n", err)
			return 1
		}
		brokerSum = &s
	} else if *brokerURL != "" && *runID != "" {
		bc := broker.NewClientWithToken(*brokerURL, *authToken)
		bc.AllowInsecureHTTP = *allowInsecure
		s, err := bc.Summary(ctx, *runID)
		if err != nil {
			fmt.Fprintf(stderr, "report warning: could not fetch broker summary: %v\n", err)
		} else {
			brokerSum = &s
		}
	}

	opts := report.AggregateOptions{
		ReportPaths:        reportPaths,
		TraceBaseDir:       *traceBaseDir,
		DependencyProjects: depProjects,
		MaxPacketBytes:     *maxPktBytes,
		MaxFailurePackets:  *maxFailures,
		Marker:             *marker,
		Title:              *title,
		BrokerSummary:      brokerSum,
	}

	agg, err := report.Aggregate(opts)
	if err != nil {
		fmt.Fprintf(stderr, "report error: %v\n", err)
		return 1
	}

	if *updateTimings != "" {
		tStore, loadErr := timing.LoadFile(*updateTimings, *alpha)
		if loadErr != nil {
			fmt.Fprintf(stderr, "report error: load timings %s: %v\n", *updateTimings, loadErr)
			return 1
		}
		tStore.RecordBatch(agg.TimingObservations)
		if saveErr := tStore.SaveFile(*updateTimings); saveErr != nil {
			fmt.Fprintf(stderr, "report error: save timings %s: %v\n", *updateTimings, saveErr)
			return 1
		}
		fmt.Fprintf(stderr, "updated EWMA timings (%d observations) in %s\n", len(agg.TimingObservations), *updateTimings)
	}

	md := report.RenderPRMarkdown(agg, opts)

	if *jsonOut != "" {
		jb, err := json.MarshalIndent(agg, "", "  ")
		if err != nil {
			fmt.Fprintf(stderr, "marshal aggregated json: %v\n", err)
			return 1
		}
		if err := timing.WriteFileAtomic(*jsonOut, append(jb, '\n'), 0o644); err != nil {
			fmt.Fprintf(stderr, "write json summary: %v\n", err)
			return 1
		}
	}

	if *outPath != "" {
		if err := timing.WriteFileAtomic(*outPath, []byte(md), 0o644); err != nil {
			fmt.Fprintf(stderr, "write markdown summary: %v\n", err)
			return 1
		}
		fmt.Fprintf(stderr, "wrote PR summary (%d bytes, status=%s) to %s\n", len(md), agg.Status, *outPath)
	} else {
		_, _ = io.WriteString(stdout, md)
	}

	if *postPR {
		detectedRepo, detectedPR := report.DetectGitHubContext()
		repo := firstNonEmpty(*ghRepo, detectedRepo)
		pr := *prNum
		if pr <= 0 {
			pr = detectedPR
		}
		token := firstNonEmpty(*ghToken, os.Getenv("GITHUB_TOKEN"))

		res, err := report.UpsertPRComment(ctx, report.GitHubCommentConfig{
			Token:      token,
			Repo:       repo,
			PRNumber:   pr,
			Marker:     *marker,
			APIBaseURL: *ghAPIURL,
		}, md)
		if err != nil {
			fmt.Fprintf(stderr, "report post-pr error: %v\n", err)
			return 1
		}
		action := "created"
		if res.Updated {
			action = "updated"
		}
		fmt.Fprintf(stderr, "PR comment %s (id=%d url=%s)\n", action, res.ID, res.HTMLURL)
	}

	return 0
}

func resolveShardFlags(shardSpec string, idx, total int) (int, int, error) {
	if strings.TrimSpace(shardSpec) != "" {
		parts := strings.Split(strings.TrimSpace(shardSpec), "/")
		if len(parts) != 2 {
			return 0, 0, fmt.Errorf("invalid --shard %q (expected i/N like 1/6)", shardSpec)
		}
		i, err1 := strconv.Atoi(strings.TrimSpace(parts[0]))
		n, err2 := strconv.Atoi(strings.TrimSpace(parts[1]))
		if err1 != nil || err2 != nil || i < 1 || n < 1 || i > n {
			return 0, 0, fmt.Errorf("invalid --shard %q (must satisfy 1 <= i <= N)", shardSpec)
		}
		return i, n, nil
	}
	if total < 1 {
		return 0, 0, fmt.Errorf("--shard (i/N) or --shard-total >= 1 is required")
	}
	if idx < 0 || idx > total {
		return 0, 0, fmt.Errorf("--shard-index %d out of range [1, %d]", idx, total)
	}
	return idx, total, nil
}

func expandReportPatterns(csv string, positional []string) ([]string, error) {
	var raw []string
	if strings.TrimSpace(csv) != "" {
		for _, part := range strings.Split(csv, ",") {
			if p := strings.TrimSpace(part); p != "" {
				raw = append(raw, p)
			}
		}
	}
	for _, p := range positional {
		if p = strings.TrimSpace(p); p != "" {
			raw = append(raw, p)
		}
	}
	seen := make(map[string]bool)
	var out []string
	for _, pat := range raw {
		matches, err := filepath.Glob(pat)
		if err != nil {
			return nil, fmt.Errorf("invalid glob %q: %w", pat, err)
		}
		if len(matches) == 0 {
			if _, statErr := os.Stat(pat); statErr == nil {
				matches = []string{pat}
			} else {
				return nil, fmt.Errorf("report file/pattern matched nothing: %s", pat)
			}
		}
		for _, m := range matches {
			if !seen[m] {
				seen[m] = true
				out = append(out, m)
			}
		}
	}
	sort.Strings(out)
	return out, nil
}

func defaultWorkerID() string {
	host, _ := os.Hostname()
	if host == "" {
		host = "worker"
	}
	return fmt.Sprintf("%s-%d", host, os.Getpid())
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
