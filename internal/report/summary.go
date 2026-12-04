package report

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/eshaffer321/pw-lease/internal/broker"
	"github.com/eshaffer321/pw-lease/internal/pw"
	"github.com/eshaffer321/pw-lease/internal/timing"
	"github.com/eshaffer321/pw-lease/internal/trace"
)

const (
	DefaultMarker            = "<!-- pw-lease-summary -->"
	DefaultTitle             = "Playwright CI Summary (`pw-lease`)"
	DefaultMaxFailurePackets = 15
	maxGitHubCommentBytes    = 64000
)

// AggregateOptions controls report aggregation and PR Markdown rendering.
type AggregateOptions struct {
	ReportPaths        []string
	TraceBaseDir       string
	DependencyProjects []string
	MaxPacketBytes     int
	MaxFailurePackets  int
	Marker             string
	Title              string
	BrokerSummary      *broker.RunSummary
}

// ShardReportStats summarizes one Playwright JSON report file (typically one shard or batch).
type ShardReportStats struct {
	Name       string `json:"name"`
	DurationMs int64  `json:"duration_ms"`
	Specs      int    `json:"specs"`
	Passed     int    `json:"passed"`
	Failed     int    `json:"failed"`
	Flaky      int    `json:"flaky"`
	Skipped    int    `json:"skipped"`
}

// FailureEntry pairs a failed Playwright test with its deterministic <2 KB FailurePacket.
type FailureEntry struct {
	Failure        pw.TestFailure      `json:"failure"`
	Packet         trace.FailurePacket `json:"packet"`
	PacketMarkdown string              `json:"packet_markdown"`
	TraceParsed    bool                `json:"trace_parsed"`
}

// AggregatedReport is the unified summary across all shard/batch JSON reports.
type AggregatedReport struct {
	Status         string               `json:"status"` // passed, flaky, failed, halted
	TotalReports   int                  `json:"total_reports"`
	TotalSpecs     int                  `json:"total_specs"`
	TotalTests     int                  `json:"total_tests"`
	PassedTests    int                  `json:"passed_tests"`
	FailedTests    int                  `json:"failed_tests"`
	FlakyTests     int                  `json:"flaky_tests"`
	SkippedTests   int                  `json:"skipped_tests"`
	TotalRetries   int                  `json:"total_retries"`
	WallDurationMs int64                `json:"wall_duration_ms"`
	ShardStats     []ShardReportStats   `json:"shard_stats,omitempty"`
	ShardSkew      *timing.SplitMetrics `json:"shard_skew,omitempty"`
	BrokerSummary  *broker.RunSummary   `json:"broker_summary,omitempty"`
	Failures           []FailureEntry       `json:"failures,omitempty"`
	Flaky              []pw.FlakyTest       `json:"flaky,omitempty"`
	TopLevelErrors     []string             `json:"top_level_errors,omitempty"`
	TimingObservations []timing.Observation `json:"-"`
}

// Aggregate reads one or more Playwright JSON reports, parses trace.zip attachments for failures,
// and builds a unified AggregatedReport.
func Aggregate(opts AggregateOptions) (*AggregatedReport, error) {
	if len(opts.ReportPaths) == 0 && opts.BrokerSummary == nil {
		return nil, fmt.Errorf("at least one Playwright JSON report or broker summary is required")
	}
	maxPktBytes := opts.MaxPacketBytes
	if maxPktBytes <= 0 {
		maxPktBytes = trace.DefaultMaxPacketBytes
	}

	paths := append([]string(nil), opts.ReportPaths...)
	sort.Strings(paths)

	agg := &AggregatedReport{
		TotalReports:  len(paths),
		BrokerSummary: opts.BrokerSummary,
	}

	uniqueSpecs := make(map[string]bool)
	seenDepPass := make(map[string]bool)
	seenFailures := make(map[string]bool)
	seenFlaky := make(map[string]bool)
	var shardDurations []int64

	for _, rp := range paths {
		rep, err := pw.ParseJSONReport(rp)
		if err != nil {
			return nil, fmt.Errorf("parse report %s: %w", rp, err)
		}

		// Detect dependency projects so repeated setup runs across shards aren't double-counted.
		manifest := pw.ExtractManifest(rep, "")
		manifest.MarkDependencyProjects(opts.DependencyProjects)
		depProjects := make(map[string]bool, len(manifest.DependencyProjects))
		for _, dp := range manifest.DependencyProjects {
			depProjects[dp] = true
		}

		outcomes := pw.ExtractSpecOutcomes(rep)
		shard := ShardReportStats{
			Name:       filepath.Base(rp),
			DurationMs: int64(rep.Stats.Duration),
			Specs:      len(outcomes),
		}
		if shard.DurationMs <= 0 {
			for _, o := range outcomes {
				shard.DurationMs += o.DurationMs
			}
		}
		if shard.DurationMs > agg.WallDurationMs {
			agg.WallDurationMs = shard.DurationMs
		}
		shardDurations = append(shardDurations, shard.DurationMs)

		for _, te := range rep.Errors {
			msg := pw.StripANSI(strings.TrimSpace(te.Message))
			if msg != "" {
				agg.TopLevelErrors = append(agg.TopLevelErrors, msg)
			}
		}

		for _, o := range outcomes {
			specKey := timing.TimingKey(o.Project, o.File)
			isDep := depProjects[o.Project]
			if isDep && o.FailedCount == 0 && o.FlakyCount == 0 {
				if seenDepPass[specKey] {
					continue
				}
				seenDepPass[specKey] = true
			}

			uniqueSpecs[specKey] = true
			agg.TimingObservations = append(agg.TimingObservations, timing.Observation{
				File:       o.File,
				Project:    o.Project,
				DurationMs: o.DurationMs,
				Status:     o.Status,
			})
			shard.Passed += o.PassedCount
			shard.Failed += o.FailedCount
			shard.Flaky += o.FlakyCount
			shard.Skipped += o.SkippedCount

			agg.PassedTests += o.PassedCount
			agg.FailedTests += o.FailedCount
			agg.FlakyTests += o.FlakyCount
			agg.SkippedTests += o.SkippedCount
			agg.TotalRetries += o.RetryCount

			for _, fl := range o.Failures {
				fkey := fmt.Sprintf("%s|%s|%d|%s", fl.Project, fl.File, fl.Line, fl.Title)
				if seenFailures[fkey] {
					continue
				}
				seenFailures[fkey] = true

				var pt *trace.ParsedTrace
				traceParsed := false
				if resolved := resolveTracePath(fl.TracePath, filepath.Dir(rp), opts.TraceBaseDir); resolved != "" {
					if parsed, parseErr := trace.ParseZipFile(resolved); parseErr == nil {
						pt = parsed
						traceParsed = true
					}
				}
				pkt := trace.BuildPacket(pt, trace.PacketOptions{
					TestTitle:    fl.Title,
					File:         fl.File,
					Line:         fl.Line,
					Project:      fl.Project,
					Status:       fl.Status,
					Retries:      fl.Retries,
					Flaky:        false,
					ErrorMessage: fl.ErrorMessage,
					MaxBytes:     maxPktBytes,
				})
				agg.Failures = append(agg.Failures, FailureEntry{
					Failure:        fl,
					Packet:         pkt,
					PacketMarkdown: pkt.RenderMarkdown(maxPktBytes),
					TraceParsed:    traceParsed,
				})
			}

			for _, fk := range o.FlakyTests {
				k := fmt.Sprintf("%s|%s|%d|%s", fk.Project, fk.File, fk.Line, fk.Title)
				if seenFlaky[k] {
					continue
				}
				seenFlaky[k] = true
				agg.Flaky = append(agg.Flaky, fk)
			}
		}

		agg.ShardStats = append(agg.ShardStats, shard)
	}

	agg.TotalSpecs = len(uniqueSpecs)
	agg.TotalTests = agg.PassedTests + agg.FailedTests + agg.FlakyTests + agg.SkippedTests

	if len(shardDurations) >= 2 {
		skew := timing.ComputeDurationMetrics(shardDurations, agg.TotalSpecs)
		agg.ShardSkew = &skew
	}
	if opts.BrokerSummary != nil && opts.BrokerSummary.WallDurationMs > 0 {
		if agg.WallDurationMs == 0 {
			agg.WallDurationMs = opts.BrokerSummary.WallDurationMs
		}
	}

	sort.Slice(agg.Failures, func(i, j int) bool {
		if agg.Failures[i].Failure.File != agg.Failures[j].Failure.File {
			return agg.Failures[i].Failure.File < agg.Failures[j].Failure.File
		}
		return agg.Failures[i].Failure.Title < agg.Failures[j].Failure.Title
	})
	sort.Slice(agg.Flaky, func(i, j int) bool {
		if agg.Flaky[i].File != agg.Flaky[j].File {
			return agg.Flaky[i].File < agg.Flaky[j].File
		}
		return agg.Flaky[i].Title < agg.Flaky[j].Title
	})

	switch {
	case opts.BrokerSummary != nil && opts.BrokerSummary.Halted:
		agg.Status = "halted"
	case agg.FailedTests > 0 || len(agg.TopLevelErrors) > 0:
		agg.Status = "failed"
	case agg.FlakyTests > 0:
		agg.Status = "flaky"
	default:
		agg.Status = "passed"
	}

	return agg, nil
}

// RenderPRMarkdown formats an AggregatedReport into one crisp GitHub PR comment.
func RenderPRMarkdown(agg *AggregatedReport, opts AggregateOptions) string {
	marker := strings.TrimSpace(opts.Marker)
	if marker == "" {
		marker = DefaultMarker
	}
	title := strings.TrimSpace(opts.Title)
	if title == "" {
		title = DefaultTitle
	}
	maxPkts := opts.MaxFailurePackets
	if maxPkts <= 0 {
		maxPkts = DefaultMaxFailurePackets
	}

	var b strings.Builder
	b.WriteString(marker)
	b.WriteString("\n")

	statusLabel := "PASSED"
	switch agg.Status {
	case "halted":
		statusLabel = "HALTED (SYSTEMIC FAIL-FAST)"
	case "failed":
		statusLabel = "FAILED"
	case "flaky":
		statusLabel = "PASSED WITH FLAKES"
	}

	fmt.Fprintf(&b, "## %s — %s\n\n", title, statusLabel)

	if agg.BrokerSummary != nil && agg.BrokerSummary.Halted {
		fmt.Fprintf(&b, "> **Systemic Fail-Fast Triggered:** %s\n\n", agg.BrokerSummary.HaltReason)
	}

	// Compact KPI summary table.
	b.WriteString("| Passed | Failed | Flaky | Skipped | Retries | Wall Time |\n")
	b.WriteString("| ---: | ---: | ---: | ---: | ---: | ---: |\n")
	fmt.Fprintf(&b, "| %d | %d | %d | %d | %d | %s |\n\n",
		agg.PassedTests, agg.FailedTests, agg.FlakyTests, agg.SkippedTests, agg.TotalRetries,
		formatDurationMs(agg.WallDurationMs))

	// Shard skew metrics (from report files or broker worker telemetry).
	skew := agg.ShardSkew
	if skew == nil && agg.BrokerSummary != nil {
		skew = agg.BrokerSummary.WorkerSkew
	}
	if skew != nil && skew.ShardTotal >= 2 {
		fmt.Fprintf(&b, "**Shard Balance (%d shards):** max `%s` · median `%s` · skew `%s` (`%.1f%%`) · idle waste `%s`\n\n",
			skew.ShardTotal,
			formatDurationMs(skew.MaxShardMs),
			formatDurationMs(skew.MedianShardMs),
			formatDurationMs(skew.SkewMs),
			skew.SkewPct,
			formatDurationMs(skew.IdleWasteMs),
		)
	}

	if agg.BrokerSummary != nil {
		var totalBatches int
		var totalOverhead int64
		for _, w := range agg.BrokerSummary.Workers {
			totalBatches += w.Batches
			totalOverhead += w.SpawnOverheadMs
		}
		avgOverhead := int64(0)
		if totalBatches > 0 {
			avgOverhead = totalOverhead / int64(totalBatches)
		}
		fmt.Fprintf(&b, "**Broker Telemetry (`%s`):** %d batches · avg spawn overhead `%s` · reclaimed leases `%d`\n\n",
			agg.BrokerSummary.RunID, totalBatches, formatDurationMs(avgOverhead), agg.BrokerSummary.ReclaimedLeases)
	}

	if len(agg.TopLevelErrors) > 0 {
		b.WriteString("### Top-Level Runner Errors\n\n")
		for _, e := range agg.TopLevelErrors {
			if len(e) > 500 {
				e = truncateUTF8Bytes(e, 500) + "..."
			}
			fmt.Fprintf(&b, "```\n%s\n```\n", e)
		}
		b.WriteByte('\n')
	}

	// Instant <2 KB Failure Packets.
	if len(agg.Failures) > 0 {
		fmt.Fprintf(&b, "### Failure Packets (%d)\n\n", len(agg.Failures))
		shown := len(agg.Failures)
		if shown > maxPkts {
			shown = maxPkts
		}
		for i := 0; i < shown; i++ {
			fe := agg.Failures[i]
			// Expand the first 3 failures immediately; collapse 4..N so PR stays clean.
			if i < 3 {
				b.WriteString(fe.PacketMarkdown)
				b.WriteString("\n---\n\n")
			} else {
				loc := fe.Failure.File
				if fe.Failure.Line > 0 {
					loc = fmt.Sprintf("%s:%d", loc, fe.Failure.Line)
				}
				fmt.Fprintf(&b, "<details>\n<summary><code>%s</code> — %s</summary>\n\n%s\n</details>\n\n",
					loc, escapeHTMLSummary(fe.Failure.Title), fe.PacketMarkdown)
			}
			if b.Len() > maxGitHubCommentBytes-2048 {
				fmt.Fprintf(&b, "_(%d additional failure packets omitted to stay within GitHub PR comment size limit.)_\n\n", len(agg.Failures)-i-1)
				break
			}
		}
		if len(agg.Failures) > shown {
			fmt.Fprintf(&b, "_(%d additional failures omitted; showing first %d.)_\n\n", len(agg.Failures)-shown, shown)
		}
	}

	// Flaky tests table.
	if len(agg.Flaky) > 0 {
		fmt.Fprintf(&b, "### Flaky Tests (%d passed on retry)\n\n", len(agg.Flaky))
		b.WriteString("| Test | Location | Retries | Duration |\n")
		b.WriteString("| :--- | :--- | ---: | ---: |\n")
		limit := len(agg.Flaky)
		if limit > 25 {
			limit = 25
		}
		for i := 0; i < limit; i++ {
			fk := agg.Flaky[i]
			loc := fk.File
			if fk.Line > 0 {
				loc = fmt.Sprintf("%s:%d", loc, fk.Line)
			}
			fmt.Fprintf(&b, "| %s | `%s` | %d | %s |\n",
				strings.ReplaceAll(fk.Title, "|", "\\|"), loc, fk.Retries, formatDurationMs(fk.DurationMs))
		}
		if len(agg.Flaky) > limit {
			fmt.Fprintf(&b, "\n_(+%d more flaky tests)_\n", len(agg.Flaky)-limit)
		}
		b.WriteByte('\n')
	}

	// Multi-shard breakdown.
	if len(agg.ShardStats) >= 2 {
		b.WriteString("<details>\n<summary>Shard Timing Breakdown</summary>\n\n")
		b.WriteString("| Report | Duration | Specs | Passed | Failed | Flaky |\n")
		b.WriteString("| :--- | ---: | ---: | ---: | ---: | ---: |\n")
		for _, sh := range agg.ShardStats {
			fmt.Fprintf(&b, "| `%s` | %s | %d | %d | %d | %d |\n",
				sh.Name, formatDurationMs(sh.DurationMs), sh.Specs, sh.Passed, sh.Failed, sh.Flaky)
		}
		b.WriteString("\n</details>\n")
	}

	out := strings.TrimRight(b.String(), "\n") + "\n"
	if len(out) > maxGitHubCommentBytes {
		out = truncateUTF8Bytes(out, maxGitHubCommentBytes-40) + "\n\n_(truncated for GitHub comment limit)_\n"
	}
	return out
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		if maxBytes <= 0 {
			return ""
		}
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func resolveTracePath(tracePath, reportDir, traceBaseDir string) string {
	if strings.TrimSpace(tracePath) == "" {
		return ""
	}
	norm := strings.ReplaceAll(tracePath, "\\", "/")
	base := filepath.Base(norm)
	parent := filepath.Base(filepath.Dir(norm))
	parentAndBase := ""
	if parent != "" && parent != "." && parent != "/" {
		parentAndBase = filepath.Join(parent, base)
	}

	var candidates []string
	candidates = append(candidates, tracePath)
	if !filepath.IsAbs(tracePath) {
		if traceBaseDir != "" {
			candidates = append(candidates, filepath.Join(traceBaseDir, tracePath))
		}
		if reportDir != "" {
			candidates = append(candidates, filepath.Join(reportDir, tracePath))
		}
	} else {
		// Playwright reports store absolute runner paths (e.g. /home/runner/work/.../test-results/<test-slug>-retry1/trace.zip).
		// When a separate CI report job downloads artifacts into traceBaseDir, match by `<parent>/<base>` and `test-results/...`.
		if idx := strings.LastIndex(norm, "/test-results/"); idx >= 0 {
			relFromTestResults := norm[idx+1:] // "test-results/<slug>/trace.zip"
			relInsideTestResults := strings.TrimPrefix(relFromTestResults, "test-results/")
			for _, root := range []string{traceBaseDir, reportDir} {
				if root != "" {
					candidates = append(candidates,
						filepath.Join(root, filepath.FromSlash(relFromTestResults)),
						filepath.Join(root, filepath.FromSlash(relInsideTestResults)),
					)
				}
			}
		}
		for _, root := range []string{traceBaseDir, reportDir} {
			if root != "" {
				if parentAndBase != "" {
					candidates = append(candidates, filepath.Join(root, parentAndBase))
				}
				candidates = append(candidates, filepath.Join(root, base))
			}
		}
	}
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && !info.IsDir() {
			return c
		}
	}

	// Fallback: walk nested artifact layouts (e.g. actions/download-artifact creating
	// `<traceBaseDir>/<artifact-name>/test-results/<test-slug>-retry1/trace.zip`).
	// Prefer the report's own artifact root first, and reject ambiguous multi-matches.
	if parentAndBase != "" {
		wantSuffix := "/" + strings.ToLower(filepath.ToSlash(parentAndBase))
		if reportDir != "" && traceBaseDir != "" {
			if artifactRoot := findContainingArtifactRoot(reportDir, traceBaseDir); artifactRoot != "" {
				if match := findUniqueSuffixMatch(artifactRoot, wantSuffix); match != "" {
					return match
				}
			}
		}
		if traceBaseDir != "" {
			if match := findUniqueSuffixMatch(traceBaseDir, wantSuffix); match != "" {
				return match
			}
		}
	}
	return ""
}

// findContainingArtifactRoot returns the top-level subdirectory of baseDir containing reportDir
// (e.g. `artifacts/pw-lease-shard-1` for reportDir `artifacts/pw-lease-shard-1/pw-lease-reports`).
func findContainingArtifactRoot(reportDir, baseDir string) string {
	absReport, err1 := filepath.Abs(reportDir)
	absBase, err2 := filepath.Abs(baseDir)
	if err1 != nil || err2 != nil {
		return ""
	}
	rel, err := filepath.Rel(absBase, absReport)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") {
		return ""
	}
	parts := strings.Split(filepath.ToSlash(rel), "/")
	if len(parts) == 0 || parts[0] == "" {
		return ""
	}
	return filepath.Join(absBase, parts[0])
}

func findUniqueSuffixMatch(root, wantSuffix string) string {
	var matches []string
	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if strings.HasSuffix("/"+strings.ToLower(filepath.ToSlash(p)), wantSuffix) {
			matches = append(matches, p)
			if len(matches) > 1 {
				return filepath.SkipAll
			}
		}
		return nil
	})
	if len(matches) == 1 {
		return matches[0]
	}
	return ""
}

func formatDurationMs(ms int64) string {
	if ms <= 0 {
		return "0s"
	}
	d := time.Duration(ms) * time.Millisecond
	if d < time.Second {
		return fmt.Sprintf("%dms", ms)
	}
	if d < time.Minute {
		return fmt.Sprintf("%.1fs", d.Seconds())
	}
	mins := int(d / time.Minute)
	secs := (d % time.Minute).Seconds()
	return fmt.Sprintf("%dm%.1fs", mins, secs)
}

func escapeHTMLSummary(s string) string {
	r := strings.NewReplacer("<", "&lt;", ">", "&gt;")
	return r.Replace(s)
}
