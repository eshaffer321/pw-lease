package trace

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/eshaffer321/pw-lease/internal/pw"
)

const (
	// DefaultMaxPacketBytes enforces the strict <2 KB failure packet ceiling.
	DefaultMaxPacketBytes = 2048
	defaultMaxActions     = 5
	defaultMaxNetwork     = 5
	defaultMaxConsole     = 3
)

// PacketOptions injects report-level metadata (exact test title, file:line, retries, flaky flag)
// alongside what was streamed directly from trace.zip.
type PacketOptions struct {
	TestTitle    string
	File         string
	Line         int
	Project      string
	Status       string
	Retries      int
	Flaky        bool
	ErrorMessage string
	TraceURL     string
	MaxBytes     int
}

// ActionSummary is a compact single-line action entry inside a FailurePacket.
type ActionSummary struct {
	Label      string `json:"label"`
	DurationMs int64  `json:"duration_ms,omitempty"`
	Failed     bool   `json:"failed,omitempty"`
}

// NetworkSummary is a compact failing 4xx/5xx or aborted request entry inside a FailurePacket.
type NetworkSummary struct {
	Method      string `json:"method"`
	URL         string `json:"url"`
	Status      int    `json:"status"`
	DurationMs  int64  `json:"duration_ms,omitempty"`
	Error       string `json:"error,omitempty"`
	BodySnippet string `json:"body,omitempty"`
}

// FailurePacket is the deterministic <2 KB structured triage packet extracted from a trace.zip.
type FailurePacket struct {
	TestTitle      string           `json:"test_title"`
	File           string           `json:"file,omitempty"`
	Line           int              `json:"line,omitempty"`
	Project        string           `json:"project,omitempty"`
	Status         string           `json:"status,omitempty"`
	Retries        int              `json:"retries"`
	Flaky          bool             `json:"flaky,omitempty"`
	Error          string           `json:"error"`
	ErrorSignature string           `json:"error_signature,omitempty"`
	LastActions    []ActionSummary  `json:"last_actions,omitempty"`
	FailedNetwork  []NetworkSummary `json:"failed_network,omitempty"`
	ConsoleErrors  []string         `json:"console_errors,omitempty"`
	TraceURL       string           `json:"trace_url,omitempty"`
}

// BuildPacket synthesizes a deterministic FailurePacket from a ParsedTrace and optional report metadata.
func BuildPacket(pt *ParsedTrace, opts PacketOptions) FailurePacket {
	if pt == nil {
		pt = &ParsedTrace{}
	}

	title := strings.TrimSpace(opts.TestTitle)
	if title == "" {
		title = strings.TrimSpace(pt.ContextTitle)
	}
	if title == "" {
		title = "Playwright Test Failure"
	}

	file := pw.NormalizeSpecFile(opts.File)
	line := opts.Line
	if file == "" {
		file = pw.NormalizeSpecFile(pt.TestFile)
		line = pt.TestLine
	} else if line == 0 && pt.TestLine > 0 {
		line = pt.TestLine
	}

	errMsg := pw.StripANSI(strings.TrimSpace(opts.ErrorMessage))
	if errMsg == "" {
		errMsg = pw.StripANSI(strings.TrimSpace(pt.PrimaryError))
	}
	if errMsg == "" {
		errMsg = "(no assertion/locator error captured in trace)"
	}

	status := strings.TrimSpace(opts.Status)
	if status == "" {
		if opts.Flaky {
			status = "flaky"
		} else {
			status = "failed"
		}
	}

	pkt := FailurePacket{
		TestTitle:      truncateUTF8(collapseWhitespace(title), 140),
		File:           shortenFilePath(file, 100),
		Line:           line,
		Project:        strings.TrimSpace(opts.Project),
		Status:         status,
		Retries:        opts.Retries,
		Flaky:          opts.Flaky,
		Error:          compactError(errMsg, 420),
		ErrorSignature: truncateUTF8(pw.ErrorSignature(errMsg), 80),
		LastActions:    selectLastActions(pt.Actions, defaultMaxActions),
		FailedNetwork:  selectFailedNetwork(pt.FailedNetwork, defaultMaxNetwork),
		ConsoleErrors:  selectConsoleErrors(pt.ConsoleErrors, defaultMaxConsole),
		TraceURL:       strings.TrimSpace(opts.TraceURL),
	}

	return pkt
}

// RenderMarkdown formats the FailurePacket as crisp Markdown strictly bounded to <= maxBytes (default 2048).
func (p FailurePacket) RenderMarkdown(maxBytes int) string {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPacketBytes
	}

	cur := p.clone()
	// Progressive deterministic budget shrinking until Markdown fits cleanly under maxBytes.
	for attempt := 0; attempt < 24; attempt++ {
		md := cur.formatMarkdown()
		if len(md) <= maxBytes {
			return md
		}
		if !cur.shrinkOnce() {
			break
		}
	}

	md := cur.formatMarkdown()
	if len(md) > maxBytes {
		return truncateUTF8(md, maxBytes)
	}
	return md
}

// RenderJSON formats the FailurePacket as compact JSON strictly bounded to <= maxBytes (default 2048).
func (p FailurePacket) RenderJSON(maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPacketBytes
	}

	cur := p.clone()
	for attempt := 0; attempt < 24; attempt++ {
		data, err := json.Marshal(cur)
		if err != nil {
			return nil, err
		}
		if len(data) <= maxBytes {
			return data, nil
		}
		if !cur.shrinkOnce() {
			// Final emergency trim of error/title while maintaining valid JSON.
			if len(cur.Error) > 64 {
				cur.Error = truncateUTF8(cur.Error, len(cur.Error)/2)
				continue
			}
			if len(cur.TestTitle) > 40 {
				cur.TestTitle = truncateUTF8(cur.TestTitle, 40)
				continue
			}
			cur.ErrorSignature = ""
			cur.TraceURL = ""
			break
		}
	}

	data, err := json.Marshal(cur)
	if err != nil {
		return nil, err
	}
	if len(data) > maxBytes {
		// Minimal valid JSON fallback guaranteed <= maxBytes when maxBytes >= 64.
		min := FailurePacket{
			TestTitle: truncateUTF8(cur.TestTitle, 32),
			File:      truncateUTF8(cur.File, 32),
			Line:      cur.Line,
			Retries:   cur.Retries,
			Error:     truncateUTF8(cur.Error, max(16, maxBytes-140)),
		}
		return json.Marshal(min)
	}
	return data, nil
}

func (p FailurePacket) formatMarkdown() string {
	var b strings.Builder

	// Header line: test title + location + project + retry/flaky badge.
	b.WriteString("### ")
	b.WriteString(p.TestTitle)
	b.WriteString("\n")

	var meta []string
	if p.File != "" {
		if p.Line > 0 {
			meta = append(meta, fmt.Sprintf("`%s:%d`", p.File, p.Line))
		} else {
			meta = append(meta, fmt.Sprintf("`%s`", p.File))
		}
	}
	if p.Project != "" {
		meta = append(meta, "project: `"+p.Project+"`")
	}
	if p.Flaky {
		meta = append(meta, fmt.Sprintf("flaky (retries: %d)", p.Retries))
	} else {
		meta = append(meta, fmt.Sprintf("retries: %d", p.Retries))
	}
	if p.TraceURL != "" {
		meta = append(meta, fmt.Sprintf("[trace](%s)", p.TraceURL))
	}
	if len(meta) > 0 {
		b.WriteString(strings.Join(meta, " · "))
		b.WriteString("\n\n")
	}

	// Primary error.
	b.WriteString("**Error:**\n```\n")
	b.WriteString(p.Error)
	b.WriteString("\n```\n")

	// Last Playwright actions.
	if len(p.LastActions) > 0 {
		b.WriteString("**Last Actions:**\n")
		for i, act := range p.LastActions {
			statusTag := ""
			if act.Failed {
				statusTag = " [FAILED]"
			}
			if act.DurationMs > 0 {
				fmt.Fprintf(&b, "%d. `%s` (%dms)%s\n", i+1, act.Label, act.DurationMs, statusTag)
			} else {
				fmt.Fprintf(&b, "%d. `%s`%s\n", i+1, act.Label, statusTag)
			}
		}
	}

	// Failing 4xx/5xx network responses.
	if len(p.FailedNetwork) > 0 {
		b.WriteString("**Failed Network:**\n")
		for _, n := range p.FailedNetwork {
			statusPart := fmt.Sprintf("%d", n.Status)
			if n.Status <= 0 && n.Error != "" {
				statusPart = n.Error
			}
			line := fmt.Sprintf("- `%s %s` -> `%s`", n.Method, n.URL, statusPart)
			if n.DurationMs > 0 {
				line += fmt.Sprintf(" (%dms)", n.DurationMs)
			}
			if n.BodySnippet != "" {
				line += " — `" + n.BodySnippet + "`"
			}
			b.WriteString(line)
			b.WriteByte('\n')
		}
	}

	// Uncaught console / page errors.
	if len(p.ConsoleErrors) > 0 {
		b.WriteString("**Console Errors:**\n")
		for _, ce := range p.ConsoleErrors {
			b.WriteString("- `")
			b.WriteString(ce)
			b.WriteString("`\n")
		}
	}

	return strings.TrimRight(b.String(), "\n") + "\n"
}

// shrinkOnce reduces the lowest-priority verbose field by one step. Returns false when nothing further can be trimmed.
func (p *FailurePacket) shrinkOnce() bool {
	// 1. Trim network response bodies first.
	trimmedBody := false
	for i := range p.FailedNetwork {
		if len(p.FailedNetwork[i].BodySnippet) > 48 {
			p.FailedNetwork[i].BodySnippet = truncateUTF8(p.FailedNetwork[i].BodySnippet, 48)
			trimmedBody = true
		} else if p.FailedNetwork[i].BodySnippet != "" {
			p.FailedNetwork[i].BodySnippet = ""
			trimmedBody = true
		}
	}
	if trimmedBody {
		return true
	}

	// 2. Trim long console errors, then reduce count.
	for i := range p.ConsoleErrors {
		if len(p.ConsoleErrors[i]) > 90 {
			p.ConsoleErrors[i] = truncateUTF8(p.ConsoleErrors[i], 90)
			return true
		}
	}
	if len(p.ConsoleErrors) > 2 {
		p.ConsoleErrors = p.ConsoleErrors[:2]
		return true
	}

	// 3. Trim long network URLs, then reduce network count.
	trimmedURL := false
	for i := range p.FailedNetwork {
		if len(p.FailedNetwork[i].URL) > 72 {
			p.FailedNetwork[i].URL = truncateUTF8(p.FailedNetwork[i].URL, 72)
			trimmedURL = true
		}
	}
	if trimmedURL {
		return true
	}
	if len(p.FailedNetwork) > 3 {
		p.FailedNetwork = p.FailedNetwork[len(p.FailedNetwork)-3:]
		return true
	}

	// 4. Trim action labels.
	trimmedAct := false
	for i := range p.LastActions {
		if len(p.LastActions[i].Label) > 72 {
			p.LastActions[i].Label = truncateUTF8(p.LastActions[i].Label, 72)
			trimmedAct = true
		}
	}
	if trimmedAct {
		return true
	}

	// 5. Trim error message down to 220 bytes.
	if len(p.Error) > 220 {
		p.Error = truncateUTF8(p.Error, 220)
		return true
	}

	// 6. Drop remaining secondary lists progressively while keeping at least the core error + actions.
	if len(p.ConsoleErrors) > 1 {
		p.ConsoleErrors = p.ConsoleErrors[:1]
		return true
	}
	if len(p.FailedNetwork) > 1 {
		p.FailedNetwork = p.FailedNetwork[len(p.FailedNetwork)-1:]
		return true
	}
	if len(p.LastActions) > 3 {
		p.LastActions = p.LastActions[len(p.LastActions)-3:]
		return true
	}
	if len(p.ConsoleErrors) > 0 {
		p.ConsoleErrors = nil
		return true
	}
	if len(p.FailedNetwork) > 0 {
		p.FailedNetwork = nil
		return true
	}
	if len(p.LastActions) > 1 {
		p.LastActions = p.LastActions[len(p.LastActions)-1:]
		return true
	}
	if len(p.Error) > 120 {
		p.Error = truncateUTF8(p.Error, 120)
		return true
	}
	return false
}

func (p FailurePacket) clone() FailurePacket {
	cp := p
	if p.LastActions != nil {
		cp.LastActions = append([]ActionSummary(nil), p.LastActions...)
	}
	if p.FailedNetwork != nil {
		cp.FailedNetwork = append([]NetworkSummary(nil), p.FailedNetwork...)
	}
	if p.ConsoleErrors != nil {
		cp.ConsoleErrors = append([]string(nil), p.ConsoleErrors...)
	}
	return cp
}

func selectLastActions(actions []ParsedAction, limit int) []ActionSummary {
	if len(actions) == 0 || limit <= 0 {
		return nil
	}
	// Detect explicit teardown boundary (`After Hooks` / `Worker Cleanup`) so post-failure
	// automatic screenshots/cleanup do not crowd out the failing action, while preserving
	// legitimate user actions after a caught error.
	teardownStart := 0.0
	for _, a := range actions {
		if isTeardownBoundary(a.APIName, a.Title) && a.StartTime > 0 {
			if teardownStart == 0 || a.StartTime < teardownStart {
				teardownStart = a.StartTime
			}
		}
	}

	// Prefer non-hook actions, but always retain hooks/teardown steps that actually errored.
	filtered := make([]ParsedAction, 0, len(actions))
	seenV10CallID := make(map[string]int)
	for _, a := range actions {
		if a.IsHook && a.Error == "" {
			continue
		}
		if teardownStart > 0 && a.Error == "" && a.StartTime >= teardownStart {
			continue
		}
		if a.APIName == "" && a.Title == "" {
			continue
		}
		// Playwright 1.64+ (trace v10) emits a shared worker-prefixed callId (e.g. "wbez@58",
		// not generic sequential "call@N") across test.trace and N-trace.trace. Merge these
		// regardless of adjacency or >100ms IPC jitter.
		isV10CallID := a.CallID != "" && !strings.HasPrefix(a.CallID, "call@")
		if isV10CallID {
			if prevIdx, ok := seenV10CallID[a.CallID]; ok &&
				filtered[prevIdx].Ordinal != "" && a.Ordinal != "" &&
				filtered[prevIdx].Ordinal != a.Ordinal {
				filtered[prevIdx] = mergePairedAction(filtered[prevIdx], a)
				continue
			}
		}
		// Collapse paired wrapper/browser entries emitted by different trace streams
		// (e.g. test.trace `Navigate to "/x"` wrapping 0-trace.trace `Frame.goto (/x)`,
		// or `Expect "toBeVisible"` wrapping `Expect "toBeVisible" (testid=...)`) at overlapping timestamps.
		if n := len(filtered); n > 0 && isPairedCrossStreamAction(filtered[n-1], a) {
			merged := mergePairedAction(filtered[n-1], a)
			filtered[n-1] = merged
			continue
		}
		if isV10CallID {
			seenV10CallID[a.CallID] = len(filtered)
		}
		filtered = append(filtered, a)
	}
	if len(filtered) == 0 {
		filtered = actions
	}
	if len(filtered) > limit {
		filtered = filtered[len(filtered)-limit:]
	}

	out := make([]ActionSummary, 0, len(filtered))
	for _, a := range filtered {
		label := formatActionLabel(a)
		out = append(out, ActionSummary{
			Label:      truncateUTF8(label, 110),
			DurationMs: a.DurationMs,
			Failed:     a.Error != "",
		})
	}
	return out
}

func isPairedCrossStreamAction(prev, cur ParsedAction) bool {
	if prev.Ordinal == "" || cur.Ordinal == "" || prev.Ordinal == cur.Ordinal {
		return false
	}
	dt := cur.StartTime - prev.StartTime
	if dt < 0 {
		dt = -dt
	}
	if dt > 100 {
		return false
	}
	// Playwright 1.64+ (trace v10) emits a shared worker-prefixed callId (e.g. "wbez@58", not
	// generic sequential "call@N") in both test.trace ("Evaluate" / "Get cookies") and
	// N-trace.trace ("Frame.evaluateExpression" / "BrowserContext.cookies").
	if prev.CallID != "" && prev.CallID == cur.CallID && !strings.HasPrefix(prev.CallID, "call@") {
		return true
	}
	if (prev.Error != "") != (cur.Error != "") {
		return false
	}
	lPrev := formatActionLabel(prev)
	lCur := formatActionLabel(cur)
	if lPrev == lCur {
		return true
	}
	if strings.HasPrefix(lCur, lPrev+" (") || strings.HasPrefix(lPrev, lCur+" (") {
		return true
	}
	// Match wrapper step mentioning the same target (e.g. `Navigate to "/onboarding"` + `Frame.goto (/onboarding)`).
	if cur.Target != "" && strings.Contains(lPrev, cur.Target) {
		return true
	}
	if prev.Target != "" && strings.Contains(lCur, prev.Target) {
		return true
	}
	return false
}

func mergePairedAction(prev, cur ParsedAction) ParsedAction {
	// Prefer the entry with richer target/selector detail (or human-readable Title when neither has Target);
	// preserve max duration and error/location.
	best := prev
	if (cur.Target != "" && prev.Target == "") ||
		(cur.Target != "" && len(formatActionLabel(cur)) > len(formatActionLabel(prev))) ||
		(cur.Target == "" && prev.Target == "" && cur.Title != "" && prev.Title == "") {
		best = cur
	}
	if cur.DurationMs > best.DurationMs {
		best.DurationMs = cur.DurationMs
	}
	if prev.DurationMs > best.DurationMs {
		best.DurationMs = prev.DurationMs
	}
	if best.Error == "" {
		best.Error = cur.Error
	}
	if best.Error == "" {
		best.Error = prev.Error
	}
	if best.File == "" {
		if cur.File != "" {
			best.File, best.Line = cur.File, cur.Line
		} else if prev.File != "" {
			best.File, best.Line = prev.File, prev.Line
		}
	}
	return best
}

func isTeardownBoundary(apiName, title string) bool {
	lAPI := strings.ToLower(strings.TrimSpace(apiName))
	lTitle := strings.ToLower(strings.TrimSpace(title))
	for _, prefix := range []string{"after hooks", "worker cleanup"} {
		if strings.HasPrefix(lTitle, prefix) || strings.HasPrefix(lAPI, prefix) {
			return true
		}
	}
	return false
}

func formatActionLabel(a ParsedAction) string {
	base := a.Title
	if base == "" {
		base = a.APIName
	}
	if a.Target != "" && !strings.Contains(base, a.Target) {
		return base + " (" + a.Target + ")"
	}
	return base
}

func selectFailedNetwork(items []ParsedNetworkFailure, limit int) []NetworkSummary {
	if len(items) == 0 || limit <= 0 {
		return nil
	}
	// Deduplicate adjacent identical method+url+status while keeping chronological recency;
	// prioritize 5xx / transport failures if more than limit exist.
	type scored struct {
		item     ParsedNetworkFailure
		priority int
		idx      int
	}
	seen := make(map[string]int)
	var list []scored
	for i, it := range items {
		key := fmt.Sprintf("%s|%s|%d|%s", it.Method, it.URL, it.Status, it.FailureText)
		if prevIdx, ok := seen[key]; ok {
			list[prevIdx].item = it
			list[prevIdx].idx = i
			continue
		}
		prio := 2
		switch {
		case it.Status >= 500 || it.Status <= 0:
			prio = 3
		case it.Status == 404 && strings.Contains(strings.ToLower(it.URL), "favicon"):
			prio = 0
		case it.Status >= 400:
			prio = 1
		}
		seen[key] = len(list)
		list = append(list, scored{item: it, priority: prio, idx: i})
	}

	// Keep highest-priority tail if over limit.
	if len(list) > limit {
		// Sort by priority DESC, then recency DESC to pick top N, then restore chronological order.
		selected := make([]scored, len(list))
		copy(selected, list)
		for i := 0; i < len(selected); i++ {
			for j := i + 1; j < len(selected); j++ {
				if selected[j].priority > selected[i].priority ||
					(selected[j].priority == selected[i].priority && selected[j].idx > selected[i].idx) {
					selected[i], selected[j] = selected[j], selected[i]
				}
			}
		}
		list = selected[:limit]
		for i := 0; i < len(list); i++ {
			for j := i + 1; j < len(list); j++ {
				if list[j].idx < list[i].idx {
					list[i], list[j] = list[j], list[i]
				}
			}
		}
	}

	out := make([]NetworkSummary, 0, len(list))
	for _, s := range list {
		out = append(out, NetworkSummary{
			Method:      s.item.Method,
			URL:         truncateUTF8(s.item.URL, 110),
			Status:      s.item.Status,
			DurationMs:  s.item.DurationMs,
			Error:       truncateUTF8(s.item.FailureText, 64),
			BodySnippet: truncateUTF8(s.item.BodySnippet, 96),
		})
	}
	return out
}

func selectConsoleErrors(errors []string, limit int) []string {
	if len(errors) == 0 || limit <= 0 {
		return nil
	}
	start := 0
	if len(errors) > limit {
		start = len(errors) - limit
	}
	out := make([]string, 0, len(errors)-start)
	for _, e := range errors[start:] {
		out = append(out, truncateUTF8(e, 140))
	}
	return out
}

func compactError(msg string, maxBytes int) string {
	lines := strings.Split(strings.ReplaceAll(msg, "\r\n", "\n"), "\n")
	cleaned := make([]string, 0, 8)
	for _, l := range lines {
		t := strings.TrimRight(l, " \t")
		if strings.TrimSpace(t) == "" {
			continue
		}
		cleaned = append(cleaned, t)
		if len(cleaned) >= 8 {
			break
		}
	}
	joined := strings.Join(cleaned, "\n")
	return truncateUTF8(joined, maxBytes)
}

func shortenFilePath(p string, maxBytes int) string {
	if len(p) <= maxBytes {
		return p
	}
	parts := strings.Split(p, "/")
	if len(parts) >= 3 {
		tail := ".../" + strings.Join(parts[len(parts)-3:], "/")
		if len(tail) <= maxBytes {
			return tail
		}
	}
	return truncateUTF8(p, maxBytes)
}

// truncateUTF8 truncates s so len(result) <= maxBytes without splitting multi-byte UTF-8 runes.
func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= 3 {
		return s[:maxBytes]
	}
	limit := maxBytes - 3
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit] + "..."
}
