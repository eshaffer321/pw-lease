package trace

import (
	"archive/zip"
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"path"
	"regexp"
	"sort"
	"strings"

	"github.com/eshaffer321/pw-lease/internal/pw"
)

const (
	// maxJSONLLineBytes caps per-line allocation while streaming trace JSONL.
	// Action/network/console events are typically <8 KB; multi-MB lines are DOM snapshots or screencasts.
	maxJSONLLineBytes = 512 * 1024
	// maxResourceBodyRead caps how many bytes we read from resources/<sha1> for a failing API body snippet.
	maxResourceBodyRead = 1024
	// maxResourceEntryBytes skips large binary resources (images, PDFs, videos).
	maxResourceEntryBytes = 64 * 1024
)

// ParsedAction is one Playwright call reconstructed from trace JSONL events.
type ParsedAction struct {
	Ordinal    string
	CallID     string
	APIName    string
	Title      string
	Target     string
	StartTime  float64
	EndTime    float64
	DurationMs int64
	File       string
	Line       int
	Error      string
	IsHook     bool
}

// ParsedNetworkFailure captures one failing 4xx/5xx or aborted network request from trace.network.
type ParsedNetworkFailure struct {
	Method      string
	URL         string
	Status      int
	StatusText  string
	DurationMs  int64
	FailureText string
	BodySnippet string
	StartedAt   string
}

// ParsedTrace holds the extracted structured facts from a Playwright trace.zip.
type ParsedTrace struct {
	SourcePath      string
	ZipSizeBytes    int64
	BrowserName     string
	ContextTitle    string
	TestFile        string
	TestLine        int
	PrimaryError    string
	Actions         []ParsedAction
	FailedNetwork   []ParsedNetworkFailure
	ConsoleErrors   []string
	SkippedBigLines int
}

// ParseZipFile streams and parses a Playwright trace.zip file from disk without loading the whole archive into memory.
func ParseZipFile(zipPath string) (*ParsedTrace, error) {
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return nil, fmt.Errorf("open trace zip %s: %w", zipPath, err)
	}
	defer zr.Close()

	pt, err := ParseZipReader(&zr.Reader)
	if err != nil {
		return nil, err
	}
	pt.SourcePath = zipPath
	var totalCompressed int64
	for _, f := range zr.File {
		totalCompressed += int64(f.CompressedSize64)
	}
	pt.ZipSizeBytes = totalCompressed
	return pt, nil
}

// ParseZipReader streams a Playwright trace archive from an open *zip.Reader.
func ParseZipReader(zr *zip.Reader) (*ParsedTrace, error) {
	pt := &ParsedTrace{}

	var traceFiles []*zip.File
	var networkFiles []*zip.File
	var stackFiles []*zip.File
	resources := make(map[string]*zip.File)

	for _, f := range zr.File {
		name := strings.TrimPrefix(path.Clean(strings.ReplaceAll(f.Name, "\\", "/")), "./")
		lower := strings.ToLower(name)
		switch {
		case strings.HasSuffix(lower, ".trace"):
			traceFiles = append(traceFiles, f)
		case strings.HasSuffix(lower, ".network"):
			networkFiles = append(networkFiles, f)
		case strings.HasSuffix(lower, ".stacks"):
			stackFiles = append(stackFiles, f)
		case strings.HasPrefix(lower, "resources/"):
			resources[path.Base(name)] = f
			resources[name] = f
		}
	}

	// Deterministic file processing order.
	sort.Slice(traceFiles, func(i, j int) bool { return traceFiles[i].Name < traceFiles[j].Name })
	sort.Slice(networkFiles, func(i, j int) bool { return networkFiles[i].Name < networkFiles[j].Name })
	sort.Slice(stackFiles, func(i, j int) bool { return stackFiles[i].Name < stackFiles[j].Name })

	// 1. Optional *.stacks lookup (Playwright v7+ compressed call stacks).
	// Keyed by "<ordinal>:<callId>" so test.trace and 0-trace.trace call@N IDs never collide.
	callStacks := make(map[string]stackLoc)
	for _, sf := range stackFiles {
		ord := traceOrdinal(sf.Name)
		_ = parseStacksFile(sf, ord, callStacks)
	}

	// 2. Stream *.trace JSONL files.
	actionsByCall := make(map[string]*ParsedAction)
	var actionOrder []string
	seenConsole := make(map[string]bool)

	for _, tf := range traceFiles {
		ord := traceOrdinal(tf.Name)
		rc, err := tf.Open()
		if err != nil {
			return nil, fmt.Errorf("open %s: %w", tf.Name, err)
		}
		err = streamJSONLines(rc, maxJSONLLineBytes, func(line []byte) {
			parseTraceEventLine(ord, line, pt, actionsByCall, &actionOrder, callStacks, seenConsole)
		}, &pt.SkippedBigLines)
		_ = rc.Close()
		if err != nil {
			return nil, fmt.Errorf("stream %s: %w", tf.Name, err)
		}
	}

	// Reconstruct actions ordered chronologically by StartTime (with deterministic fallback).
	actions := make([]ParsedAction, 0, len(actionOrder))
	for _, cid := range actionOrder {
		a := actionsByCall[cid]
		if a == nil {
			continue
		}
		if a.EndTime > a.StartTime && a.DurationMs == 0 {
			a.DurationMs = int64(a.EndTime - a.StartTime)
		}
		actions = append(actions, *a)
	}
	sort.SliceStable(actions, func(i, j int) bool {
		return actions[i].StartTime < actions[j].StartTime
	})
	pt.Actions = actions

	// If primary error wasn't set by a top-level error event, pick the last failing action's error.
	if pt.PrimaryError == "" {
		for i := len(actions) - 1; i >= 0; i-- {
			if actions[i].Error != "" {
				pt.PrimaryError = actions[i].Error
				if pt.TestFile == "" && actions[i].File != "" {
					pt.TestFile = actions[i].File
					pt.TestLine = actions[i].Line
				}
				break
			}
		}
	}
	// Fallback TestFile/Line from any user action with stack info.
	if pt.TestFile == "" {
		for i := len(actions) - 1; i >= 0; i-- {
			if actions[i].File != "" {
				pt.TestFile = actions[i].File
				pt.TestLine = actions[i].Line
				break
			}
		}
	}

	// 3. Stream *.network JSONL files.
	for _, nf := range networkFiles {
		rc, err := nf.Open()
		if err != nil {
			return nil, fmt.Errorf("open %s: %w", nf.Name, err)
		}
		err = streamJSONLines(rc, maxJSONLLineBytes, func(line []byte) {
			parseNetworkEventLine(line, pt, resources)
		}, &pt.SkippedBigLines)
		_ = rc.Close()
		if err != nil {
			return nil, fmt.Errorf("stream %s: %w", nf.Name, err)
		}
	}

	return pt, nil
}

type stackLoc struct {
	File string
	Line int
}

// streamJSONLines reads newline-delimited JSON safely without OOMing on multi-MB snapshot lines.
func streamJSONLines(r io.Reader, maxBytes int, fn func([]byte), skipped *int) error {
	br := bufio.NewReaderSize(r, 64*1024)
	var lineBuf bytes.Buffer

	for {
		lineBuf.Reset()
		oversized := false
		for {
			frag, err := br.ReadSlice('\n')
			if err == bufio.ErrBufferFull {
				if !oversized {
					if lineBuf.Len()+len(frag) > maxBytes {
						oversized = true
						lineBuf.Reset()
					} else {
						lineBuf.Write(frag)
					}
				}
				continue
			}
			if !oversized && len(frag) > 0 {
				if lineBuf.Len()+len(frag) > maxBytes {
					oversized = true
					lineBuf.Reset()
				} else {
					lineBuf.Write(frag)
				}
			}
			if err == io.EOF {
				if oversized {
					if skipped != nil {
						*skipped++
					}
				} else if line := bytes.TrimSpace(lineBuf.Bytes()); len(line) > 0 {
					fn(line)
				}
				return nil
			}
			if err != nil {
				return err
			}
			// Completed one full line ending in '\n'.
			break
		}

		if oversized {
			if skipped != nil {
				*skipped++
			}
			continue
		}
		if line := bytes.TrimSpace(lineBuf.Bytes()); len(line) > 0 {
			fn(line)
		}
	}
}

type traceLineRaw struct {
	Type        string          `json:"type"`
	CallID      string          `json:"callId"`
	StartTime   float64         `json:"startTime"`
	EndTime     float64         `json:"endTime"`
	Time        float64         `json:"time"`
	Class       string          `json:"class"`
	Method      string          `json:"method"`
	APIName     string          `json:"apiName"`
	Title       string          `json:"title"`
	Subtitle    string          `json:"subtitle"`
	Group       string          `json:"group"`
	BrowserName string          `json:"browserName"`
	MessageType string          `json:"messageType"`
	Text        string          `json:"text"`
	Message     string          `json:"message"`
	Params      json.RawMessage `json:"params"`
	Error       json.RawMessage `json:"error"`
	Stack       []stackFrameRaw `json:"stack"`
}

type stackFrameRaw struct {
	File     string `json:"file"`
	Line     int    `json:"line"`
	Column   int    `json:"column"`
	Function string `json:"function"`
}

func traceOrdinal(zipEntryName string) string {
	base := path.Base(strings.ReplaceAll(zipEntryName, "\\", "/"))
	ext := path.Ext(base)
	return strings.TrimSuffix(base, ext)
}

func isVisualSnapshotLine(line []byte) bool {
	return bytes.Contains(line, []byte(`"type":"frame-snapshot"`)) ||
		bytes.Contains(line, []byte(`"type": "frame-snapshot"`)) ||
		bytes.Contains(line, []byte(`"type":"screencast-frame"`)) ||
		bytes.Contains(line, []byte(`"type": "screencast-frame"`))
}

func parseTraceEventLine(
	ordinal string,
	line []byte,
	pt *ParsedTrace,
	actionsByCall map[string]*ParsedAction,
	actionOrder *[]string,
	callStacks map[string]stackLoc,
	seenConsole map[string]bool,
) {
	// Fast skip for high-volume non-failure visual events (never match arbitrary substrings like "input").
	if isVisualSnapshotLine(line) {
		return
	}

	var ev traceLineRaw
	if err := json.Unmarshal(line, &ev); err != nil {
		return
	}

	switch ev.Type {
	case "context-options":
		if pt.BrowserName == "" && ev.BrowserName != "" {
			pt.BrowserName = ev.BrowserName
		}
		if pt.ContextTitle == "" && ev.Title != "" {
			pt.ContextTitle = strings.TrimSpace(ev.Title)
		}

	case "before", "action":
		cid := ev.CallID
		if cid == "" {
			cid = fmt.Sprintf("anon@%d", len(*actionOrder)+1)
		}
		scopedKey := ordinal + ":" + cid
		a, exists := actionsByCall[scopedKey]
		if !exists {
			a = &ParsedAction{Ordinal: ordinal, CallID: cid}
			actionsByCall[scopedKey] = a
			*actionOrder = append(*actionOrder, scopedKey)
		}
		if ev.StartTime > 0 {
			a.StartTime = ev.StartTime
		}
		if ev.EndTime > 0 {
			a.EndTime = ev.EndTime
		}
		api := strings.TrimSpace(ev.APIName)
		if api == "" && (ev.Class != "" || ev.Method != "") {
			api = strings.Trim(ev.Class+"."+ev.Method, ".")
		}
		if api != "" {
			a.APIName = api
		}
		if ev.Title != "" {
			a.Title = strings.TrimSpace(ev.Title)
		}
		if target := extractActionTarget(ev.Params); target != "" {
			a.Target = target
		}
		if loc, ok := pickUserStackFrame(ev.Stack); ok {
			a.File = loc.File
			a.Line = loc.Line
		} else if loc, ok := callStacks[scopedKey]; ok {
			a.File = loc.File
			a.Line = loc.Line
		}
		if msg := extractErrorMessage(ev.Error); msg != "" {
			a.Error = msg
		}
		a.IsHook = isBoilerplateHook(a.APIName, a.Title, ev.Group)

	case "after":
		if ev.CallID == "" {
			return
		}
		scopedKey := ordinal + ":" + ev.CallID
		a, exists := actionsByCall[scopedKey]
		if !exists {
			a = &ParsedAction{Ordinal: ordinal, CallID: ev.CallID}
			actionsByCall[scopedKey] = a
			*actionOrder = append(*actionOrder, scopedKey)
		}
		if ev.EndTime > 0 {
			a.EndTime = ev.EndTime
		}
		if msg := extractErrorMessage(ev.Error); msg != "" {
			a.Error = msg
		}

	case "console":
		mt := strings.ToLower(strings.TrimSpace(ev.MessageType))
		if mt == "error" || mt == "assert" {
			addConsoleError(pt, seenConsole, ev.Text)
		}

	case "event":
		switch ev.Method {
		case "pageError":
			if msg := extractPageErrorFromParams(ev.Params); msg != "" {
				addConsoleError(pt, seenConsole, "Uncaught "+msg)
			}
		case "console":
			var p struct {
				Type string `json:"type"`
				Text string `json:"text"`
			}
			if json.Unmarshal(ev.Params, &p) == nil {
				if strings.EqualFold(p.Type, "error") || strings.EqualFold(p.Type, "assert") {
					addConsoleError(pt, seenConsole, p.Text)
				}
			}
		}

	case "error":
		msg := pw.StripANSI(strings.TrimSpace(ev.Message))
		if msg == "" {
			msg = extractErrorMessage(ev.Error)
		}
		if msg != "" && pt.PrimaryError == "" {
			pt.PrimaryError = msg
		}
		if pt.TestFile == "" {
			if loc, ok := pickUserStackFrame(ev.Stack); ok {
				pt.TestFile = loc.File
				pt.TestLine = loc.Line
			}
		}
	}
}

func parseNetworkEventLine(line []byte, pt *ParsedTrace, resources map[string]*zip.File) {
	if !bytes.Contains(line, []byte(`"resource-snapshot"`)) {
		return
	}
	var raw struct {
		Type     string `json:"type"`
		Snapshot struct {
			StartedDateTime string  `json:"startedDateTime"`
			Time            float64 `json:"time"`
			Request         struct {
				Method string `json:"method"`
				URL    string `json:"url"`
			} `json:"request"`
			Response struct {
				Status      int    `json:"status"`
				StatusText  string `json:"statusText"`
				FailureText string `json:"_failureText"`
				Content     struct {
					Size     int    `json:"size"`
					MimeType string `json:"mimeType"`
					Text     string `json:"text"`
					SHA1     string `json:"_sha1"`
					File     string `json:"_file"`
				} `json:"content"`
			} `json:"response"`
		} `json:"snapshot"`
	}
	if err := json.Unmarshal(line, &raw); err != nil || raw.Type != "resource-snapshot" {
		return
	}

	status := raw.Snapshot.Response.Status
	failText := strings.TrimSpace(raw.Snapshot.Response.FailureText)
	if status >= 100 && status < 400 && failText == "" {
		return
	}
	if status == 0 && failText == "" {
		return
	}

	body := strings.TrimSpace(raw.Snapshot.Response.Content.Text)
	resRef := strings.TrimSpace(raw.Snapshot.Response.Content.File)
	if resRef == "" {
		resRef = strings.TrimSpace(raw.Snapshot.Response.Content.SHA1)
	}
	if body == "" && resRef != "" && isTextualMime(raw.Snapshot.Response.Content.MimeType) {
		body = readZipResourceSnippet(resources, resRef)
	}

	pt.FailedNetwork = append(pt.FailedNetwork, ParsedNetworkFailure{
		Method:      strings.ToUpper(strings.TrimSpace(raw.Snapshot.Request.Method)),
		URL:         SanitizeURL(raw.Snapshot.Request.URL),
		Status:      status,
		StatusText:  strings.TrimSpace(raw.Snapshot.Response.StatusText),
		DurationMs:  int64(raw.Snapshot.Time),
		FailureText: failText,
		BodySnippet: collapseWhitespace(body),
		StartedAt:   raw.Snapshot.StartedDateTime,
	})
}

func parseStacksFile(f *zip.File, ordinal string, out map[string]stackLoc) error {
	if f.UncompressedSize64 > 4*1024*1024 {
		return nil
	}
	rc, err := f.Open()
	if err != nil {
		return err
	}
	defer rc.Close()

	var raw struct {
		Files  []string          `json:"files"`
		Stacks []json.RawMessage `json:"stacks"`
	}
	if err := json.NewDecoder(rc).Decode(&raw); err != nil {
		return err
	}
	for _, entry := range raw.Stacks {
		var pair []json.RawMessage
		if json.Unmarshal(entry, &pair) != nil || len(pair) < 2 {
			continue
		}
		// Playwright v7+ serializes call metadata IDs as numbers (e.g. 12 -> "call@12");
		// also tolerate string IDs for compatibility.
		var callID string
		var numID int64
		if json.Unmarshal(pair[0], &numID) == nil {
			callID = fmt.Sprintf("call@%d", numID)
		} else if json.Unmarshal(pair[0], &callID) != nil || callID == "" {
			continue
		}
		var frames [][]any
		if json.Unmarshal(pair[1], &frames) != nil {
			continue
		}
		for _, fr := range frames {
			if len(fr) < 2 {
				continue
			}
			fIdx, ok1 := fr[0].(float64)
			lineNum, ok2 := fr[1].(float64)
			if !ok1 || !ok2 {
				continue
			}
			idx := int(fIdx)
			if idx < 0 || idx >= len(raw.Files) {
				continue
			}
			file := raw.Files[idx]
			if !strings.Contains(file, "node_modules") {
				out[ordinal+":"+callID] = stackLoc{File: pw.NormalizeSpecFile(file), Line: int(lineNum)}
				break
			}
		}
	}
	return nil
}

func readZipResourceSnippet(resources map[string]*zip.File, sha1 string) string {
	f := resources[sha1]
	if f == nil {
		f = resources["resources/"+sha1]
	}
	if f == nil || f.UncompressedSize64 == 0 || f.UncompressedSize64 > maxResourceEntryBytes {
		return ""
	}
	rc, err := f.Open()
	if err != nil {
		return ""
	}
	defer rc.Close()
	buf, err := io.ReadAll(io.LimitReader(rc, maxResourceBodyRead))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(buf))
}

func extractActionTarget(params json.RawMessage) string {
	if len(params) == 0 {
		return ""
	}
	var p struct {
		URL      string `json:"url"`
		Selector string `json:"selector"`
		Value    string `json:"value"`
		Text     string `json:"text"`
		Name     string `json:"name"`
	}
	if json.Unmarshal(params, &p) != nil {
		return ""
	}
	switch {
	case p.URL != "":
		return SanitizeURL(p.URL)
	case p.Selector != "":
		return cleanSelector(p.Selector)
	case p.Name != "":
		return p.Name
	case p.Text != "":
		return p.Text
	default:
		return ""
	}
}

var testidAttrRe = regexp.MustCompile(`internal:testid=\[data-testid=["']([^"']+)["'][si]?\]`)

func cleanSelector(sel string) string {
	sel = strings.TrimSpace(sel)
	sel = testidAttrRe.ReplaceAllString(sel, "testid=$1")
	sel = strings.ReplaceAll(sel, "internal:role=", "role=")
	sel = strings.ReplaceAll(sel, "internal:testid=", "testid=")
	sel = strings.ReplaceAll(sel, "internal:text=", "text=")
	return collapseWhitespace(sel)
}

func extractErrorMessage(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil && s != "" {
		return pw.StripANSI(strings.TrimSpace(s))
	}
	var obj struct {
		Name    string `json:"name"`
		Message string `json:"message"`
		Error   *struct {
			Name    string `json:"name"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(raw, &obj) != nil {
		return ""
	}
	if obj.Message != "" {
		msg := pw.StripANSI(strings.TrimSpace(obj.Message))
		if obj.Name != "" && !strings.HasPrefix(msg, obj.Name) {
			return obj.Name + ": " + msg
		}
		return msg
	}
	if obj.Error != nil && obj.Error.Message != "" {
		msg := pw.StripANSI(strings.TrimSpace(obj.Error.Message))
		if obj.Error.Name != "" && !strings.HasPrefix(msg, obj.Error.Name) {
			return obj.Error.Name + ": " + msg
		}
		return msg
	}
	return ""
}

func extractPageErrorFromParams(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var p struct {
		Error json.RawMessage `json:"error"`
	}
	if json.Unmarshal(raw, &p) != nil {
		return ""
	}
	return extractErrorMessage(p.Error)
}

func pickUserStackFrame(frames []stackFrameRaw) (stackLoc, bool) {
	for _, fr := range frames {
		if fr.File == "" || strings.Contains(fr.File, "node_modules") {
			continue
		}
		return stackLoc{File: pw.NormalizeSpecFile(fr.File), Line: fr.Line}, true
	}
	if len(frames) > 0 && frames[0].File != "" {
		return stackLoc{File: pw.NormalizeSpecFile(frames[0].File), Line: frames[0].Line}, true
	}
	return stackLoc{}, false
}

func addConsoleError(pt *ParsedTrace, seen map[string]bool, raw string) {
	clean := collapseWhitespace(pw.StripANSI(raw))
	if clean == "" || seen[clean] {
		return
	}
	seen[clean] = true
	pt.ConsoleErrors = append(pt.ConsoleErrors, clean)
}

func isBoilerplateHook(apiName, title, group string) bool {
	if strings.EqualFold(strings.TrimSpace(group), "configuration") {
		return true
	}
	lAPI := strings.ToLower(apiName)
	lTitle := strings.ToLower(title)
	if lAPI == "pw:api" {
		return false
	}
	for _, prefix := range []string{
		"before hooks",
		"after hooks",
		"worker cleanup",
		"fixture:",
		"attach \"",
		"browser.newcontext",
		"browser.close",
		"browsercontext.newpage",
		"browsercontext.close",
		"apirequestcontext.dispose",
		"tracing.",
	} {
		if strings.HasPrefix(lTitle, prefix) || strings.HasPrefix(lAPI, prefix) {
			return true
		}
	}
	return false
}

func isTextualMime(mime string) bool {
	m := strings.ToLower(strings.TrimSpace(mime))
	if m == "" {
		return true
	}
	return strings.Contains(m, "json") ||
		strings.Contains(m, "text") ||
		strings.Contains(m, "xml") ||
		strings.Contains(m, "javascript") ||
		strings.Contains(m, "html")
}

// SanitizeURL redacts Basic Auth credentials, sensitive query parameters, and sensitive URL fragments
// while preserving path + route.
func SanitizeURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	if u.User != nil {
		u.User = url.User("REDACTED")
	}
	if u.RawQuery != "" {
		if sanitized, changed := sanitizeQueryString(u.RawQuery); changed {
			u.RawQuery = sanitized
		}
	}
	if u.Fragment != "" {
		u.Fragment = sanitizeFragment(u.Fragment)
	}
	return u.String()
}

func isSensitiveKey(k string) bool {
	lk := strings.ToLower(k)
	for _, needle := range []string{"token", "secret", "key", "auth", "pass", "sig", "code", "session", "jwt"} {
		if strings.Contains(lk, needle) {
			return true
		}
	}
	return false
}

func sanitizeQueryString(rawQuery string) (string, bool) {
	q, err := url.ParseQuery(rawQuery)
	if err != nil {
		return rawQuery, false
	}
	changed := false
	for k := range q {
		if isSensitiveKey(k) {
			q.Set(k, "REDACTED")
			changed = true
		}
	}
	if !changed {
		return rawQuery, false
	}
	return q.Encode(), true
}

func sanitizeFragment(frag string) string {
	// Handle SPA hash routes with query params (e.g. "#/callback?token=abc&tab=1").
	if idx := strings.IndexByte(frag, '?'); idx >= 0 {
		if sanitized, changed := sanitizeQueryString(frag[idx+1:]); changed {
			return frag[:idx+1] + sanitized
		}
		return frag
	}
	// Handle OAuth / key=value fragments (e.g. "#access_token=abc&state=xyz").
	if strings.Contains(frag, "=") {
		if sanitized, changed := sanitizeQueryString(frag); changed {
			return sanitized
		}
		return frag
	}
	if isSensitiveKey(frag) {
		return "REDACTED"
	}
	return frag
}

func collapseWhitespace(s string) string {
	return strings.Join(strings.Fields(strings.TrimSpace(s)), " ")
}
