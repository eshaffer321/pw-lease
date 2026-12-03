package pw

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// JSONReport mirrors Playwright's built-in JSON reporter output format.
type JSONReport struct {
	Config JSONConfig  `json:"config"`
	Suites []JSONSuite `json:"suites"`
	Errors []TestError `json:"errors"`
	Stats  JSONStats   `json:"stats"`
}

// JSONConfig holds the subset of Playwright config exposed in the JSON report.
type JSONConfig struct {
	RootDir  string        `json:"rootDir"`
	Workers  int           `json:"workers"`
	Projects []JSONProject `json:"projects"`
}

// JSONProject describes a configured Playwright project.
type JSONProject struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	TestDir      string   `json:"testDir"`
	Dependencies []string `json:"dependencies"`
	Teardown     string   `json:"teardown"`
}

// JSONSuite represents a file-level or describe-level suite.
type JSONSuite struct {
	Title  string      `json:"title"`
	File   string      `json:"file"`
	Line   int         `json:"line"`
	Column int         `json:"column"`
	Specs  []JSONSpec  `json:"specs"`
	Suites []JSONSuite `json:"suites"`
}

// JSONSpec represents an individual test definition inside a suite.
type JSONSpec struct {
	Title  string     `json:"title"`
	Ok     bool       `json:"ok"`
	Tags   []string   `json:"tags"`
	Tests  []JSONTest `json:"tests"`
	ID     string     `json:"id"`
	File   string     `json:"file"`
	Line   int        `json:"line"`
	Column int        `json:"column"`
}

// JSONTest represents a spec bound to a particular Playwright project.
type JSONTest struct {
	Timeout        int              `json:"timeout"`
	Annotations    []Annotation     `json:"annotations"`
	ExpectedStatus string           `json:"expectedStatus"`
	ProjectID      string           `json:"projectId"`
	ProjectName    string           `json:"projectName"`
	Results        []JSONTestResult `json:"results"`
	Status         string           `json:"status"` // expected, unexpected, flaky, skipped
}

// Annotation represents a Playwright test annotation.
type Annotation struct {
	Type        string `json:"type"`
	Description string `json:"description"`
}

// JSONTestResult captures one execution attempt of a test.
type JSONTestResult struct {
	WorkerIndex   int            `json:"workerIndex"`
	ParallelIndex int            `json:"parallelIndex"`
	Status        string         `json:"status"` // passed, failed, timedOut, skipped, interrupted
	Duration      float64        `json:"duration"`
	Error         *TestError     `json:"error,omitempty"`
	Errors        []TestError    `json:"errors,omitempty"`
	ErrorLocation *ErrorLocation `json:"errorLocation,omitempty"`
	Stdout        []StdIOEntry   `json:"stdout,omitempty"`
	Stderr        []StdIOEntry   `json:"stderr,omitempty"`
	Retry         int            `json:"retry"`
	StartTime     string         `json:"startTime"`
	Attachments   []Attachment   `json:"attachments,omitempty"`
}

// StdIOEntry represents captured stdout/stderr chunk in a Playwright report.
type StdIOEntry struct {
	Text   string `json:"text,omitempty"`
	Buffer string `json:"buffer,omitempty"`
}

// Attachment represents a trace zip, screenshot, or video attachment.
type Attachment struct {
	Name        string `json:"name"`
	ContentType string `json:"contentType"`
	Path        string `json:"path,omitempty"`
	Body        string `json:"body,omitempty"`
}

// TestError represents an error captured by Playwright.
type TestError struct {
	Message  string         `json:"message,omitempty"`
	Stack    string         `json:"stack,omitempty"`
	Value    string         `json:"value,omitempty"`
	Snippet  string         `json:"snippet,omitempty"`
	Location *ErrorLocation `json:"location,omitempty"`
}

// ErrorLocation points to the file/line of a Playwright failure.
type ErrorLocation struct {
	File   string `json:"file"`
	Line   int    `json:"line"`
	Column int    `json:"column"`
}

// JSONStats summarizes top-level run counts and wall duration.
type JSONStats struct {
	StartTime  string  `json:"startTime"`
	Duration   float64 `json:"duration"`
	Expected   int     `json:"expected"`
	Skipped    int     `json:"skipped"`
	Unexpected int     `json:"unexpected"`
	Flaky      int     `json:"flaky"`
}

// DiscoveredSpec is a single unique spec file discovered via `--list --reporter=json`.
type DiscoveredSpec struct {
	File         string   `json:"file"`                    // canonical slash path relative to config.rootDir
	ExecPath     string   `json:"exec_path"`               // path relative to cwd (or canonical file) for playwright CLI
	Project      string   `json:"project,omitempty"`       // primary project if single-project, else empty
	Projects     []string `json:"projects,omitempty"`      // all matched projects for this file
	TestCount    int      `json:"test_count"`              // total test instances across matched projects
	IsDependency bool     `json:"is_dependency,omitempty"` // true if spec ONLY belongs to projects auto-run via dependencies/teardown
}

// Manifest is the normalized output of `pw-lease discover`.
type Manifest struct {
	RootDir            string           `json:"root_dir,omitempty"`
	Projects           []string         `json:"projects,omitempty"`
	DependencyProjects []string         `json:"dependency_projects,omitempty"`
	TotalSpecs         int              `json:"total_specs"`
	TotalTests         int              `json:"total_tests"`
	Specs              []DiscoveredSpec `json:"specs"`
}

// SpecOutcome captures per-spec execution telemetry extracted from a Playwright JSON report.
type SpecOutcome struct {
	File           string        `json:"file"`
	Project        string        `json:"project,omitempty"`
	Status         string        `json:"status"` // passed, failed, flaky, skipped
	DurationMs     int64         `json:"duration_ms"`
	TestCount      int           `json:"test_count"`
	PassedCount    int           `json:"passed_count"`
	FailedCount    int           `json:"failed_count"`
	FlakyCount     int           `json:"flaky_count"`
	SkippedCount   int           `json:"skipped_count"`
	RetryCount     int           `json:"retry_count"`
	ErrorMessage   string        `json:"error_message,omitempty"`
	ErrorSignature string        `json:"error_signature,omitempty"`
	TracePaths     []string      `json:"trace_paths,omitempty"`
	Failures       []TestFailure `json:"failures,omitempty"`
	FlakyTests     []FlakyTest   `json:"flaky_tests,omitempty"`
}

// TestFailure captures one failing test case for failure triage and PR reporting.
type TestFailure struct {
	Title          string   `json:"title"`
	File           string   `json:"file"`
	Line           int      `json:"line"`
	Project        string   `json:"project,omitempty"`
	Status         string   `json:"status"`
	Retries        int      `json:"retries"`
	DurationMs     int64    `json:"duration_ms"`
	ErrorMessage   string   `json:"error_message"`
	ErrorStack     string   `json:"error_stack,omitempty"`
	ErrorSignature string   `json:"error_signature"`
	TracePath      string   `json:"trace_path,omitempty"`
	TracePaths     []string `json:"trace_paths,omitempty"`
}

// FlakyTest captures a test that failed at least once before passing on retry.
type FlakyTest struct {
	Title        string `json:"title"`
	File         string `json:"file"`
	Line         int    `json:"line"`
	Project      string `json:"project,omitempty"`
	Retries      int    `json:"retries"`
	DurationMs   int64  `json:"duration_ms"`
	ErrorMessage string `json:"error_message,omitempty"`
	TracePath    string `json:"trace_path,omitempty"`
}

// ParseJSONReport reads and parses a Playwright JSON report from disk.
func ParseJSONReport(path string) (*JSONReport, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read playwright json report %s: %w", path, err)
	}
	return ParseJSONReportBytes(data)
}

// ParseJSONReportBytes parses raw Playwright JSON reporter bytes.
// It tolerates leading/trailing non-JSON noise (e.g. Node warnings) by locating the outermost JSON object.
func ParseJSONReportBytes(data []byte) (*JSONReport, error) {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return nil, fmt.Errorf("empty playwright json report")
	}
	if !strings.HasPrefix(trimmed, "{") {
		idx := strings.IndexByte(trimmed, '{')
		if idx < 0 {
			return nil, fmt.Errorf("no JSON object found in playwright output")
		}
		trimmed = trimmed[idx:]
	}
	if !strings.HasSuffix(trimmed, "}") {
		idx := strings.LastIndexByte(trimmed, '}')
		if idx < 0 {
			return nil, fmt.Errorf("incomplete JSON object in playwright output")
		}
		trimmed = trimmed[:idx+1]
	}

	var rep JSONReport
	if err := json.Unmarshal([]byte(trimmed), &rep); err != nil {
		return nil, fmt.Errorf("unmarshal playwright json report: %w", err)
	}
	return &rep, nil
}

type specAccum struct {
	file      string
	projects  map[string]struct{}
	testCount int
}

// ExtractManifest converts a `--list --reporter=json` report into a deduplicated, sorted spec manifest.
// cwd is used to compute runnable ExecPath values relative to the current working directory.
func ExtractManifest(rep *JSONReport, cwd string) *Manifest {
	byFile := make(map[string]*specAccum)
	activeProjects := make(map[string]struct{})

	var walk func(suites []JSONSuite, inheritedFile string)
	walk = func(suites []JSONSuite, inheritedFile string) {
		for _, s := range suites {
			file := s.File
			if file == "" {
				file = inheritedFile
			}
			for _, sp := range s.Specs {
				sf := sp.File
				if sf == "" {
					sf = file
				}
				normFile := NormalizeSpecFile(sf)
				if normFile == "" {
					continue
				}
				a, ok := byFile[normFile]
				if !ok {
					a = &specAccum{
						file:     normFile,
						projects: make(map[string]struct{}),
					}
					byFile[normFile] = a
				}
				if len(sp.Tests) == 0 {
					a.testCount++
				} else {
					for _, t := range sp.Tests {
						a.testCount++
						p := t.ProjectName
						if p == "" {
							p = t.ProjectID
						}
						if p != "" {
							a.projects[p] = struct{}{}
							activeProjects[p] = struct{}{}
						}
					}
				}
			}
			if len(s.Suites) > 0 {
				walk(s.Suites, file)
			}
		}
	}
	walk(rep.Suites, "")

	// Identify dependency/teardown projects that Playwright auto-runs whenever a dependent active project runs.
	depProjects := findAutoDependencyProjects(rep.Config.Projects, activeProjects)

	manifest := &Manifest{
		RootDir: rep.Config.RootDir,
	}
	for p := range activeProjects {
		manifest.Projects = append(manifest.Projects, p)
	}
	sort.Strings(manifest.Projects)

	for p := range depProjects {
		manifest.DependencyProjects = append(manifest.DependencyProjects, p)
	}
	sort.Strings(manifest.DependencyProjects)

	specs := make([]DiscoveredSpec, 0, len(byFile))
	for _, a := range byFile {
		projs := make([]string, 0, len(a.projects))
		allDep := len(a.projects) > 0
		for p := range a.projects {
			projs = append(projs, p)
			if _, isDep := depProjects[p]; !isDep {
				allDep = false
			}
		}
		sort.Strings(projs)
		primaryProj := ""
		if len(projs) == 1 {
			primaryProj = projs[0]
		}
		specs = append(specs, DiscoveredSpec{
			File:         a.file,
			ExecPath:     ComputeExecPath(rep.Config.RootDir, cwd, a.file),
			Project:      primaryProj,
			Projects:     projs,
			TestCount:    a.testCount,
			IsDependency: allDep && len(depProjects) > 0,
		})
		manifest.TotalTests += a.testCount
	}

	sort.Slice(specs, func(i, j int) bool {
		return specs[i].File < specs[j].File
	})

	manifest.Specs = specs
	manifest.TotalSpecs = len(specs)
	return manifest
}

// MarkDependencyProjects marks explicitly named projects as auto-dependency projects
// (useful when Playwright's JSON reporter omits `dependencies` from config.projects).
func (m *Manifest) MarkDependencyProjects(names []string) {
	if m == nil || len(names) == 0 {
		return
	}
	depSet := make(map[string]struct{}, len(m.DependencyProjects)+len(names))
	for _, p := range m.DependencyProjects {
		depSet[p] = struct{}{}
	}
	for _, raw := range names {
		for _, part := range strings.Split(raw, ",") {
			if p := strings.TrimSpace(part); p != "" {
				depSet[p] = struct{}{}
			}
		}
	}
	deps := make([]string, 0, len(depSet))
	for p := range depSet {
		deps = append(deps, p)
	}
	sort.Strings(deps)
	m.DependencyProjects = deps

	for i := range m.Specs {
		if len(m.Specs[i].Projects) == 0 {
			continue
		}
		allDep := true
		for _, p := range m.Specs[i].Projects {
			if _, ok := depSet[p]; !ok {
				allDep = false
				break
			}
		}
		m.Specs[i].IsDependency = allDep
	}
}

// ShardableSpecs returns specs to distribute across shards.
// If skipDependencies is true and non-dependency specs exist, specs belonging exclusively to
// Playwright project `dependencies`/`teardown` are excluded because Playwright automatically
// runs dependency projects on each shard that runs dependent leaf specs.
func (m *Manifest) ShardableSpecs(skipDependencies bool) []DiscoveredSpec {
	if !skipDependencies {
		out := make([]DiscoveredSpec, len(m.Specs))
		copy(out, m.Specs)
		return out
	}
	out := make([]DiscoveredSpec, 0, len(m.Specs))
	for _, s := range m.Specs {
		if !s.IsDependency {
			out = append(out, s)
		}
	}
	if len(out) == 0 {
		out = make([]DiscoveredSpec, len(m.Specs))
		copy(out, m.Specs)
	}
	return out
}

// findAutoDependencyProjects returns projects listed in `dependencies` or `teardown`
// of at least one active project (transitively).
func findAutoDependencyProjects(projects []JSONProject, active map[string]struct{}) map[string]struct{} {
	byName := make(map[string]JSONProject, len(projects))
	for _, p := range projects {
		if p.Name != "" {
			byName[p.Name] = p
		}
	}

	deps := make(map[string]struct{})
	var visit func(name string, seen map[string]bool)
	visit = func(name string, seen map[string]bool) {
		p, ok := byName[name]
		if !ok {
			return
		}
		for _, d := range p.Dependencies {
			if seen[d] {
				continue
			}
			seen[d] = true
			deps[d] = struct{}{}
			visit(d, seen)
		}
		if p.Teardown != "" && !seen[p.Teardown] {
			seen[p.Teardown] = true
			deps[p.Teardown] = struct{}{}
			visit(p.Teardown, seen)
		}
	}

	for name := range active {
		visit(name, map[string]bool{name: true})
	}
	return deps
}

// ExtractSpecOutcomes computes per-spec durations, status, retries, flakes, failures, and trace paths.
func ExtractSpecOutcomes(rep *JSONReport) []SpecOutcome {
	type key struct {
		file    string
		project string
	}
	byKey := make(map[key]*SpecOutcome)
	var order []key

	getOrCreate := func(file, project string) *SpecOutcome {
		k := key{file: file, project: project}
		if o, ok := byKey[k]; ok {
			return o
		}
		o := &SpecOutcome{
			File:    file,
			Project: project,
			Status:  "passed",
		}
		byKey[k] = o
		order = append(order, k)
		return o
	}

	var walk func(suites []JSONSuite, inheritedFile string, titleParts []string)
	walk = func(suites []JSONSuite, inheritedFile string, titleParts []string) {
		for _, s := range suites {
			file := s.File
			if file == "" {
				file = inheritedFile
			}
			nextParts := titleParts
			if s.Title != "" && s.Title != file {
				nextParts = append(append([]string(nil), titleParts...), s.Title)
			}
			for _, sp := range s.Specs {
				sf := sp.File
				if sf == "" {
					sf = file
				}
				normFile := NormalizeSpecFile(sf)
				if normFile == "" {
					continue
				}
				fullTitle := strings.Join(append(append([]string(nil), nextParts...), sp.Title), " › ")
				for _, t := range sp.Tests {
					proj := t.ProjectName
					if proj == "" {
						proj = t.ProjectID
					}
					out := getOrCreate(normFile, proj)
					out.TestCount++

					var testDuration float64
					var maxRetry int
					var tracePaths []string
					var lastErr *TestError
					var lastErrLoc *ErrorLocation

					for _, r := range t.Results {
						testDuration += r.Duration
						if r.Retry > maxRetry {
							maxRetry = r.Retry
						}
						if r.Error != nil {
							lastErr = r.Error
							lastErrLoc = nil
							if r.Error.Location != nil && r.Error.Location.Line > 0 {
								lastErrLoc = r.Error.Location
							}
						} else if len(r.Errors) > 0 {
							errCopy := r.Errors[len(r.Errors)-1]
							lastErr = &errCopy
							lastErrLoc = nil
							if errCopy.Location != nil && errCopy.Location.Line > 0 {
								lastErrLoc = errCopy.Location
							}
						}
						if r.ErrorLocation != nil && r.ErrorLocation.Line > 0 {
							lastErrLoc = r.ErrorLocation
						}
						for _, att := range r.Attachments {
							if isTraceAttachment(att) && att.Path != "" {
								tracePaths = append(tracePaths, att.Path)
							}
						}
					}

					durMs := int64(testDuration)
					out.DurationMs += durMs
					out.RetryCount += maxRetry
					for _, tp := range tracePaths {
						if !containsString(out.TracePaths, tp) {
							out.TracePaths = append(out.TracePaths, tp)
						}
					}

					switch t.Status {
					case "unexpected":
						out.FailedCount++
						errMsg, errStack := formatTestError(lastErr)
						sig := ErrorSignature(errMsg)
						lastTrace := ""
						if len(tracePaths) > 0 {
							lastTrace = tracePaths[len(tracePaths)-1]
						}
						line := sp.Line
						if lastErrLoc != nil && lastErrLoc.Line > 0 {
							locFile := NormalizeSpecFile(lastErrLoc.File)
							if locFile == "" || strings.HasSuffix(locFile, normFile) {
								line = lastErrLoc.Line
							}
						}
						out.Failures = append(out.Failures, TestFailure{
							Title:          fullTitle,
							File:           normFile,
							Line:           line,
							Project:        proj,
							Status:         lastResultStatus(t.Results),
							Retries:        maxRetry,
							DurationMs:     durMs,
							ErrorMessage:   errMsg,
							ErrorStack:     errStack,
							ErrorSignature: sig,
							TracePath:      lastTrace,
							TracePaths:     tracePaths,
						})
						if out.ErrorMessage == "" {
							out.ErrorMessage = errMsg
							out.ErrorSignature = sig
						}
					case "flaky":
						out.FlakyCount++
						errMsg, _ := formatTestError(lastErr)
						firstTrace := ""
						if len(tracePaths) > 0 {
							firstTrace = tracePaths[0]
						}
						out.FlakyTests = append(out.FlakyTests, FlakyTest{
							Title:        fullTitle,
							File:         normFile,
							Line:         sp.Line,
							Project:      proj,
							Retries:      maxRetry,
							DurationMs:   durMs,
							ErrorMessage: errMsg,
							TracePath:    firstTrace,
						})
					case "skipped":
						out.SkippedCount++
					default:
						out.PassedCount++
					}
				}
			}
			if len(s.Suites) > 0 {
				walk(s.Suites, file, nextParts)
			}
		}
	}
	walk(rep.Suites, "", nil)

	results := make([]SpecOutcome, 0, len(order))
	for _, k := range order {
		o := byKey[k]
		switch {
		case o.FailedCount > 0:
			o.Status = "failed"
		case o.FlakyCount > 0:
			o.Status = "flaky"
		case o.SkippedCount > 0 && o.PassedCount == 0:
			o.Status = "skipped"
		default:
			o.Status = "passed"
		}
		results = append(results, *o)
	}

	sort.Slice(results, func(i, j int) bool {
		if results[i].File != results[j].File {
			return results[i].File < results[j].File
		}
		return results[i].Project < results[j].Project
	})
	return results
}

// NormalizeSpecFile converts OS path separators to forward slashes and strips leading "./".
func NormalizeSpecFile(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	p = strings.ReplaceAll(p, "\\", "/")
	p = strings.TrimPrefix(p, "./")
	return p
}

// ComputeExecPath computes a clean path relative to cwd for passing to `playwright test`.
func ComputeExecPath(rootDir, cwd, specFile string) string {
	specFile = NormalizeSpecFile(specFile)
	if rootDir == "" || cwd == "" {
		return specFile
	}
	absSpec := filepath.Join(rootDir, filepath.FromSlash(specFile))
	rel, err := filepath.Rel(cwd, absSpec)
	if err != nil {
		return specFile
	}
	rel = NormalizeSpecFile(rel)
	if strings.HasPrefix(rel, "../") {
		return specFile
	}
	return rel
}

func isTraceAttachment(att Attachment) bool {
	if strings.EqualFold(att.Name, "trace") {
		return true
	}
	if strings.EqualFold(att.ContentType, "application/zip") && strings.Contains(strings.ToLower(att.Path), "trace") {
		return true
	}
	return strings.HasSuffix(strings.ToLower(att.Path), "trace.zip")
}

func lastResultStatus(results []JSONTestResult) string {
	if len(results) == 0 {
		return "failed"
	}
	return results[len(results)-1].Status
}

func formatTestError(te *TestError) (string, string) {
	if te == nil {
		return "", ""
	}
	msg := StripANSI(strings.TrimSpace(te.Message))
	if msg == "" {
		msg = StripANSI(strings.TrimSpace(te.Value))
	}
	stack := StripANSI(strings.TrimSpace(te.Stack))
	return msg, stack
}

var (
	ansiRegex    = regexp.MustCompile(`\x1b\[[0-9;]*[a-zA-Z]`)
	urlRegex     = regexp.MustCompile(`https?://[^\s'"]+`)
	uuidRegex    = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)
	isoTimeRegex = regexp.MustCompile(`\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?Z?`)
	portNumRegex = regexp.MustCompile(`:\d{2,5}\b`)
	longHexRegex = regexp.MustCompile(`\b[0-9a-fA-F]{12,}\b`)
	durationMsRe = regexp.MustCompile(`\b\d+(\.\d+)?\s*(ms|s)\b`)
	multiSpaceRe = regexp.MustCompile(`\s+`)
	quotedTempRe = regexp.MustCompile(`"[^"]{60,}"`)
)

// systemicErrorPatterns maps well-known cross-spec infrastructure failures to canonical signatures
// so e.g. `page.goto: net::ERR_CONNECTION_REFUSED at /documents` and `/settings` trip fail-fast together.
var systemicErrorPatterns = []struct {
	needle string
	sig    string
}{
	{"err_connection_refused", "sys:connection_refused"},
	{"econnrefused", "sys:connection_refused"},
	{"err_connection_reset", "sys:connection_reset"},
	{"econnreset", "sys:connection_reset"},
	{"err_connection_closed", "sys:connection_closed"},
	{"prismaclientinitializationerror", "sys:prisma_init_error"},
	{"502 bad gateway", "sys:http_502_bad_gateway"},
	{"503 service unavailable", "sys:http_503_service_unavailable"},
	{"504 gateway timeout", "sys:http_504_gateway_timeout"},
	{"too many connections", "sys:db_too_many_connections"},
	{"eaddrinuse", "sys:port_in_use"},
}

// StripANSI removes terminal ANSI color escape codes.
func StripANSI(s string) string {
	return ansiRegex.ReplaceAllString(s, "")
}

// ErrorSignature computes a stable systemic error fingerprint from a Playwright error message.
// Known systemic infrastructure failures map to canonical keys, and dynamic tokens (URLs, UUIDs,
// timestamps, ports, durations, hex IDs) are normalized so identical root failures hash together
// across distinct specs and shards.
func ErrorSignature(msg string) string {
	clean := StripANSI(strings.TrimSpace(msg))
	if clean == "" {
		return ""
	}
	lowerClean := strings.ToLower(clean)
	for _, pat := range systemicErrorPatterns {
		if strings.Contains(lowerClean, pat.needle) {
			return pat.sig
		}
	}

	// Take first two meaningful lines (usually error header + core reason).
	lines := strings.Split(clean, "\n")
	picked := make([]string, 0, 2)
	for _, l := range lines {
		l = strings.TrimSpace(l)
		if l == "" || strings.HasPrefix(l, "Call log:") {
			continue
		}
		picked = append(picked, l)
		if len(picked) == 2 {
			break
		}
	}
	norm := strings.Join(picked, " | ")
	norm = urlRegex.ReplaceAllString(norm, "<URL>")
	norm = uuidRegex.ReplaceAllString(norm, "<UUID>")
	norm = isoTimeRegex.ReplaceAllString(norm, "<TIME>")
	norm = portNumRegex.ReplaceAllString(norm, ":<PORT>")
	norm = longHexRegex.ReplaceAllString(norm, "<HEX>")
	norm = durationMsRe.ReplaceAllString(norm, "<DUR>")
	norm = quotedTempRe.ReplaceAllString(norm, `"<STR>"`)
	norm = multiSpaceRe.ReplaceAllString(strings.ToLower(norm), " ")
	norm = strings.TrimSpace(norm)
	if len(norm) > 160 {
		norm = norm[:160]
	}

	sum := sha256.Sum256([]byte(norm))
	return hex.EncodeToString(sum[:6]) + ":" + norm
}

func containsString(slice []string, s string) bool {
	for _, v := range slice {
		if v == s {
			return true
		}
	}
	return false
}
