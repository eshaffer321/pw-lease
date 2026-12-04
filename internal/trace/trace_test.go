package trace

import (
	"archive/zip"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func buildSyntheticTraceZip(t *testing.T, zipPath string, entries map[string]string) {
	t.Helper()
	f, err := os.Create(zipPath)
	if err != nil {
		t.Fatalf("create zip: %v", err)
	}
	defer f.Close()

	zw := zip.NewWriter(f)
	for name, content := range entries {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatalf("zip create %s: %v", name, err)
		}
		if _, err := w.Write([]byte(content)); err != nil {
			t.Fatalf("zip write %s: %v", name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}
}

func TestParseZipAndDeterministicUnder2KBPacket(t *testing.T) {
	dir := t.TempDir()
	zipPath := filepath.Join(dir, "trace.zip")

	traceJSONL := strings.Join([]string{
		`{"version":7,"type":"context-options","browserName":"chromium","title":"Signing flow > signs PDF document"}`,
		`{"type":"before","callId":"hook@1","startTime":10,"title":"Before Hooks"}`,
		`{"type":"after","callId":"hook@1","endTime":30}`,
		`{"type":"before","callId":"call@1","startTime":100,"apiName":"page.goto","params":{"url":"http://localhost:3000/documents?token=secret123"},"stack":[{"file":"/repo/tests/documents/sign.spec.ts","line":15}]}`,
		`{"type":"after","callId":"call@1","endTime":450}`,
		`{"type":"before","callId":"call@2","startTime":500,"apiName":"locator.fill","params":{"selector":"internal:testid=email-input"}}`,
		`{"type":"after","callId":"call@2","endTime":540}`,
		`{"type":"before","callId":"call@3","startTime":600,"apiName":"locator.click","title":"Click Sign button","params":{"selector":"internal:role=button[name=\"Sign\"]"},"stack":[{"file":"/repo/tests/documents/sign.spec.ts","line":42}]}`,
		`{"type":"after","callId":"call@3","endTime":5602,"error":{"name":"TimeoutError","message":"locator.click: Timeout 5000ms exceeded.\nCall log:\n  - waiting for getByRole('button', { name: 'Sign' })"}}`,
		`{"type":"console","messageType":"error","text":"Uncaught TypeError: Cannot read properties of undefined (reading 'envelopeId')"}`,
		`{"type":"event","class":"BrowserContext","method":"pageError","params":{"error":{"error":{"name":"RangeError","message":"Maximum call stack size exceeded"}}}}`,
	}, "\n") + "\n"

	networkJSONL := strings.Join([]string{
		`{"type":"resource-snapshot","snapshot":{"time":25,"request":{"method":"GET","url":"http://localhost:3000/api/health"},"response":{"status":200,"content":{"mimeType":"application/json"}}}}`,
		`{"type":"resource-snapshot","snapshot":{"time":142,"request":{"method":"POST","url":"http://localhost:3000/api/trpc/document.sign?api_key=supersecret"},"response":{"status":500,"statusText":"Internal Server Error","content":{"mimeType":"application/json","_sha1":"err500.json"}}}}`,
		`{"type":"resource-snapshot","snapshot":{"time":12,"request":{"method":"GET","url":"http://localhost:3000/api/session"},"response":{"status":401,"statusText":"Unauthorized","content":{"mimeType":"application/json","text":"{\"error\":\"session expired\"}"}}}}`,
	}, "\n") + "\n"

	buildSyntheticTraceZip(t, zipPath, map[string]string{
		"trace.trace":           traceJSONL,
		"trace.network":         networkJSONL,
		"resources/err500.json": `{"error":{"message":"PrismaClientKnownRequestError: unique constraint failed"}}`,
	})

	pt, err := ParseZipFile(zipPath)
	if err != nil {
		t.Fatalf("ParseZipFile: %v", err)
	}

	if pt.TestLine != 42 || !strings.HasSuffix(pt.TestFile, "documents/sign.spec.ts") {
		t.Fatalf("unexpected file:line %s:%d", pt.TestFile, pt.TestLine)
	}
	if len(pt.FailedNetwork) != 2 {
		t.Fatalf("expected 2 failed network responses, got %d", len(pt.FailedNetwork))
	}
	if len(pt.ConsoleErrors) != 2 {
		t.Fatalf("expected 2 console/page errors, got %d (%v)", len(pt.ConsoleErrors), pt.ConsoleErrors)
	}

	pkt := BuildPacket(pt, PacketOptions{
		Project: "ui",
		Retries: 2,
	})

	md := pkt.RenderMarkdown(DefaultMaxPacketBytes)
	if len(md) > DefaultMaxPacketBytes {
		t.Fatalf("markdown packet exceeded 2KB: %d bytes", len(md))
	}
	for _, want := range []string{
		"Signing flow > signs PDF document",
		"sign.spec.ts:42",
		"retries: 2",
		"Timeout 5000ms exceeded",
		"Click Sign button",
		"POST http://localhost:3000/api/trpc/document.sign?api_key=REDACTED",
		"PrismaClientKnownRequestError",
		"envelopeId",
	} {
		if !strings.Contains(md, want) {
			t.Fatalf("markdown missing %q:\n%s", want, md)
		}
	}
	if strings.Contains(md, "supersecret") || strings.Contains(md, "secret123") {
		t.Fatalf("markdown leaked redacted secret query param:\n%s", md)
	}

	jsonBytes, err := pkt.RenderJSON(DefaultMaxPacketBytes)
	if err != nil {
		t.Fatalf("RenderJSON: %v", err)
	}
	if len(jsonBytes) > DefaultMaxPacketBytes {
		t.Fatalf("JSON packet exceeded 2KB: %d bytes", len(jsonBytes))
	}
	var roundtrip FailurePacket
	if err := json.Unmarshal(jsonBytes, &roundtrip); err != nil {
		t.Fatalf("JSON packet is not valid JSON: %v", err)
	}

	// Verify strict determinism across repeated runs.
	md2 := pkt.RenderMarkdown(DefaultMaxPacketBytes)
	if md != md2 {
		t.Fatalf("RenderMarkdown is non-deterministic")
	}
}

func TestStreamingLargeOver10MBTraceNeverCrashesAndStaysUnder2KB(t *testing.T) {
	dir := t.TempDir()
	zipPath := filepath.Join(dir, "huge-trace.zip")

	// Build a >12 MB uncompressed trace.trace containing multi-MB frame-snapshot lines
	// (which would crash bufio.Scanner's 64KB limit and Playwright's browser Service Worker)
	// plus huge verbose errors, 12 failed network calls, and 10 console errors.
	f, err := os.Create(zipPath)
	if err != nil {
		t.Fatalf("create zip: %v", err)
	}
	zw := zip.NewWriter(f)

	tw, err := zw.Create("trace.trace")
	if err != nil {
		t.Fatalf("create trace.trace: %v", err)
	}
	_, _ = tw.Write([]byte(`{"version":7,"type":"context-options","browserName":"chromium","title":"Massive E2E Checkout Flow"}` + "\n"))

	// Write 6 huge 2.1 MB frame-snapshot lines (>12.6 MB uncompressed!).
	hugeDOM := strings.Repeat("<div>heavy-dom-node</div>", 90000) // ~2.25 MB
	for i := 0; i < 6; i++ {
		_, _ = fmt.Fprintf(tw, `{"type":"frame-snapshot","snapshot":{"html":"%s"}}`+"\n", hugeDOM)
	}
	// Write 8 actions, last one failing with a huge 1500-byte error.
	for i := 1; i <= 8; i++ {
		_, _ = fmt.Fprintf(tw, `{"type":"before","callId":"c@%d","startTime":%d,"apiName":"locator.click","title":"Action %d with very long selector description %s","stack":[{"file":"/repo/tests/checkout.spec.ts","line":%d}]}`+"\n",
			i, i*100, i, strings.Repeat("x", 90), 100+i)
		if i == 8 {
			_, _ = fmt.Fprintf(tw, `{"type":"after","callId":"c@%d","endTime":%d,"error":{"name":"AssertionError","message":"Expected element to be visible %s"}}`+"\n",
				i, i*100+5000, strings.Repeat("details ", 200))
		} else {
			_, _ = fmt.Fprintf(tw, `{"type":"after","callId":"c@%d","endTime":%d}`+"\n", i, i*100+50)
		}
	}
	for i := 0; i < 8; i++ {
		_, _ = fmt.Fprintf(tw, `{"type":"console","messageType":"error","text":"Console failure #%d %s"}`+"\n", i, strings.Repeat("stacktrace ", 20))
	}

	nw, err := zw.Create("trace.network")
	if err != nil {
		t.Fatalf("create trace.network: %v", err)
	}
	for i := 0; i < 10; i++ {
		_, _ = fmt.Fprintf(nw, `{"type":"resource-snapshot","snapshot":{"time":320,"request":{"method":"POST","url":"http://localhost:3000/api/v1/orders/%d/%s"},"response":{"status":502,"content":{"mimeType":"application/json","text":"%s"}}}}`+"\n",
			i, strings.Repeat("segment-", 15), strings.Repeat("bad gateway ", 20))
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	_ = f.Close()

	pt, err := ParseZipFile(zipPath)
	if err != nil {
		t.Fatalf("ParseZipFile failed on >12MB trace: %v", err)
	}
	if pt.SkippedBigLines != 6 {
		t.Fatalf("expected 6 oversized DOM snapshot lines skipped, got %d", pt.SkippedBigLines)
	}
	if len(pt.Actions) != 8 {
		t.Fatalf("expected 8 actions parsed after oversized lines, got %d", len(pt.Actions))
	}

	pkt := BuildPacket(pt, PacketOptions{Retries: 3, Flaky: false})
	md := pkt.RenderMarkdown(DefaultMaxPacketBytes)
	if len(md) > DefaultMaxPacketBytes {
		t.Fatalf("huge trace markdown exceeded 2048 bytes: %d", len(md))
	}
	jb, err := pkt.RenderJSON(DefaultMaxPacketBytes)
	if err != nil {
		t.Fatalf("RenderJSON: %v", err)
	}
	if len(jb) > DefaultMaxPacketBytes {
		t.Fatalf("huge trace JSON exceeded 2048 bytes: %d", len(jb))
	}
	var check map[string]any
	if err := json.Unmarshal(jb, &check); err != nil {
		t.Fatalf("trimmed JSON invalid: %v", err)
	}
}

func TestRealPlaywright152TraceZipFormat(t *testing.T) {
	dir := t.TempDir()
	zipPath := filepath.Join(dir, "pw152-trace.zip")

	// Real Playwright v1.52 trace.zip has separate test.trace and 0-trace.trace files
	// with overlapping call@1/call@2 IDs, integer stack IDs in 0-trace.stacks,
	// selectors containing the word "input", and post-failure screenshot/close teardown calls.
	testTrace := strings.Join([]string{
		`{"version":7,"type":"context-options","origin":"testRunner","browserName":"","wallTime":1700000000000,"monotonicTime":1}`,
		`{"type":"before","callId":"call@1","startTime":10,"class":"Test","method":"step","apiName":"Before Hooks"}`,
		`{"type":"after","callId":"call@1","endTime":20}`,
		`{"type":"before","callId":"call@2","startTime":500,"class":"Test","method":"step","apiName":"expect.toBeVisible"}`,
		`{"type":"after","callId":"call@2","endTime":5500,"error":{"name":"Error","message":"expect(locator).toBeVisible() failed"}}`,
		`{"type":"before","callId":"call@3","startTime":5510,"class":"Test","method":"step","apiName":"After Hooks"}`,
		`{"type":"before","callId":"call@4","startTime":5520,"class":"Test","method":"step","apiName":"page.screenshot"}`,
		`{"type":"after","callId":"call@4","endTime":5600}`,
		`{"type":"after","callId":"call@3","endTime":5620}`,
	}, "\n") + "\n"

	browserTrace := strings.Join([]string{
		`{"version":7,"type":"context-options","origin":"library","browserName":"chromium","title":"sign up new user"}`,
		`{"type":"before","callId":"call@1","startTime":100,"apiName":"page.goto","params":{"url":"http://localhost:8888/register"}}`,
		`{"type":"after","callId":"call@1","endTime":200}`,
		`{"type":"before","callId":"call@2","startTime":250,"apiName":"locator.fill","params":{"selector":"input[name=\"email\"]"}}`,
		`{"type":"input","callId":"call@2","point":{"x":10,"y":20}}`,
		`{"type":"after","callId":"call@2","endTime":300}`,
		`{"type":"before","callId":"call@3","startTime":5525,"apiName":"browserContext.close"}`,
		`{"type":"after","callId":"call@3","endTime":5610}`,
	}, "\n") + "\n"

	// Real Playwright 0-trace.stacks uses numeric IDs (1 -> call@1, 2 -> call@2).
	stacksJSON := `{"files":["/repo/apps/web/playwright/workspaces/auth.setup.ts"],"stacks":[[1,[[0,15,3,""]]],[2,[[0,18,3,""]]]]}`

	buildSyntheticTraceZip(t, zipPath, map[string]string{
		"test.trace":     testTrace,
		"0-trace.trace":  browserTrace,
		"0-trace.stacks": stacksJSON,
	})

	pt, err := ParseZipFile(zipPath)
	if err != nil {
		t.Fatalf("ParseZipFile: %v", err)
	}
	if pt.BrowserName != "chromium" {
		t.Fatalf("expected browserName chromium, got %q", pt.BrowserName)
	}
	// Verify numeric stack ID mapped to 0-trace.trace call@2 (input[name="email"]) without leaking into test.trace call@2.
	var sawEmailFill bool
	for _, a := range pt.Actions {
		if a.APIName == "locator.fill" && strings.Contains(a.Target, "input[name=") {
			sawEmailFill = true
			if a.Line != 18 || !strings.HasSuffix(a.File, "workspaces/auth.setup.ts") {
				t.Fatalf("expected numeric stack mapping to auth.setup.ts:18, got %s:%d", a.File, a.Line)
			}
		}
		if a.APIName == "expect.toBeVisible" && a.File != "" {
			t.Fatalf("test.trace action must not inherit 0-trace.stacks location, got %s:%d", a.File, a.Line)
		}
	}
	if !sawEmailFill {
		t.Fatalf("locator.fill with input selector was dropped or overwritten: %+v", pt.Actions)
	}

	pkt := BuildPacket(pt, PacketOptions{Retries: 1})
	if len(pkt.LastActions) == 0 {
		t.Fatalf("expected non-empty LastActions")
	}
	last := pkt.LastActions[len(pkt.LastActions)-1]
	if !last.Failed || !strings.Contains(last.Label, "expect.toBeVisible") {
		t.Fatalf("expected failing action last (After Hooks screenshot trimmed), got %+v", pkt.LastActions)
	}

	// Verify repeated identical clicks in the same stream are kept AND actions after a caught error are preserved.
	caught := &ParsedTrace{
		Actions: []ParsedAction{
			{Ordinal: "0-trace", CallID: "call@1", APIName: "locator.click", Target: "button", StartTime: 100, EndTime: 150},
			{Ordinal: "0-trace", CallID: "call@2", APIName: "locator.click", Target: "button", StartTime: 200, EndTime: 250},
			{Ordinal: "0-trace", CallID: "call@3", APIName: "locator.click", Target: "optional-modal", StartTime: 300, EndTime: 500, Error: "TimeoutError: caught"},
			{Ordinal: "0-trace", CallID: "call@4", APIName: "page.goto", Target: "/next", StartTime: 600, EndTime: 700},
			{Ordinal: "test", CallID: "call@5", APIName: "After Hooks", StartTime: 800, EndTime: 900, IsHook: true},
			{Ordinal: "test", CallID: "call@6", APIName: "page.screenshot", StartTime: 810, EndTime: 850},
		},
	}
	caughtPkt := BuildPacket(caught, PacketOptions{})
	if len(caughtPkt.LastActions) != 4 {
		t.Fatalf("expected 4 preserved user actions (both clicks + caught error + page.goto, excluding After Hooks screenshot), got %+v", caughtPkt.LastActions)
	}
	if !strings.Contains(caughtPkt.LastActions[3].Label, "page.goto") {
		t.Fatalf("expected post-caught-error page.goto preserved, got %+v", caughtPkt.LastActions)
	}
}

func TestPlaywright164TraceV10FileResourceGroupAndPairedActions(t *testing.T) {
	dir := t.TempDir()
	zipPath := filepath.Join(dir, "pw164-trace.zip")

	// Trace v9/v10 (Playwright 1.63+/1.64):
	// - response.content._file replaces _sha1
	// - group: "configuration" marks setup/teardown boilerplate hooks
	// - paired test.trace + 0-trace.trace actions collapse cleanly
	// - internal:testid=[data-testid="..."s] cleans to testid=...
	testTrace := strings.Join([]string{
		`{"version":10,"type":"context-options","origin":"testRunner","browserName":""}`,
		`{"type":"before","callId":"call@1","startTime":10,"class":"Test","method":"step","title":"Setup fixture","group":"configuration"}`,
		`{"type":"after","callId":"call@1","endTime":20}`,
		`{"type":"before","callId":"call@2","startTime":100,"class":"Test","method":"step","title":"Navigate to \"/onboarding\""}`,
		`{"type":"after","callId":"call@2","endTime":820}`,
		`{"type":"before","callId":"wbez@58","startTime":850,"class":"Test","method":"pw:api","title":"Evaluate"}`,
		`{"type":"after","callId":"wbez@58","endTime":885}`,
		`{"type":"before","callId":"call@3","startTime":900,"class":"Test","method":"step","title":"Expect \"toBeVisible\""}`,
		`{"type":"after","callId":"call@3","endTime":3920,"error":{"name":"Error","message":"expect(locator).toBeVisible() failed"}}`,
	}, "\n") + "\n"

	browserTrace := strings.Join([]string{
		`{"version":10,"type":"context-options","origin":"library","browserName":"chromium"}`,
		`{"type":"before","callId":"call@1","startTime":105,"class":"Frame","method":"goto","params":{"url":"/onboarding"}}`,
		`{"type":"after","callId":"call@1","endTime":788}`,
		`{"type":"before","callId":"wbez@58","startTime":851,"class":"Frame","method":"evaluateExpression"}`,
		`{"type":"after","callId":"wbez@58","endTime":880}`,
		`{"type":"before","callId":"call@2","startTime":904,"class":"Frame","method":"expect","title":"Expect \"toBeVisible\"","params":{"selector":"internal:testid=[data-testid=\"pw-lease-smoke\"s]"}}`,
		`{"type":"after","callId":"call@2","endTime":3914,"error":{"name":"Error","message":"expect(locator).toBeVisible() failed"}}`,
	}, "\n") + "\n"

	networkTrace := `{"type":"resource-snapshot","snapshot":{"time":120,"request":{"method":"POST","url":"http://localhost:3000/api/trpc/envelope.create"},"response":{"status":500,"content":{"mimeType":"application/json","_file":"resp-500.json"}}}}` + "\n"

	buildSyntheticTraceZip(t, zipPath, map[string]string{
		"test.trace":              testTrace,
		"0-trace.trace":           browserTrace,
		"0-trace.network":         networkTrace,
		"resources/resp-500.json": `{"error":"v10 _file resource body"}`,
	})

	pt, err := ParseZipFile(zipPath)
	if err != nil {
		t.Fatalf("ParseZipFile: %v", err)
	}
	if len(pt.FailedNetwork) != 1 || !strings.Contains(pt.FailedNetwork[0].BodySnippet, "v10 _file resource body") {
		t.Fatalf("expected _file resource body parsed, got %+v", pt.FailedNetwork)
	}

	pkt := BuildPacket(pt, PacketOptions{Retries: 1})
	if len(pkt.LastActions) != 3 {
		t.Fatalf("expected 3 collapsed actions (excluding group=configuration and deduplicating paired test/browser steps + shared v10 callId), got %+v", pkt.LastActions)
	}
	if !strings.Contains(pkt.LastActions[0].Label, "/onboarding") {
		t.Fatalf("expected /onboarding action first, got %+v", pkt.LastActions[0])
	}
	if pkt.LastActions[1].Label != "Evaluate" {
		t.Fatalf("expected shared v10 callId to collapse to Evaluate, got %+v", pkt.LastActions[1])
	}
	if pkt.LastActions[2].Label != `Expect "toBeVisible" (testid=pw-lease-smoke)` || !pkt.LastActions[2].Failed {
		t.Fatalf("expected cleaned testid label on failing action, got %+v", pkt.LastActions[2])
	}

	// Verify non-adjacent and >100ms-jittered v10 CallIDs still collapse cleanly.
	jittered := &ParsedTrace{
		Actions: []ParsedAction{
			{Ordinal: "test", CallID: "wbez@10", Title: "Evaluate", StartTime: 100, EndTime: 350, DurationMs: 250},
			{Ordinal: "test", CallID: "wbez@11", Title: "Click", Target: "button", StartTime: 120, EndTime: 180, DurationMs: 60},
			{Ordinal: "1-trace", CallID: "wbez@10", APIName: "Frame.evaluateExpression", StartTime: 260, EndTime: 340, DurationMs: 80},
		},
	}
	jPkt := BuildPacket(jittered, PacketOptions{})
	if len(jPkt.LastActions) != 2 || jPkt.LastActions[0].Label != "Evaluate" || jPkt.LastActions[1].Label != "Click (button)" {
		t.Fatalf("expected non-adjacent >100ms jittered v10 callId collapsed, got %+v", jPkt.LastActions)
	}
}

func TestSanitizeURLBasicAuthFragmentsAndSessionKeys(t *testing.T) {
	cases := []struct {
		in           string
		mustNotHave  []string
		mustContain  []string
	}{
		{
			in:          "https://alice:s3cr3t@staging.example.com/api/docs?session=sid123&jwt=eyJabc&page=2",
			mustNotHave: []string{"alice", "s3cr3t", "sid123", "eyJabc"},
			mustContain: []string{"REDACTED@staging.example.com", "page=2", "session=REDACTED", "jwt=REDACTED"},
		},
		{
			in:          "https://app.example.com/callback#access_token=oauth_xyz&state=ok",
			mustNotHave: []string{"oauth_xyz"},
			mustContain: []string{"access_token=REDACTED", "state=ok"},
		},
		{
			in:          "https://app.example.com/#/settings/callback?token=tok_999&tab=security",
			mustNotHave: []string{"tok_999"},
			mustContain: []string{"#/settings/callback?", "token=REDACTED", "tab=security"},
		},
		{
			in:          "https://app.example.com/#/settings/general",
			mustNotHave: []string{"REDACTED"},
			mustContain: []string{"#/settings/general"},
		},
	}
	for _, tc := range cases {
		got := SanitizeURL(tc.in)
		for _, bad := range tc.mustNotHave {
			if strings.Contains(got, bad) {
				t.Errorf("SanitizeURL(%q) = %q still leaked %q", tc.in, got, bad)
			}
		}
		for _, want := range tc.mustContain {
			if !strings.Contains(got, want) {
				t.Errorf("SanitizeURL(%q) = %q missing %q", tc.in, got, want)
			}
		}
	}
}
