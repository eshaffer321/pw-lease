# `pw-lease`

`pw-lease` is a single zero-dependency Go binary for **(1) 1-shot EWMA duration-balanced Playwright sharding** and **(2) streaming `trace.zip` files into `<2 KB` GitHub PR Failure Packets**. Works alongside your existing `playwright.config.ts` (no Node packages or external server required).

---

## Instant `<2 KB` PR Failure Packets

JSON-only PR reporters can only print the failed assertion message. `pw-lease` streams each failed test's `trace.zip` (Playwright trace v7–v10, including Playwright 1.64 `_file` resource bodies) in milliseconds to extract **last actions, failing 4xx/5xx API responses with body snippets, URL credential/query/fragment redaction, and browser console errors**—then upserts one PR comment in-place (tested live on [a fork of `dubinc/dub` (PR #1)](https://github.com/eshaffer321/dub.link/pull/1#issuecomment-7390916438), updating the same comment from `FAILED` to `PASSED WITH FLAKES`).

Real output captured from a Playwright 1.64.1 failure on `documenso` (`1.15 MB` `trace.zip` → `1.1 KB` Markdown):

> ### Preferred team cookie › switching organisation in settings records a team from that organisation
> `settings/preferred-team-cookie.spec.ts:2` · project: `ui` · retries: 0
>
> **Error:**
> ```
> Error: expect(locator).toBeVisible() failed
> Locator: getByTestId('org-documents-list')
> Expected: visible
> Timeout: 3000ms
> Error: element(s) not found
> Call log:
>   - Expect "toBeVisible" getByTestId('org-documents-list') with timeout 3000ms
>   - waiting for getByTestId('org-documents-list')
> ```
> **Last Actions:**
> 1. `Frame.goto (/t/personal_tkynkxaushkyivde/settings/general)` (188ms)
> 2. `Get cookies` (1ms)
> 3. `Expect "toBe"`
> 4. `Evaluate` (35ms)
> 5. `Expect "toBeVisible" (testid=org-documents-list)` (3011ms) [FAILED]
>
> **Failed Network:**
> - `GET http://localhost:3000/api/v1/documents?page=1&token=REDACTED` -> `400` (4ms) — `{"message":"Request validation failed","pathParameterErrors":null,"headerErrors":{"issues":[{...`
>
> **Console Errors:**
> - `Failed to load resource: the server responded with a status of 400 (Bad Request)`
> - `Failed to load workspace documents: HTTP 400`

---

## 10-Second Local Quickstart

Try it on any local Playwright `trace.zip` right now:

```bash
# Install with Go 1.23+ (or download a prebuilt macOS/Linux binary from Releases)
go install github.com/eshaffer321/pw-lease/cmd/pw-lease@latest

# Stream any trace.zip into a <2 KB Failure Packet (markdown or json)
pw-lease parse-trace path/to/trace.zip --format markdown
```

---

## Real-World Benchmark (`documenso/documenso`, 924 UI Tests, 6 Shards)

3 interleaved paired cycles (9 sequential GitHub Actions runs) on one fixed commit ([`9796ba1e`](https://github.com/eshaffer321/documenso/commit/9796ba1e98483b37ecdedbd3b74f646a58fd3007)) of a fork of `documenso/documenso` (`ubuntu-24.04`, 6 `ui` shards, 158 spec files / 924 tests, untouched `playwright.config.ts`, identical cached Chromium):

| Mode | PW Step Makespan (Median) | PW Step Range (Min–Max) | PW Step Makespan (Mean) | PW Shard Skew (Med) | Shard Job Makespan (Median) | Exact Runner-Min (Med) | GH-Billed Min (Med) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Playwright native `--shard`** | 14m32s | 12m33s–14m37s | 13m54s | 19.8% | 17m21s | 78.8m | 82m |
| **`pw-lease split` (1-shot EWMA LPT)** | **11m25s (-21.4%)** | **10m50s–11m50s** | **11m22s (-18.3%)** | **6.5%** | **14m42s (-15.3%)** | **77.2m** | **82m** |
| **`pw-lease run` (dynamic broker leasing)** | 12m40s (-12.8%) | 12m02s–12m50s | 12m31s (-10.0%) | 2.0% | 15m17s (-11.9%) | 91.5m | 96m |

*All 9/9 trials executed 924/924 tests with 0 failures, 0 `maxFailures` aborts, and 0 reclaimed leases.*

Raw GitHub Actions runs:
- **Cycle 1:** native [47337148013](https://github.com/eshaffer321/documenso/actions/runs/47337148013) · split [47340585845](https://github.com/eshaffer321/documenso/actions/runs/47340585845) · run [47343603322](https://github.com/eshaffer321/documenso/actions/runs/47343603322)
- **Cycle 2:** native [47346791450](https://github.com/eshaffer321/documenso/actions/runs/47346791450) · split [47350166606](https://github.com/eshaffer321/documenso/actions/runs/47350166606) · run [47353604735](https://github.com/eshaffer321/documenso/actions/runs/47353604735)
- **Cycle 3:** native [47356966971](https://github.com/eshaffer321/documenso/actions/runs/47356966971) · split [47361064434](https://github.com/eshaffer321/documenso/actions/runs/47361064434) · run [47364498535](https://github.com/eshaffer321/documenso/actions/runs/47364498535)

**Why 1-shot `split` beat dynamic multi-batch `run`:**
- **Zero extra cold boots:** `pw-lease split` invokes `playwright test` **once per shard** (6 invocations total), cutting median Playwright makespan by **21.4%** (`14m32s → 11m25s`) with **zero extra runner-minutes** (`77.2m` vs `78.8m` native exact; `82m` vs `82m` GH-billed).
- **The ~8.5s/batch Playwright tax:** Dynamic `run` nearly eliminated shard skew (`0.2%–0.7%` job skew across all 6 shards), but running 78 batches instead of 6 added 72 extra `npx playwright test` invocations—each paying ~`1.7s` CLI/config startup + ~`6.7s` Node/tsx worker & Chromium cold boot (~`8.5s/batch`), adding **`+12.7m` median exact runner-minutes vs native** (`91.5m` vs `78.8m`) and **`+14.3m` vs `split`** (`91.5m` vs `77.2m`).
- **Start with `split`:** For most suites, 1-shot `pw-lease split` + cached EWMA timings delivers the largest wall-clock reduction with zero compute penalty. Dynamic `pw-lease broker` + `pw-lease run` is built into the same binary for suites with heavy unpredictable runner setup stalls.

---

## Drop-In GitHub Actions Setup (Zero Broker Required)

```yaml
jobs:
  e2e:
    runs-on: ubuntu-24.04
    strategy:
      fail-fast: false
      matrix: { shard: [1, 2, 3, 4] }
    steps:
      - uses: actions/checkout@v4
      # ... your existing Node & Playwright install steps ...
      - uses: actions/cache/restore@v4
        with: { path: .pw-lease/timings.json, key: pw-lease-${{ github.ref_name }}-${{ github.run_id }}-${{ github.run_attempt }}, restore-keys: "pw-lease-" }
      - run: |
          (cd /tmp && curl -fsSLO https://github.com/eshaffer321/pw-lease/releases/download/v0.1.5/pw-lease-linux-amd64 \
            && curl -fsSLO https://github.com/eshaffer321/pw-lease/releases/download/v0.1.5/SHA256SUMS.txt \
            && sha256sum --ignore-missing -c SHA256SUMS.txt && sudo install -m 0755 pw-lease-linux-amd64 /usr/local/bin/pw-lease)
      - run: pw-lease split --shard=${{ matrix.shard }}/4 --timings=.pw-lease/timings.json --report-out=reports/shard-${{ matrix.shard }}.json --exec
      - uses: actions/upload-artifact@v4
        if: always()
        with: { name: pw-reports-${{ matrix.shard }}, path: reports/shard-${{ matrix.shard }}.json }
      - uses: actions/upload-artifact@v4
        if: always()
        with: { name: pw-traces-${{ matrix.shard }}, path: test-results/, if-no-files-found: ignore }

  report:
    runs-on: ubuntu-24.04
    needs: e2e
    if: always()
    permissions: { pull-requests: write }
    steps:
      - uses: actions/download-artifact@v4
        with: { pattern: pw-reports-*, path: reports, merge-multiple: true }
      - uses: actions/download-artifact@v4
        with: { pattern: pw-traces-*, path: test-results, merge-multiple: true }
      - uses: actions/cache/restore@v4
        with: { path: .pw-lease/timings.json, key: pw-lease-${{ github.ref_name }}-${{ github.run_id }}-${{ github.run_attempt }}, restore-keys: "pw-lease-" }
      - run: |
          (cd /tmp && curl -fsSLO https://github.com/eshaffer321/pw-lease/releases/download/v0.1.5/pw-lease-linux-amd64 \
            && curl -fsSLO https://github.com/eshaffer321/pw-lease/releases/download/v0.1.5/SHA256SUMS.txt \
            && sha256sum --ignore-missing -c SHA256SUMS.txt && sudo install -m 0755 pw-lease-linux-amd64 /usr/local/bin/pw-lease)
      - env: { GITHUB_TOKEN: "${{ secrets.GITHUB_TOKEN }}" }
        run: pw-lease report --reports="reports/shard-*.json" --trace-base-dir=. --update-timings=.pw-lease/timings.json --post-pr=${{ github.event_name == 'pull_request' }}
      - uses: actions/cache/save@v4
        if: always()
        with: { path: .pw-lease/timings.json, key: pw-lease-${{ github.ref_name }}-${{ github.run_id }}-${{ github.run_attempt }} }
```

**Notes & caveats:**
- **Reporter & tracing:** `pw-lease split --exec` passes `--reporter=list,json` to Playwright, which overrides `playwright.config.ts` reporters unless you include your own via `--reporter=list,json,html`. Playwright tracing must be enabled for network/console/action packets—either in your config (`trace: 'retain-on-failure'` / `'on-first-retry'`) or via passthrough args (`-- --trace=retain-on-failure`).
- **Overlapping runs with `actions/cache`:** Because `actions/cache/restore` matches the newest cache entry via `restore-keys`, a shard that starts late while another workflow run finishes can see a newer `timings.json` and drift its LPT partition. For high-concurrency repos, snapshot `timings.json` once in a `prepare` job (upload as a tiny artifact for all shards) or use the built-in `pw-lease broker` (`GET /v1/timings?run_id=...` freezes one snapshot per run).

---

## Feedback

`pw-lease` is MIT-licensed and early (`v0.1.5`). If you hit a Playwright config/trace edge case, want to share benchmark numbers on your own suite, or have ideas for what to build next, please open a thread in [GitHub Discussions](https://github.com/eshaffer321/pw-lease/discussions) or file an issue in [GitHub Issues](https://github.com/eshaffer321/pw-lease/issues).
