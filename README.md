# `pw-lease`

`pw-lease` is a single zero-dependency Go binary for **(1) 1-shot EWMA duration-balanced Playwright sharding** and **(2) streaming `trace.zip` files into `<2 KB` GitHub PR Failure Packets**. Drop it into CI with **zero edits to `playwright.config.ts`**—no Node packages, no custom reporters, and no external server required.

---

## Instant `<2 KB` PR Failure Packets

Instead of downloading multi-megabyte `trace.zip` artifacts on every red CI run, `pw-lease report` streams each failed test's `trace.zip` in milliseconds and upserts a single GitHub PR comment in-place (updating the same comment to `PASSED` when fixed).

Real output from a live smoke test on [`dubinc/dub` PR #1](https://github.com/eshaffer321/dub.link/pull/1#issuecomment-7390916438) (`755 KB` `trace.zip` → `1.3 KB` comment):

> ### Playwright CI Summary (`pw-lease`) — FAILED
>
> | Passed | Failed | Flaky | Skipped | Retries | Wall Time |
> | ---: | ---: | ---: | ---: | ---: | ---: |
> | 85 | 1 | 0 | 4 | 1 | 21.5s |
>
> #### Failure Packets (1)
>
> **complete workspace onboarding**  
> `workspaces/onboarding-dub-links.spec.ts:15` · project: `workspaces` · retries: 1
>
> **Error:**
> ```text
> Error: expect(locator).toBeVisible() failed
> Locator: getByTestId('pw-lease-smoke-intentional-failure')
> Expected: visible
> Timeout: 3000ms
> Error: element(s) not found
> Call log:
>   - Expect "toBeVisible" with timeout 3000ms
>   - waiting for getByTestId('pw-lease-smoke-intentional-failure')
> ```
> **Last Actions:**
> 1. `Create page` (38ms)
> 2. `Navigate to "/onboarding"` (720ms)
> 3. `Expect "toBeVisible" (data-testid="pw-lease-smoke-intentional-failure")` (3020ms) `[FAILED]`
>
> #### Flaky Tests (surfaced on follow-up green push)
>
> | Test | Location | Retries | Duration |
> | :--- | :--- | ---: | ---: |
> | complete workspace onboarding | `workspaces/onboarding-dub-links.spec.ts:8` | 1 | 1m12.7s |

---

## Real-World Benchmark (`documenso/documenso`, 924 UI Tests, 6 Shards)

We ran 3 interleaved paired cycles (9 sequential runs) on one fixed commit of `documenso/documenso` (`ubuntu-24.04`, 6 `ui` shards, 158 spec files / 924 tests, untouched `playwright.config.ts`, identical cached Chromium):

| Mode | PW Step Makespan (Median) | PW Step Makespan (Mean) | PW Shard Skew (Med) | Shard Job Makespan (Median) | Exact Runner-Min (Med) | GH-Billed Min (Med) |
|---|---:|---:|---:|---:|---:|---:|
| **Playwright native `--shard`** | 14m32s | 13m54s | 19.8% | 17m21s | 78.8m | 82m |
| **`pw-lease split` (1-shot EWMA LPT)** | **11m25s (-21.4%)** | **11m22s (-18.3%)** | **6.5%** | **14m42s (-15.3%)** | **77.2m** | **82m** |
| **`pw-lease run` (dynamic broker leasing)** | 12m40s (-12.8%) | 12m31s (-10.0%) | 2.0% | 15m17s (-11.9%) | 91.5m | 96m |

*All 9/9 trials executed 924/924 tests with 0 failures, 0 `maxFailures` aborts, and 0 reclaimed leases.*

**Why 1-shot `split` beat dynamic multi-batch `run`:**
- **Zero extra cold boots:** `pw-lease split` invokes `playwright test` **once per shard** (6 invocations total), cutting median Playwright makespan by **21.4%** with **zero extra runner-minutes** (`77.2m` vs `78.8m` native).
- **The ~8.5s/batch Playwright tax:** Dynamic `run` eliminated shard skew (`0.2%–0.7%` job skew across all 6 shards), but running 78 batches instead of 6 added 72 extra `npx playwright test` invocations—each paying ~`1.7s` CLI/config startup + ~`6.7s` Node/tsx worker & Chromium cold boot (~`8.5s/batch`, adding ~13 runner-minutes total).
- **Start with `split`:** For most suites, 1-shot `pw-lease split` + cached EWMA timings gives the biggest speedup at zero compute penalty. Dynamic `pw-lease broker` + `pw-lease run` is built into the same binary if your runners suffer severe unpredictable setup stalls.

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
      - uses: actions/cache/restore@v4
        with: { path: .pw-lease/timings.json, key: pw-lease-${{ github.ref_name }}-${{ github.run_id }}, restore-keys: "pw-lease-" }
      - run: curl -fsSL https://github.com/eshaffer321/pw-lease/releases/download/v0.1.3/pw-lease-linux-amd64 -o /usr/local/bin/pw-lease && chmod +x /usr/local/bin/pw-lease
      - run: pw-lease split --shard=${{ matrix.shard }}/4 --timings=.pw-lease/timings.json --report-out=reports/shard-${{ matrix.shard }}.json --exec
      - uses: actions/upload-artifact@v4
        if: always()
        with: { name: pw-shard-${{ matrix.shard }}, path: "reports/\ntest-results/" }

  report:
    runs-on: ubuntu-24.04
    needs: e2e
    if: always()
    permissions: { pull-requests: write }
    steps:
      - uses: actions/download-artifact@v4
        with: { pattern: pw-shard-*, merge-multiple: true }
      - uses: actions/cache/restore@v4
        with: { path: .pw-lease/timings.json, key: pw-lease-${{ github.ref_name }}-${{ github.run_id }}, restore-keys: "pw-lease-" }
      - run: curl -fsSL https://github.com/eshaffer321/pw-lease/releases/download/v0.1.3/pw-lease-linux-amd64 -o /usr/local/bin/pw-lease && chmod +x /usr/local/bin/pw-lease
      - env: { GITHUB_TOKEN: "${{ secrets.GITHUB_TOKEN }}" }
        run: pw-lease report --reports="reports/shard-*.json" --update-timings=.pw-lease/timings.json --post-pr=${{ github.event_name == 'pull_request' }}
      - uses: actions/cache/save@v4
        if: always()
        with: { path: .pw-lease/timings.json, key: pw-lease-${{ github.ref_name }}-${{ github.run_id }} }
```

### Other Useful Commands

```bash
# Stream any local trace.zip into a <2 KB Failure Packet (markdown or json)
pw-lease parse-trace test-results/checkout-retry1/trace.zip --format markdown

# Build from source (pure Go stdlib, CGO_ENABLED=0)
go test -race ./...
go build -o bin/pw-lease ./cmd/pw-lease
```

---

## What's Next / Looking for Feedback

The `pw-lease` CLI is **open source today** and designed to work forever with zero external services (`actions/cache` + `GITHUB_TOKEN`).

If you run Playwright on a **private repo**, I'd love honest feedback before building anything hosted: would a flat **$79/mo managed tier** (unlimited seats/runs) with **1-click Trace Viewer over BYO S3/R2 + 90-day flake tracking + managed EWMA timings** solve a real pain for your team—or is the standalone CLI already enough?

- Open a thread in [GitHub Discussions](https://github.com/eshaffer321/pw-lease/discussions) or [GitHub Issues](https://github.com/eshaffer321/pw-lease/issues)
- Or email me directly at `you@example.com`
