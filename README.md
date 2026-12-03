# `pw-lease`

Lean, zero-dependency, zero-CGO Go prototype for empirically benchmarking Playwright CI test splitting and instant `<2 KB` Pull Request failure triage on real repositories (`documenso/documenso` and `dubinc/dub`) with **zero edits to `playwright.config.ts`**.

## Design & Architecture

- **Pure Go stdlib (`CGO_ENABLED=0`, 0 external dependencies):** Fast static builds, atomic JSON persistence, Go 1.22+ `net/http` routing, and pure-Go streaming `archive/zip` trace parsing.
- **Zero `playwright.config.ts` surgery:** Inherits all user environment variables (`NODE_OPTIONS`, `NODE_ENV`, etc.), respects `--project` / `--grep` / passthrough `-- <playwright args>`, and captures structured durations, retries, flaky flags, and `trace.zip` paths via `--reporter=list,json` + `PLAYWRIGHT_JSON_OUTPUT_NAME`.

```text
cmd/pw-lease/       Single CLI binary (discover, split, broker, run, parse-trace, report)
internal/pw/        Playwright invocation, JSON report parser, dependency detection, error signatures
internal/timing/    EWMA timing store (atomic JSON) + deterministic LPT bin-packer + skew metrics
internal/broker/    HTTP+JSON lease server (longest-first, tail-shrinking, TTL recovery, fail-fast)
internal/trace/     Streaming archive/zip trace parser + strict <2 KB Markdown/JSON failure packets
internal/report/    Multi-shard report aggregator + idempotent GitHub PR comment upsert
```

## Build & Test

```bash
go test -race -v ./...
go build -o bin/pw-lease ./cmd/pw-lease
```

## Quick Usage Examples

### 1. Fast Smoke Test on `dubinc/dub` (1-Shot LPT `split` — Zero `webServer`/`globalSetup` Respawns)

```bash
# Discover specs (auto-detects chained project dependencies: workspace-setup -> workspaces -> chromium-workspace)
pw-lease discover \
  --pw-cmd "pnpm exec playwright" \
  --out manifest.json

# Execute shard 1/2 ONCE with EWMA duration-balanced LPT bin-packing
pw-lease split \
  --shard 1/2 \
  --manifest manifest.json \
  --timings timings.json \
  --pw-cmd "pnpm exec playwright" \
  --report-out reports/shard-1.json \
  --exec
```

### 2. Primary Benchmark on `documenso/documenso` (`--project=ui`, Preserving `NODE_OPTIONS='--import tsx'`)

**Mode A — 1-Shot Duration Split (`pw-lease split`):**

```bash
NODE_OPTIONS='--import tsx' NODE_ENV=test \
  start-server-and-test "npm run start -w @documenso/remix" http://localhost:3000 \
  "pw-lease split --shard=1/6 --project=ui --timings=timings.json --report-out=reports/ui-1.json --exec"
```

**Mode B — Multi-Batch Dynamic Leasing (`pw-lease broker` + `pw-lease run`):**

```bash
# Start lightweight lease broker
pw-lease broker \
  --addr :8080 \
  --state-file broker-state.json \
  --timings-file timings.json \
  --fail-fast-threshold 3 \
  --fail-fast-min-shards 2

# On each CI matrix shard (1..6)
NODE_OPTIONS='--import tsx' NODE_ENV=test \
  start-server-and-test "npm run start -w @documenso/remix" http://localhost:3000 \
  "pw-lease run --broker=http://broker:8080 --run-id=${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT} --worker-id=ui-shard-1 --auto-discover --shard-total=6 --project=ui --report-dir=reports/"
```

### 3. Instant `<2 KB` Trace Failure Packet & GitHub PR Comment

```bash
# Stream any trace.zip (including >10 MB traces) into a deterministic <2 KB packet
pw-lease parse-trace test-results/sign-retry1/trace.zip --format markdown
pw-lease parse-trace test-results/sign-retry1/trace.zip --format json

# Aggregate all shard JSON reports + trace packets into one PR summary (and upsert comment via GITHUB_TOKEN)
pw-lease report \
  --reports "reports/*.json" \
  --out pr-summary.md \
  --json-out pr-summary.json \
  --post-pr
```
