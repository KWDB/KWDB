---
name: tsbs-benchmark
description: |
  Use when running KWDB local TSBS benchmark workflows. Covers two entry
  points: the full-pipeline qa/run_tsbs_test.sh (Entry A, temporarily
  disabled) and the scripts under .agents/skills/tsbs-benchmark/scripts/
  (Entry B, current default for standard TSBS benchmarks and perf profiling).

  Do not use for general JDBC tests, SQL correctness tests, or non-TSBS
  performance issues.
---

# KWDB TSBS Benchmark Skill

This skill covers the integrated TSBS benchmark workflow in the KWDB repository.
There are two entry points; choose based on the user's goal:

> **Temporary status (2026-09-04): Entry A is disabled by skill policy.** The
> script itself has no disable guard and still runs the full flow if invoked.
> Entry A uses random query windows and legacy threshold semantics that are
> inconsistent with Entry B's fixed windows and pipeline-aligned startup parameters; scale
> 1000000 with random windows can also panic with the older TSBS client. All
> TSBS benchmark tasks (including query-performance runs across all scenarios)
> currently go through Entry B. The Entry A scripts are kept for CI and
> historical reference and will be re-enabled once the two flows are aligned.

| Entry point | Purpose | When to use |
|-------------|---------|-------------|
| `qa/run_tsbs_test.sh` | Full-pipeline one-shot script | **Temporarily disabled**. Keep for CI and historical reference; do not use for new standard benchmark tasks. |
| `.agents/skills/tsbs-benchmark/scripts/` | Workload setup scripts (Entry B) | **Current default**. Standard TSBS benchmarks (multiple scenarios, all query types) and perf profiling. Single node, fixed windows, reproducible; callers collect results as described in this document. |

## Entry A: Full-pipeline script `qa/run_tsbs_test.sh` (temporarily disabled)

> Do NOT use for new benchmark runs until the Entry A/B semantics are aligned.
> The following is kept for reference only.

### Usage

```bash
cd <KWDB_REPO_ROOT>
UPDATE_THRESHOLD=true ./qa/run_tsbs_test.sh <topology> <scales>
```

- `topology`: `1n` (single node) or `3c` (3-node cluster)
- `scales`: comma-separated scale list, e.g. `100` or `4000,100000`

### Two run modes

**Generate threshold (baseline)** - `UPDATE_THRESHOLD=true`:

```bash
UPDATE_THRESHOLD=true ./qa/run_tsbs_test.sh 1n 100
```

Writes results to `qa/tsbs_test/tsbs_result/threshold/` as the baseline for
future validation. Use for the first run or when updating baselines.

**Validation mode** (`COMPARE_THRESHOLD=true`):

```bash
COMPARE_THRESHOLD=true ./qa/run_tsbs_test.sh 1n 100
```

Runs the benchmark and compares against existing thresholds. Fails if results
exceed threshold bounds. Suitable for regression detection. Note that
`execute_tsbs_test.sh` defaults `COMPARE_THRESHOLD` and `UPDATE_THRESHOLD` to
`false`, and `run_tsbs_test.sh` does not enable either mode itself: without
these variables it only records results.

### Execution flow

1. `qa/tsbs_test/setup.sh` - ensures TSBS binaries are ready (auto-clones
   `kwdb-tsbs` and compiles into `qa/tsbs_test/bin/` if missing)
2. `qa/util/setup_basic_v2.sh <topology>` - starts the KWDB cluster (deploys
   to `install/deploy/`)
3. `qa/tsbs_test/execute_tsbs_test.sh` - per scale in sequence: generate data,
   load, generate queries, run queries, record results
4. `qa/util/stop_basic_v2.sh <topology>` - stops KWDB

### Result directory

```
qa/tsbs_test/tsbs_result/
├── threshold/                          # Threshold baselines
└── kwdb/<timestamp>_<branch>_scale<scale>_.../
    ├── load_result/<case>_<format>_scale_<scale>.log   # Write results
    └── query_result/<format>_scale<scale>_<case>_<query_type>_worker<W>.log  # Query results
```

## Entry B: Perf helper scripts `scripts/`

Entry B is the **current default entry point**: it runs the standard TSBS
benchmark flow per scale (fixed windows, reproducible) and is also used by the
`kwdb-perf-investigation` orchestrator for workload setup before perf
profiling. Single-node only. It has no threshold comparison (the threshold
system belongs to the disabled Entry A), so results must be captured by the
caller from the per-scale load/query logs.

### Prerequisites

`utils.sh` validates that `install/bin/kwbase` exists and is a Release build
(via `go version -m` checking `build.typ=Release`). If the script dies with
a non-Release error, rebuild before retrying:

```bash
cd <KWDB_REPO_ROOT>
make BUILD_TYPE=Release install -j
```

### Environment alignment (single-node)

Entry B mirrors the perf pipeline's single-node startup so hotspot analysis is
comparable to pipeline runs. `start_single_node.sh` applies:

- `--log-file-verbosity=ERROR` (override: `LOG_FILE_VERBOSITY`)
- `--buffer-pool-size=65314` when `ENABLE_BUFFER_POOL=true` (override:
  `BUFFER_POOL_SIZE`) - same AE executor buffer pool value as the pipeline
- Canonical cluster settings from `qa/tsbs_test/cluster_settings/general.sql`
  (applied directly by `start_single_node.sh`); a stale, unreferenced duplicate
  still exists at `.agents/skills/tsbs-benchmark/scripts/cluster-settings/general.sql`,
  differs from the canonical file, and must not be used
- `KW_WAL_LEVEL=$WAL` and `KW_ENGINE_VERSION=2` exported before kwbase starts,
  mirroring `qa/tsbs_test/pipeline/start_in_container.sh`
- `KW_IO_MODE=1`

Per-scale behavior mirrors `execute_tsbs_test.sh`:

- Load data is read from / cached under the same directory Entry A uses
  (`qa/tsbs_test/data/load_data/...`), so both entry points always load
  byte-identical files. See `LOAD_DATA_DIR` in `scripts/utils.sh`.
- Apply `qa/tsbs_test/cluster_settings/scale<scale>.sql` BEFORE loading data
  (`apply_scale_cluster_settings <scale>`), because scale files can change
  storage layout (e.g. `scale1000000.sql`).
- After load and before profiling queries, run the after-load warm-up from
  `after_load_scale<scale>.sql` (`apply_after_load_warmup <scale>`), matching
  `execute_tsbs_test.sh`'s `apply_after_load_settings`, which runs the same
  file after every load when it exists.
- Runtime cluster settings are re-applied after startup:
  `server.tsinsert_direct.enabled` from `INSERT_DIRECT` (0/1) and
  `ts.parallel_degree` from `PARALLEL_DEGREE` (skill default `1`, so query
  timing is not masked by intra-query parallelism; set `PARALLEL_DEGREE=8` to
  match the QA `general.sql` / pipeline value), like the pipeline does per
  scale.
- `ts.force_sync_file.enabled` is applied from `TS_FORCE_SYNC_FILE` (default
  `false`, matching the QA `general.sql` default). This is a skill-side toggle:
  set `TS_FORCE_SYNC_FILE=true` to enable it for a run without touching the
  QA-owned SQL file.

### Script architecture

| Script | Sources | Purpose |
|--------|---------|---------|
| `setup.sh` | `utils.sh` | Calls `qa/tsbs_test/setup.sh` to ensure TSBS binaries exist. Run once at the very beginning, before kwbase starts. |
| `utils.sh` | - | Shared environment variables and functions. Sourced by all other scripts. Does NOT call `qa/tsbs_test/setup.sh`. |
| `start_single_node.sh` | `utils.sh` | Starts single-node kwbase and applies cluster settings. |
| `generate_wrapper.sh` | `utils.sh` | Generates data files and writes a self-contained workload wrapper script. |
| `summarize_results.sh` | - (standalone) | Parses a session dir's `load.log` + per-type logs into per-scale and aggregated `summary.log` files. |

When Entry B is chosen, the agent automatically:
1. **Setup environment** - `setup.sh` (ensures TSBS binaries; also cleans up
   stale kwbase processes before starting)
2. **Start KWDB** - `start_single_node.sh`
3. **Generate wrapper** - `generate_wrapper.sh <scale> [load] [query_types...]`

The agent does NOT execute any write or query operations. Those are exposed as
functions in the generated wrapper for the downstream consumer to call.

### generate_wrapper.sh

```bash
bash .agents/skills/tsbs-benchmark/scripts/generate_wrapper.sh <scale> [load] [query_types...] [-o output_dir]
```

Generates load/query data files and writes a self-contained wrapper script
to `-o output_dir` (default `/tmp`). The literal keyword `load` means "include
write workload"; all other args are treated as query types.

Examples:

```bash
# Write + single query type, custom output dir
bash .agents/skills/tsbs-benchmark/scripts/generate_wrapper.sh 100 load high-cpu-all -o /path/to/session

# Query only, multiple types
bash .agents/skills/tsbs-benchmark/scripts/generate_wrapper.sh 100 single-groupby-1-1-1 high-cpu-all

# Write only
bash .agents/skills/tsbs-benchmark/scripts/generate_wrapper.sh 100 load
```

### Fixed query time range (`QUERY_FIXED_TIME_RANGE`)

TSBS's generator gives every SQL a random time window inside the configured
range. To make runs reproducible, generated full-range queries are
post-processed so they all start at `QUERY_FIXED_WINDOW_START` (duration
preserved). This is the default:

- `QUERY_FIXED_TIME_RANGE=true` (default) routes generated query files through
  the vendored `tsbs_fix_query_window` (source under
  `qa/tsbs_test/tsbs-tools/fix_query_window/`; built on demand to
  `qa/tsbs_test/bin/tsbs_fix_query_window_${ARCH}` by `setup.sh` /
  `generate_wrapper.sh`). The `-start` mode is an intentional extension over
  upstream perf_pipeline commit 91e137f (which only aligns all queries to the
  first query's random window); keep it when syncing upstream changes.
- Fixed files are written under `tsbs-benchmark-data/fixed_window/query_data/`;
  the regular `query_data` cache is never overwritten.
- Every full-range query is aligned to start at `QUERY_FIXED_WINDOW_START`
  (default `2020-01-01T00:00:00Z`, same as the load/query `timestamp-start`)
  while preserving the query's original duration. Output is reproducible
  across runs and the window always begins at the data start, so it contains
  data for every scale. End-only (`groupby-orderby-limit`) and predicate-less
  (`lastpoint`) queries are left unchanged.
- When `QUERY_TIMES < 30`, a 30-query source is fixed first and then trimmed
  with `-limit QUERY_TIMES`, mirroring the pipeline.
- `QUERY_FIXED_TIME_RANGE=false` keeps the original random-window behavior and
  removes stale `fixed_window` data so a later run cannot reuse fixed files.

Example:

```bash
# true is the default; the env only needs to be set when disabling it
bash .agents/skills/tsbs-benchmark/scripts/generate_wrapper.sh 100 load high-cpu-all -o /path/to/session
```

### Generated Wrapper Script

The wrapper exposes two standard functions with unified names, regardless of
which specific operations were requested:

| Function | Purpose |
|----------|---------|
| `do_load` | Run `tsbs_load_kwdb` (only present when `load` was requested) |
| `do_query` | Run all requested query types via `tsbs_run_queries_kwdb` |

All data file paths are hardcoded inside the wrapper. A consuming skill only
needs to `source <wrapper_path>` and call `do_load` / `do_query` - no knowledge
of scale, query types, or file paths required.

The wrapper sources `utils.sh`, so the orchestration layer also has access to
`apply_scale_cluster_settings` and `apply_after_load_warmup`.

The sourced path is fixed at generation time from `TSBS_UTILS_SH` (default:
the current repo's skill copy). Pattern 3 exports it to the session harness
copy so the wrapper never picks up the checked-out commit's `.agents`
`utils.sh`.

```bash
source <wrapper_path>
do_load
do_query
```

When called from the orchestrator, the wrapper is written to the session dir
(e.g. `tsbs-profile/<timestamp>/tsbs_workload.sh`).

### Result logs and summary

Each run keeps two levels of logs:

- Per-type raw logs: `<session_dir>/scale<scale>/<query_type>_worker<W>.log`
  (one per query type, produced by each `tsbs_run_queries_kwdb` invocation).
- Summary logs: after all query types of a scale finish, run
  `summarize_results.sh` to derive:
  - `<session_dir>/scale<scale>/summary.log` - load summary + per-type
    min/med/mean/max/stddev/count;
  - `<session_dir>/summary.log` - aggregation across all scales in the session.

```bash
bash .agents/skills/tsbs-benchmark/scripts/summarize_results.sh <session_dir>
```

`summarize_results.sh` never modifies the raw logs; `summary.log` is a derived
artifact that can be regenerated any time. The session dir may also be a single
scale dir that contains `load.log` and `*_worker<W>.log` directly.

### Setup report

After completing setup, the agent MUST output the following structured report.
This report is the contract for downstream skills (perf, orchestrator) to
consume.

```markdown
## TSBS Setup Report

- **KWDB PID**: <pid>  (read from tsbs-benchmark-data/tsbs_n1/kwbase.pid)
- **Wrapper**: <session_dir>/tsbs_workload.sh

### Workload functions

| Function | Source |
|----------|--------|
| `do_load` | `<session_dir>/tsbs_workload.sh` |
| `do_query` | `<session_dir>/tsbs_workload.sh` |

Only functions that were requested at generation time will be present in the
wrapper. The orchestrator decides which function to trace.
```

The PID MUST be read from the pid file specified by `--pid-file`, not from
`ps -ef` or process inspection.

## Task routing

| Entry point | When |
|-------------|------|
| Entry A | **Temporarily disabled**: do not use for new benchmark/regression tasks; keep for CI and historical reference. |
| Entry B | **Current default**: standard TSBS benchmarks (write+query, single/multiple scenarios, all query types) and perf profiling. |

Entry B's responsibility ends once KWDB is started and the workload wrapper is
generated. It does NOT execute `do_load` or `do_query` - those are invoked by
the downstream consumer of the workflow wrapper.

When the user's goal and parameters are ambiguous, confirm before running:
- Write only, query only, or full pipeline?
- Which scale? (Formal tests require the user to specify; never default to a
  small value.)
- Need comparison against a baseline / pre-change / specific commit?
- Case: `cpu-only` or `iot`?

## Parameters

Defaults are defined in `qa/tsbs_test/tsbs_env.sh`. Override via environment
variables; uppercase names take precedence over the lowercase `tsbs_env.sh`
defaults (e.g. `TSBS_FORMAT`, `QUERY_TIMES`, `LOAD_WORKERS`, `QUERY_WORKER`).
Two skill-side defaults intentionally differ from `tsbs_env.sh`: `WAL=2` and
`PARALLEL_DEGREE=1`; an explicit value of either name overrides them.

| Parameter | Default | Description |
|-----------|---------|-------------|
| `tsbs_case` | `cpu-only` | Use case: `cpu-only` or `iot` |
| `format` | `kwdb` | Data format |
| `insert_type` | `prepare` | Write mode: `insert`, `prepare`, `prepare-extend`, `prepareiot` |
| `load_workers` | `12` | Write concurrency |
| `load_batchsizes` | `1000` | Write batch size |
| `wal` | `3` | WAL level |
| `replica_mode` | `1` | Replica mode |
| `query_times` | `30` | Queries generated/executed per query type |
| `query_workers` | `8` | Query concurrency (worker count) |
| `parallel_degree` | `1` | KWDB query parallel degree (`8` in `tsbs_env.sh`) |
| `QUERY_WORKER` | `8` | Wrapper `do_query` worker count (pipeline runs 1 and 8) |
| `ENABLE_BUFFER_POOL` | `true` | Add `--buffer-pool-size` on kwbase startup |
| `BUFFER_POOL_SIZE` | `65314` | AE executor buffer pool size (pipeline value) |
| `LOG_FILE_VERBOSITY` | `ERROR` | Minimum severity written to the kwbase log file |
| `QUERY_FIXED_TIME_RANGE` | `true` | Rewrite full-range queries to a fixed start window (reproducible, pipeline-style); set `false` for random windows |
| `QUERY_FIXED_WINDOW_START` | `2020-01-01T00:00:00Z` | Start instant for fixed-window mode; per-query durations are preserved |
| `QUERY_WORKERS` | - | Pipeline-style worker csv (e.g. `1,8`); the skill profiles the first value |
| `WAL` | `2` | WAL level, exported as `KW_WAL_LEVEL` before kwbase starts (pipeline job default) |
| `KW_ENGINE_VERSION` | `2` | TS engine version exported before kwbase starts |
| `PARALLEL_DEGREE` | `1` | `ts.parallel_degree` runtime cluster setting (`8` in `tsbs_env.sh`/`general.sql`) |
| `INSERT_DIRECT` | `1` | `server.tsinsert_direct.enabled` runtime setting (`0`/`1`) |
| `TS_FORCE_SYNC_FILE` | `false` | `ts.force_sync_file.enabled` runtime toggle (`true`/`false`) |
| `TSBS_UTILS_SH` | `${PROJ_BASE_DIR}/.agents/skills/tsbs-benchmark/scripts/utils.sh` (repo skill copy) | Absolute path to Entry B `utils.sh`; Pattern 3 exports the harness copy so scripts and generated wrappers never use the checked-out commit's `.agents` copy |
| `TSBS_HARNESS_DIR` | `""` | Pattern 3 session harness directory; when set, `utils.sh` sources `tsbs_env.sh` and builds the fix-window tool from the harness snapshot |

### Scale to scenario mapping

Users may refer to scenarios by their colloquial names (Scenario 1 through
Scenario 4):

| Scenario | Scale |
|----------|-------|
| Scenario 1 | 100 |
| Scenario 2 | 4000 |
| Scenario 3 | 100000 |
| Scenario 4 | 1000000 |

### Query types

`single-groupby-1-1-1`, `single-groupby-1-1-12`, `single-groupby-1-8-1`,
`single-groupby-5-1-1`, `single-groupby-5-1-12`, `single-groupby-5-8-1`,
`cpu-max-all-1`, `cpu-max-all-8`, `double-groupby-1`, `double-groupby-5`,
`double-groupby-all`, `high-cpu-all`, `high-cpu-1`, `lastpoint`,
`groupby-orderby-limit`

## Runtime monitoring

**Entry A** runs end-to-end automatically. Only the exit code and result
directory matter.

**Entry B** runs step by step. After each step, check stdout to confirm
progress. Before declaring a stall, check:
- Whether the relevant process exists (`tsbs_generate_data`,
  `tsbs_load_kwdb`, `tsbs_run_queries_kwdb`, `kwbase`)
- Whether data file sizes are still growing
- Whether disk space is sufficient

## Interpreting results

### Write results

Look for the `mean rate` line in the log:

```text
mean rate <N> rows/sec
```

`rows/sec` is the primary write throughput metric.

### Query results

Look for the statistics line in the log:

```text
min: ... ms, med: ... ms, mean: ... ms, max: ... ms, stddev: ... ms, sum: ... sec, count: ...
```

- `mean`: average latency across `count` queries for this query type
- `count`: must equal `query_times`; if not, that query type's results are
  invalid

When summarizing query results, report `mean` and `count` per query type. Use
min, max, stddev as supplementary data.

### Before-after comparison

Requirements for valid comparisons:
- Same machine, same entry point, same build type (both release), same
  parameters
- Write comparison: `change_pct = (current - baseline) / baseline * 100`
- Query comparison: compare mean per query type
- Single-run conclusions MUST be labeled "single observation"; for stable
  conclusions, run at least 3 times per group and report mean and variance

## Troubleshooting

### Missing TSBS binaries

Entry A handles this automatically (`qa/tsbs_test/setup.sh`). For Entry B, run:

```bash
bash .agents/skills/tsbs-benchmark/scripts/setup.sh
```

### Port / address conflict

```bash
ps -ef | grep kwbase
```

For Entry B, override the address:

```bash
host_ip=127.0.0.1 listenport=36257 bash .agents/skills/tsbs-benchmark/scripts/start_single_node.sh
```

### Write / query failures

- Verify that `insert_type` is compatible with `tsbs_case`
- Reproduce with a small scale (e.g. 100) first
- Entry A: check that threshold files exist under `qa/tsbs_test/tsbs_result/`

## Output requirements

After completing a TSBS task, report:

1. Entry point used and the exact command
2. `kwbase` build type (debug/release) and commit/branch
3. Parameters: scale, tsbs_case, insert_type, wal, load_workers, query_times,
   etc.
4. Write results: rows/sec, or note if unavailable
5. Query results: mean and count per query type (if applicable)
6. Any failures encountered and at which stage
7. What was NOT verified

Do NOT claim "performance passed" or "no regression" unless compared against
an explicit baseline under identical parameters and environment.
