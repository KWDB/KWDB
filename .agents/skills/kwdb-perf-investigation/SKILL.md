---
name: kwdb-perf-investigation
description: |
  Use when the user asks to investigate KWDB performance via TSBS workloads.
  Routes to tsbs-benchmark for standard benchmarks, and coordinates
  tsbs-benchmark + perf-event-profiling pipelines for hotspot analysis.

  Currently only supports TSBS-based performance analysis.
  Do not use for general JDBC tests, SQL correctness tests, or non-TSBS
  performance issues.
---

# KWDB Performance Investigation

Thin orchestration layer. Contains NO TSBS logic and NO perf logic - only
routes user intent and coordinates multi-skill pipelines.

## Scope

Only TSBS-based performance analysis is supported. All pipelines go through
`tsbs-benchmark` as the workload driver. Non-TSBS perf requests should be
declined with an explanation of this limitation.

## Pipeline Patterns

### Pattern 1: Standard TSBS Benchmark

```
User: "测一下场景二的TSBS性能"
  → tsbs-benchmark (Entry B; Entry A temporarily disabled)
```

Entry A (`qa/run_tsbs_test.sh`) is temporarily disabled (random-window query
semantics and startup parameters differ from Entry B; scale 1000000 random
windows can panic with the older TSBS client). Standard benchmark requests
therefore run through tsbs-benchmark **Entry B**: per scale, run
`setup.sh` → `start_single_node.sh` → `generate_wrapper.sh <scale> load
<query_types...>`, then source the wrapper and call
`apply_scale_cluster_settings` → `do_load` → `apply_after_load_warmup` →
`do_query`, capturing per-type result logs. Then run
`tsbs-benchmark`'s `summarize_results.sh <session_dir>` to derive per-scale
`summary.log` plus a session-level `summary.log` (load rate and per-type
min/med/mean/max/stddev/count). There is no threshold write; save and report
results from the logs.

### Pattern 2: Perf Profiling of TSBS Workload

```
User: "用perf分析场景一high-cpu-all的查询瓶颈"
  │
  ├─→ Step 0: Create session directory
  │     SESSION_DIR=<repo>/tsbs-profile/2026-06-02_14-30-00/
  │     Persist metadata: commit, scene, query type, trace target → session_metadata.txt
  │     Persist uncommitted changes → git.diff
  │
  ├─→ Step 1: Skill(tsbs-benchmark, Entry B)
  │     generate_wrapper.sh 100 load high-cpu-all -o $SESSION_DIR
  │     Start KWDB (pipeline-aligned: buffer pool 65314, ERROR logs,
  │     QA general.sql) → generate wrapper → output Setup Report
  │
  ├─→ Step 2: Load data with pipeline-equivalent settings
  │     source $SESSION_DIR/tsbs_workload.sh
  │     apply_scale_cluster_settings <scale>   # BEFORE load (storage layout)
  │     do_load
  │     apply_after_load_warmup <scale>        # query only - warm-up like pipeline
  │     Load tracing: apply scale settings, then trace do_load, no warm-up.
  │
  ├─→ Step 3: Skill(perf-event-profiling, Profiling mode)
  │     Generate $SESSION_DIR/tsbs_perf_runner.sh (see below)
  │     Call perf skill with PID + runner script path → perf.data
  │
  └─→ Step 4: Skill(perf-event-profiling, Analysis mode)
        Hot functions → metrics → source-level analysis
        Full report (including per-function hotspot drilldown)
        → $SESSION_DIR/analysis_report.md
```

Five-stage pipeline:

0. Create session directory `<repo>/tsbs-profile/<YYYY-MM-DD_HH-MM-SS>/`.
   Persist metadata and code state:
   - `$SESSION_DIR/session_metadata.txt` - commit ID, scale, tsbs_case, query
     type(s), trace target (load/query), timestamp
   - `git diff HEAD > $SESSION_DIR/git.diff` - uncommitted changes (if any)
1. Call `tsbs-benchmark` (Entry B). Always pass `load` to `generate_wrapper.sh`
   so the wrapper includes `do_load`. Entry B starts KWDB with pipeline-aligned
   startup (AE buffer pool 65314, `--log-file-verbosity=ERROR`, canonical
   `qa/tsbs_test/cluster_settings/general.sql`) and outputs the Setup Report.
   Query windows are fixed by default (`QUERY_FIXED_TIME_RANGE=true`); set
   `QUERY_FIXED_TIME_RANGE=false` only when TSBS random windows are wanted.
   Fixed files land under
   `tsbs-benchmark-data/fixed_window/query_data/` and every full-range query is
   aligned to `QUERY_FIXED_WINDOW_START` (default `2020-01-01T00:00:00Z`) with
   its duration preserved.
   **Timeout:** data generation may take >5 minutes for large scales; set a
   generous timeout (e.g. 10 minutes) on this step.
2. Before any `do_load`, source the wrapper and run
   `apply_scale_cluster_settings <scale>` (mirrors `execute_tsbs_test.sh`;
   scale files can change storage layout, e.g. `scale1000000.sql`).
   **Query only:** run `do_load`, then `apply_after_load_warmup <scale>` so the
   cache/buffer state matches the pipeline's after-load warm-up before capture.
   **Load only:** run `do_load` as the trace target; skip the warm-up.
3. Generate `$SESSION_DIR/tsbs_perf_runner.sh` (see below). Call
   `perf-event-profiling` in Profiling mode: pass PID and runner script path.
   The perf skill runs capture via `perf-capture.sh` and produces
   `$SESSION_DIR/perf.data`.
4. Call `perf-event-profiling` in Analysis mode: pass `$SESSION_DIR/perf.data`.
   The analysis MUST include:
   - Flame graphs (`$SESSION_DIR/flamegraph.svg` + `$SESSION_DIR/flamegraphs/`)
   - Top hot functions and key metrics (IPC, cache miss rate)
   - **Source-level analysis** (DSO identification → debug info check →
     per-instruction hotspot drilldown → addr2line source mapping → source
     code correlation → per-function hotspot report with root cause and
     suggestions)
   Write the full report to `$SESSION_DIR/analysis_report.md`.

### Pattern 3: Branch performance regression comparison (A/B)

```
User: "确认 ent-0921dev31 相对分叉点是否引入性能下降"
  → Pattern 3: run the full Entry B flow on both sides; perf only when the
    prompt explicitly asks
```

Use this when the user wants to confirm whether a branch/commit introduced a
performance regression relative to an old baseline (fork point).

Layout: one comparison run uses a single session root
`<session_root>` = `<repo>/tsbs-compare/<YYYY-MM-DD_HH-MM-SS>/`. The harness is
snapshotted **once** into `<session_root>/harness/` before any branch switch
and is shared by both sides; each side keeps only its own logs and results
under `<session_root>/<A|B>/`.

0. **Fix the endpoints and record state**
   - A = fork point: `git merge-base <target> <base>`, or the old commit given
     in the prompt; B = target branch HEAD. Record the full commit SHAs on
     both sides; do not rely on branch names alone.
   - Record metadata: A/B commits, each side's build.rev/build.tag after
     compilation, c-deps submodule commit and dirty state, TSBS commit,
     parameters (scale, query types, WAL=2, PARALLEL_DEGREE=1, worker,
     query_times=30, fixed windows), machine and time.
1. **Snapshot the test harness first, then switch branches; switch in the same
   directory, do not use worktree**
   - Snapshot **exactly once**, at the start of Pattern 3 and before the first
     `git checkout`: copy the full Entry B script set from the current SKILL
     branch into `<session_root>/harness/` (`utils.sh`, `setup.sh`,
     `start_single_node.sh`, `generate_wrapper.sh`, `summarize_results.sh`,
     `tsbs_env.sh`, plus the `qa/tsbs_test/tsbs-tools/fix_query_window/` tool
     sources/binary). Never re-snapshot after switching to A or B - the
     checked-out commit's content would leak into the later side. Then export
     before every harness step: `TSBS_UTILS_SH=<session_root>/harness/utils.sh`
     and `TSBS_HARNESS_DIR=<session_root>/harness`. `utils.sh` sources
     `tsbs_env.sh` and resolves the vendored `fix_query_window` tool from
     `TSBS_HARNESS_DIR` when set, and `generate_wrapper.sh` embeds
     `TSBS_UTILS_SH` into the generated workload wrapper, so every side runs
     identical script semantics regardless of the checked-out commit's
     `.agents` / `qa` content.
   - Run all operations on both A and B (start / generate / load / query /
     summarize) from `<session_root>/harness/` with the two exports above.
     **Never depend on the `.agents` content of the checked-out commit**:
     different commits may lack files or change semantics (older versions may
     have no fixed windows, no `summarize_results.sh`, and a start script
     without `setsid`, so the node dies when the shell session exits).
   - The GO111MODULE=off build in this repo requires the path
     `.../src/gitee.com/kwbasedb`; **do not** use `git worktree` in a different
     directory. Switch sequentially with `git checkout` in the same directory.
   - Confirm the tracked tree is clean: commit any uncommitted changes first,
     or `git stash push` (stash tracked files only; **never `git stash -u`**;
     large untracked directories stay in place).
   - Untracked files generally do not block switching; handle them only when
     the target commit would overwrite a same-named untracked file.
   - For c-deps, align to the version referenced by each commit with
     `git submodule sync && git submodule update --init --recursive` so both
     sides are consistent.
2. **Compile and verify on each side**
   ```bash
   git checkout <A|B>
   git submodule sync
   git submodule update --init --recursive
   make BUILD_TYPE=Release KWBASE_OSS=OFF install -j
   go version -m install/bin/kwbase | grep 'build.typ=Release'   # verify Release
   ```
   **UI build error handling**: if `make ... install` reports UI-related
   errors (e.g. `pkg/ui/distoss/bindata.go: ...: undefined: ui`, or a
   `gopathwalk ... readdirent: input/output error`), clean and restore the UI
   directory, then retry:
   ```bash
   rm -rf kwbase/pkg/ui/
   git restore kwbase/pkg/ui/
   make BUILD_TYPE=Release KWBASE_OSS=OFF install -j
   ```
   `git restore` only restores tracked files; `rm -rf` removes untracked
   artifacts under `pkg/ui` (e.g. dist outputs/dependency caches), which the
   repository UI build flow regenerates.
   Record each side's `build.rev` / `build.tag` in the metadata.
3. **Run the same scope on each side (Entry B flow)**
   - Scope: if the prompt does not specify a scenario, run all 4 scales × all
     query types (full load+query flow); if the prompt specifies a
     scenario/query, run only that one.
   - Write each side's logs and results under its own directory
     (`<session_root>/<A|B>/`); the harness stays at
     `<session_root>/harness/` and is not duplicated. After the run, generate
     summaries with `tsbs-benchmark`'s `summarize_results.sh` on each side
     directory and keep the raw per-type logs.
   - Run the two sides serially (same port/machine; no concurrency); keep the
     environment consistent (shared load cache, same TSBS version, WAL=2,
     PARALLEL_DEGREE=1, fixed windows, etc.).
4. **Comparison and conclusion rules**
   - Summary table: load rows/s; per query type min/med/mean/stddev/count;
     `delta% = (B - A) / A`.
   - Initial judgment (1 round per side, must be labeled single observation):
     `se = stddev/sqrt(30)`; if `|meanB - meanA| > 2 * sqrt(seA^2 + seB^2)`,
     related query types move in the same direction, and the relative change
     is ≥10% (load rows/s drop ≥10%), mark as "suspected regression";
     otherwise write "no obvious regression (single observation)".
   - Stable conclusion: run ≥2-3 rounds per side, compare mean-of-means and
     cross-round variance; only conclude "regression introduced / not
     introduced" when the direction is consistent across rounds.
5. **perf gate**
   - Start `perf-event-profiling` for a two-sided hotspot comparison (perf.data
     and an analysis report for each side) only when the prompt explicitly
     asks for perf/hotspot analysis.
   - If the user only asks for comparison, stop at the comparison report; if a
     suspected regression is found but perf was not requested, suggest it at
     the end of the report and do not run it automatically.

Submodule fallback:
- Some paths (e.g. `kwdbml`) were not submodules historically and only became
  submodules in a later commit. If the branch switch fails, deinitialize
  first and retry:
  ```bash
  git submodule deinit -f kwdbml     # replace with the reported path; use -f --all if needed
  git checkout <target>
  git submodule sync && git submodule update --init --recursive
  ```
  `deinit` only removes the submodule working tree at that path; it does not
  delete `.git` repository data, so retrying is usually safe.
- If c-deps itself is dirty and affects build consistency: back up the dirty
  diff, then either keep both sides clean or apply the same dirty patch on
  both sides; never compare one dirty side against one clean side.

### Session Directory

```
<repo>/tsbs-profile/2026-06-02_14-30-00/
  ├── session_metadata.txt      # commit ID, scale, case, query type(s), trace target, timestamp
  ├── git.diff                  # git diff HEAD - uncommitted changes, if any
  ├── tsbs_workload.sh          # generated by generate_wrapper.sh
  ├── tsbs_perf_runner.sh       # trace target, fed to perf skill (Profiling mode)
  ├── perf.data                 # perf capture output
  ├── flamegraph.svg            # primary flame graph (cycles)
  ├── flamegraphs/              # per-event flame graphs (cache-misses, branch-misses, etc.)
  └── analysis_report.md        # perf analysis report (hot functions, metrics, root cause)
```

Example `session_metadata.txt`:
```
commit=419bae3a23b23377df2471667a57b16a0f7d8089
scale=4000
case=cpu-only
query_types=high-cpu-all
trace_target=query
timestamp=2026-06-02_14-30-00
```

### Runner Script

The orchestrator generates `$SESSION_DIR/tsbs_perf_runner.sh` containing only
the trace target. Passed to `perf-event-profiling` (Profiling mode) as the
`-c` argument. Load is never looped; query loops for 30s.

**Trace load:**
```bash
#!/bin/bash
source $SESSION_DIR/tsbs_workload.sh
do_load
```

**Trace query:**
```bash
#!/bin/bash
source $SESSION_DIR/tsbs_workload.sh
start_time=$(date +%s)
while true; do
    do_query >/dev/null 2>&1
    if [ $(($(date +%s) - start_time)) -ge 30 ]; then
        break
    fi
done
```

## Contract

### Setup Report

tsbs-benchmark (Entry B) outputs a markdown Setup Report upon successful setup.
The orchestrator consumes it to extract:

- **KWDB PID**
- **Wrapper path** - `$SESSION_DIR/tsbs_workload.sh`
- **Available functions** - `do_load` and/or `do_query`

Each session has its own directory (`tsbs-profile/<timestamp>/`). Concurrent
profiling sessions are not supported - perf itself would interfere, so this is
by design.

### PID File

The PID file path is a known constant: `tsbs-benchmark-data/tsbs_n1/kwbase.pid`.
The orchestrator uses this path for cleanup regardless of whether
tsbs-benchmark succeeded or failed.

## Error Handling

When tsbs-benchmark (Entry B) fails:

1. Read the known PID file. If a PID exists, kill KWDB.
2. Translate the raw error into user-facing guidance (e.g. "wrapper generation
   failed - check TSBS toolchain") rather than passing through raw output.

No timeouts are set on pipeline steps. Data generation and loading can be
long-running; the orchestrator waits for each step to finish naturally.

## Routing

| User mentions | Route |
|---------------|-------|
| TSBS benchmark keywords: `TSBS`, `tsbs`, `scale`, `cpu-only`, `iot`, `场景`, `写入`, `查询`, `load`, `query`, `benchmark` (as TSBS workload), without perf | → `tsbs-benchmark` (Entry B; Entry A temporarily disabled) |
| Branch regression keywords: branch, fork point, merge-base, performance regression, compare, A/B, relative to (TSBS context, no perf) | → Pattern 3: `tsbs-benchmark` (Entry B) two-sided full-flow comparison |
| Branch regression + perf keywords: perf, hotspot, flame graph, bottleneck, profile | → Pattern 3 + `perf-event-profiling` two-sided hotspot analysis |
| Perf keywords: `perf`, `profile`, `火焰图`, `flame graph`, `热点`, `瓶颈`, `定位`, with TSBS context | → Pipeline: `tsbs-benchmark` (Entry B) + `perf-event-profiling` |
| Perf keywords without TSBS context, or non-TSBS performance requests | → Decline: explain that only TSBS-based analysis is currently supported |

When routing to `tsbs-benchmark`, pass through all known context (scale, query
type, target operation, commit/branch). tsbs-benchmark handles its own
parameter confirmation.

## Output

After orchestration completes, summarize:

1. Which pipeline was used
2. Results from each skill in the pipeline
3. Any unresolved items
