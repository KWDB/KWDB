# Architecture Index

This document is the agent-facing architecture map for the repository.
It answers "where should I look first?" without duplicating full design documents.

## Module Index

### `kwbase/`

- Purpose: Go-side database logic and user-facing database surface.
- Key responsibilities: SQL, optimizer/planner, executor, KV/server, CLI, storage, settings, jobs, test utilities, and operational surfaces.
- Common change types: SQL semantics, DDL/DML behavior, server settings, CLI behavior, logic tests.
- High-risk areas: SQL compatibility, storage and KV behavior, cluster version semantics, upgrade paths, and public error surfaces.
- Key directories:
  - `kwbase/pkg/sql/`
  - `kwbase/pkg/kv/`
  - `kwbase/pkg/server/`
  - `kwbase/pkg/cli/`
  - `kwbase/pkg/storage/relational/`
  - `kwbase/pkg/storage/timeseries/`
  - `kwbase/pkg/testutils/`

### `kwbase/engine/common/`

- Purpose: shared C/C++ infrastructure reused by engine-side components.
- Key responsibilities: logging, error stacks and code mapping, threading, tracing, latches, memory helpers, and common utilities.
- Common change types: log behavior, error propagation, shared utility changes, low-level runtime fixes.
- High-risk areas: process-wide logging behavior, error JSON shape, thread lifecycle, and low-level helpers used by many modules.
- Key directories:
  - `kwbase/engine/common/src/log/`
  - `kwbase/engine/common/src/error/`
  - `kwbase/engine/common/src/thread/`
  - `kwbase/engine/common/src/trace/`

### `kwbase/engine/ts_engine/`

- Purpose: time-series and engine-side implementation in C/C++.
- Key responsibilities: engine, storage, execution, statistics, mmap/brpc dependencies, and shared TS runtime.
- Common change types: storage behavior, execution pipeline changes, engine optimizations, TS query/runtime fixes.
- High-risk areas: persistence, memory ownership, concurrency, TS execution correctness, and performance-sensitive hot paths.
- Key directories:
  - `kwbase/engine/ts_engine/engine/`
  - `kwbase/engine/ts_engine/storage/`
  - `kwbase/engine/ts_engine/exec/`
  - `kwbase/engine/ts_engine/statistic/`
  - `kwbase/engine/ts_engine/ts_engine/`
  - `kwbase/engine/ts_engine/common/`

### `kwbase/engine/log_engine/`

- Purpose: time-series shard RaftLogStore (replica-layer log storage).
- Key responsibilities: time-series shard RaftLogStore and Raft log API.
- Common change types: replica-layer log storage and Raft log handling.
- High-risk areas: persistence, log consistency, and concurrency.
- Key directories:
  - `kwbase/engine/log_engine/include/`
  - `kwbase/engine/log_engine/src/`
  - `kwbase/engine/log_engine/tests/`

### `qa/`

- Purpose: test harnesses and regression/performance tooling.
- Key responsibilities: integration entry scripts, local regression orchestration, TSBS runs, perf harness, utility setup/teardown scripts.
- Key directories:
  - `qa/Integration/`
  - `qa/performance/`
  - `qa/perf_test/`
  - `qa/tsbs_test/`
  - `qa/util/`
- Common entrypoints:
  - `qa/run_test_local_v2.sh`
  - `qa/run_test_v2.sh`
  - `qa/run_tsbs_test.sh`

## Common Task Routing

- SQL semantic change: start in `kwbase/pkg/sql/`, then inspect related logic tests and server/session code.
- Server or CLI behavior change: inspect `kwbase/pkg/server/` or `kwbase/pkg/cli/`.
- Time-series execution or storage change: inspect `kwbase/engine/ts_engine/exec/`, `kwbase/engine/ts_engine/storage/`, `kwbase/engine/ts_engine/engine/`, `kwbase/pkg/storage/timeseries/`, and related tests.
- Relational storage change: inspect `kwbase/pkg/storage/relational/` and related tests.
- Time-series Raft log storage change: inspect `kwbase/engine/log_engine/`.
- Logging or error behavior change: inspect `kwbase/engine/common/src/log/` and `kwbase/engine/common/src/error/` first.
- Regression or integration issue: inspect `qa/Integration/`, `qa/util/`, and the matching `make regression-test` entry.
- Performance issue: inspect the runtime module plus `qa/perf_test/` and `qa/tsbs_test/`.

## Review Boundaries

- Cross-module semantic changes between Go code under `kwbase/pkg/` and C/C++ code under `kwbase/engine/` need explicit compatibility review.
- Changes under `kwbase/engine/common/src/log/` or `kwbase/engine/common/src/error/` can affect multiple subsystems and should be treated as shared-surface edits.
- Changes that alter SQL output, protocol behavior, error codes, or persisted behavior need broader validation than a local unit test.
- Performance changes should be validated with workload evidence, not just code inspection.

## Related References

- root operating guide: `AGENTS.md`
- test and verification guide: `docs/agents/testing-flow.md`
- logging guide: `docs/agents/logging.md`
- error handling guide: `docs/agents/errors.md`
- PR guide: `docs/agents/pr-guide.md`
