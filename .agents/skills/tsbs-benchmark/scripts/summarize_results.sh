#!/bin/bash
# Copyright (c) 2022-present, Shanghai Yunxi Technology Co, Ltd. All rights reserved.
#
# This software (KWDB) is licensed under Mulan PSL v2.
# You can use this software according to the terms and conditions of the Mulan PSL v2.
# You may obtain a copy of Mulan PSL v2 at:
#          http://license.coscl.org.cn/MulanPSL2
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
# EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
# MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
# See the Mulan PSL v2 for more details.

# summarize_results.sh - aggregate Entry B per-type logs into summary logs.
#
# Usage:
#   summarize_results.sh <session_dir> [<session_dir> ...]
#
# <session_dir> may be either:
#   1. a run root containing scale<digits>/ subdirectories, each with
#      load.log and <query_type>_worker<W>.log files, or
#   2. a single scale directory holding those log files directly.
#
# Writes:
#   <scale_dir>/summary.log      per-scale summary (load + per-type stats)
#   <session_root>/summary.log   aggregated across scales (for form 1)
#
# Per-type raw logs are never modified; summary.log is a derived artifact that
# can be regenerated any time from the raw logs.

set -u

load_summary_line() {
  local log="$1"
  local line
  line="$(grep -E 'loaded [0-9]+ rows in ' "$log" 2>/dev/null | tail -n 1)"
  [[ -z "$line" ]] && return 0
  # Some loader builds append extra rates after mean rate (e.g. ", actually
  # rate ... without ddl time"); only "mean rate N rows/sec" is normalized, so
  # allow any content between it and the closing parenthesis.
  printf '%s\n' "$line" |
    sed -E 's/^loaded ([0-9]+) rows in ([0-9.]+)sec with ([0-9]+) workers \(mean rate ([0-9.]+) rows\/sec.*\)$/loaded \1 rows in \2sec with \3 workers, mean rate \4 rows\/sec/'
}

query_stats_line() {
  local log="$1"
  local line
  line="$(sed -n '/^min:/{p;q}' "$log" 2>/dev/null)"
  if [[ -z "$line" ]]; then
    echo "no stats line"
    return
  fi
  printf '%s' "$line" | sed -E 's/^min: +([0-9.]+)ms, +med: +([0-9.]+)ms, +mean: +([0-9.]+)ms, +max: +([0-9.]+)ms, +stddev: +([0-9.]+)ms, +sum: +[0-9.]+sec, +count: +([0-9]+).*/min=\1 ms, med=\2 ms, mean=\3 ms, max=\4 ms, stddev=\5 ms, count=\6/'
}

summarize_scale_dir() {
  local dir="$1"
  local name out load_line
  name="$(basename "$dir")"
  out="$dir/summary.log"
  load_line="$(load_summary_line "$dir/load.log")"
  if [[ -z "$load_line" ]]; then
    load_line="(load.log missing or no rows summary)"
  fi

  {
    echo "== ${name} =="
    echo "load: ${load_line}"
  } > "$out"

  local f fname qt w stats
  for f in "$dir"/*_worker[0-9]*.log; do
    [[ -f "$f" ]] || continue
    fname="$(basename "$f")"
    qt="${fname%%_worker*}"
    w="$(printf '%s' "$fname" | sed -E 's/.*_worker([0-9]+)\.log$/\1/')"
    stats="$(query_stats_line "$f")"
    echo "query ${qt} (worker=${w}): ${stats}" >> "$out"
  done
  echo "wrote ${out}"
}

summarize_root() {
  local root="$1"
  local out="$root/summary.log"
  : > "$out"
  local scale_num dir
  while IFS= read -r scale_num; do
    dir="$root/scale${scale_num}"
    summarize_scale_dir "$dir"
    cat "$dir/summary.log" >> "$out"
    echo "" >> "$out"
  done < <(find "$root" -maxdepth 1 -type d -name 'scale[0-9]*' -printf '%f\n' | sed 's/^scale//' | sort -n)
  echo "wrote ${out}"
}

if [[ $# -eq 0 ]]; then
  echo "usage: summarize_results.sh <session_dir> [<session_dir> ...]" >&2
  exit 2
fi

for arg in "$@"; do
  if [[ -f "$arg/load.log" ]] &&
     find "$arg" -maxdepth 1 -type f -name '*_worker[0-9]*.log' | grep -q .; then
    summarize_scale_dir "$arg"
  elif find "$arg" -maxdepth 1 -type d -name 'scale[0-9]*' | grep -q .; then
    summarize_root "$arg"
  else
    echo "warn: no load.log or scale<digits>/ under ${arg}" >&2
  fi
done
