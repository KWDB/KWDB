// Copyright (c) 2022-present, Shanghai Yunxi Technology Co, Ltd. All rights reserved.
//
// This software (KWDB) is licensed under Mulan PSL v2.
// You can use this software according to the terms and conditions of the Mulan PSL v2.
// You may obtain a copy of Mulan PSL v2 at:
//          http://license.coscl.org.cn/MulanPSL2
// THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
// MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
// See the Mulan PSL v2 for more details.

// Source: vendored from perf_pipeline
// (ssh://git@10.110.105.65:2233/kaiwuDB-Developer/perf_pipeline.git,
// tsbs_pipeline/pipe-scripts/tsbs-tools/fix_query_window, commit 91e137f20e6614e00911d4e815a7f7cf1d1b3c7b).
// The -start fixed-start mode (each full-range query keeps its own duration
// and starts at QUERY_FIXED_WINDOW_START) is an intentional KWDB extension;
// upstream only aligns every query to the first query's random window. Keep
// this extension when syncing upstream changes.

// Command fix_query_window post-processes a TSBS query data file (.dat, gob
// encoded) so that every query in the file shares the same time interval.
//
// tsbs_generate_queries gives each query a randomly positioned time window
// inside [timestamp-start, timestamp-end). This tool rewrites the time
// predicates of every query to reuse the window of the first query that
// carries one, so all 30 queries of a query type hit exactly the same time
// range (useful for fair benchmark comparison).
//
// The input file is decoded and re-encoded in place (atomic rename). The
// struct below mirrors the exported fields of query.Kwdb from the TSBS
// sources; gob streams are self-describing and matched by field name, so the
// re-encoded stream remains readable by tsbs_run_queries_kwdb without this
// tool importing the tsbs module.
package main

import (
	"bytes"
	"encoding/gob"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"time"
)

// kwdbQuery mirrors the exported fields of
// github.com/timescale/tsbs/pkg/query.Kwdb (Querytype, Prepare, HumanLabel,
// HumanDescription, Hypertable, SqlQuery). The unexported id field is not
// part of the gob stream.
type kwdbQuery struct {
	Querytype        string
	Prepare          bool
	HumanLabel       []byte
	HumanDescription []byte
	Hypertable       []byte
	SqlQuery         []byte
}

var (
	reFullRange = regexp.MustCompile(`k_timestamp\s*>=\s*'([^']*)'\s+AND\s+k_timestamp\s*<\s*'([^']*)'`)
	reStartOnly = regexp.MustCompile(`k_timestamp\s*>=\s*'[^']*'`)
	reEndOnly   = regexp.MustCompile(`k_timestamp\s*<\s*'([^']*)'`)
	reDescTime  = regexp.MustCompile(`(: )\d{4}-\d{2}-\d{2}T[0-9:.]+Z$`)
)

// parseSQLTimestamp parses the timestamp strings that appear inside TSBS SQL
// predicates ("2006-01-02 15:04:05[.fff...]", UTC). tsbs formats them from
// time.Time.String() by taking the first two space-separated fields.
func parseSQLTimestamp(s string) (time.Time, error) {
	layouts := []string{"2006-01-02 15:04:05.999999999", "2006-01-02 15:04:05"}
	var err error
	for _, layout := range layouts {
		var t time.Time
		if t, err = time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	return time.Time{}, err
}

// formatSQLTimestamp renders t exactly like tsbs' parseTime: the date and time
// fields of time.Time.String(), e.g. "2020-01-01 00:00:00".
func formatSQLTimestamp(t time.Time) string {
	fields := strings.Fields(t.String())
	return fields[0] + " " + fields[1]
}

// fixQueryWithFixedStart rewrites a full-range query so its window starts at
// the given fixed start while preserving the query's original duration.
// Queries without a start bound (end-only or no time predicate) are left
// unchanged: their shape carries no duration to preserve.
func fixQueryWithFixedStart(q kwdbQuery, start time.Time) kwdbQuery {
	m := reFullRange.FindSubmatch(q.SqlQuery)
	if m == nil {
		return q
	}
	origStart, errStart := parseSQLTimestamp(string(m[1]))
	origEnd, errEnd := parseSQLTimestamp(string(m[2]))
	if errStart != nil || errEnd != nil {
		return q
	}
	newEnd := start.Add(origEnd.Sub(origStart))
	q.SqlQuery = reStartOnly.ReplaceAll(q.SqlQuery, []byte("k_timestamp >= '"+formatSQLTimestamp(start)+"'"))
	q.SqlQuery = reEndOnly.ReplaceAll(q.SqlQuery, []byte("k_timestamp < '"+formatSQLTimestamp(newEnd)+"'"))
	q.HumanDescription = reDescTime.ReplaceAll(q.HumanDescription, []byte("${1}"+start.Format(time.RFC3339)))
	return q
}

func decodeQueries(r io.Reader) ([]kwdbQuery, error) {
	dec := gob.NewDecoder(r)
	var queries []kwdbQuery
	for {
		var q kwdbQuery
		err := dec.Decode(&q)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("decode query: %w", err)
		}
		queries = append(queries, q)
	}
	if len(queries) == 0 {
		return nil, fmt.Errorf("no queries found in input")
	}
	return queries, nil
}

// firstTimeRange extracts the fixed time range from the first query that has
// one. It returns (start, end, ok). start is empty when only an end bound is
// present (e.g. groupby-orderby-limit), and ok is false when no query has any
// time predicate (e.g. lastpoint).
func firstTimeRange(queries []kwdbQuery) (string, string, bool) {
	for _, q := range queries {
		if m := reFullRange.FindSubmatch(q.SqlQuery); m != nil {
			return string(m[1]), string(m[2]), true
		}
	}
	for _, q := range queries {
		if m := reEndOnly.FindSubmatch(q.SqlQuery); m != nil {
			return "", string(m[1]), true
		}
	}
	return "", "", false
}

func firstDescriptionTime(queries []kwdbQuery) string {
	for _, q := range queries {
		if m := reDescTime.FindSubmatch(q.HumanDescription); m != nil {
			return string(m[1])
		}
	}
	return ""
}

func fixQuery(q kwdbQuery, start, end, descTime string) kwdbQuery {
	if start != "" {
		q.SqlQuery = reStartOnly.ReplaceAll(q.SqlQuery, []byte("k_timestamp >= '"+start+"'"))
	}
	if end != "" {
		q.SqlQuery = reEndOnly.ReplaceAll(q.SqlQuery, []byte("k_timestamp < '"+end+"'"))
	}
	if descTime != "" {
		q.HumanDescription = reDescTime.ReplaceAll(q.HumanDescription, []byte("${1}"+descTime))
	}
	return q
}

// limitQueries returns the first limit queries. A limit of -1 leaves the input
// unchanged, while a positive limit larger than the input keeps all queries.
func limitQueries(queries []kwdbQuery, limit int) ([]kwdbQuery, error) {
	if limit == -1 {
		return queries, nil
	}
	if limit <= 0 {
		return nil, fmt.Errorf("limit must be greater than 0")
	}
	if limit >= len(queries) {
		return queries, nil
	}
	return queries[:limit], nil
}

func main() {
	file := flag.String("file", "", "path to the TSBS query .dat file to rewrite in place")
	limit := flag.Int("limit", -1, "maximum number of queries to keep (omit to keep all)")
	startFlag := flag.String("start", "", "fixed window start in RFC3339 (e.g. 2020-01-01T00:00:00Z); every full-range query keeps its own duration and starts at this time")
	flag.Parse()
	if *file == "" {
		fmt.Fprintln(os.Stderr, "usage: fix_query_window -file <query.dat> [-start RFC3339] [-limit <n>]")
		os.Exit(2)
	}
	if *limit == 0 || *limit < -1 {
		fmt.Fprintln(os.Stderr, "limit must be greater than 0")
		os.Exit(2)
	}
	var fixedStart time.Time
	if *startFlag != "" {
		var err error
		if fixedStart, err = time.Parse(time.RFC3339, *startFlag); err != nil {
			fmt.Fprintf(os.Stderr, "invalid -start %q: %v\n", *startFlag, err)
			os.Exit(2)
		}
	}

	raw, err := os.ReadFile(*file)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read %s: %v\n", *file, err)
		os.Exit(1)
	}

	queries, err := decodeQueries(bytes.NewReader(raw))
	if err != nil {
		fmt.Fprintf(os.Stderr, "parse %s: %v\n", *file, err)
		os.Exit(1)
	}

	anchorStart, anchorEnd, anchorOK := firstTimeRange(queries)
	changed := 0
	if *startFlag != "" {
		// Fixed-start mode: every full-range query is moved so its window
		// starts at fixedStart; its original duration is preserved. End-only
		// (groupby-orderby-limit) and predicate-less (lastpoint) queries carry
		// no start/duration and are left unchanged.
		hadRange := false
		for i := range queries {
			if reFullRange.Match(queries[i].SqlQuery) {
				hadRange = true
			}
			fixed := fixQueryWithFixedStart(queries[i], fixedStart)
			if !bytes.Equal(fixed.SqlQuery, queries[i].SqlQuery) ||
				!bytes.Equal(fixed.HumanDescription, queries[i].HumanDescription) {
				changed++
			}
			queries[i] = fixed
		}
		if !hadRange && *limit == -1 {
			fmt.Fprintf(os.Stderr, "%s: no full-range time predicate found, nothing to fix\n", *file)
			return
		}
	} else {
		if !anchorOK && *limit == -1 {
			fmt.Fprintf(os.Stderr, "%s: no time predicate found, nothing to fix\n", *file)
			return
		}
		if anchorOK {
			descTime := firstDescriptionTime(queries)
			for i := range queries {
				fixed := fixQuery(queries[i], anchorStart, anchorEnd, descTime)
				if !bytes.Equal(fixed.SqlQuery, queries[i].SqlQuery) ||
					!bytes.Equal(fixed.HumanDescription, queries[i].HumanDescription) {
					changed++
				}
				queries[i] = fixed
			}
		}
	}
	unchanged := len(queries) - changed
	queries, err = limitQueries(queries, *limit)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid limit: %v\n", err)
		os.Exit(2)
	}

	var out bytes.Buffer
	enc := gob.NewEncoder(&out)
	for i := range queries {
		if err := enc.Encode(&queries[i]); err != nil {
			fmt.Fprintf(os.Stderr, "encode: %v\n", err)
			os.Exit(1)
		}
	}

	tmp := *file + ".tmp"
	if err := os.WriteFile(tmp, out.Bytes(), 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "write %s: %v\n", tmp, err)
		os.Exit(1)
	}
	if err := os.Rename(tmp, *file); err != nil {
		fmt.Fprintf(os.Stderr, "rename %s: %v\n", tmp, err)
		os.Exit(1)
	}
	if *startFlag != "" {
		fmt.Fprintf(os.Stderr, "%s: fixed %d queries; %d left unchanged (no start bound); retained %d queries with start=%s (duration preserved per query)\n",
			*file, changed, unchanged, len(queries), fixedStart.Format(time.RFC3339))
	} else if anchorOK {
		fmt.Fprintf(os.Stderr, "%s: fixed %d queries; retained %d queries to share start=%s end=%s\n",
			*file, changed, len(queries), anchorStart, anchorEnd)
	} else {
		fmt.Fprintf(os.Stderr, "%s: no time predicate found, retained %d queries\n",
			*file, len(queries))
	}
}
