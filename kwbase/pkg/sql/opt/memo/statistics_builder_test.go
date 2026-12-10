// Copyright 2018 The Cockroach Authors.
// Copyright (c) 2022-present, Shanghai Yunxi Technology Co, Ltd. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// This software (KWDB) is licensed under Mulan PSL v2.
// You can use this software according to the terms and conditions of the Mulan PSL v2.
// You may obtain a copy of Mulan PSL v2 at:
//          http://license.coscl.org.cn/MulanPSL2
// THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
// MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
// See the Mulan PSL v2 for more details.

package memo

import (
	"context"
	"math"
	"testing"

	"gitee.com/kwbasedb/kwbase/pkg/settings/cluster"
	"gitee.com/kwbasedb/kwbase/pkg/sql/opt"
	"gitee.com/kwbasedb/kwbase/pkg/sql/opt/cat"
	"gitee.com/kwbasedb/kwbase/pkg/sql/opt/constraint"
	"gitee.com/kwbasedb/kwbase/pkg/sql/opt/props"
	"gitee.com/kwbasedb/kwbase/pkg/sql/opt/testutils/testcat"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sem/tree"
	"gitee.com/kwbasedb/kwbase/pkg/sql/types"
	"gitee.com/kwbasedb/kwbase/pkg/util/leaktest"
	"github.com/stretchr/testify/require"
)

// Most of the functionality in statistics.go is tested by the data-driven
// testing in logical_props_factory_test.go. This file contains tests for
// functions in statistics.go that cannot be tested using the data-driven
// testing framework.

// Test getting statistics from constraints that cannot yet be inferred
// by the optimizer.
func TestGetStatsFromConstraint(t *testing.T) {
	evalCtx := tree.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())

	catalog := testcat.New()
	if _, err := catalog.ExecuteDDL(
		"CREATE TABLE sel (a INT, b INT, c INT, d STRING, e STRING)",
	); err != nil {
		t.Fatal(err)
	}

	if _, err := catalog.ExecuteDDL(
		`ALTER TABLE sel INJECT STATISTICS '[
		{
			"columns": ["a"],
			"created_at": "2018-01-01 1:00:00.00000+00:00",
			"row_count": 10000000000,
			"distinct_count": 500
		},
		{
			"columns": ["b"],
			"created_at": "2018-01-01 1:30:00.00000+00:00",
			"row_count": 10000000000,
			"distinct_count": 500
		},
		{
			"columns": ["c"],
			"created_at": "2018-01-01 1:30:00.00000+00:00",
			"row_count": 10000000000,
			"distinct_count": 500
		},
		{
			"columns": ["a","b","c"],
			"created_at": "2018-01-01 1:30:00.00000+00:00",
			"row_count": 10000000000,
			"distinct_count": 9900
		},
		{
			"columns": ["d"],
			"created_at": "2018-01-01 1:30:00.00000+00:00",
			"row_count": 10000000000,
			"distinct_count": 10
		},
		{
			"columns": ["e"],
			"created_at": "2018-01-01 1:30:00.00000+00:00",
			"row_count": 10000000000,
			"distinct_count": 10
		},
		{
			"columns": ["d","e"],
			"created_at": "2018-01-01 1:30:00.00000+00:00",
			"row_count": 10000000000,
			"distinct_count": 100
		}
	]'`); err != nil {
		t.Fatal(err)
	}

	var mem Memo
	mem.Init(&evalCtx)
	tn := tree.NewUnqualifiedTableName("sel")
	tab := catalog.Table(tn)
	tabID := mem.Metadata().AddTable(tab, tn)

	// Test that applyConstraintSet correctly updates the statistics from
	// constraint set cs, and selectivity is calculated correctly.
	statsFunc := func(cs *constraint.Set, expectedStats string, expectedSelectivity float64) {
		t.Helper()

		var cols opt.ColSet
		for i := 0; i < tab.ColumnCount(); i++ {
			cols.Add(tabID.ColumnID(i))
		}

		sb := &statisticsBuilder{}
		sb.init(&evalCtx, mem.Metadata())

		// Make the scan.
		scan := mem.MemoizeScan(&ScanPrivate{Table: tabID, Cols: cols})

		// Make the select.
		sel := mem.MemoizeSelect(scan, TrueFilter)

		relProps := &props.Relational{Cardinality: props.AnyCardinality}
		relProps.NotNullCols = cs.ExtractNotNullCols(&evalCtx)
		s := &relProps.Stats
		s.Init(relProps)

		// Calculate distinct counts.
		sb.applyConstraintSet(cs, true /* tight */, sel, relProps)

		// Calculate row count and selectivity.
		s.RowCount = scan.Relational().Stats.RowCount
		s.ApplySelectivity(sb.selectivityFromDistinctCounts(cols, sel, s))

		// Update null counts.
		sb.updateNullCountsFromNotNullCols(sel, relProps.NotNullCols, s)

		// Check if the statistics match the expected value.
		testStats(t, s, expectedStats, expectedSelectivity)
	}

	c1 := constraint.ParseConstraint(&evalCtx, "/1: [/2 - /5] [/8 - /10]")
	c2 := constraint.ParseConstraint(&evalCtx, "/2: [/3 - ]")
	c3 := constraint.ParseConstraint(&evalCtx, "/3: [/6 - /6]")
	c12 := constraint.ParseConstraint(&evalCtx, "/1/2/3: [/1/2 - /1/3] [/1/4 - /1]")
	c123 := constraint.ParseConstraint(&evalCtx, "/1/2/3: [/1/2/3 - /1/2/3] [/1/2/5 - /1/2/8]")
	c123n := constraint.ParseConstraint(&evalCtx, "/1/2/3: [/1/2/NULL - /1/2/3] [/1/2/5 - /1/2/8]")
	c32 := constraint.ParseConstraint(&evalCtx, "/3/-2: [/5/3 - /5/2]")
	c321 := constraint.ParseConstraint(&evalCtx, "/-3/2/1: [/5/3/1 - /5/3/4] [/3/5/1 - /3/5/4]")
	c312 := constraint.ParseConstraint(&evalCtx, "/3/1/-2: [/5/3/8 - /5/3/6] [/9/5/4 - /9/5/1]")
	c312n := constraint.ParseConstraint(&evalCtx, "/3/1/-2: [/5/3/8 - /5/3/6] [/9/5/4 - /9/5/NULL]")

	// /4/5: [/'apple'/'cherry' - /'apple'/'mango']
	appleCherry := constraint.MakeCompositeKey(tree.NewDString("apple"), tree.NewDString("cherry"))
	appleMango := constraint.MakeCompositeKey(tree.NewDString("apple"), tree.NewDString("mango"))
	var sp45 constraint.Span
	sp45.Init(appleCherry, constraint.IncludeBoundary, appleMango, constraint.IncludeBoundary)

	var columns45 constraint.Columns
	columns45.Init([]opt.OrderingColumn{4, 5})
	keyCtx45 := constraint.MakeKeyContext(&columns45, &evalCtx)

	cs1 := constraint.SingleConstraint(&c1)
	statsFunc(
		cs1,
		"[rows=140000000, distinct(1)=7, null(1)=0]",
		7.0/500,
	)

	cs2 := constraint.SingleConstraint(&c2)
	statsFunc(
		cs2,
		"[rows=3.33333333e+09, distinct(2)=166.666667, null(2)=0]",
		1.0/3,
	)

	cs3 := constraint.SingleConstraint(&c3)
	statsFunc(
		cs3,
		"[rows=20000000, distinct(3)=1, null(3)=0]",
		1.0/500,
	)

	cs12 := constraint.SingleConstraint(&c12)
	statsFunc(
		cs12,
		"[rows=20000000, distinct(1)=1, null(1)=0]",
		1.0/500,
	)

	cs123 := constraint.SingleConstraint(&c123)
	statsFunc(
		cs123,
		"[rows=400, distinct(1)=1, null(1)=0, distinct(2)=1, null(2)=0, distinct(3)=5, null(3)=0]",
		5.0/125000000,
	)

	cs123n := constraint.SingleConstraint(&c123n)
	statsFunc(
		cs123n,
		"[rows=40000, distinct(1)=1, null(1)=0, distinct(2)=1, null(2)=0]",
		1.0/250000,
	)

	cs32 := constraint.SingleConstraint(&c32)
	statsFunc(
		cs32,
		"[rows=80000, distinct(2)=2, null(2)=0, distinct(3)=1, null(3)=0]",
		2.0/250000,
	)

	cs321 := constraint.SingleConstraint(&c321)
	statsFunc(
		cs321,
		"[rows=160000, distinct(2)=2, null(2)=0, distinct(3)=2, null(3)=0]",
		4.0/250000,
	)

	cs312 := constraint.SingleConstraint(&c312)
	statsFunc(
		cs312,
		"[rows=2240, distinct(1)=2, null(1)=0, distinct(2)=7, null(2)=0, distinct(3)=2, null(3)=0]",
		28.0/125000000,
	)

	cs312n := constraint.SingleConstraint(&c312n)
	statsFunc(
		cs312n,
		"[rows=160000, distinct(1)=2, null(1)=0, distinct(3)=2, null(3)=0]",
		1.0/62500,
	)

	cs := cs3.Intersect(&evalCtx, cs123)
	statsFunc(
		cs,
		"[rows=80, distinct(1)=1, null(1)=0, distinct(2)=1, null(2)=0, distinct(3)=1, null(3)=0]",
		1.0/125000000,
	)

	cs = cs32.Intersect(&evalCtx, cs123)
	statsFunc(
		cs,
		"[rows=80, distinct(1)=1, null(1)=0, distinct(2)=1, null(2)=0, distinct(3)=1, null(3)=0]",
		1.0/125000000,
	)

	cs45 := constraint.SingleSpanConstraint(&keyCtx45, &sp45)
	statsFunc(
		cs45,
		"[rows=1e+09, distinct(4)=1, null(4)=0]",
		1.0/10,
	)
}

func testStats(
	t *testing.T, s *props.Statistics, expectedStats string, expectedSelectivity float64,
) {
	t.Helper()

	actual := s.String()
	if actual != expectedStats {
		t.Fatalf("\nexpected: %s\nactual  : %s", expectedStats, actual)
	}

	if s.Selectivity != expectedSelectivity {
		t.Fatalf("\nexpected: %f\nactual  : %f", expectedSelectivity, s.Selectivity)
	}
}

func TestComputeTSFiltersSelectivity(t *testing.T) {
	evalCtx := tree.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())

	catalog := testcat.New()
	if _, err := catalog.ExecuteDDL(
		"CREATE TABLE sel (a INT, b INT, c INT, d STRING, e STRING)",
	); err != nil {
		t.Fatal(err)
	}

	if _, err := catalog.ExecuteDDL(
		`ALTER TABLE sel INJECT STATISTICS '[
		{
			"columns": ["a"],
			"created_at": "2024-01-01 1:00:00.00000+00:00",
			"row_count": 10000000000,
			"distinct_count": 500
		},
		{
			"columns": ["b"],
			"created_at": "2024-01-01 1:30:00.00000+00:00",
			"row_count": 10000000000,
			"distinct_count": 500
		},
		{
			"columns": ["c"],
			"created_at": "2024-01-01 1:30:00.00000+00:00",
			"row_count": 10000000000,
			"distinct_count": 500
		}
	]'`); err != nil {
		t.Fatal(err)
	}

	var mem Memo
	mem.Init(&evalCtx)
	tn := tree.NewUnqualifiedTableName("sel")
	tab := catalog.Table(tn)
	tabID := mem.Metadata().AddTable(tab, tn)

	// Test that processConstraints correctly updates the statistics from
	// constraint set cs, and selectivity is calculated correctly.
	selectivityFunc := func(cs *constraint.Set, expectedSelectivity float64) {
		t.Helper()

		var cols opt.ColSet
		for i := 0; i < tab.ColumnCount(); i++ {
			cols.Add(tabID.ColumnID(i))
		}

		sb := &statisticsBuilder{}
		sb.init(&evalCtx, mem.Metadata())

		// Make the scan.
		scan := mem.MemoizeScan(&ScanPrivate{Table: tabID, Cols: cols})

		// Make the select.
		sel := mem.MemoizeSelect(scan, TrueFilter)

		relProps := &props.Relational{Cardinality: props.AnyCardinality}
		relProps.NotNullCols = cs.ExtractNotNullCols(&evalCtx)
		s := &relProps.Stats
		s.Init(relProps)

		v, _ := sel.(*SelectExpr)
		histCols := opt.ColSet{}
		mapColDistinct := make(map[opt.ColumnID]float64)
		mapColHistogram := make(map[opt.ColumnID]*props.Histogram)
		selectivity := float64(1)
		// Calculate selectivity.
		canApplyConstraints, numUnappliedConjuncts := sb.processConstraints(v, cs, mapColDistinct, mapColHistogram, &histCols, true)
		if canApplyConstraints {
			selectivity = sb.tsSelectivityFromHistograms(histCols, sel, relProps, mapColHistogram)
			selectivity *= sb.tsSelectivityFromDistinctCounts(cs.ExtractCols(), sel, relProps, mapColDistinct)
			selectivity *= sb.selectivityFromUnappliedConjuncts(float64(numUnappliedConjuncts))
		}

		// Check if the statistics match the expected value.
		testFiltersSelectivity(t, selectivity, expectedSelectivity)
	}

	// Test cases
	// Range Predicates :@1 >= 2 and @1 <= 5 or @1 >= 8 and @1 <= 10
	c1 := constraint.ParseConstraint(&evalCtx, "/1: [/2 - /5] [/8 - /10]")
	// Range Predicates: @2 >= 3
	c2 := constraint.ParseConstraint(&evalCtx, "/2: [/3 - ]")
	// Equal Predicates: @3 = 6
	c3 := constraint.ParseConstraint(&evalCtx, "/3: [/6 - /6]")
	// index=(@1,@2,@3); ((@1,@2,@3) = ((1,2,3))) or ((@1,@2) in ((1,2)) and @3 between 5 and 8)
	c123 := constraint.ParseConstraint(&evalCtx, "/1/2/3: [/1/2/3 - /1/2/3] [/1/2/5 - /1/2/8]")
	// In Predicates: @1 in (1,2,3)
	cin := constraint.ParseConstraint(&evalCtx, "/1: [/1 - /1] [/2 - /2] [/3 - /3]")
	// OR Predicates:
	//  /1: [/2 - /5] [/8 - /10]
	//	/2: [/3 - ]

	// Like Predicates: @4 like 'a%' -> 1/9; @4 like '%a' -> 1/3
	// Exists Predicates: exists(subquery)  -> 1/3
	// @1 = @2 -> 1/max(distinct(@1), distinct(@2))
	// scalar subquery: -> 1/3

	cs1 := constraint.SingleConstraint(&c1)
	selectivityFunc(
		cs1,
		7.0/500,
	)

	cs2 := constraint.SingleConstraint(&c2)
	selectivityFunc(
		cs2,
		1.0/3,
	)

	cs3 := constraint.SingleConstraint(&c3)
	selectivityFunc(
		cs3,
		1.0/500,
	)

	cs123 := constraint.SingleConstraint(&c123)
	selectivityFunc(
		cs123,
		5.0/125000000,
	)

	// /1: [/2 - /5] [/8 - /10]
	// /2: [/3 - ]
	cs12 := cs1.Intersect(&evalCtx, cs2)
	selectivityFunc(
		cs12,
		7.0/500*1.0/3,
	)

	csin := constraint.SingleConstraint(&cin)
	selectivityFunc(
		csin,
		3.0/500,
	)
}

// TestTSFillColumnStatistics checks that a filled column keeps the source
// row-count estimates and does not reuse the source histogram. The histogram
// is bound to the source column ID, so it remains valid only for that column.
func TestTSFillColumnStatistics(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, method := range []tree.FillType{tree.ExactFill, tree.PreviousFill, tree.NextFill, tree.CloserFill, tree.LinearFill, tree.ConstantFill} {
		t.Run(tree.GetFillTypeString(method), func(t *testing.T) {
			evalCtx := tree.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())
			defer evalCtx.Stop(context.Background())
			catalog := testcat.New()
			_, err := catalog.ExecuteDDL("CREATE TABLE fill_stats (ts TIMESTAMP, v INT)")
			require.NoError(t, err)
			var mem Memo
			mem.Init(&evalCtx)
			tn := tree.NewUnqualifiedTableName("fill_stats")
			tabID := mem.Metadata().AddTable(catalog.Table(tn), tn)
			source := tabID.ColumnID(1)
			scan := mem.MemoizeScan(&ScanPrivate{Table: tabID, Cols: opt.MakeColSet(tabID.ColumnID(0), source)})
			output := mem.Metadata().AddColumn("filled", types.Int)
			var sb statisticsBuilder
			sb.init(&evalCtx, mem.Metadata())
			sourceStat := sb.colStat(opt.MakeColSet(source), scan)
			sourceStat.DistinctCount, sourceStat.NullCount = 4, 40
			sourceStat.Histogram = &props.Histogram{}
			sourceStat.Histogram.Init(&evalCtx, source, []cat.HistogramBucket{{NumEq: 60, UpperBound: tree.NewDInt(10)}})
			fill := mem.MemoizeTSFill(scan, &TSFillPrivate{
				Method: int(method), SourceCols: opt.ColList{source}, OutputCols: opt.ColList{output},
			})

			// Original columns remain available below the final projection. Their
			// distributions are unchanged, so their histograms must stay usable.
			original := sb.colStat(opt.MakeColSet(source), fill)
			require.Same(t, sourceStat.Histogram, original.Histogram)
			filled := sb.colStat(opt.MakeColSet(output), fill)
			require.True(t, filled.Cols.Equals(opt.MakeColSet(output)))
			require.Nil(t, filled.Histogram, "a source-column histogram cannot describe a new output column")
			// Counts remain estimates: fill success depends on ordering, bounds
			// and runtime constants, none of which this statistic describes.
			require.Equal(t, sourceStat.DistinctCount, filled.DistinctCount)
			require.Equal(t, sourceStat.NullCount, filled.NullCount)
			filled.NullCount = 0
			require.Equal(t, float64(40), sourceStat.NullCount)
			require.NotNil(t, sourceStat.Histogram)
		})
	}
}

func testFiltersSelectivity(t *testing.T, selectivity float64, expectedSelectivity float64) {
	if math.Abs(selectivity-expectedSelectivity) > epsilon {
		t.Fatalf("\nexpected: %f\nactual  : %f", expectedSelectivity, selectivity)
	}
}

// A point predicate can normalize grouping keys into ConstAgg expressions.
// The storage statistics iterator supports tag keys, but not metric ANY_NOT_NULL.
func TestTSFillConstAggStatisticCompatibility(t *testing.T) {
	defer leaktest.AfterTest(t)()
	eval := tree.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())
	defer eval.Stop(context.Background())
	var mem Memo
	mem.Init(&eval)
	for _, tc := range []struct {
		name       string
		columnType int
		want       bool
	}{
		{"metric", opt.TSColNormal, false},
		{"primary-tag", opt.TSColPrimaryTag, true},
		{"tag", opt.TSColTag, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := mem.Metadata().AddColumn(tc.name, types.Int)
			mem.Metadata().ColumnMeta(col).TSType = tc.columnType
			variable := &VariableExpr{Col: col}
			require.Equal(t, tc.want, mem.checkAggStatisticUsable(AggregationsExpr{{Agg: &ConstAggExpr{Input: variable}}}))
			require.True(t, mem.checkAggStatisticUsable(AggregationsExpr{{Agg: &AvgExpr{Input: variable}}}))
		})
	}
}
