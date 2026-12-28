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

package optbuilder

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"gitee.com/kwbasedb/kwbase/pkg/settings/cluster"
	"gitee.com/kwbasedb/kwbase/pkg/sql/opt"
	"gitee.com/kwbasedb/kwbase/pkg/sql/opt/cat"
	"gitee.com/kwbasedb/kwbase/pkg/sql/opt/norm"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sem/tree"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sqlbase"
	"gitee.com/kwbasedb/kwbase/pkg/sql/types"
	"gitee.com/kwbasedb/kwbase/pkg/util/duration"
	"gitee.com/kwbasedb/kwbase/pkg/util/leaktest"
)

type utilTestEnv struct {
	b    *Builder
	md   *opt.Metadata
	sema *tree.SemaContext
	eval *tree.EvalContext
}

func newUtilTestEnv(t *testing.T) *utilTestEnv {
	t.Helper()
	evalCtx := tree.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())
	var factory norm.Factory
	factory.Init(&evalCtx, nil)
	semaCtx := tree.MakeSemaContext()
	b := &Builder{
		factory: &factory,
		semaCtx: &semaCtx,
		evalCtx: &evalCtx,
	}
	return &utilTestEnv{b: b, md: factory.Metadata(), sema: &semaCtx, eval: &evalCtx}
}

type utilTestColumn struct {
	*testTSColumn
	name tree.Name
	typ  *types.T
}

func (c *utilTestColumn) ColName() tree.Name {
	return c.name
}

func (c *utilTestColumn) DatumType() *types.T {
	return c.typ
}

type utilTestTable struct {
	*testTSTable
	tableType tree.TableType
	cols      []cat.Column
}

func (t *utilTestTable) Column(i int) cat.Column {
	return t.cols[i]
}

func (t *utilTestTable) ColumnCount() int {
	return len(t.cols)
}

func (t *utilTestTable) DeletableColumnCount() int {
	return len(t.cols)
}

func (t *utilTestTable) GetTableType() tree.TableType {
	return t.tableType
}

func (t *utilTestTable) IsTSTable() bool {
	return t.tableType == tree.TimeseriesTable
}

func utilTestTimestampCol(name string, precision int32) cat.Column {
	return &utilTestColumn{
		testTSColumn: &testTSColumn{},
		name:         tree.Name(name),
		typ:          types.MakeTimestampTZ(precision),
	}
}

func utilTestIntCol(name string) cat.Column {
	return &utilTestColumn{
		testTSColumn: &testTSColumn{},
		name:         tree.Name(name),
		typ:          types.Int,
	}
}

func (e *utilTestEnv) addTable(tableType tree.TableType, cols ...cat.Column) opt.TableID {
	tab := &utilTestTable{
		testTSTable: &testTSTable{},
		tableType:   tableType,
		cols:        cols,
	}
	alias := tree.TableName{}
	return e.md.AddTable(tab, &alias)
}

func (e *utilTestEnv) addTSTable(precision int32) opt.TableID {
	return e.addTable(
		tree.TimeseriesTable,
		utilTestTimestampCol("ts", precision),
		utilTestIntCol("v"),
	)
}

func newUtilScope(b *Builder, tableTypes ...tree.TableType) *scope {
	tt := make(sqlbase.TableTypeMap)
	for _, tableType := range tableTypes {
		tt.Insert(tableType)
	}
	return &scope{builder: b, TableType: tt}
}

func requireUtilPanic(t *testing.T, wantMsg string, fn func()) {
	t.Helper()
	defer func() {
		r := recover()
		if r == nil {
			t.Fatalf("expected panic containing %q, but no panic occurred", wantMsg)
		}
		msg := fmt.Sprint(r)
		if !strings.Contains(msg, wantMsg) {
			t.Fatalf("panic message %q does not contain %q", msg, wantMsg)
		}
	}()
	fn()
}

func requireUtilBoundaryCast(
	t *testing.T, expr tree.Expr, wantBoundary string, wantPrecision int32,
) {
	t.Helper()
	cast, ok := expr.(*tree.CastExpr)
	if !ok {
		t.Fatalf("expected *tree.CastExpr, got %T", expr)
	}
	dstr, ok := cast.Expr.(*tree.DString)
	if !ok {
		t.Fatalf("expected cast source *tree.DString, got %T", cast.Expr)
	}
	if string(*dstr) != wantBoundary {
		t.Fatalf("expected boundary %q, got %q", wantBoundary, string(*dstr))
	}
	if cast.Type.Family() != types.TimestampTZFamily || cast.Type.Precision() != wantPrecision {
		t.Fatalf("expected cast type TIMESTAMPTZ(%d), got %s", wantPrecision, cast.Type.String())
	}
}

// utilTypedTimestampTZ allows tests to provide a non-constant TIMESTAMPTZ typed
// expression with an explicit precision.
type utilTypedTimestampTZ struct {
	*tree.DTimestampTZ
	typ *types.T
}

func (u *utilTypedTimestampTZ) ResolvedType() *types.T {
	return u.typ
}

func TestHandleTwaOrElapsedAgg(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("non-func-expr-is-ignored", func(t *testing.T) {
		env := newUtilTestEnv(t)
		env.b.handleTwaOrElapsedAgg(nil, "twa")
		env.b.handleTwaOrElapsedAgg(tree.NewDInt(1), "elapsed")
	})

	t.Run("other-func-is-ignored", func(t *testing.T) {
		env := newUtilTestEnv(t)
		f := &tree.FuncExpr{Exprs: tree.Exprs{tree.NewDInt(1)}}
		env.b.handleTwaOrElapsedAgg(f, "sum")
		if len(f.Exprs) != 1 {
			t.Fatalf("expected func expr to stay unchanged, got %d args", len(f.Exprs))
		}
	})

	t.Run("twa-dispatch", func(t *testing.T) {
		env := newUtilTestEnv(t)
		f := &tree.FuncExpr{Exprs: tree.Exprs{tree.NewDInt(1)}}
		requireUtilPanic(t, "invalid parameter number in twa function", func() {
			env.b.handleTwaOrElapsedAgg(f, "twa")
		})
	})

	t.Run("elapsed-dispatch-appends-unit", func(t *testing.T) {
		env := newUtilTestEnv(t)
		tabID := env.addTSTable(6)
		tsCol := &scopeColumn{
			name: "ts",
			typ:  types.MakeTimestampTZ(6),
			id:   tabID.ColumnID(0),
		}
		f := &tree.FuncExpr{Exprs: tree.Exprs{tsCol}}
		env.b.handleTwaOrElapsedAgg(f, "elapsed")
		if len(f.Exprs) != 2 {
			t.Fatalf("expected elapsed() to append the default time unit, got %d args", len(f.Exprs))
		}
		unit, ok := f.Exprs[1].(*tree.DInterval)
		if !ok {
			t.Fatalf("expected *tree.DInterval, got %T", f.Exprs[1])
		}
		if unit.Duration != duration.MakeDuration(1000000, 0, 0) {
			t.Fatalf("expected 1ms interval, got %v", unit.Duration)
		}
	})
}

func TestHandleTwaAgg(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("valid-primary-timestamp", func(t *testing.T) {
		env := newUtilTestEnv(t)
		tabID := env.addTSTable(6)
		tsCol := &scopeColumn{
			name: "ts",
			typ:  types.MakeTimestampTZ(6),
			id:   tabID.ColumnID(0),
		}
		f := &tree.FuncExpr{Exprs: tree.Exprs{tsCol, tree.NewDInt(1)}}
		env.b.handleTwaAgg(f)
		if len(f.Exprs) != 2 {
			t.Fatalf("expected args to stay unchanged, got %d", len(f.Exprs))
		}
	})

	t.Run("invalid-argument-count", func(t *testing.T) {
		env := newUtilTestEnv(t)
		for _, f := range []*tree.FuncExpr{
			{Exprs: tree.Exprs{}},
			{Exprs: tree.Exprs{tree.NewDInt(1), tree.NewDInt(2), tree.NewDInt(3)}},
		} {
			requireUtilPanic(t, "invalid parameter number in twa function", func() {
				env.b.handleTwaAgg(f)
			})
		}
	})

	t.Run("first-arg-not-column", func(t *testing.T) {
		env := newUtilTestEnv(t)
		f := &tree.FuncExpr{Exprs: tree.Exprs{tree.NewDInt(1), tree.NewDInt(2)}}
		requireUtilPanic(t, "first parameter should be primary timestamp in twa function", func() {
			env.b.handleTwaAgg(f)
		})
	})

	t.Run("first-arg-not-table-column", func(t *testing.T) {
		env := newUtilTestEnv(t)
		colID := env.md.AddColumn("expr", types.MakeTimestampTZ(6))
		f := &tree.FuncExpr{Exprs: tree.Exprs{
			&scopeColumn{name: "expr", typ: types.MakeTimestampTZ(6), id: colID},
			tree.NewDInt(2),
		}}
		requireUtilPanic(t, "first parameter should be primary timestamp in twa function", func() {
			env.b.handleTwaAgg(f)
		})
	})

	t.Run("non-timeseries-table", func(t *testing.T) {
		env := newUtilTestEnv(t)
		relTabID := env.addTable(tree.RelationalTable, utilTestTimestampCol("ts", 6), utilTestIntCol("v"))
		f := &tree.FuncExpr{Exprs: tree.Exprs{
			&scopeColumn{name: "ts", typ: types.MakeTimestampTZ(6), id: relTabID.ColumnID(0)},
			tree.NewDInt(2),
		}}
		requireUtilPanic(t, "twa function can only be used in time series table", func() {
			env.b.handleTwaAgg(f)
		})
	})

	t.Run("non-primary-timestamp-column", func(t *testing.T) {
		env := newUtilTestEnv(t)
		tabID := env.addTSTable(6)
		f := &tree.FuncExpr{Exprs: tree.Exprs{
			&scopeColumn{name: "v", typ: types.Int, id: tabID.ColumnID(1)},
			tree.NewDInt(2),
		}}
		requireUtilPanic(t, "first parameter should be primary timestamp in twa function", func() {
			env.b.handleTwaAgg(f)
		})
	})
}

func TestHandleElapsedAgg(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("one-arg-appends-unit", func(t *testing.T) {
		env := newUtilTestEnv(t)
		tabID := env.addTSTable(6)
		tsCol := &scopeColumn{
			name: "ts",
			typ:  types.MakeTimestampTZ(6),
			id:   tabID.ColumnID(0),
		}
		f := &tree.FuncExpr{Exprs: tree.Exprs{tsCol}}
		env.b.handleElapsedAgg(f)
		if len(f.Exprs) != 2 {
			t.Fatalf("expected elapsed() to append the default time unit, got %d args", len(f.Exprs))
		}
		unit, ok := f.Exprs[1].(*tree.DInterval)
		if !ok {
			t.Fatalf("expected *tree.DInterval, got %T", f.Exprs[1])
		}
		if unit.Duration != duration.MakeDuration(1000000, 0, 0) {
			t.Fatalf("expected 1ms interval, got %v", unit.Duration)
		}
	})

	t.Run("two-args", func(t *testing.T) {
		env := newUtilTestEnv(t)
		tabID := env.addTSTable(6)
		tsCol := &scopeColumn{
			name: "ts",
			typ:  types.MakeTimestampTZ(6),
			id:   tabID.ColumnID(0),
		}
		f := &tree.FuncExpr{Exprs: tree.Exprs{tsCol, tree.NewDInt(1)}}
		env.b.handleElapsedAgg(f)
		if len(f.Exprs) != 2 {
			t.Fatalf("expected args to stay unchanged, got %d", len(f.Exprs))
		}
	})

	t.Run("invalid-argument-count", func(t *testing.T) {
		env := newUtilTestEnv(t)
		for _, f := range []*tree.FuncExpr{
			{Exprs: tree.Exprs{}},
			{Exprs: tree.Exprs{tree.NewDInt(1), tree.NewDInt(2), tree.NewDInt(3)}},
		} {
			requireUtilPanic(t, "invalid parameter number in elapsed function", func() {
				env.b.handleElapsedAgg(f)
			})
		}
	})

	t.Run("first-arg-not-column", func(t *testing.T) {
		env := newUtilTestEnv(t)
		f := &tree.FuncExpr{Exprs: tree.Exprs{tree.NewDInt(1)}}
		requireUtilPanic(t, "first parameter should be primary timestamp in elapsed function", func() {
			env.b.handleElapsedAgg(f)
		})
	})

	t.Run("first-arg-not-table-column", func(t *testing.T) {
		env := newUtilTestEnv(t)
		colID := env.md.AddColumn("expr", types.MakeTimestampTZ(6))
		f := &tree.FuncExpr{Exprs: tree.Exprs{
			&scopeColumn{name: "expr", typ: types.MakeTimestampTZ(6), id: colID},
		}}
		requireUtilPanic(t, "first parameter should be primary timestamp in elapsed function", func() {
			env.b.handleElapsedAgg(f)
		})
	})

	t.Run("non-timeseries-table", func(t *testing.T) {
		env := newUtilTestEnv(t)
		relTabID := env.addTable(tree.RelationalTable, utilTestTimestampCol("ts", 6), utilTestIntCol("v"))
		f := &tree.FuncExpr{Exprs: tree.Exprs{
			&scopeColumn{name: "ts", typ: types.MakeTimestampTZ(6), id: relTabID.ColumnID(0)},
		}}
		requireUtilPanic(t, "elapsed function can only be used in time series table", func() {
			env.b.handleElapsedAgg(f)
		})
	})

	t.Run("non-primary-timestamp-column", func(t *testing.T) {
		env := newUtilTestEnv(t)
		tabID := env.addTSTable(6)
		f := &tree.FuncExpr{Exprs: tree.Exprs{
			&scopeColumn{name: "v", typ: types.Int, id: tabID.ColumnID(1)},
		}}
		requireUtilPanic(t, "first parameter should be primary timestamp in elapsed function", func() {
			env.b.handleElapsedAgg(f)
		})
	})
}

func TestCheckUnsupportedWindowFunctions(t *testing.T) {
	defer leaktest.AfterTest(t)()

	unsupported := []string{
		sqlbase.FirstAgg,
		sqlbase.FirstTSAgg,
		sqlbase.FirstRowAgg,
		sqlbase.FirstRowTSAgg,
		sqlbase.LastAgg,
		sqlbase.LastTSAgg,
		sqlbase.LastRowAgg,
		sqlbase.LastRowTSAgg,
		tree.FuncMatching,
		tree.FuncBucketFill,
		tree.FuncInterpolate,
		"twa",
		"elapsed",
	}
	for _, funcName := range unsupported {
		funcName := funcName
		t.Run("unsupported-"+funcName, func(t *testing.T) {
			requireUtilPanic(t, fmt.Sprintf("%s() is not supported as a window function", funcName), func() {
				checkUnsupportedWindowFunctions(funcName)
			})
		})
	}

	supported := []string{"sum", "count", "min", "max", "avg", "rank", "diff"}
	for _, funcName := range supported {
		funcName := funcName
		t.Run("supported-"+funcName, func(t *testing.T) {
			checkUnsupportedWindowFunctions(funcName)
		})
	}
}

func TestFillThirdArg(t *testing.T) {
	defer leaktest.AfterTest(t)()

	tsVal := tree.MakeDTimestampTZ(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), time.Microsecond)

	t.Run("non-timestamp-type", func(t *testing.T) {
		f := &tree.FuncExpr{Exprs: tree.Exprs{tree.NewDInt(1), tree.NewDInt(2)}}
		requireUtilPanic(t, "the second parameter is invalid", func() {
			fillThirdArg(tree.NewDInt(2), f, sqlbase.LastAgg)
		})
	})

	t.Run("last-precision-9-default-boundary", func(t *testing.T) {
		f := &tree.FuncExpr{Exprs: tree.Exprs{tree.NewDInt(1), tsVal}}
		fillThirdArg(tsVal, f, sqlbase.LastAgg)
		if len(f.Exprs) != 3 {
			t.Fatalf("expected 3 args, got %d", len(f.Exprs))
		}
		requireUtilBoundaryCast(t, f.Exprs[2], tree.TsMaxNanoTimestampString, 9)
	})

	t.Run("last-precision-6-boundary", func(t *testing.T) {
		typed := &utilTypedTimestampTZ{DTimestampTZ: tsVal, typ: types.MakeTimestampTZ(6)}
		f := &tree.FuncExpr{Exprs: tree.Exprs{tree.NewDInt(1), typed}}
		fillThirdArg(typed, f, sqlbase.LastAgg)
		if len(f.Exprs) != 3 {
			t.Fatalf("expected 3 args, got %d", len(f.Exprs))
		}
		requireUtilBoundaryCast(t, f.Exprs[2], tree.TsMaxTimestampString, 6)
	})

	t.Run("last-precision-3-boundary", func(t *testing.T) {
		typed := &utilTypedTimestampTZ{DTimestampTZ: tsVal, typ: types.MakeTimestampTZ(3)}
		f := &tree.FuncExpr{Exprs: tree.Exprs{tree.NewDInt(1), typed}}
		fillThirdArg(typed, f, sqlbase.LastAgg)
		if len(f.Exprs) != 3 {
			t.Fatalf("expected 3 args, got %d", len(f.Exprs))
		}
		requireUtilBoundaryCast(t, f.Exprs[2], tree.TsMaxTimestampString, 3)
	})

	t.Run("lastts-appends-boundary", func(t *testing.T) {
		typed := &utilTypedTimestampTZ{DTimestampTZ: tsVal, typ: types.MakeTimestampTZ(6)}
		f := &tree.FuncExpr{Exprs: tree.Exprs{tree.NewDInt(1), typed}}
		fillThirdArg(typed, f, sqlbase.LastTSAgg)
		if len(f.Exprs) != 3 {
			t.Fatalf("expected 3 args, got %d", len(f.Exprs))
		}
		requireUtilBoundaryCast(t, f.Exprs[2], tree.TsMaxTimestampString, 6)
	})

	t.Run("first-does-not-append", func(t *testing.T) {
		typed := &utilTypedTimestampTZ{DTimestampTZ: tsVal, typ: types.MakeTimestampTZ(6)}
		f := &tree.FuncExpr{Exprs: tree.Exprs{tree.NewDInt(1), typed}}
		fillThirdArg(typed, f, sqlbase.FirstAgg)
		if len(f.Exprs) != 2 {
			t.Fatalf("expected args to stay unchanged, got %d", len(f.Exprs))
		}
	})
}

func TestExtendLastAgg(t *testing.T) {
	defer leaktest.AfterTest(t)()

	setup := func(t *testing.T, precision int32) (*utilTestEnv, *scope, opt.TableID, *scopeColumn) {
		t.Helper()
		env := newUtilTestEnv(t)
		tabID := env.addTSTable(precision)
		sc := newUtilScope(env.b, tree.TimeseriesTable)
		dataCol := &scopeColumn{
			name:  "v",
			table: tree.TableName{},
			typ:   types.Int,
			id:    tabID.ColumnID(1),
		}
		return env, sc, tabID, dataCol
	}

	t.Run("non-func-expr", func(t *testing.T) {
		env := newUtilTestEnv(t)
		sc := newUtilScope(env.b, tree.TimeseriesTable)
		requireUtilPanic(t, "must be funcExpr", func() {
			extendLastAgg(sc, tree.NewDInt(1), sqlbase.LastAgg)
		})
	})

	t.Run("too-many-arguments", func(t *testing.T) {
		env := newUtilTestEnv(t)
		sc := newUtilScope(env.b, tree.TimeseriesTable)
		for _, exprs := range []tree.Exprs{
			{},
			{tree.NewDInt(1), tree.NewDInt(2), tree.NewDInt(3)},
		} {
			f := &tree.FuncExpr{Exprs: exprs}
			requireUtilPanic(t, "too many arguments for last", func() {
				extendLastAgg(sc, f, sqlbase.LastAgg)
			})
		}
	})

	t.Run("one-arg-last-adds-boundary-and-ts-column", func(t *testing.T) {
		env, sc, tabID, dataCol := setup(t, 6)
		f := &tree.FuncExpr{Exprs: tree.Exprs{dataCol}}
		extendLastAgg(sc, f, sqlbase.LastAgg)
		if len(f.Exprs) != 3 {
			t.Fatalf("expected 3 args after extendLastAgg, got %d", len(f.Exprs))
		}
		tsCol, ok := f.Exprs[1].(*scopeColumn)
		if !ok {
			t.Fatalf("expected timestamp scope column at arg 2, got %T", f.Exprs[1])
		}
		if tsCol.id != tabID.ColumnID(0) {
			t.Fatalf("expected timestamp column id %d, got %d", tabID.ColumnID(0), tsCol.id)
		}
		if tsCol.name != "ts" || tsCol.typ.Family() != types.TimestampTZFamily {
			t.Fatalf("unexpected timestamp column: name=%q type=%s", tsCol.name, tsCol.typ)
		}
		requireUtilBoundaryCast(t, f.Exprs[2], tree.TsMaxTimestampString, 6)
		if !env.b.factory.Memo().MultimodelHelper.HasLastAgg {
			t.Fatalf("expected MultimodelHelper.HasLastAgg to be set")
		}
	})

	t.Run("one-arg-last-nano-precision", func(t *testing.T) {
		_, sc, _, dataCol := setup(t, 9)
		f := &tree.FuncExpr{Exprs: tree.Exprs{dataCol}}
		extendLastAgg(sc, f, sqlbase.LastAgg)
		if len(f.Exprs) != 3 {
			t.Fatalf("expected 3 args after extendLastAgg, got %d", len(f.Exprs))
		}
		requireUtilBoundaryCast(t, f.Exprs[2], tree.TsMaxNanoTimestampString, 9)
	})

	t.Run("one-arg-first-adds-only-ts-column", func(t *testing.T) {
		_, sc, tabID, dataCol := setup(t, 6)
		f := &tree.FuncExpr{Exprs: tree.Exprs{dataCol}}
		extendLastAgg(sc, f, sqlbase.FirstAgg)
		if len(f.Exprs) != 2 {
			t.Fatalf("expected 2 args after extendLastAgg for first(), got %d", len(f.Exprs))
		}
		tsCol, ok := f.Exprs[1].(*scopeColumn)
		if !ok {
			t.Fatalf("expected timestamp scope column at arg 2, got %T", f.Exprs[1])
		}
		if tsCol.id != tabID.ColumnID(0) {
			t.Fatalf("expected timestamp column id %d, got %d", tabID.ColumnID(0), tsCol.id)
		}
	})

	t.Run("one-arg-relational-scope-rejected", func(t *testing.T) {
		env, _, _, dataCol := setup(t, 6)
		sc := newUtilScope(env.b, tree.RelationalTable)
		f := &tree.FuncExpr{Exprs: tree.Exprs{dataCol}}
		requireUtilPanic(t, "last() can only be used in timeseries table query or subquery", func() {
			extendLastAgg(sc, f, sqlbase.LastAgg)
		})
	})

	t.Run("one-arg-scope-last-error-rejected", func(t *testing.T) {
		_, sc, _, dataCol := setup(t, 6)
		sc.ScopeTSProp = ScopeLastError
		f := &tree.FuncExpr{Exprs: tree.Exprs{dataCol}}
		requireUtilPanic(t, "last() can only be used in timeseries table query or subquery", func() {
			extendLastAgg(sc, f, sqlbase.LastAgg)
		})
	})

	t.Run("two-args-invalid-constant-type", func(t *testing.T) {
		_, sc, _, dataCol := setup(t, 6)
		f := &tree.FuncExpr{Exprs: tree.Exprs{dataCol, tree.NewStrVal("not-a-timestamp")}}
		requireUtilPanic(t, "the second parameter of last must be of timestamptz type", func() {
			extendLastAgg(sc, f, sqlbase.LastAgg)
		})
	})

	t.Run("two-args-non-timestamp-type", func(t *testing.T) {
		_, sc, _, dataCol := setup(t, 6)
		f := &tree.FuncExpr{Exprs: tree.Exprs{dataCol, tree.NewDInt(1)}}
		requireUtilPanic(t, "the second parameter is invalid", func() {
			extendLastAgg(sc, f, sqlbase.LastAgg)
		})
	})

	t.Run("two-args-last-const-timestamp", func(t *testing.T) {
		env, sc, tabID, dataCol := setup(t, 6)
		tsVal := tree.MakeDTimestampTZ(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), time.Microsecond)
		f := &tree.FuncExpr{Exprs: tree.Exprs{dataCol, tsVal}}
		extendLastAgg(sc, f, sqlbase.LastAgg)
		if len(f.Exprs) != 3 {
			t.Fatalf("expected 3 args after extendLastAgg, got %d", len(f.Exprs))
		}
		tsCol, ok := f.Exprs[1].(*scopeColumn)
		if !ok {
			t.Fatalf("expected timestamp scope column at arg 2, got %T", f.Exprs[1])
		}
		if tsCol.id != tabID.ColumnID(0) {
			t.Fatalf("expected timestamp column id %d, got %d", tabID.ColumnID(0), tsCol.id)
		}
		if f.Exprs[2] != tree.Expr(tsVal) {
			t.Fatalf("expected constant timestamp to move to arg 3, got %T", f.Exprs[2])
		}
		if !env.b.factory.Memo().MultimodelHelper.HasLastAgg {
			t.Fatalf("expected MultimodelHelper.HasLastAgg to be set")
		}
	})

	t.Run("two-args-last-const-timestamp-out-of-range", func(t *testing.T) {
		_, sc, _, dataCol := setup(t, 6)
		tsVal := tree.MakeDTimestampTZ(time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC), time.Microsecond)
		f := &tree.FuncExpr{Exprs: tree.Exprs{dataCol, tsVal}}
		requireUtilPanic(t, "the second parameter of last is out of range", func() {
			extendLastAgg(sc, f, sqlbase.LastAgg)
		})
	})

	t.Run("two-args-last-const-timestamp-relational-scope-rejected", func(t *testing.T) {
		env, _, _, dataCol := setup(t, 6)
		sc := newUtilScope(env.b, tree.RelationalTable)
		tsVal := tree.MakeDTimestampTZ(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), time.Microsecond)
		f := &tree.FuncExpr{Exprs: tree.Exprs{dataCol, tsVal}}
		requireUtilPanic(t, "when the second parameter is a const", func() {
			extendLastAgg(sc, f, sqlbase.LastAgg)
		})
	})

	t.Run("two-args-last-nonconst-timestamp-fills-boundary", func(t *testing.T) {
		_, sc, tabID, dataCol := setup(t, 6)
		tsArg := &scopeColumn{
			name: "ts2",
			typ:  types.MakeTimestampTZ(6),
			id:   tabID.ColumnID(0),
		}
		f := &tree.FuncExpr{Exprs: tree.Exprs{dataCol, tsArg}}
		extendLastAgg(sc, f, sqlbase.LastAgg)
		if len(f.Exprs) != 3 {
			t.Fatalf("expected 3 args after extendLastAgg, got %d", len(f.Exprs))
		}
		requireUtilBoundaryCast(t, f.Exprs[2], tree.TsMaxTimestampString, 6)
	})

	t.Run("two-args-lastts-const-timestamp-rejected", func(t *testing.T) {
		_, sc, _, dataCol := setup(t, 6)
		tsVal := tree.MakeDTimestampTZ(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), time.Microsecond)
		f := &tree.FuncExpr{Exprs: tree.Exprs{dataCol, tsVal}}
		requireUtilPanic(t, "the second parameter is invalid", func() {
			extendLastAgg(sc, f, sqlbase.LastTSAgg)
		})
	})

	t.Run("two-args-lastts-column-fills-boundary", func(t *testing.T) {
		_, sc, tabID, dataCol := setup(t, 6)
		tsArg := &scopeColumn{
			name: "ts2",
			typ:  types.MakeTimestampTZ(6),
			id:   tabID.ColumnID(0),
		}
		f := &tree.FuncExpr{Exprs: tree.Exprs{dataCol, tsArg}}
		extendLastAgg(sc, f, sqlbase.LastTSAgg)
		if len(f.Exprs) != 3 {
			t.Fatalf("expected 3 args after extendLastAgg, got %d", len(f.Exprs))
		}
		requireUtilBoundaryCast(t, f.Exprs[2], tree.TsMaxTimestampString, 6)
	})

	t.Run("two-args-first-const-timestamp-rejected", func(t *testing.T) {
		_, sc, _, dataCol := setup(t, 6)
		tsVal := tree.MakeDTimestampTZ(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), time.Microsecond)
		f := &tree.FuncExpr{Exprs: tree.Exprs{dataCol, tsVal}}
		requireUtilPanic(t, "the second parameter is invalid", func() {
			extendLastAgg(sc, f, sqlbase.FirstAgg)
		})
	})

	t.Run("two-args-first-column-does-not-fill", func(t *testing.T) {
		_, sc, tabID, dataCol := setup(t, 6)
		tsArg := &scopeColumn{
			name: "ts2",
			typ:  types.MakeTimestampTZ(6),
			id:   tabID.ColumnID(0),
		}
		f := &tree.FuncExpr{Exprs: tree.Exprs{dataCol, tsArg}}
		extendLastAgg(sc, f, sqlbase.FirstAgg)
		if len(f.Exprs) != 2 {
			t.Fatalf("expected 2 args after extendLastAgg for first(), got %d", len(f.Exprs))
		}
	})
}
