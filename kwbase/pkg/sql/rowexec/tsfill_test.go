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

package rowexec

import (
	"context"
	"fmt"
	"sort"
	"testing"

	"gitee.com/kwbasedb/kwbase/pkg/base"
	"gitee.com/kwbasedb/kwbase/pkg/kv"
	"gitee.com/kwbasedb/kwbase/pkg/settings/cluster"
	"gitee.com/kwbasedb/kwbase/pkg/sql/execinfra"
	"gitee.com/kwbasedb/kwbase/pkg/sql/execinfrapb"
	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgcode"
	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgerror"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sem/tree"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sqlbase"
	"gitee.com/kwbasedb/kwbase/pkg/sql/types"
	"gitee.com/kwbasedb/kwbase/pkg/storage/relational"
	"gitee.com/kwbasedb/kwbase/pkg/testutils"
	rowfixture "gitee.com/kwbasedb/kwbase/pkg/testutils/distsqlutils"
	"gitee.com/kwbasedb/kwbase/pkg/util/leaktest"
	"gitee.com/kwbasedb/kwbase/pkg/util/timeutil"
	"gitee.com/kwbasedb/kwbase/pkg/util/tracing"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func TestTSFillStrategies(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, method := range []tree.FillType{tree.ExactFill, tree.PreviousFill, tree.NextFill, tree.CloserFill, tree.LinearFill, tree.ConstantFill} {
		for _, spill := range []bool{false, true} {
			t.Run(tree.GetFillTypeString(method)+map[bool]string{false: "/memory", true: "/disk"}[spill], func(t *testing.T) {
				flow, stop := newTSFillTestFlow()
				defer stop()
				engine, _, err := relational.NewTempEngine(context.Background(), relational.DefaultStorageEngine, base.TempStorageConfig{InMemory: true}, base.DefaultTestStoreSpec)
				require.NoError(t, err)
				defer engine.Close()
				flow.Cfg.TempStorage = engine
				flow.Cfg.DiskMonitor = flow.EvalCtx.Mon
				typs := []types.T{*types.Timestamp, *types.Int, *types.Int}
				spec := execinfrapb.TSFillSpec{Method: int32(method), PartitionCols: []uint32{1}, HasTimeCol: true, TimeCol: 0, Columns: []uint32{2}}
				if method == tree.ConstantFill {
					ed := sqlbase.DatumToEncDatum(types.Int, tree.NewDInt(7))
					var a sqlbase.DatumAlloc
					buf, err := ed.Encode(types.Int, &a, sqlbase.DatumEncoding_VALUE, nil)
					require.NoError(t, err)
					spec.Constant = &execinfrapb.TSFillConstant{SourceType: types.Int, SourceValue: buf, TargetValues: []execinfrapb.TSFillConstantTarget{{Column: 2, CanFill: true, Value: buf}}}
				}
				rows := sqlbase.EncDatumRows{}
				for partition := int64(1); partition <= 2; partition++ {
					for i := 0; i < 5; i++ {
						d := tree.Datum(tree.DNull)
						if i == 0 {
							d = tree.NewDInt(tree.DInt(partition * 10))
						}
						if i == 4 {
							d = tree.NewDInt(tree.DInt(partition*10 + 8))
						}
						rows = append(rows, sqlbase.EncDatumRow{{Datum: &tree.DTimestamp{Time: timeutil.Unix(int64(i), 0)}}, {Datum: tree.NewDInt(tree.DInt(partition))}, {Datum: d}})
					}
				}
				if method == tree.NextFill {
					sort.SliceStable(rows, func(i, j int) bool {
						a := int64(*rows[i][1].Datum.(*tree.DInt))
						b := int64(*rows[j][1].Datum.(*tree.DInt))
						if a != b {
							return a < b
						}
						return rows[i][0].Datum.(*tree.DTimestamp).Time.After(rows[j][0].Datum.(*tree.DTimestamp).Time)
					})
				}
				input := rowfixture.NewRowBuffer(typs, rows, rowfixture.RowBufferArgs{})
				output := &rowfixture.RowBuffer{}
				raw, err := newTSFillProcessor(flow, 0, &spec, input, &execinfrapb.PostProcessSpec{}, output)
				require.NoError(t, err)
				p := raw.(*tsFillProcessor)
				if spill && p.rows != nil {
					require.NoError(t, p.rows.SpillToDisk(context.Background()))
					for _, r := range p.streams {
						if r != nil {
							require.NoError(t, r.SpillToDisk(context.Background()))
						}
					}
				}
				// The bridge calls this hook for ordinary queries too.
				raw.InitProcessorProcedure(nil)
				raw.Run(context.Background())
				count := 0
				for row := output.NextNoMeta(t); row != nil; row = output.NextNoMeta(t) {
					count++
					var a sqlbase.DatumAlloc
					require.NoError(t, row[0].EnsureDecoded(types.Timestamp, &a))
					require.NoError(t, row[1].EnsureDecoded(types.Int, &a))
					require.NoError(t, row[3].EnsureDecoded(types.Int, &a))
					second := row[0].Datum.(*tree.DTimestamp).Time.Unix()
					partition := int64(*row[1].Datum.(*tree.DInt))
					want := tree.Datum(tree.DNull)
					if second == 0 {
						want = tree.NewDInt(tree.DInt(partition * 10))
					} else if second == 4 {
						want = tree.NewDInt(tree.DInt(partition*10 + 8))
					} else {
						v := partition * 10
						switch method {
						case tree.NextFill:
							v += 8
						case tree.CloserFill:
							if second > 2 {
								v += 8
							}
						case tree.LinearFill:
							v += second * 2
						case tree.ConstantFill:
							v = 7
						case tree.ExactFill:
							continue
						}
						want = tree.NewDInt(tree.DInt(v))
					}
					require.Equal(t, 0, want.Compare(flow.EvalCtx, row[3].Datum))
				}
				require.Equal(t, 10, count)
			})
		}
	}
}

func TestTSFillLinearMixedTypes(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, spill := range []bool{false, true} {
		t.Run(map[bool]string{false: "memory", true: "disk"}[spill], func(t *testing.T) {
			ctx := context.Background()
			flow, stop := newTSFillTestFlow()
			defer stop()
			engine, _, err := relational.NewTempEngine(ctx, relational.DefaultStorageEngine, base.TempStorageConfig{InMemory: true}, base.DefaultTestStoreSpec)
			require.NoError(t, err)
			defer engine.Close()
			flow.Cfg.TempStorage = engine
			flow.Cfg.DiskMonitor = flow.EvalCtx.Mon
			typs := []types.T{*types.Timestamp, *types.Int, *types.Bool, *types.String, *types.Bytes, *types.Timestamp}
			timestamp := func(second int64) tree.Datum {
				return &tree.DTimestamp{Time: timeutil.Unix(second, 0)}
			}
			rows := sqlbase.EncDatumRows{
				{{Datum: timestamp(0)}, {Datum: tree.NewDInt(10)}, {Datum: tree.DBoolFalse}, {Datum: tree.NewDString("")}, {Datum: tree.NewDBytes("")}, {Datum: timestamp(100)}},
				{{Datum: timestamp(1)}, {Datum: tree.DNull}, {Datum: tree.DNull}, {Datum: tree.DNull}, {Datum: tree.DNull}, {Datum: tree.DNull}},
				{{Datum: timestamp(2)}, {Datum: tree.NewDInt(30)}, {Datum: tree.DBoolTrue}, {Datum: tree.NewDString("end")}, {Datum: tree.NewDBytes("end")}, {Datum: timestamp(200)}},
			}
			input := rowfixture.NewRowBuffer(typs, rows, rowfixture.RowBufferArgs{})
			output := &rowfixture.RowBuffer{}
			spec := &execinfrapb.TSFillSpec{Method: int32(tree.LinearFill), HasTimeCol: true, TimeCol: 0, Columns: []uint32{1, 2, 3, 4, 5}}
			post := &execinfrapb.PostProcessSpec{Projection: true, OutputColumns: []uint32{6, 7, 8, 9, 10}}
			raw, err := newTSFillProcessor(flow, 0, spec, input, post, output)
			require.NoError(t, err)
			p := raw.(*tsFillProcessor)
			if spill {
				require.NoError(t, p.rows.SpillToDisk(ctx))
				for _, stream := range p.streams {
					if stream != nil {
						require.NoError(t, stream.SpillToDisk(ctx))
					}
				}
			}
			raw.Run(ctx)
			// Only the numeric NULL is interpolated. False and empty values are
			// preserved, and unsupported NULLs remain NULL with either storage path.
			want := []tree.Datums{
				{tree.NewDInt(30), tree.DBoolTrue, tree.NewDString("end"), tree.NewDBytes("end"), timestamp(200)},
				{tree.NewDInt(20), tree.DNull, tree.DNull, tree.DNull, tree.DNull},
				{tree.NewDInt(10), tree.DBoolFalse, tree.NewDString(""), tree.NewDBytes(""), timestamp(100)},
			}
			for _, expected := range want {
				row := output.NextNoMeta(t)
				require.Len(t, row, len(expected))
				var alloc sqlbase.DatumAlloc
				for i := range expected {
					require.NoError(t, row[i].EnsureDecoded(&typs[i+1], &alloc))
					require.Equal(t, 0, expected[i].Compare(flow.EvalCtx, row[i].Datum), "column %d", i)
				}
			}
			require.Nil(t, output.NextNoMeta(t))
		})
	}
}

func TestTSFillAutomaticSpill(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, tc := range []struct {
		name       string
		rows       int
		memory     int64
		typ        *types.T
		partitions int
		allPresent bool
		wantSpill  bool
		wantErr    string
	}{
		{name: "small-in-memory", rows: 10, memory: 64 << 10, typ: types.Int, partitions: 1},
		{name: "workspace-pressure", rows: 500, memory: 64 << 10, typ: types.Int, partitions: 1, wantSpill: true},
		{name: "buffer-pressure", rows: 2000, memory: 64 << 10, typ: types.Int, partitions: 1, wantSpill: true},
		{name: "ample-memory", rows: 500, memory: 1 << 20, typ: types.Int, partitions: 1},
		{name: "decimal-workspace-growth", rows: 500, memory: 64 << 10, typ: types.Decimal, partitions: 1, wantSpill: true},
		{name: "decimal-pair-workspace", rows: 2000, memory: 40 << 10, typ: types.Decimal, partitions: 1, wantSpill: true},
		{name: "multiple-partitions", rows: 500, memory: 64 << 10, typ: types.Int, partitions: 2, wantSpill: true},
		{name: "no-interpolation-workspace", rows: 10, memory: 16 << 10, typ: types.Decimal, partitions: 1, allPresent: true, wantSpill: true},
		{name: "workspace-exceeds-budget", rows: 500, memory: 16 << 10, typ: types.Int, partitions: 1, wantErr: pgcode.OutOfMemory},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			flow, stop := newTSFillTestFlow()
			defer stop()
			engine, _, err := relational.NewTempEngine(ctx, relational.DefaultStorageEngine, base.TempStorageConfig{InMemory: true}, base.DefaultTestStoreSpec)
			require.NoError(t, err)
			defer engine.Close()
			flow.Cfg.TempStorage = engine
			flow.Cfg.DiskMonitor = flow.EvalCtx.Mon
			flow.Cfg.TestingKnobs.MemoryLimitBytes = tc.memory
			typs := []types.T{*types.Timestamp, *tc.typ}
			spec := execinfrapb.TSFillSpec{Method: int32(tree.LinearFill), HasTimeCol: true, TimeCol: 0, Columns: []uint32{1}}
			if tc.partitions > 1 {
				typs = append(typs, *types.Int)
				spec.PartitionCols = []uint32{2}
			}
			value := func(i int) tree.Datum {
				if tc.typ.Family() == types.DecimalFamily {
					// The final endpoint grows the workspace after rows have accumulated.
					if i == 0 {
						return &tree.DDecimal{}
					}
					d, err := tree.ParseDDecimal(fmt.Sprintf("%de500", i))
					require.NoError(t, err)
					return d
				}
				return tree.NewDInt(tree.DInt(i))
			}
			var rows sqlbase.EncDatumRows
			for partition := 0; partition < tc.partitions; partition++ {
				for i := 0; i < tc.rows; i++ {
					d := tree.Datum(tree.DNull)
					if tc.allPresent || i == 0 || i == tc.rows-1 {
						d = value(i)
					}
					row := sqlbase.EncDatumRow{{Datum: &tree.DTimestamp{Time: timeutil.Unix(int64(i), 0)}}, {Datum: d}}
					if tc.partitions > 1 {
						row = append(row, sqlbase.EncDatum{Datum: tree.NewDInt(tree.DInt(partition))})
					}
					rows = append(rows, row)
				}
			}
			input := rowfixture.NewRowBuffer(typs, rows, rowfixture.RowBufferArgs{})
			raw, err := newTSFillProcessor(flow, 0, &spec, input, &execinfrapb.PostProcessSpec{}, &rowfixture.RowBuffer{})
			require.NoError(t, err)
			p := raw.(*tsFillProcessor)
			defer p.ConsumerClosed()
			p.Start(ctx)
			count := 0
			for {
				row, meta := p.Next()
				if meta != nil {
					if meta.Err != nil && tc.wantErr != "" {
						require.Equal(t, tc.wantErr, pgerror.GetPGCode(meta.Err))
						require.Equal(t, 0, count)
						require.True(t, p.diskMonitor.MaximumBytes() > 0)
						require.LessOrEqual(t, p.MemMonitor.MaximumBytes(), tc.memory)
						return
					}
					require.NoError(t, meta.Err)
					continue
				}
				if row == nil {
					break
				}
				i := tc.rows - 1 - count%tc.rows
				var alloc sqlbase.DatumAlloc
				require.NoError(t, row[0].EnsureDecoded(types.Timestamp, &alloc))
				require.Equal(t, int64(i), row[0].Datum.(*tree.DTimestamp).Time.Unix())
				require.NoError(t, row[1].EnsureDecoded(tc.typ, &alloc))
				if !tc.allPresent && i > 0 && i < tc.rows-1 {
					require.Equal(t, tree.DNull, row[1].Datum)
				}
				if tc.partitions > 1 {
					require.NoError(t, row[2].EnsureDecoded(types.Int, &alloc))
					require.Equal(t, tree.DInt(count/tc.rows), *row[2].Datum.(*tree.DInt))
				}
				require.NoError(t, row[len(typs)].EnsureDecoded(tc.typ, &alloc))
				require.Equal(t, 0, value(i).Compare(flow.EvalCtx, row[len(typs)].Datum))
				count++
			}
			require.Empty(t, tc.wantErr, "expected a workspace allocation error")
			require.Equal(t, tc.rows*tc.partitions, count)
			require.Equal(t, tc.wantSpill, p.diskMonitor.MaximumBytes() > 0)
			require.LessOrEqual(t, p.MemMonitor.MaximumBytes(), tc.memory)
		})
	}
}

func TestTSFillSpecValidation(t *testing.T) {
	defer leaktest.AfterTest(t)()
	cases := []struct {
		name   string
		mutate func(*execinfrapb.TSFillSpec)
		want   string
	}{
		{"valid", func(s *execinfrapb.TSFillSpec) {}, ""},
		{"method below range", func(s *execinfrapb.TSFillSpec) { s.Method = 0 }, "unsupported method 0"},
		{"method above range", func(s *execinfrapb.TSFillSpec) { s.Method = 99 }, "unsupported method 99"},
		{"negative before range", func(s *execinfrapb.TSFillSpec) { s.BeforeRangeMs = -1 }, "BeforeRangeMs must be non-negative, got -1"},
		{"negative after range", func(s *execinfrapb.TSFillSpec) { s.AfterRangeMs = -1 }, "AfterRangeMs must be non-negative, got -1"},
		{"partition out of bounds", func(s *execinfrapb.TSFillSpec) { s.PartitionCols = []uint32{2} }, "partition column 2 out of bounds for 2 input columns"},
		{"duplicate partition", func(s *execinfrapb.TSFillSpec) { s.PartitionCols = []uint32{0, 0} }, "duplicate partition column 0"},
		{"time out of bounds", func(s *execinfrapb.TSFillSpec) { s.TimeCol = 2 }, "time column 2 out of bounds for 2 input columns"},
		{"invalid time type", func(s *execinfrapb.TSFillSpec) { s.TimeCol = 1 }, "time column 1 must have TIMESTAMP or TIMESTAMPTZ type, got"},
		{"missing time", func(s *execinfrapb.TSFillSpec) { s.HasTimeCol = false }, "PREVIOUS requires a time column for non-aggregate input"},
		{"aggregate without time", func(s *execinfrapb.TSFillSpec) { s.HasTimeCol = false; s.Aggregate = true }, ""},
		{"target out of bounds", func(s *execinfrapb.TSFillSpec) { s.Columns = []uint32{2} }, "target column 2 out of bounds for 2 input columns"},
		{"target overlaps time", func(s *execinfrapb.TSFillSpec) { s.Columns = []uint32{0} }, "target column 0 overlaps a partition key or time column"},
		{"target overlaps partition", func(s *execinfrapb.TSFillSpec) { s.PartitionCols = []uint32{1} }, "target column 1 overlaps a partition key or time column"},
		{"duplicate target", func(s *execinfrapb.TSFillSpec) { s.Columns = []uint32{1, 1} }, "duplicate target column 1"},
		{"missing constant", func(s *execinfrapb.TSFillSpec) { s.Method = int32(tree.ConstantFill) }, "CONSTANT requires a constant payload"},
		{"missing source type", func(s *execinfrapb.TSFillSpec) {
			s.Method = int32(tree.ConstantFill)
			s.Constant = &execinfrapb.TSFillConstant{}
		}, "constant payload is missing source type"},
		{"missing source value", func(s *execinfrapb.TSFillSpec) {
			s.Method = int32(tree.ConstantFill)
			s.Constant = &execinfrapb.TSFillConstant{SourceType: types.Int}
		}, "constant payload is missing source value"},
		{"constant count mismatch", func(s *execinfrapb.TSFillSpec) {
			s.Method = int32(tree.ConstantFill)
			s.Constant = &execinfrapb.TSFillConstant{SourceType: types.Int, SourceValue: []byte{1}}
		}, "constant target value count 0 does not match target column count 1"},
		{"unexpected constant", func(s *execinfrapb.TSFillSpec) { s.Constant = &execinfrapb.TSFillConstant{} }, "PREVIOUS does not accept a constant payload"},
		{"exact with range", func(s *execinfrapb.TSFillSpec) { s.Method = int32(tree.ExactFill); s.BeforeRangeMs = 1 }, "EXACT requires zero ranges, got BeforeRangeMs=1, AfterRangeMs=0"},
		{"constant with range", func(s *execinfrapb.TSFillSpec) {
			s.Method = int32(tree.ConstantFill)
			s.Columns = nil
			s.Constant = &execinfrapb.TSFillConstant{SourceType: types.Int, SourceValue: []byte{1}}
			s.AfterRangeMs = 1
		}, "CONSTANT requires zero ranges, got BeforeRangeMs=0, AfterRangeMs=1"},
		{"previous with after range", func(s *execinfrapb.TSFillSpec) { s.AfterRangeMs = 1 }, "PREVIOUS requires AfterRangeMs to be zero, got 1"},
		{"next with before range", func(s *execinfrapb.TSFillSpec) { s.Method = int32(tree.NextFill); s.BeforeRangeMs = 1 }, "NEXT requires BeforeRangeMs to be zero, got 1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := execinfrapb.TSFillSpec{
				Method: int32(tree.PreviousFill), HasTimeCol: true, TimeCol: 0, Columns: []uint32{1},
			}
			tc.mutate(&spec)
			err := validateTSFillSpec(&spec, []types.T{*types.Timestamp, *types.Int})
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.True(t, testutils.IsError(err, tc.want), "expected %q, got %v", tc.want, err)
			require.Equal(t, pgcode.InvalidParameterValue, pgerror.GetPGCode(err))
		})
	}
}

func TestTSFillDuplicateTimestamps(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, method := range []tree.FillType{tree.PreviousFill, tree.NextFill, tree.CloserFill, tree.LinearFill} {
		for _, targets := range [][]uint32{nil, {2}} {
			t.Run(tree.GetFillTypeString(method)+fmt.Sprint(targets), func(t *testing.T) {
				flow, stop := newTSFillTestFlow()
				defer stop()
				engine, _, err := relational.NewTempEngine(context.Background(), relational.DefaultStorageEngine, base.TempStorageConfig{InMemory: true}, base.DefaultTestStoreSpec)
				require.NoError(t, err)
				defer engine.Close()
				flow.Cfg.TempStorage = engine
				flow.Cfg.DiskMonitor = flow.EvalCtx.Mon
				typs := []types.T{*types.Timestamp, *types.Int, *types.Int}
				row := sqlbase.EncDatumRow{{Datum: &tree.DTimestamp{Time: timeutil.Unix(0, 0)}}, {Datum: tree.NewDInt(1)}, {Datum: tree.NewDInt(7)}}
				source := rowfixture.NewRowBuffer(typs, sqlbase.EncDatumRows{row, row}, rowfixture.RowBufferArgs{})
				receiver := &rowfixture.RowBuffer{}
				p, err := newTSFillProcessor(flow, 0, &execinfrapb.TSFillSpec{Method: int32(method), PartitionCols: []uint32{1}, HasTimeCol: true, TimeCol: 0, Columns: targets}, source, &execinfrapb.PostProcessSpec{}, receiver)
				require.NoError(t, err)
				p.Run(context.Background())
				errors := 0
				for {
					row, meta := receiver.Next()
					if row == nil && meta == nil {
						break
					}
					if meta != nil && meta.Err != nil {
						errors++
						require.Equal(t, pgcode.FeatureNotSupported, pgerror.GetPGCode(meta.Err))
					}
				}
				require.Equal(t, 1, errors)
			})
		}
	}
}

func TestTSFillConstantPayloadValidation(t *testing.T) {
	defer leaktest.AfterTest(t)()
	flow, stop := newTSFillTestFlow()
	defer stop()
	flow.Cfg.DiskMonitor = flow.EvalCtx.Mon
	encode := func(typ *types.T, d tree.Datum) []byte {
		var a sqlbase.DatumAlloc
		ed := sqlbase.DatumToEncDatum(typ, d)
		b, err := ed.Encode(typ, &a, sqlbase.DatumEncoding_VALUE, nil)
		require.NoError(t, err)
		return b
	}
	integer := encode(types.Int, tree.NewDInt(7))
	emptyString := encode(types.String, tree.NewDString(""))
	null := encode(types.Int, tree.DNull)
	for _, tc := range []struct {
		name           string
		source, target []byte
		canFill        bool
	}{
		{"wrong-source-tag", emptyString, nil, false},
		{"wrong-target-tag", integer, emptyString, true},
		{"null-converted-target", integer, null, true},
		{"truncated-target", integer, []byte{255}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := rowfixture.NewRowBuffer([]types.T{*types.Int}, nil, rowfixture.RowBufferArgs{})
			spec := execinfrapb.TSFillSpec{Method: int32(tree.ConstantFill), Columns: []uint32{0}, Constant: &execinfrapb.TSFillConstant{SourceType: types.Int, SourceValue: tc.source, TargetValues: []execinfrapb.TSFillConstantTarget{{Column: 0, CanFill: tc.canFill, Value: tc.target}}}}
			_, err := newTSFillProcessor(flow, 0, &spec, input, &execinfrapb.PostProcessSpec{}, &rowfixture.RowBuffer{})
			require.Error(t, err)
			require.Equal(t, pgcode.InvalidParameterValue, pgerror.GetPGCode(err))
		})
	}
	decimal, err := tree.ParseDDecimal("7.100")
	require.NoError(t, err)
	source := rowfixture.NewRowBuffer([]types.T{*types.Int}, nil, rowfixture.RowBufferArgs{})
	spec := execinfrapb.TSFillSpec{Method: int32(tree.ConstantFill), Columns: []uint32{0}, Constant: &execinfrapb.TSFillConstant{SourceType: types.Decimal, SourceValue: encode(types.Decimal, decimal), TargetValues: []execinfrapb.TSFillConstantTarget{{Column: 0}}}}
	p, err := newTSFillProcessor(flow, 0, &spec, source, &execinfrapb.PostProcessSpec{}, &rowfixture.RowBuffer{})
	require.NoError(t, err)
	p.ConsumerClosed()
}

type tsFillCancelInput struct {
	execinfra.RowSource
	cancel             context.CancelFunc
	reads, beforeDrain int
}

func (s *tsFillCancelInput) Next() (sqlbase.EncDatumRow, *execinfrapb.ProducerMetadata) {
	s.reads++
	if s.reads == 2 {
		s.cancel()
	}
	return s.RowSource.Next()
}
func (s *tsFillCancelInput) ConsumerDone() {
	if s.beforeDrain == 0 {
		s.beforeDrain = s.reads
	}
	s.RowSource.ConsumerDone()
}
func (s *tsFillCancelInput) ConsumerClosed() {
	if s.beforeDrain == 0 {
		s.beforeDrain = s.reads
	}
	s.RowSource.ConsumerClosed()
}

func TestTSFillCancellationWhileBuffering(t *testing.T) {
	defer leaktest.AfterTest(t)()
	flow, stop := newTSFillTestFlow()
	defer stop()
	engine, _, err := relational.NewTempEngine(context.Background(), relational.DefaultStorageEngine, base.TempStorageConfig{InMemory: true}, base.DefaultTestStoreSpec)
	require.NoError(t, err)
	defer engine.Close()
	flow.Cfg.TempStorage = engine
	flow.Cfg.DiskMonitor = flow.EvalCtx.Mon
	typs := []types.T{*types.Timestamp, *types.Int}
	rows := make(sqlbase.EncDatumRows, 20)
	for i := range rows {
		rows[i] = sqlbase.EncDatumRow{{Datum: &tree.DTimestamp{Time: timeutil.Unix(int64(i), 0)}}, {Datum: tree.NewDInt(1)}}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	input := &tsFillCancelInput{RowSource: rowfixture.NewRowBuffer(typs, rows, rowfixture.RowBufferArgs{}), cancel: cancel}
	p, err := newTSFillProcessor(flow, 0, &execinfrapb.TSFillSpec{Method: int32(tree.LinearFill), HasTimeCol: true, TimeCol: 0, Columns: []uint32{1}}, input, &execinfrapb.PostProcessSpec{}, &rowfixture.RowBuffer{})
	require.NoError(t, err)
	p.Start(ctx)
	row, meta := p.Next()
	require.Nil(t, row)
	require.NotNil(t, meta)
	require.True(t, testutils.IsError(meta.Err, "context canceled"))
	p.ConsumerClosed()
	require.True(t, input.beforeDrain > 0 && input.beforeDrain <= 2, "read entire partition after cancellation: %d", input.beforeDrain)
}

func TestTSFillDuplicateTimestampCopies(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, method := range []tree.FillType{tree.ExactFill, tree.ConstantFill} {
		t.Run(tree.GetFillTypeString(method), func(t *testing.T) {
			flow, stop := newTSFillTestFlow()
			defer stop()
			flow.Cfg.DiskMonitor = flow.EvalCtx.Mon
			typs := []types.T{*types.Timestamp, *types.Int, *types.Int}
			when := &tree.DTimestamp{Time: timeutil.Unix(0, 0)}
			rows := sqlbase.EncDatumRows{
				{{Datum: when}, {Datum: tree.NewDInt(1)}, {Datum: tree.NewDInt(1)}},
				{{Datum: when}, {Datum: tree.NewDInt(1)}, {Datum: tree.DNull}},
			}
			spec := execinfrapb.TSFillSpec{Method: int32(method), HasTimeCol: true, TimeCol: 0, PartitionCols: []uint32{1}, Columns: []uint32{2}}
			want := []tree.Datum{tree.NewDInt(1), tree.DNull}
			if method == tree.ConstantFill {
				var alloc sqlbase.DatumAlloc
				constant := sqlbase.DatumToEncDatum(types.Int, tree.NewDInt(7))
				encoded, err := constant.Encode(types.Int, &alloc, sqlbase.DatumEncoding_VALUE, nil)
				require.NoError(t, err)
				spec.Constant = &execinfrapb.TSFillConstant{SourceType: types.Int, SourceValue: encoded, TargetValues: []execinfrapb.TSFillConstantTarget{{Column: 2, CanFill: true, Value: encoded}}}
				want[1] = tree.NewDInt(7)
			}
			out := &rowfixture.RowBuffer{}
			p, err := newTSFillProcessor(flow, 0, &spec, rowfixture.NewRowBuffer(typs, rows, rowfixture.RowBufferArgs{}), &execinfrapb.PostProcessSpec{}, out)
			require.NoError(t, err)
			p.Run(context.Background())
			count := 0
			for row := out.NextNoMeta(t); row != nil; row = out.NextNoMeta(t) {
				require.Less(t, count, len(want))
				var alloc sqlbase.DatumAlloc
				require.NoError(t, row[3].EnsureDecoded(types.Int, &alloc))
				require.Equal(t, 0, want[count].Compare(flow.EvalCtx, row[3].Datum))
				require.NoError(t, row[2].EnsureDecoded(types.Int, &alloc))
				require.Equal(t, rows[count][2].Datum, row[2].Datum)
				count++
			}
			require.Equal(t, 2, count)
		})
	}
}

func TestTSFillPartitionTimestampIsolation(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, method := range []tree.FillType{tree.PreviousFill, tree.NextFill, tree.CloserFill, tree.LinearFill} {
		t.Run(tree.GetFillTypeString(method), func(t *testing.T) {
			flow, stop := newTSFillTestFlow()
			defer stop()
			engine, _, err := relational.NewTempEngine(context.Background(), relational.DefaultStorageEngine, base.TempStorageConfig{InMemory: true}, base.DefaultTestStoreSpec)
			require.NoError(t, err)
			defer engine.Close()
			flow.Cfg.TempStorage = engine
			flow.Cfg.DiskMonitor = flow.EvalCtx.Mon
			typs := []types.T{*types.Timestamp, *types.Int, *types.Int}
			when := &tree.DTimestamp{Time: timeutil.Unix(0, 0)}
			rows := sqlbase.EncDatumRows{
				{{Datum: when}, {Datum: tree.NewDInt(1)}, {Datum: tree.NewDInt(1)}},
				{{Datum: when}, {Datum: tree.NewDInt(2)}, {Datum: tree.DNull}},
			}
			out := &rowfixture.RowBuffer{}
			p, err := newTSFillProcessor(flow, 0, &execinfrapb.TSFillSpec{Method: int32(method), HasTimeCol: true, TimeCol: 0, PartitionCols: []uint32{1}, Columns: []uint32{2}}, rowfixture.NewRowBuffer(typs, rows, rowfixture.RowBufferArgs{}), &execinfrapb.PostProcessSpec{}, out)
			require.NoError(t, err)
			p.Run(context.Background())
			count := 0
			for row := out.NextNoMeta(t); row != nil; row = out.NextNoMeta(t) {
				require.Less(t, count, len(rows))
				var alloc sqlbase.DatumAlloc
				require.NoError(t, row[3].EnsureDecoded(types.Int, &alloc))
				require.Equal(t, rows[count][2].Datum, row[3].Datum)
				count++
			}
			require.Equal(t, 2, count)
		})
	}
}

// RowBuffer itself keeps returning rows after ConsumerClosed. Track the input
// lifecycle separately so an early close cannot be hidden by that test helper.
type tsFillProcedureInput struct {
	*rowfixture.RowBuffer
	t                    *testing.T
	rows                 sqlbase.EncDatumRows
	starts, resets, done int
	prematureCloses      int
	started, closed      bool
	txn                  *kv.Txn
}

func (s *tsFillProcedureInput) InitProcessorProcedure(txn *kv.Txn) {
	s.RowBuffer = rowfixture.NewRowBuffer(s.OutputTypes(), s.rows, rowfixture.RowBufferArgs{})
	s.started, s.closed = false, false
	s.txn = txn
	s.resets++
}

func (s *tsFillProcedureInput) Start(ctx context.Context) context.Context {
	require.False(s.t, s.closed, "input closed before Start")
	s.started = true
	s.starts++
	return ctx
}

func (s *tsFillProcedureInput) Next() (sqlbase.EncDatumRow, *execinfrapb.ProducerMetadata) {
	require.True(s.t, s.started)
	require.False(s.t, s.closed, "read from a closed input")
	return s.RowBuffer.Next()
}

func (s *tsFillProcedureInput) ConsumerDone() {
	s.done++
	s.RowBuffer.ConsumerDone()
}

func (s *tsFillProcedureInput) ConsumerClosed() {
	if !s.started {
		s.prematureCloses++
	}
	if s.closed {
		return
	}
	s.closed = true
	s.RowBuffer.ConsumerClosed()
}

func TestTSFillProcedureReset(t *testing.T) {
	defer leaktest.AfterTest(t)()
	ctx, _, finishTrace := tracing.ContextWithRecordingSpan(context.Background(), "tsfill-procedure")
	defer finishTrace()
	for _, method := range []tree.FillType{tree.PreviousFill, tree.CloserFill, tree.LinearFill, tree.ConstantFill} {
		for _, finish := range []string{"exhausted", "closed", "partial"} {
			for _, spill := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/spill=%t", tree.GetFillTypeString(method), finish, spill), func(t *testing.T) {
					flow, stop := newTSFillTestFlow()
					defer stop()
					flow.EvalCtx.IsProcedure = true
					flow.EvalCtx.Context = ctx
					engine, _, err := relational.NewTempEngine(ctx, relational.DefaultStorageEngine, base.TempStorageConfig{InMemory: true}, base.DefaultTestStoreSpec)
					require.NoError(t, err)
					defer engine.Close()
					flow.Cfg.TempStorage, flow.Cfg.DiskMonitor = engine, flow.EvalCtx.Mon
					typs := []types.T{*types.Timestamp, *types.Int}
					makeRows := func(values ...tree.Datum) sqlbase.EncDatumRows {
						rows := make(sqlbase.EncDatumRows, len(values))
						for i, value := range values {
							rows[i] = sqlbase.EncDatumRow{{Datum: &tree.DTimestamp{Time: timeutil.Unix(int64(i), 0)}}, {Datum: value}}
						}
						return rows
					}
					input := &tsFillProcedureInput{t: t, RowBuffer: rowfixture.NewRowBuffer(typs, nil, rowfixture.RowBufferArgs{})}
					spec := execinfrapb.TSFillSpec{Method: int32(method), HasTimeCol: true, TimeCol: 0, Columns: []uint32{1}}
					if method == tree.ConstantFill {
						value := sqlbase.DatumToEncDatum(types.Int, tree.NewDInt(7))
						var alloc sqlbase.DatumAlloc
						encoded, err := value.Encode(types.Int, &alloc, sqlbase.DatumEncoding_VALUE, nil)
						require.NoError(t, err)
						spec.Constant = &execinfrapb.TSFillConstant{SourceType: types.Int, SourceValue: encoded,
							TargetValues: []execinfrapb.TSFillConstantTarget{{Column: 1, CanFill: true, Value: encoded}}}
					}
					raw, err := newTSFillProcessor(flow, 0, &spec, input, &execinfrapb.PostProcessSpec{}, nil)
					require.NoError(t, err)
					p := raw.(*tsFillProcessor)
					defer p.ConsumerClosed()
					for execution := 0; execution < 2; execution++ {
						if execution == 0 {
							input.rows = makeRows(tree.NewDInt(10), tree.DNull, tree.NewDInt(30))
						} else {
							input.rows = makeRows(tree.DNull, tree.NewDInt(100), tree.DNull, tree.NewDInt(140))
						}
						txn := new(kv.Txn)
						p.InitProcessorProcedure(txn)
						require.Zero(t, input.prematureCloses, "reset must not close an input before starting it")
						require.Equal(t, execution+1, input.resets)
						require.Same(t, txn, input.txn)
						require.False(t, input.closed)
						if spill && p.rows != nil {
							require.NoError(t, p.rows.SpillToDisk(ctx))
							for _, stream := range p.streams {
								if stream != nil {
									require.NoError(t, stream.SpillToDisk(ctx))
								}
							}
						}
						p.Start(ctx)
						var got []string
						for {
							row, meta := p.Next()
							if meta != nil {
								require.NoError(t, meta.Err)
								continue
							}
							if row == nil {
								break
							}
							var alloc sqlbase.DatumAlloc
							require.NoError(t, row[2].EnsureDecoded(types.Int, &alloc))
							got = append(got, tree.AsString(row[2].Datum))
							if execution == 0 && finish != "exhausted" {
								if finish == "closed" {
									p.ConsumerClosed()
								} else {
									// Leave terminal metadata unread, as when a procedure
									// abandons a statement after an execution error.
									p.MoveToDraining(errors.New("abandoned execution"))
								}
								break
							}
						}
						if execution == 1 {
							want := map[tree.FillType][]string{
								tree.PreviousFill: {"NULL", "100", "100", "140"},
								tree.CloserFill:   {"140", "100", "100", "100"},
								tree.LinearFill:   {"140", "120", "100", "NULL"},
								tree.ConstantFill: {"7", "100", "7", "140"},
							}[method]
							require.Equal(t, want, got)
							require.Equal(t, int64(len(want)), p.outputRows)
						}
					}
					if finish == "exhausted" {
						require.Equal(t, 2, input.done, "both executions must drain their input")
					}
					require.Equal(t, 2, input.starts)
				})
			}
		}
	}
}

// newTSFillTestFlow owns the evaluation context used by a processor execution.
func newTSFillTestFlow() (*execinfra.FlowCtx, func()) {
	st := cluster.MakeTestingClusterSettings()
	evalCtx := tree.MakeTestingEvalContext(st)
	return &execinfra.FlowCtx{
		Cfg:     &execinfra.ServerConfig{Settings: st},
		EvalCtx: &evalCtx,
	}, func() { evalCtx.Stop(context.Background()) }
}
