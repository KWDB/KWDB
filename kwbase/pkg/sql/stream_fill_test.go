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

package sql

import (
	"testing"

	"gitee.com/kwbasedb/kwbase/pkg/sql/parser"
	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgcode"
	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgerror"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sem/tree"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sqlbase"
	"gitee.com/kwbasedb/kwbase/pkg/testutils"
	"gitee.com/kwbasedb/kwbase/pkg/util/leaktest"
	"github.com/stretchr/testify/require"
)

// TestStreamFillConstantCandidates checks which WHERE shapes a stream may
// treat as a point query when the SELECT uses result-set FILL. Row-independent
// expressions stay legal; predicates that depend on input columns do not.
func TestStreamFillConstantCandidates(t *testing.T) {
	defer leaktest.AfterTest(t)()
	desc := &MutableTableDescriptor{TableDescriptor: sqlbase.TableDescriptor{
		Columns: []sqlbase.ColumnDescriptor{
			{Name: "ts"}, {Name: "v"},
			{Name: "p", TsCol: sqlbase.TSCol{ColumnType: sqlbase.ColumnType_TYPE_PTAG}},
			{Name: "q", TsCol: sqlbase.TSCol{ColumnType: sqlbase.ColumnType_TYPE_PTAG}},
		},
	}}
	const point = " AND ts = '2026-01-01 00:00:04'"
	for _, tc := range []struct {
		name, filter string
		unsupported  bool
	}{
		{name: "literal", filter: "p = 1 AND q = 1" + point},
		{name: "literal-arithmetic", filter: "p = 1 + 0 AND q = 1" + point},
		{name: "cast-literal", filter: "p = CAST(1 AS INT8) AND q = 1" + point},
		{name: "typed-arithmetic", filter: "p = CAST(1 AS INT8) + 0 AND q = 1" + point},
		{name: "function", filter: "p = length('a') AND q = 1" + point},
		{name: "cast-function", filter: "p = CAST(length('a') AS INT8) AND q = 1" + point},
		{name: "commuted", filter: "length('a') = p AND q = 1" + point},
		{name: "tag-in", filter: "p IN (length('a'),length('aa')) AND q = 1" + point},
		{name: "time-arithmetic", filter: "p = 1 AND q = 1 AND ts = CAST('2026-01-01 00:00:04' AS TIMESTAMPTZ) + INTERVAL '0s'"},
		{name: "range", filter: "p = length('a') AND q = 1 AND ts >= '2026-01-01'", unsupported: true},
		{name: "singleton-time-in", filter: "p = 1 AND q = 1 AND ts IN ('2026-01-01')", unsupported: true},
		{name: "equal-range", filter: "p = 1 AND q = 1 AND ts BETWEEN '2026-01-01' AND '2026-01-01'", unsupported: true},
		{name: "input-column-function", filter: "p = length(CAST(q AS VARCHAR)) AND q = 1" + point, unsupported: true},
		{name: "input-column-cast", filter: "CAST(p AS INT8) = 1 AND q = 1" + point, unsupported: true},
		{name: "subquery", filter: "p = (SELECT 1) AND q = 1" + point, unsupported: true},
		{name: "missing-tag", filter: "p = length('a')" + point, unsupported: true},
		{name: "repeated-tag-missing-tag", filter: "p = 1 AND p = 1" + point, unsupported: true},
		{name: "repeated-in-missing-tag", filter: "p IN (1) AND p IN (2)" + point, unsupported: true},
		{name: "overlapping-in-missing-tag", filter: "p IN (1,2) AND p IN (2,3)" + point, unsupported: true},
		{name: "repeated-tuple-column-missing-tag", filter: "(p,p) IN ((1,1),(2,2))" + point, unsupported: true},
		{name: "repeated-time-missing-tag", filter: "p = 1" + point + point, unsupported: true},
		{name: "repeated-tag-complete", filter: "p = 1 AND p = 1 AND q = 1" + point},
		{name: "repeated-in-complete", filter: "p IN (1,2) AND p IN (2,3) AND q = 1" + point},
		{name: "tuple-complete", filter: "(p,q) IN ((1,1),(2,2))" + point},
		{name: "overlapping-tuple-complete", filter: "(p,p,q) IN ((1,1,1),(2,2,2))" + point},
		{name: "repeated-time-complete", filter: "p = 1 AND q = 1" + point + point},
		{name: "commuted-repeated-tag-complete", filter: "1 = p AND p = 1 AND q = 1" + point},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parser.ParseOne("SELECT v FROM t WHERE " + tc.filter + " FILL(PREVIOUS)")
			require.NoError(t, err)
			sel := stmt.AST.(*tree.Select).Select.(*tree.SelectClause)
			err = checkStreamFill(sel, desc)
			if tc.unsupported {
				require.True(t, testutils.IsError(err, "result-set FILL is not supported"), "got %v", err)
				require.Equal(t, pgcode.FeatureNotSupported, pgerror.GetPGCode(err))
			} else {
				require.NoError(t, err)
			}
		})
	}
}
