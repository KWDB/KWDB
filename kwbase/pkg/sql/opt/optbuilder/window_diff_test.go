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

package optbuilder_test

import (
	"strings"
	"testing"

	"gitee.com/kwbasedb/kwbase/pkg/sql/opt"
	"gitee.com/kwbasedb/kwbase/pkg/sql/opt/testutils/opttester"
	"gitee.com/kwbasedb/kwbase/pkg/sql/opt/testutils/testcat"
	_ "gitee.com/kwbasedb/kwbase/pkg/sql/sem/builtins"
)

// Tests that a Window operator containing the KWDB diff function is not pruned
// away during normalization, even when its output column is unreferenced by an
// outer query (e.g. SELECT count(*)).
//
// Unlike ordinary window functions, diff does not preserve the number of input
// rows: the first row of each partition is dropped (its result is NULL). If the
// optimizer prunes the diff Window because count(*) does not reference the diff
// output column, the row count changes and the result becomes incorrect.
// See the KWDB diff() window function and the row-dropping logic in
// kwbase/pkg/sql/rowexec/windower.go.
func TestWindowDiffNotPrunedByUnreferencedOuter(t *testing.T) {
	catalog := testcat.New()
	_, err := catalog.ExecuteDDL(`CREATE TABLE t (ts TIMESTAMP NOT NULL, v DOUBLE, dev VARCHAR(8) NOT NULL)`)
	if err != nil {
		t.Fatalf("failed execute ddl: %v", err)
	}

	cases := []struct {
		name string
		sql  string
	}{
		{
			name: "count-star-over-diff",
			sql:  "SELECT count(*) FROM (SELECT diff(v) OVER (PARTITION BY dev ORDER BY ts) FROM t) x",
		},
		{
			name: "count-col-over-diff",
			sql:  "SELECT count(d) FROM (SELECT diff(v) OVER (PARTITION BY dev ORDER BY ts) AS d FROM t) x",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, phase := range []string{"build", "norm", "opt"} {
				tester := opttester.New(catalog, tc.sql)
				var out opt.Expr
				var err error
				switch phase {
				case "build":
					out, err = tester.OptBuild()
				case "norm":
					out, err = tester.OptNorm()
				default:
					out, err = tester.Optimize()
				}
				if err != nil {
					t.Fatalf("%s phase error: %v", phase, err)
				}
				plan := tester.FormatExpr(out)
				// The diff Window must survive normalization and optimization.
				if !strings.Contains(plan, "diff") {
					t.Fatalf("%s phase: expected a diff window function in the plan, got:\n%s", phase, plan)
				}
				if !strings.Contains(plan, "window") {
					t.Fatalf("%s phase: expected a Window operator to be retained, got:\n%s", phase, plan)
				}
			}
		})
	}
}
