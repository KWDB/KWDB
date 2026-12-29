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
	"context"
	"testing"

	"gitee.com/kwbasedb/kwbase/pkg/sql/common"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sqlbase"
	"gitee.com/kwbasedb/kwbase/pkg/sql/tests"
	"gitee.com/kwbasedb/kwbase/pkg/testutils/serverutils"
	"gitee.com/kwbasedb/kwbase/pkg/testutils/sqlutils"
	"gitee.com/kwbasedb/kwbase/pkg/util/leaktest"
)

// TestNoSchemaInsertTimestampCol verifies that a no-schema insert naming the
// timestamp column k_timestamp is resolved against the target table's own
// timestamp column.
func TestNoSchemaInsertTimestampCol(t *testing.T) {
	defer leaktest.AfterTest(t)()
	ctx := context.Background()
	params, _ := tests.CreateTestServerParams()
	params.Knobs.TSSchemaChanger = &common.TSSchemaChangerTestingKnobs{}
	s, sqlDB, _ := serverutils.StartServer(t, params)
	defer s.Stopper().Stop(ctx)
	r := sqlutils.MakeSQLRunner(sqlDB)

	r.Exec(t, `CREATE TS DATABASE IF NOT EXISTS no_schema_ts_col`)
	// The table has every column of the insert below, so planning it performs no
	// ALTER TABLE and stays independent of the auto-add path.
	r.Exec(t, `CREATE TABLE no_schema_ts_col.custom_ts (
		ts TIMESTAMPTZ(3) NOT NULL,
		e1 INT8
	) TAGS (
		device VARCHAR NOT NULL,
		primary_tag VARCHAR NOT NULL
	) PRIMARY TAGS (device)`)

	r.Exec(t, `EXPLAIN INSERT WITHOUT SCHEMA INTO no_schema_ts_col.custom_ts
		(primary_tag VARCHAR TAG, k_timestamp TIMESTAMPTZ(9) COLUMN, device VARCHAR TAG, e1 INT8 COLUMN)
		VALUES ('hash', 1687898000000, 'dev1', 7)`)

	cols := make(map[string]bool)
	for _, row := range r.QueryStr(t, `SHOW COLUMNS FROM no_schema_ts_col.custom_ts`) {
		cols[row[0]] = true
	}
	if cols[sqlbase.TimestampCol] {
		t.Errorf("no-schema insert added a %q column instead of using the table's timestamp column", sqlbase.TimestampCol)
	}
	if !cols["ts"] {
		t.Errorf("table lost its timestamp column, columns: %v", cols)
	}

	// A data column may be named k_timestamp as well; only the series timestamp is
	// retargeted, so the statement does not assign the same column twice.
	r.Exec(t, `CREATE TABLE no_schema_ts_col.dup_ts (
		ts TIMESTAMPTZ(3) NOT NULL,
		k_timestamp FLOAT8
	) TAGS (
		device VARCHAR NOT NULL,
		primary_tag VARCHAR NOT NULL
	) PRIMARY TAGS (device)`)

	r.Exec(t, `EXPLAIN INSERT WITHOUT SCHEMA INTO no_schema_ts_col.dup_ts
		(primary_tag VARCHAR TAG, k_timestamp TIMESTAMPTZ(9) COLUMN, device VARCHAR TAG, k_timestamp FLOAT8 COLUMN)
		VALUES ('hash', 1687898000000, 'dev1', 1.5)`)

	cols = make(map[string]bool)
	for _, row := range r.QueryStr(t, `SHOW COLUMNS FROM no_schema_ts_col.dup_ts`) {
		cols[row[0]] = true
	}
	if !cols["ts"] || !cols[sqlbase.TimestampCol] {
		t.Errorf("expected both ts and k_timestamp columns, got: %v", cols)
	}

	// A statement that addresses the timestamp column under its own name stays
	// valid: there is no k_timestamp column to retarget.
	r.Exec(t, `EXPLAIN INSERT WITHOUT SCHEMA INTO no_schema_ts_col.custom_ts
		(primary_tag VARCHAR TAG, ts TIMESTAMPTZ(3) COLUMN, device VARCHAR TAG, e1 INT8 COLUMN)
		VALUES ('hash', 1687898000000, 'dev1', 7)`)

	// A column that carries the timestamp column's name cannot be combined with
	// the write's k_timestamp column: reporting the conflict is the only way to
	// avoid both adding a k_timestamp column and assigning the timestamp twice.
	r.Exec(t, `CREATE TABLE no_schema_ts_col.conflict_ts (
		ts TIMESTAMPTZ(3) NOT NULL,
		e1 INT8
	) TAGS (
		device VARCHAR NOT NULL,
		primary_tag VARCHAR NOT NULL
	) PRIMARY TAGS (device)`)

	r.ExpectErr(t, `column "ts" of the no-schema insert conflicts with the timestamp column of table "conflict_ts"`,
		`EXPLAIN INSERT WITHOUT SCHEMA INTO no_schema_ts_col.conflict_ts
		(primary_tag VARCHAR TAG, k_timestamp TIMESTAMPTZ(9) COLUMN, device VARCHAR TAG, ts FLOAT8 COLUMN, e1 INT8 COLUMN)
		VALUES ('hash', 1687898000000, 'dev1', 1.5, 7)`)
}
