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

	"gitee.com/kwbasedb/kwbase/pkg/jobs"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sem/tree"
	"gitee.com/kwbasedb/kwbase/pkg/util/leaktest"
	"github.com/stretchr/testify/require"
)

func TestAlterScheduleNodeMethods(t *testing.T) {
	defer leaktest.AfterTest(t)()

	node := &alterScheduleNode{
		n: &tree.AlterSchedule{
			ScheduleName: "test_schedule",
			Recurrence:   tree.NewDString("0 0 * * *"),
			IfExists:     false,
		},
	}
	p := makeTestPlanner()
	runParam := runParams{
		ctx:             context.TODO(),
		extendedEvalCtx: p.extendedEvalCtx.copy(),
		p:               p,
	}
	// Test Next method
	hasNext, err := node.Next(runParam)
	require.NoError(t, err)
	require.False(t, hasNext)

	// Test Values method
	values := node.Values()
	require.NotNil(t, values)
	require.Equal(t, 0, len(values))

	// Test Close method
	node.Close(context.Background())
}

func TestUpdateScheduleFunction(t *testing.T) {
	defer leaktest.AfterTest(t)()
	p := makeTestPlanner()
	runParam := runParams{
		ctx:             context.TODO(),
		extendedEvalCtx: p.extendedEvalCtx.copy(),
		p:               p,
	}
	schedule := &jobs.ScheduledJob{}
	require.NoError(t, updateSchedule(runParam, schedule))
}

func TestAlterStreamNodeMethods(t *testing.T) {
	defer leaktest.AfterTest(t)()

	node := &alterStreamNode{
		StreamMetadata: StreamMetadata{
			name:   "test_stream",
			status: "Enable",
		},
		n: &tree.AlterStream{
			StreamName: "test_stream",
			Options:    nil,
		},
	}

	// Test Values method
	values := node.Values()
	require.NotNil(t, values)
	require.Equal(t, 0, len(values))

	// Test Close method
	node.Close(context.Background())
}

func TestAlterTableNodeMethods(t *testing.T) {
	defer leaktest.AfterTest(t)()

	node := &alterTableNode{
		n: &tree.AlterTable{
			Table: &tree.UnresolvedObjectName{},
			Cmds:  tree.AlterTableCmds{},
		},
	}

	// Test Values method
	values := node.Values()
	require.NotNil(t, values)
	require.Equal(t, 0, len(values))

	// Test Close method
	node.Close(context.Background())
}

func TestAlterTSDatabaseNodeMethods(t *testing.T) {
	defer leaktest.AfterTest(t)()

	node := &alterTSDatabaseNode{
		n: &tree.AlterTSDatabase{
			Database: "test_db",
		},
	}

	// Test Values method
	values := node.Values()
	require.NotNil(t, values)
	require.Equal(t, 0, len(values))

	// Test Close method
	node.Close(context.Background())
}
