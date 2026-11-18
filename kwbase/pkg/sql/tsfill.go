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

	"gitee.com/kwbasedb/kwbase/pkg/sql/opt/exec"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sem/tree"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sqlbase"
	"gitee.com/kwbasedb/kwbase/pkg/util/mon"
)

// tsFillNode is executed by a Go row processor after filtering and aggregation.
type tsFillNode struct {
	// PayloadAccount tracks CONSTANT payload bytes until the logical plan closes.
	PayloadAccount *mon.BoundAccount
	// Source is the input plan node.
	source planNode
	// Columns is the output schema: the input columns followed by one column
	// per fill target.
	columns sqlbase.ResultColumns
	// Info carries fill method, column ordinals, and the constant expression.
	Info exec.TSFillInfo
}

// StartExec panics because tsFillNode runs inside a DistSQL flow.
func (n *tsFillNode) startExec(runParams) error { panic("TSFill requires a flow") }

// Next panics because tsFillNode runs inside a DistSQL flow.
func (n *tsFillNode) Next(runParams) (bool, error) { panic("TSFill requires a flow") }

// Values panics because tsFillNode runs inside a DistSQL flow.
func (n *tsFillNode) Values() tree.Datums { panic("TSFill requires a flow") }

// Close releases the source node and payload memory account.
func (n *tsFillNode) Close(ctx context.Context) {
	n.source.Close(ctx)
	if n.PayloadAccount != nil {
		n.PayloadAccount.Close(ctx)
		n.PayloadAccount = nil
	}
}
