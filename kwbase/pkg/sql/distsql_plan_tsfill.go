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
	"math"

	"gitee.com/kwbasedb/kwbase/pkg/gossip"
	"gitee.com/kwbasedb/kwbase/pkg/roachpb"
	"gitee.com/kwbasedb/kwbase/pkg/sql/execinfrapb"
	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgcode"
	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgerror"
	"gitee.com/kwbasedb/kwbase/pkg/sql/physicalplan"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sem/tree"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sqlbase"
	"gitee.com/kwbasedb/kwbase/pkg/sql/types"
)

// canRunTSFill reports whether node can execute a TSFill processor.
// The gateway is eligible without gossip unless it is marked draining.
// A remote node must advertise a compatible DistSQL version and must not be draining.
func (qdb *DistSQLPlanner) canRunTSFill(node roachpb.NodeID) bool {
	// The local binary supplies the processor even for local flows without gossip.
	if node == qdb.nodeDesc.NodeID {
		if qdb.gossip != nil {
			var d execinfrapb.DistSQLDrainingInfo
			err := qdb.gossip.GetInfoProto(gossip.MakeDistSQLDrainingKey(node), &d)
			if err == nil && d.Draining {
				return false
			}
		}
		return true
	}
	if qdb.gossip == nil || !qdb.nodeVersionIsCompatible(node, qdb.planVersion) {
		return false
	}
	var d execinfrapb.DistSQLDrainingInfo
	err := qdb.gossip.GetInfoProto(gossip.MakeDistSQLDrainingKey(node), &d)
	return err == nil && !d.Draining
}

// createPlanForTSFill plans the input, encodes any CONSTANT payload, and
// appends the TSFill stage. Column ordinals are translated through the
// input's plan-to-stream map.
func (qdb *DistSQLPlanner) createPlanForTSFill(
	ctx *PlanningCtx, n *tsFillNode,
) (PhysicalPlan, error) {
	plan, err := qdb.createPlanForNode(ctx, n.source)
	if err != nil {
		return PhysicalPlan{}, err
	}
	spec := &execinfrapb.TSFillSpec{
		Method:        int32(n.Info.Method),
		Aggregate:     n.Info.Aggregate,
		HasTimeCol:    n.Info.HasTimeCol,
		BeforeRangeMs: n.Info.BeforeRangeMillis,
		AfterRangeMs:  n.Info.AfterRangeMillis,
	}
	for _, c := range n.Info.PartitionCols {
		spec.PartitionCols = append(spec.PartitionCols, uint32(plan.PlanToStreamColMap[c]))
	}
	if spec.HasTimeCol {
		spec.TimeCol = uint32(plan.PlanToStreamColMap[n.Info.TimeCol])
	}
	for _, c := range n.Info.Columns {
		spec.Columns = append(spec.Columns, uint32(plan.PlanToStreamColMap[c]))
	}
	if n.Info.Constant != nil {
		if n.PayloadAccount != nil {
			n.PayloadAccount.Close(ctx.EvalContext().Ctx())
		}
		account := ctx.EvalContext().Mon.MakeBoundAccount()
		n.PayloadAccount = &account
		success := false
		defer func() {
			if !success {
				account.Close(ctx.EvalContext().Ctx())
				n.PayloadAccount = nil
			}
		}()
		// Keep gateway payload ownership charged until the logical plan closes.
		fixed := int64(len(spec.Columns)+1) * 256
		if err := account.Grow(ctx.EvalContext().Ctx(), fixed); err != nil {
			return PhysicalPlan{}, err
		}
		value, err := n.Info.Constant.Eval(ctx.EvalContext())
		if err != nil {
			return PhysicalPlan{}, err
		}
		if err := account.Grow(ctx.EvalContext().Ctx(), int64(value.Size())*2); err != nil {
			return PhysicalPlan{}, err
		}
		source := n.Info.Constant.ResolvedType()
		// An untyped integer literal uses its smallest supported source width.
		if n.Info.UntypedInteger && source.Family() == types.IntFamily {
			v := int64(*value.(*tree.DInt))
			source = types.Int2
			if v < math.MinInt16 || v > math.MaxInt16 {
				source = types.Int4
			}
			if v < math.MinInt32 || v > math.MaxInt32 {
				source = types.Int
			}
		}
		var alloc sqlbase.DatumAlloc
		spec.Constant = &execinfrapb.TSFillConstant{SourceType: source}
		sourceDatum := sqlbase.DatumToEncDatum(source, value)
		spec.Constant.SourceValue, err = sourceDatum.Encode(
			source, &alloc, sqlbase.DatumEncoding_VALUE, nil,
		)
		if err != nil {
			return PhysicalPlan{}, err
		}
		for _, c := range spec.Columns {
			converted, ok := sqlbase.ConvertTSFillConstant(
				ctx.EvalContext(), source, value, &plan.ResultTypes[c],
			)
			var buf []byte
			if ok {
				ed := sqlbase.DatumToEncDatum(&plan.ResultTypes[c], converted)
				buf, err = ed.Encode(&plan.ResultTypes[c], &alloc, sqlbase.DatumEncoding_VALUE, nil)
				if err != nil {
					return PhysicalPlan{}, err
				}
			}
			payloadSize := int64(len(buf)) + int64(converted.Size())
			if err := account.Grow(ctx.EvalContext().Ctx(), payloadSize); err != nil {
				return PhysicalPlan{}, err
			}
			spec.Constant.TargetValues = append(spec.Constant.TargetValues, execinfrapb.TSFillConstantTarget{
				Column:  c,
				CanFill: ok,
				Value:   buf,
			})
		}
		success = true
	}
	if plan.ChildIsExecInTSEngine() {
		plan.AddNoopToTsProcessors(qdb.nodeDesc.NodeID, ctx.isLocal, false)
	}
	return qdb.addTSFillStages(ctx, plan, spec)
}

// addTSFillStages establishes complete partitions and a receiving sorter before
// any directional fill. Existing scan ordering is deliberately discarded.
func (qdb *DistSQLPlanner) addTSFillStages(
	ctx *PlanningCtx, plan PhysicalPlan, spec *execinfrapb.TSFillSpec,
) (PhysicalPlan, error) {
	directional := spec.HasTimeCol &&
		spec.Method >= int32(tree.PreviousFill) &&
		spec.Method <= int32(tree.LinearFill)
	nodes := getNodesOfRouters(plan.ResultRouters, plan.Processors)
	eligible := make([]roachpb.NodeID, 0, len(nodes))
	// Only receivers need to be available for a new TSFill stage.
	for _, node := range nodes {
		if qdb.canRunTSFill(node) {
			eligible = append(eligible, node)
		}
	}
	gatewayFallback := ctx.isLocal || len(eligible) == 0
	if gatewayFallback {
		if !qdb.canRunTSFill(qdb.nodeDesc.NodeID) {
			return PhysicalPlan{}, pgerror.New(
				pgcode.FeatureNotSupported, "no available TSFill processor destination",
			)
		}
		eligible = []roachpb.NodeID{qdb.nodeDesc.NodeID}
	}
	outputTypes := append([]types.T(nil), plan.ResultTypes...)
	originalMap := append([]int(nil), plan.PlanToStreamColMap...)
	for _, c := range spec.Columns {
		outputTypes = append(outputTypes, plan.ResultTypes[c])
	}
	if directional {
		ordering := execinfrapb.Ordering{}
		for _, c := range spec.PartitionCols {
			ordering.Columns = append(ordering.Columns, execinfrapb.Ordering_Column{
				ColIdx:    c,
				Direction: execinfrapb.Ordering_Column_ASC,
			})
		}
		dir := execinfrapb.Ordering_Column_ASC
		if spec.Method == int32(tree.NextFill) {
			dir = execinfrapb.Ordering_Column_DESC
		}
		ordering.Columns = append(ordering.Columns, execinfrapb.Ordering_Column{
			ColIdx:    spec.TimeCol,
			Direction: dir,
		})
		sorter := execinfrapb.ProcessorCoreUnion{
			Sorter: &execinfrapb.SorterSpec{OutputOrdering: ordering},
		}
		// A hash exchange destroys scanning order. Every receiver sorts its complete
		// partition input, even when individual scan streams happened to be ordered.
		plan.SetMergeOrdering(execinfrapb.Ordering{})
		if len(spec.PartitionCols) == 0 || len(eligible) == 1 {
			plan.AddSingleGroupStage(
				eligible[0], sorter, execinfrapb.PostProcessSpec{}, plan.ResultTypes,
			)
		} else {
			previous := plan.ResultRouters
			for _, r := range previous {
				plan.Processors[r].Spec.Output[0] = execinfrapb.OutputRouterSpec{
					Type:        execinfrapb.OutputRouterSpec_BY_HASH,
					HashColumns: spec.PartitionCols,
				}
			}
			plan.ResultRouters = nil
			stage := plan.NewStageID()
			for bucket, node := range eligible {
				receiver := physicalplan.Processor{
					Node: node,
					Spec: execinfrapb.ProcessorSpec{
						Input: []execinfrapb.InputSyncSpec{{
							Type:        execinfrapb.InputSyncSpec_UNORDERED,
							ColumnTypes: plan.ResultTypes,
						}},
						Core: sorter,
						Output: []execinfrapb.OutputRouterSpec{{
							Type: execinfrapb.OutputRouterSpec_PASS_THROUGH,
						}},
						StageID: stage,
					},
				}
				idx := plan.AddProcessor(receiver)
				for _, r := range previous {
					plan.Streams = append(plan.Streams, physicalplan.Stream{
						SourceProcessor:  r,
						SourceRouterSlot: bucket,
						DestProcessor:    idx,
						DestInput:        0,
					})
				}
				plan.ResultRouters = append(plan.ResultRouters, idx)
			}
		}
		plan.AddNoGroupingStage(
			execinfrapb.ProcessorCoreUnion{Tsfill: spec},
			execinfrapb.PostProcessSpec{},
			outputTypes,
			execinfrapb.Ordering{},
		)
	} else {
		if gatewayFallback {
			plan.AddSingleGroupStage(
				eligible[0],
				execinfrapb.ProcessorCoreUnion{Tsfill: spec},
				execinfrapb.PostProcessSpec{},
				outputTypes,
			)
		} else {
			plan.AddNoGroupingStage(
				execinfrapb.ProcessorCoreUnion{Tsfill: spec},
				execinfrapb.PostProcessSpec{},
				outputTypes,
				execinfrapb.Ordering{},
			)
			if len(eligible) != len(nodes) {
				available := make(map[roachpb.NodeID]bool, len(eligible))
				for _, node := range eligible {
					available[node] = true
				}
				// These fills are row-independent. Keep healthy inputs local and
				// distribute only the unavailable inputs among eligible receivers.
				next := 0
				for _, router := range plan.ResultRouters {
					fill := &plan.Processors[router]
					if !available[fill.Node] {
						fill.Node = eligible[next%len(eligible)]
						next++
					}
				}
			}
		}
	}
	plan.PlanToStreamColMap = originalMap
	for i := range spec.Columns {
		plan.PlanToStreamColMap = append(
			plan.PlanToStreamColMap, len(outputTypes)-len(spec.Columns)+i,
		)
	}
	plan.SetMergeOrdering(execinfrapb.Ordering{})
	return plan, nil
}
