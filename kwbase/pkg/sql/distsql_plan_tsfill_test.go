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

	"gitee.com/kwbasedb/kwbase/pkg/config/zonepb"
	"gitee.com/kwbasedb/kwbase/pkg/gossip"
	"gitee.com/kwbasedb/kwbase/pkg/roachpb"
	"gitee.com/kwbasedb/kwbase/pkg/sql/execinfra"
	"gitee.com/kwbasedb/kwbase/pkg/sql/execinfrapb"
	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgcode"
	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgerror"
	"gitee.com/kwbasedb/kwbase/pkg/sql/physicalplan"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sem/tree"
	"gitee.com/kwbasedb/kwbase/pkg/sql/types"
	"gitee.com/kwbasedb/kwbase/pkg/util/leaktest"
	"gitee.com/kwbasedb/kwbase/pkg/util/metric"
	"gitee.com/kwbasedb/kwbase/pkg/util/stop"
	"github.com/stretchr/testify/require"
)

func TestTSFillPhysicalPartitioning(t *testing.T) {
	defer leaktest.AfterTest(t)()
	stopper := stop.NewStopper()
	defer stopper.Stop(context.Background())
	g := gossip.NewTest(1, nil, nil, stopper, metric.NewRegistry(), zonepb.DefaultZoneConfigRef())
	qdb := &DistSQLPlanner{nodeDesc: roachpb.NodeDescriptor{NodeID: 1}, planVersion: execinfra.Version, gossip: g}
	for node := roachpb.NodeID(2); node <= 3; node++ {
		require.NoError(t, g.AddInfoProto(gossip.MakeDistSQLNodeVersionKey(node), &execinfrapb.DistSQLVersionGossipInfo{Version: execinfra.Version, MinAcceptedVersion: execinfra.MinAcceptedVersion}, 0))
		require.NoError(t, g.AddInfoProto(gossip.MakeDistSQLDrainingKey(node), &execinfrapb.DistSQLDrainingInfo{}, 0))
	}
	for _, method := range []tree.FillType{tree.PreviousFill, tree.NextFill, tree.CloserFill, tree.LinearFill, tree.ExactFill} {
		t.Run(tree.GetFillTypeString(method), func(t *testing.T) {
			p := PhysicalPlan{PlanToStreamColMap: []int{0, 1, 2}}
			p.ResultTypes = []types.T{*types.Timestamp, *types.Int, *types.Int}
			for _, node := range []roachpb.NodeID{2, 3} {
				idx := p.AddProcessor(physicalplan.Processor{Node: node, Spec: execinfrapb.ProcessorSpec{Core: execinfrapb.ProcessorCoreUnion{Noop: &execinfrapb.NoopCoreSpec{}}, Output: []execinfrapb.OutputRouterSpec{{Type: execinfrapb.OutputRouterSpec_PASS_THROUGH}}}})
				p.ResultRouters = append(p.ResultRouters, idx)
			}
			original := append([]physicalplan.ProcessorIdx(nil), p.ResultRouters...)
			p.MergeOrdering = execinfrapb.Ordering{Columns: []execinfrapb.Ordering_Column{{ColIdx: 0}}}
			result, err := qdb.addTSFillStages(&PlanningCtx{}, p, &execinfrapb.TSFillSpec{Method: int32(method), HasTimeCol: true, TimeCol: 0, PartitionCols: []uint32{1}, Columns: []uint32{2}})
			require.NoError(t, err)
			require.Equal(t, []int{0, 1, 2, 3}, result.PlanToStreamColMap)
			require.Empty(t, result.MergeOrdering.Columns)
			for _, router := range result.ResultRouters {
				fill := result.Processors[router]
				require.NotNil(t, fill.Spec.Core.Tsfill)
				if method == tree.ExactFill {
					continue
				}
				var sortIdx physicalplan.ProcessorIdx
				found := false
				for _, stream := range result.Streams {
					if stream.DestProcessor == router {
						sortIdx = stream.SourceProcessor
						found = true
					}
				}
				require.True(t, found)
				sorter := result.Processors[sortIdx]
				require.Equal(t, fill.Node, sorter.Node)
				require.NotNil(t, sorter.Spec.Core.Sorter)
				require.Equal(t, execinfrapb.InputSyncSpec_UNORDERED, sorter.Spec.Input[0].Type)
				order := sorter.Spec.Core.Sorter.OutputOrdering.Columns
				require.Equal(t, uint32(1), order[0].ColIdx)
				require.Equal(t, uint32(0), order[1].ColIdx)
				want := execinfrapb.Ordering_Column_ASC
				if method == tree.NextFill {
					want = execinfrapb.Ordering_Column_DESC
				}
				require.Equal(t, want, order[1].Direction)
			}
			if method != tree.ExactFill {
				for _, idx := range original {
					require.Equal(t, execinfrapb.OutputRouterSpec_BY_HASH, result.Processors[idx].Spec.Output[0].Type)
					require.Equal(t, []uint32{1}, result.Processors[idx].Spec.Output[0].HashColumns)
				}
			}
		})
	}
	// Version-incompatible and draining nodes cannot receive new processors.
	require.NoError(t, g.AddInfoProto(gossip.MakeDistSQLNodeVersionKey(2), &execinfrapb.DistSQLVersionGossipInfo{Version: execinfra.Version + 1, MinAcceptedVersion: execinfra.Version + 1}, 0))
	require.NoError(t, g.AddInfoProto(gossip.MakeDistSQLDrainingKey(3), &execinfrapb.DistSQLDrainingInfo{Draining: true}, 0))
	require.False(t, qdb.canRunTSFill(2))
	require.False(t, qdb.canRunTSFill(3))
	require.False(t, qdb.canRunTSFill(4))
}

func TestTSFillGatewayFallback(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, tc := range []struct {
		name            string
		routers         []roachpb.NodeID
		draining        bool
		missingGossip   bool
		incompatible    bool
		local           bool
		gatewayDraining bool
		hasTime         bool
		rowwiseOnly     bool
		wantNodes       []roachpb.NodeID
	}{
		{name: "available-node", routers: []roachpb.NodeID{2}, wantNodes: []roachpb.NodeID{2}},
		{name: "available-nodes", routers: []roachpb.NodeID{2, 3}, wantNodes: []roachpb.NodeID{2, 3}},
		{name: "draining-node", routers: []roachpb.NodeID{2}, draining: true, wantNodes: []roachpb.NodeID{1}},
		{name: "missing-gossip", routers: []roachpb.NodeID{2}, missingGossip: true, wantNodes: []roachpb.NodeID{1}},
		{name: "local-plan", routers: []roachpb.NodeID{2}, local: true, wantNodes: []roachpb.NodeID{1}},
		{name: "gateway-input", routers: []roachpb.NodeID{1}, wantNodes: []roachpb.NodeID{1}},
		{name: "unavailable-gateway", routers: []roachpb.NodeID{2}, missingGossip: true, gatewayDraining: true},
		{name: "draining-input", routers: []roachpb.NodeID{2, 3, 4}, draining: true, wantNodes: []roachpb.NodeID{3, 3, 4}},
		{name: "draining-input-with-draining-gateway", routers: []roachpb.NodeID{2, 3}, draining: true, gatewayDraining: true, wantNodes: []roachpb.NodeID{3, 3}},
		{name: "missing-gossip-with-draining-gateway", routers: []roachpb.NodeID{2, 3}, missingGossip: true, gatewayDraining: true, wantNodes: []roachpb.NodeID{3, 3}},
		{name: "incompatible-input-with-draining-gateway", routers: []roachpb.NodeID{2, 3}, incompatible: true, gatewayDraining: true, wantNodes: []roachpb.NodeID{3, 3}},
		{name: "draining-gateway-input", routers: []roachpb.NodeID{1, 3}, gatewayDraining: true, wantNodes: []roachpb.NodeID{3, 3}},
		{name: "multiple-unavailable-streams", routers: []roachpb.NodeID{2, 2, 3, 4}, draining: true, gatewayDraining: true, wantNodes: []roachpb.NodeID{3, 4, 3, 4}},
		{name: "local-plan-with-draining-gateway", routers: []roachpb.NodeID{2, 3}, local: true, gatewayDraining: true},
		{name: "rowwise-time-column-with-draining-gateway", routers: []roachpb.NodeID{2, 3, 4}, draining: true, gatewayDraining: true, hasTime: true, rowwiseOnly: true, wantNodes: []roachpb.NodeID{3, 3, 4}},
		{name: "directional-available-nodes", routers: []roachpb.NodeID{2, 3}, hasTime: true, wantNodes: []roachpb.NodeID{2, 3}},
		{name: "directional-draining-input-multiple-destinations", routers: []roachpb.NodeID{2, 3, 4}, draining: true, hasTime: true, wantNodes: []roachpb.NodeID{3, 4}},
		{name: "directional-draining-input", routers: []roachpb.NodeID{2, 3}, draining: true, hasTime: true, wantNodes: []roachpb.NodeID{3}},
		{name: "directional-missing-gossip", routers: []roachpb.NodeID{2, 3}, missingGossip: true, hasTime: true, wantNodes: []roachpb.NodeID{3}},
		{name: "directional-local-plan", routers: []roachpb.NodeID{2, 3}, local: true, hasTime: true, wantNodes: []roachpb.NodeID{1}},
		{name: "directional-unavailable-gateway", routers: []roachpb.NodeID{2}, missingGossip: true, gatewayDraining: true, hasTime: true},
		{name: "directional-available-node-with-draining-gateway", routers: []roachpb.NodeID{2}, gatewayDraining: true, hasTime: true, wantNodes: []roachpb.NodeID{2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stopper := stop.NewStopper()
			defer stopper.Stop(context.Background())
			g := gossip.NewTest(1, nil, nil, stopper, metric.NewRegistry(), zonepb.DefaultZoneConfigRef())
			qdb := &DistSQLPlanner{nodeDesc: roachpb.NodeDescriptor{NodeID: 1}, planVersion: execinfra.Version, gossip: g}
			if !tc.missingGossip {
				version := execinfrapb.DistSQLVersionGossipInfo{Version: execinfra.Version, MinAcceptedVersion: execinfra.MinAcceptedVersion}
				if tc.incompatible {
					version.Version, version.MinAcceptedVersion = execinfra.Version+1, execinfra.Version+1
				}
				require.NoError(t, g.AddInfoProto(gossip.MakeDistSQLNodeVersionKey(2), &version, 0))
				require.NoError(t, g.AddInfoProto(gossip.MakeDistSQLDrainingKey(2), &execinfrapb.DistSQLDrainingInfo{Draining: tc.draining}, 0))
			}
			for _, node := range []roachpb.NodeID{3, 4} {
				require.NoError(t, g.AddInfoProto(gossip.MakeDistSQLNodeVersionKey(node), &execinfrapb.DistSQLVersionGossipInfo{Version: execinfra.Version, MinAcceptedVersion: execinfra.MinAcceptedVersion}, 0))
				require.NoError(t, g.AddInfoProto(gossip.MakeDistSQLDrainingKey(node), &execinfrapb.DistSQLDrainingInfo{}, 0))
			}
			require.NoError(t, g.AddInfoProto(gossip.MakeDistSQLDrainingKey(1), &execinfrapb.DistSQLDrainingInfo{Draining: tc.gatewayDraining}, 0))
			for _, method := range []tree.FillType{tree.ExactFill, tree.ConstantFill, tree.PreviousFill, tree.NextFill, tree.CloserFill, tree.LinearFill} {
				rowwise := method == tree.ExactFill || method == tree.ConstantFill
				if tc.rowwiseOnly && !rowwise || tc.hasTime && !tc.rowwiseOnly && rowwise {
					continue
				}
				directional := tc.hasTime && !rowwise
				t.Run(tree.GetFillTypeString(method), func(t *testing.T) {
					p := PhysicalPlan{PlanToStreamColMap: []int{0, 1, 2}}
					p.ResultTypes = []types.T{*types.Timestamp, *types.Int, *types.Int}
					p.MergeOrdering = execinfrapb.Ordering{Columns: []execinfrapb.Ordering_Column{{ColIdx: 0}}}
					for _, node := range tc.routers {
						idx := p.AddProcessor(physicalplan.Processor{Node: node, Spec: execinfrapb.ProcessorSpec{
							Core:   execinfrapb.ProcessorCoreUnion{Noop: &execinfrapb.NoopCoreSpec{}},
							Output: []execinfrapb.OutputRouterSpec{{Type: execinfrapb.OutputRouterSpec_PASS_THROUGH}},
						}})
						p.ResultRouters = append(p.ResultRouters, idx)
					}
					original := append([]physicalplan.ProcessorIdx(nil), p.ResultRouters...)
					spec := &execinfrapb.TSFillSpec{Method: int32(method), Aggregate: true, Columns: []uint32{2}}
					if tc.hasTime {
						spec.HasTimeCol = true
						spec.TimeCol = 0
						spec.PartitionCols = []uint32{1}
					}
					result, err := qdb.addTSFillStages(&PlanningCtx{isLocal: tc.local}, p, spec)
					if tc.wantNodes == nil {
						require.Error(t, err)
						require.Equal(t, pgcode.FeatureNotSupported, pgerror.GetPGCode(err))
						return
					}
					require.NoError(t, err)
					require.Equal(t, []int{0, 1, 2, 3}, result.PlanToStreamColMap)
					require.Empty(t, result.MergeOrdering.Columns)
					var nodes []roachpb.NodeID
					for _, router := range result.ResultRouters {
						fill := result.Processors[router]
						require.NotNil(t, fill.Spec.Core.Tsfill)
						require.True(t, qdb.canRunTSFill(fill.Node))
						nodes = append(nodes, fill.Node)
						if directional {
							var sortIdx physicalplan.ProcessorIdx
							found := false
							for _, stream := range result.Streams {
								if stream.DestProcessor == router {
									sortIdx, found = stream.SourceProcessor, true
								}
							}
							require.True(t, found)
							sorter := result.Processors[sortIdx]
							require.Equal(t, fill.Node, sorter.Node)
							require.NotNil(t, sorter.Spec.Core.Sorter)
							direction := execinfrapb.Ordering_Column_ASC
							if method == tree.NextFill {
								direction = execinfrapb.Ordering_Column_DESC
							}
							require.Equal(t, []execinfrapb.Ordering_Column{
								{ColIdx: 1, Direction: execinfrapb.Ordering_Column_ASC},
								{ColIdx: 0, Direction: direction},
							}, sorter.Spec.Core.Sorter.OutputOrdering.Columns)
							// Every receiver must get its partition's rows from all sources,
							// including draining sources that cannot receive new processors.
							var sources []physicalplan.ProcessorIdx
							for _, stream := range result.Streams {
								if stream.DestProcessor == sortIdx {
									sources = append(sources, stream.SourceProcessor)
								}
							}
							require.ElementsMatch(t, original, sources)
						}
					}
					require.Equal(t, tc.wantNodes, nodes)
					if !directional {
						var sources []physicalplan.ProcessorIdx
						for _, stream := range result.Streams {
							sources = append(sources, stream.SourceProcessor)
							source := result.Processors[stream.SourceProcessor]
							fill := result.Processors[stream.DestProcessor]
							require.NotNil(t, fill.Spec.Core.Tsfill)
							require.Equal(t, execinfrapb.OutputRouterSpec_PASS_THROUGH, source.Spec.Output[0].Type)
							if !tc.local && qdb.canRunTSFill(source.Node) {
								require.Equal(t, source.Node, fill.Node, "available inputs must keep their local fill processor")
							}
						}
						// Every input must be consumed exactly once, including multiple
						// streams from the same unavailable node.
						require.ElementsMatch(t, original, sources)
						for _, proc := range result.Processors {
							require.Nil(t, proc.Spec.Core.Sorter)
						}
					}
					if directional && len(nodes) > 1 {
						for _, source := range original {
							router := result.Processors[source].Spec.Output[0]
							require.Equal(t, execinfrapb.OutputRouterSpec_BY_HASH, router.Type)
							require.Equal(t, spec.PartitionCols, router.HashColumns)
						}
					}
					// Dropping original and helper columns must happen on the fill
					// processors, before their output crosses any following stream.
					result.AddProjection([]uint32{3})
					require.Equal(t, []types.T{*types.Int}, result.ResultTypes)
					for _, router := range result.ResultRouters {
						fill := result.Processors[router]
						require.NotNil(t, fill.Spec.Core.Tsfill)
						require.True(t, fill.Spec.Post.Projection)
						require.Equal(t, []uint32{3}, fill.Spec.Post.OutputColumns)
					}
				})
			}
		})
	}
}
