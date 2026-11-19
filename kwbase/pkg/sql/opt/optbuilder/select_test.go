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
	"context"
	"fmt"
	"strings"
	"testing"

	"gitee.com/kwbasedb/kwbase/pkg/settings/cluster"
	"gitee.com/kwbasedb/kwbase/pkg/sql/opt"
	"gitee.com/kwbasedb/kwbase/pkg/sql/opt/cat"
	"gitee.com/kwbasedb/kwbase/pkg/sql/opt/memo"
	"gitee.com/kwbasedb/kwbase/pkg/sql/opt/testutils/testcat"
	"gitee.com/kwbasedb/kwbase/pkg/sql/opt/xform"
	"gitee.com/kwbasedb/kwbase/pkg/sql/parser"
	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgcode"
	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgerror"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sem/tree"
	"gitee.com/kwbasedb/kwbase/pkg/sql/types"
	"gitee.com/kwbasedb/kwbase/pkg/testutils"
	"gitee.com/kwbasedb/kwbase/pkg/util/leaktest"
	"github.com/stretchr/testify/require"
)

//func TestBuildTimeSeriesStmt(t *testing.T) {
//	defer func() {
//		if r := recover(); r != nil {
//			// This code allows us to propagate errors without adding lots of checks
//			// for `if err != nil` throughout the construction code. This is only
//			// possible because the code does not update shared state and does not
//			// manipulate locks.
//			if ok, e := errorutil.ShouldCatch(r); ok {
//				if e != nil && !strings.Contains(e.Error(), "Cross group queries are not allowed temporarily") {
//					t.Fatalf("%s", e)
//				}
//			} else {
//				panic(r)
//			}
//		}
//	}()
//	defer leaktest.AfterTest(t)()
//
//	testCases := []struct {
//		in      string
//		inscope *scope
//	}{
//		{"select * unionfrom t1.p1.d1", &scope{}},
//		{"select e1.* unionfrom t1.p1.d1", &scope{}},
//		{"select e1.value+e2.value unionfrom t1.p1.d1", &scope{}},
//		{"select * unionfrom t1.*.d1 satisfying device.color='red' and portal.size='10' or 'blue'=device.color and portal.size='20' or device.color='green'", &scope{}},
//		{"select e1.value,e3.value unionfrom t1.p1.d1", &scope{}},
//		{"select * unionfrom t1.p1.d1", &scope{}},
//		{"explain select time_bucket(e1.timestamp, '100s') as bucket, count(e1.value) unionfrom t1.p1.d1 group by bucket", &scope{}},
//		{"explain select time_bucket(e1.timestamp, '3600s') as bucket, count(e1.value) unionfrom t1.p1.d1 group by bucket", &scope{}},
//		{"explain select time_bucket(e1.timestamp, '3600s') as bucket, count(e1.value), count(e1.value)*sum(e2.value) unionfrom t1.p1.d1 group by bucket", &scope{}},
//		{"explain select time_bucket(e1.timestamp, '3600s') as bucket, count(e1.value), count(e1.value)*sum(e2.value), max(e1.value) unionfrom t1.p1.d1 group by bucket", &scope{}},
//	}
//	for i, tc := range testCases {
//		stmt, err := parser.ParseOne(fmt.Sprintf("%s", tc.in))
//		if err != nil {
//			t.Fatalf("%s can not parse", tc.in)
//		}
//		b := New(context.Background(), &tree.SemaContext{}, &tree.EvalContext{}, nil, &norm.Factory{}, stmt.AST)
//		b.evalCtx.SessionData = &sessiondata.SessionData{}
//		b.factory.Init(b.evalCtx, nil)
//		sel := stmt.AST.(*tree.Select)
//		s := sel.Select.(*tree.SelectClause)
//		if i == 3 {
//			tc.inscope = newScope()
//			_, tc.inscope.deviceList = tc.inscope.filterDeviceByExpr(s.From.Satisfy, &tc.inscope.deviceList)
//			if len(tc.inscope.deviceList) != 4 {
//				t.Fatalf("expected device count:%v, got: %v ", 4, len(tc.inscope.deviceList))
//			}
//			continue
//		}
//		if i < 3 {
//			tc.inscope = consturctScope(b)
//		} else {
//			tc.inscope = newEndpointGroupScope(b)
//		}
//		tc.inscope.builder = b
//		tc.inscope.physType = tree.TS
//		b.buildTimeSeriesStmt(s, nil, &scope{}, tc.inscope)
//	}
//}
//
//func consturctScope(b *Builder) *scope {
//	outScope := &scope{}
//	device := sqlbase.DeviceDesc{
//		DeviceName: "d1",
//		DeviceID:   1,
//		PortalID:   2,
//		Endpoints: map[uint64]sqlbase.EndpointGroup{
//			1: {
//				{
//					Name:        "e1",
//					EID:         1,
//					KObjTableID: 2,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {2, *types.Int},
//						"valid":     {3, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//				{
//					Name:        "e2",
//					EID:         2,
//					KObjTableID: 2,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {4, *types.Int},
//						"valid":     {5, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//			},
//		},
//		ZCols: []sqlbase.KWDBKColumn{
//			{
//				KObjectTableId: 2,
//				EndpointId:     0,
//				KColumnId:      1,
//				Name:           "timestamp",
//				SqlType:        *types.Timestamp,
//			},
//			{
//				KObjectTableId: 2,
//				EndpointId:     1,
//				KColumnId:      2,
//				Name:           "value",
//				SqlType:        *types.Int,
//			},
//			{
//				KObjectTableId: 2,
//				EndpointId:     1,
//				KColumnId:      2,
//				Name:           "valid",
//				SqlType:        *types.Bool,
//			},
//			{
//				KObjectTableId: 2,
//				EndpointId:     2,
//				KColumnId:      4,
//				Name:           "value",
//				SqlType:        *types.Int,
//			},
//			{
//				KObjectTableId: 2,
//				EndpointId:     2,
//				KColumnId:      5,
//				Name:           "valid",
//				SqlType:        *types.Bool,
//			},
//		},
//	}
//	tableName := tree.MakeDeviceName("t1", "p1", "d1")
//	tabMeta := b.addTable(&device, &tableName)
//	endpCount := len(device.Endpoints[1])
//	var endpIDs opt.ColSet
//
//	es := device.Endpoints[1]
//	for i := 0; i < endpCount; i++ {
//		endpoint := es[i]
//		colID := opt.ColumnID(endpoint.EID)
//		for _, col := range endpoint.ZColMap {
//			endpIDs.Add(opt.ColumnID(col.ID))
//		}
//		name := tree.Name(endpoint.Name)
//		// build scopecolumn based on endpoint information and store it in scope.cols
//		outScope.cols = append(outScope.cols, scopeColumn{
//			id:         colID,
//			name:       name,
//			table:      tableName,
//			typ:        &endpoint.Datatype,
//			kColMap:    endpoint.ZColMap,
//			kColsName:  endpoint.ZCols,
//			attributes: endpoint.Attributes,
//		})
//	}
//	outScope.deviceList = []sqlbase.DeviceInfo{
//		{
//			SearchPath: [2]string{"t1", "p1"},
//			Device:     &device,
//		},
//	}
//	private := memo.ScanPrivate{Table: tabMeta.MetaID, Cols: endpIDs}
//	outScope.expr = b.factory.ConstructScan(&private)
//	return outScope
//}
//
//func newScope() *scope {
//	outScope := &scope{}
//	device := sqlbase.DeviceDesc{
//		DeviceName: "d1",
//		Endpoints: map[uint64]sqlbase.EndpointGroup{
//			1: {
//				{
//					Name:        "e1",
//					EID:         1,
//					KObjTableID: 2,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {2, *types.Int},
//						"valid":     {3, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//				{
//					Name:        "e2",
//					EID:         2,
//					KObjTableID: 2,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {4, *types.Int},
//						"valid":     {5, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//			},
//		},
//		Attributes:       map[string]string{},
//		PortalAttributes: map[string]string{},
//	}
//	device.Attributes["color"] = "red"
//	device.PortalAttributes["size"] = "10"
//	outScope.deviceList = append(outScope.deviceList, sqlbase.DeviceInfo{
//		SearchPath: [2]string{"t1", "p1"},
//		Device:     &device,
//	},
//	)
//
//	device1 := sqlbase.DeviceDesc{
//		DeviceName: "d1",
//		Endpoints: map[uint64]sqlbase.EndpointGroup{
//			1: {
//				{
//					Name:        "e1",
//					EID:         1,
//					KObjTableID: 2,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {2, *types.Int},
//						"valid":     {3, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//				{
//					Name:        "e2",
//					EID:         2,
//					KObjTableID: 2,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {4, *types.Int},
//						"valid":     {5, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//			},
//		},
//		Attributes:       map[string]string{},
//		PortalAttributes: map[string]string{},
//	}
//	device1.Attributes["color"] = "blue"
//	device1.PortalAttributes["size"] = "20"
//	outScope.deviceList = append(outScope.deviceList, sqlbase.DeviceInfo{
//		SearchPath: [2]string{"t1", "p2"},
//		Device:     &device1,
//	},
//	)
//
//	device2 := sqlbase.DeviceDesc{
//		DeviceName: "d1",
//		Endpoints: map[uint64]sqlbase.EndpointGroup{
//			1: {
//				{
//					Name:        "e1",
//					EID:         1,
//					KObjTableID: 2,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {2, *types.Int},
//						"valid":     {3, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//				{
//					Name:        "e2",
//					EID:         2,
//					KObjTableID: 2,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {4, *types.Int},
//						"valid":     {5, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//			},
//		},
//		Attributes:       map[string]string{},
//		PortalAttributes: map[string]string{},
//	}
//	device2.Attributes["color"] = "green"
//	device2.PortalAttributes["size"] = "30"
//	outScope.deviceList = append(outScope.deviceList, sqlbase.DeviceInfo{
//		SearchPath: [2]string{"t1", "p3"},
//		Device:     &device2,
//	},
//	)
//
//	device3 := sqlbase.DeviceDesc{
//		DeviceName: "d1",
//		Endpoints: map[uint64]sqlbase.EndpointGroup{
//			1: {
//				{
//					Name:        "e1",
//					EID:         1,
//					KObjTableID: 2,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {2, *types.Int},
//						"valid":     {3, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//				{
//					Name:        "e2",
//					EID:         2,
//					KObjTableID: 2,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {4, *types.Int},
//						"valid":     {5, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//			},
//		},
//		Attributes:       map[string]string{},
//		PortalAttributes: map[string]string{},
//	}
//	device3.Attributes["color"] = "green"
//	device3.PortalAttributes["size"] = "40"
//	outScope.deviceList = append(outScope.deviceList, sqlbase.DeviceInfo{
//		SearchPath: [2]string{"t1", "p4"},
//		Device:     &device3,
//	},
//	)
//
//	return outScope
//}
//
//func newEndpointGroupScope(b *Builder) *scope {
//	outScope := &scope{}
//	device := sqlbase.DeviceDesc{
//		DeviceName: "d1",
//		Endpoints: map[uint64]sqlbase.EndpointGroup{
//			1: {
//				{
//					Name:        "e1",
//					EID:         1,
//					KObjTableID: 1,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {2, *types.Int},
//						"valid":     {3, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//				{
//					Name:        "e2",
//					EID:         2,
//					KObjTableID: 1,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {4, *types.Int},
//						"valid":     {5, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//			},
//			2: {
//				{
//					Name:        "e3",
//					EID:         3,
//					KObjTableID: 2,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {2, *types.Int},
//						"valid":     {3, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//				{
//					Name:        "e4",
//					EID:         4,
//					KObjTableID: 2,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {4, *types.Int},
//						"valid":     {5, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//			},
//		},
//		ZCols: []sqlbase.KWDBKColumn{
//			{
//				KObjectTableId: 1,
//				EndpointId:     1,
//				KColumnId:      1,
//				Name:           "timestamp",
//				SqlType:        *types.Timestamp,
//			},
//			{
//				KObjectTableId: 1,
//				EndpointId:     1,
//				KColumnId:      2,
//				Name:           "value",
//				SqlType:        *types.Int,
//			},
//			{
//				KObjectTableId: 1,
//				EndpointId:     1,
//				KColumnId:      2,
//				Name:           "valid",
//				SqlType:        *types.Bool,
//			},
//			{
//				KObjectTableId: 1,
//				EndpointId:     2,
//				KColumnId:      4,
//				Name:           "value",
//				SqlType:        *types.Int,
//			},
//			{
//				KObjectTableId: 1,
//				EndpointId:     2,
//				KColumnId:      5,
//				Name:           "valid",
//				SqlType:        *types.Bool,
//			},
//			{
//				KObjectTableId: 2,
//				EndpointId:     3,
//				KColumnId:      1,
//				Name:           "timestamp",
//				SqlType:        *types.Timestamp,
//			},
//			{
//				KObjectTableId: 2,
//				EndpointId:     3,
//				KColumnId:      2,
//				Name:           "value",
//				SqlType:        *types.Int,
//			},
//			{
//				KObjectTableId: 2,
//				EndpointId:     3,
//				KColumnId:      2,
//				Name:           "valid",
//				SqlType:        *types.Bool,
//			},
//			{
//				KObjectTableId: 2,
//				EndpointId:     4,
//				KColumnId:      4,
//				Name:           "value",
//				SqlType:        *types.Int,
//			},
//			{
//				KObjectTableId: 2,
//				EndpointId:     4,
//				KColumnId:      5,
//				Name:           "valid",
//				SqlType:        *types.Bool,
//			},
//		},
//	}
//	tableName := tree.MakeDeviceName("t1", "p1", "d1")
//	tabMeta := b.addTable(&device, &tableName)
//	endpCount := len(device.Endpoints[1])
//	var endpIDs opt.ColSet
//
//	for _, es := range device.Endpoints {
//		for i := 0; i < endpCount; i++ {
//			endpoint := es[i]
//			colID := opt.ColumnID(endpoint.EID)
//			for _, col := range endpoint.ZColMap {
//				endpIDs.Add(opt.ColumnID(col.ID))
//			}
//			name := tree.Name(endpoint.Name)
//			// build scopecolumn based on endpoint information and store it in scope.cols
//			outScope.cols = append(outScope.cols, scopeColumn{
//				id:             colID,
//				name:           name,
//				table:          tableName,
//				typ:            &endpoint.Datatype,
//				kColMap:        endpoint.ZColMap,
//				kColsName:      endpoint.ZCols,
//				attributes:     endpoint.Attributes,
//				kobjectTableID: endpoint.KObjTableID,
//			})
//		}
//	}
//	outScope.deviceList = []sqlbase.DeviceInfo{
//		{
//			SearchPath: [2]string{"t1", "p1"},
//			Device:     &device,
//		},
//	}
//	private := memo.ScanPrivate{Table: tabMeta.MetaID, Cols: endpIDs}
//	outScope.expr = b.factory.ConstructScan(&private)
//	return outScope
//}

//func newEndpointGroupScope() *scope {
//	outScope := &scope{}
//	device := sqlbase.DeviceDesc{
//		DeviceName: "d1",
//		Endpoints: map[uint64][]sqlbase.ZobjTableDesc{
//			1: {
//				{
//					Name:        "e1",
//					EndpointInfos:         1,
//					KObjTableID: 1,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {2, *types.Int},
//						"valid":     {3, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//				{
//					Name:        "e2",
//					EndpointInfos:         2,
//					KObjTableID: 1,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {4, *types.Int},
//						"valid":     {5, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//			},
//			2: {
//				{
//					Name:        "e3",
//					EndpointInfos:         3,
//					KObjTableID: 2,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {2, *types.Int},
//						"valid":     {3, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//				{
//					Name:        "e4",
//					EndpointInfos:         4,
//					KObjTableID: 2,
//					ZColMap: map[string]*sqlbase.ZColInfo{
//						"timestamp": {1, *types.Int},
//						"value":     {4, *types.Int},
//						"valid":     {5, *types.Int},
//					},
//					ZCols:    []string{"timestamp", "value", "valid"},
//					Datatype: *types.Int,
//				},
//			},
//		},
//		Attributes:       map[string]string{},
//		PortalAttributes: map[string]string{},
//	}
//	device.Attributes["color"] = "red"
//	device.PortalAttributes["size"] = "10"
//	outScope.deviceList = append(outScope.deviceList, sqlbase.DeviceInfo{
//		SearchPath: [2]string{"t1", "p1"},
//		Device:     &device,
//	},
//	)
//
//	return outScope
//}

func TestTSFillProcedureBinding(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, tc := range []struct {
		name, filter, code, pattern string
		local, legacy, dataColumn   bool
	}{
		{name: "range", filter: "device_id = measurement AND ts >= from_time AND ts <= to_time"},
		{name: "commuted", filter: "measurement = device_id AND from_time <= ts AND to_time >= ts"},
		{name: "between", filter: "device_id = measurement AND ts BETWEEN from_time AND to_time"},
		{name: "cast", filter: "device_id = CAST(measurement AS VARCHAR) AND ts BETWEEN CAST(from_time AS TIMESTAMPTZ) AND CAST(to_time AS TIMESTAMPTZ)"},
		{name: "cast-literal", filter: "device_id = CAST('d' AS VARCHAR) AND ts >= from_time"},
		{name: "cast-placeholder", filter: "device_id = CAST($1 AS VARCHAR) AND ts >= from_time"},
		{name: "cast-nested", filter: "device_id = CAST(CAST(measurement AS VARCHAR) AS VARCHAR) AND ts >= from_time"},
		{name: "in", filter: "device_id IN (measurement) AND ts >= from_time"},
		{name: "tuple", filter: "(device_id, v) = (measurement, 10) AND ts >= from_time", dataColumn: true},
		{name: "local", filter: "device_id = measurement AND ts BETWEEN from_time AND to_time", local: true},
		{name: "legacy-point", filter: "device_id = measurement AND ts = from_time", legacy: true},
		{name: "legacy-commuted-point", filter: "measurement = device_id AND from_time = ts", legacy: true},
		{name: "legacy-tag-in", filter: "device_id IN (measurement) AND ts = from_time", legacy: true},
		{name: "legacy-true", filter: "device_id = measurement AND ts = from_time AND TRUE", legacy: true},
		{name: "point-with-data-filter", filter: "device_id = measurement AND ts = from_time AND v = 10", dataColumn: true},
		{name: "singleton-time-in", filter: "device_id = measurement AND ts IN (from_time)"},
		{name: "singleton-time-range", filter: "device_id = measurement AND ts BETWEEN from_time AND from_time"},
		{name: "tag-ne", filter: "device_id != measurement AND ts = from_time"},
		{name: "tag-gt", filter: "device_id > measurement AND ts = from_time"},
		{name: "tag-ge", filter: "device_id >= measurement AND ts = from_time"},
		{name: "tag-lt", filter: "device_id < measurement AND ts = from_time"},
		{name: "tag-le", filter: "device_id <= measurement AND ts = from_time"},
		{name: "tag-not-in", filter: "device_id NOT IN (measurement) AND ts = from_time"},
		{name: "tag-distinct", filter: "device_id IS DISTINCT FROM measurement AND ts = from_time"},
		{name: "tag-not-distinct", filter: "device_id IS NOT DISTINCT FROM measurement AND ts = from_time"},
		{name: "point-with-null-test", filter: "device_id = measurement AND ts = from_time AND v IS NULL", dataColumn: true},
		{name: "point-with-or", filter: "device_id = measurement AND (ts = from_time OR ts = to_time)"},
		{name: "point-with-not", filter: "device_id = measurement AND NOT (ts = from_time)"},
		{name: "point-with-false", filter: "device_id = measurement AND ts = from_time AND FALSE"},
		{name: "point-with-invalid-operator", filter: "device_id LIKE measurement AND ts = from_time", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "point-with-tag-column-pair", filter: "device_id = measurement AND ts = from_time AND device_id = device_id", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "point-with-invalid-or", filter: "device_id = measurement AND ts = from_time AND (TRUE OR device_id LIKE measurement)", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "point-with-invalid-not", filter: "device_id = measurement AND ts = from_time AND NOT (device_id LIKE measurement)", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "point-with-computed-operand", filter: "device_id = measurement AND ts = from_time AND v + 1 > 0", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "column-pair", filter: "device_id = measurement AND ts >= from_time AND v = w", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "tuple-column-pair", filter: "(device_id, v) = (measurement, w) AND ts >= from_time", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "column-cast", filter: "device_id = measurement AND CAST(v AS FLOAT8) > 0", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "cast-subquery", filter: "device_id = CAST((SELECT 'a') AS VARCHAR) AND ts >= from_time", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "cast-function", filter: "device_id = CAST(lower('A') AS VARCHAR) AND ts >= from_time", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "cast-computed", filter: "device_id = CAST(measurement || 'x' AS VARCHAR) AND ts >= from_time", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "column-bound", filter: "device_id = measurement AND ts BETWEEN from_time AND ts", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "computed-parameter", filter: "device_id = coalesce(measurement, '') AND ts >= from_time", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "missing-tag", filter: "ts >= from_time AND ts <= to_time", code: pgcode.Syntax, pattern: "all primary tags"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			catalog := testcat.New()
			_, err := catalog.ExecuteDDL(`CREATE TABLE t (ts TIMESTAMPTZ NOT NULL, v INT8, w INT8) TAGS (device_id VARCHAR NOT NULL) PRIMARY TAGS(device_id)`)
			require.NoError(t, err)
			stmt, err := parser.ParseOne("SELECT ts, v, w FROM t WHERE " + tc.filter + " FILL(PREVIOUS)")
			require.NoError(t, err)
			semaCtx := tree.MakeSemaContext()
			require.NoError(t, semaCtx.Placeholders.Init(stmt.NumPlaceholders, nil))
			evalCtx := tree.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())
			defer evalCtx.Stop(context.Background())
			var optimizer xform.Optimizer
			optimizer.Init(&evalCtx, catalog)
			optimizer.DisableOptimizations()
			b := New(context.Background(), &semaCtx, &evalCtx, catalog, optimizer.Factory(), stmt.AST)
			b.insideObjectDef.SetFlags(InsideProcedureDef)
			inScope := b.allocScope()
			for _, param := range []struct {
				name string
				typ  *types.T
			}{{"from_time", types.TimestampTZ}, {"to_time", types.TimestampTZ}, {"measurement", types.String}} {
				b.buildDeclareVar(tree.DeclareVar{VarName: param.name, Typ: param.typ, IsParameter: !tc.local}, inScope)
			}
			sel := stmt.AST.(*tree.Select).Select.(*tree.SelectClause)
			from := b.buildFrom(sel.From, nil, inScope)
			table := from.expr.(*memo.TSScanExpr).Table
			var bound *FillQueryInfo
			var bindErr error
			func() {
				defer func() {
					if recovered := recover(); recovered != nil {
						var ok bool
						bindErr, ok = recovered.(error)
						if !ok {
							panic(recovered)
						}
					}
				}()
				bound = b.bindFillQuery(sel, from, table)
			}()
			if tc.code != "" {
				require.True(t, testutils.IsError(bindErr, tc.pattern), "got %v", bindErr)
				require.Equal(t, tc.code, pgerror.GetPGCode(bindErr))
				return
			}
			require.NoError(t, bindErr)
			require.Equal(t, !tc.legacy, bound.result)
			want := opt.MakeColSet(table.ColumnID(0), table.ColumnID(3))
			if tc.dataColumn {
				want.Add(table.ColumnID(1))
			}
			require.True(t, bound.covered.Equals(want), "covered %s, want %s", bound.covered, want)
		})
	}
}

func TestTSFillOrderingTargets(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, tc := range []struct {
		name, query string
		wantTargets int
		aggregate   bool
	}{
		{"hidden-column", `SELECT ts FROM t WHERE device_id='d1' FILL(LINEAR) ORDER BY v DESC`, 1, false},
		{"hidden-expression", `SELECT ts FROM t WHERE device_id='d1' FILL(LINEAR) ORDER BY v+1 DESC`, 1, false},
		{"hidden-expression-two-inputs", `SELECT ts FROM t WHERE device_id='d1' FILL(LINEAR) ORDER BY v+w DESC`, 2, false},
		{"shared-target", `SELECT v FROM t WHERE device_id='d1' FILL(LINEAR) ORDER BY v+1 DESC,v`, 1, false},
		{"protected-tags", `SELECT ts FROM t WHERE device_id='d1' FILL(CONSTANT,7) ORDER BY device_id,label,ts`, 0, false},
		{"hidden-aggregate", `SELECT ts FROM t GROUP BY ts,device_id FILL(LINEAR) ORDER BY max(v) DESC`, 1, true},
		{"hidden-aggregate-expression", `SELECT ts FROM t GROUP BY ts,device_id FILL(LINEAR) ORDER BY max(v)+1 DESC`, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			catalog := testcat.New()
			_, err := catalog.ExecuteDDL(`CREATE TABLE t (ts TIMESTAMPTZ NOT NULL,v INT8,w INT8) TAGS(device_id VARCHAR NOT NULL,label VARCHAR) PRIMARY TAGS(device_id)`)
			require.NoError(t, err)
			stmt, err := parser.ParseOne(tc.query)
			require.NoError(t, err)
			sema := tree.MakeSemaContext()
			eval := tree.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())
			defer eval.Stop(context.Background())
			var optimizer xform.Optimizer
			optimizer.Init(&eval, catalog)
			optimizer.DisableOptimizations()
			b := New(context.Background(), &sema, &eval, catalog, optimizer.Factory(), stmt.AST)
			require.NoError(t, b.Build())
			var fill *memo.TSFillExpr
			var find func(opt.Expr)
			find = func(e opt.Expr) {
				if f, ok := e.(*memo.TSFillExpr); ok {
					fill = f
					return
				}
				for i := 0; i < e.ChildCount(); i++ {
					find(e.Child(i))
				}
			}
			find(optimizer.Memo().RootExpr())
			require.NotNil(t, fill)
			require.Len(t, fill.SourceCols, tc.wantTargets)
			require.Len(t, fill.OutputCols, tc.wantTargets)
			var originals opt.ColSet
			for _, col := range fill.SourceCols {
				originals.Add(col)
				meta := optimizer.Memo().Metadata().ColumnMeta(col)
				require.False(t, meta.IsTag())
				require.NotEqual(t, fill.TimeCol, col)
				if tc.aggregate {
					require.Zero(t, meta.Table, "fill must consume aggregate outputs, not raw table columns")
				}
			}
			var check func(opt.Expr)
			check = func(e opt.Expr) {
				if e == fill {
					return
				}
				if v, ok := e.(*memo.VariableExpr); ok {
					require.False(t, originals.Contains(v.Col), "ordering expression still references a pre-fill target")
				}
				if p, ok := e.(*memo.ProjectExpr); ok {
					require.False(t, p.Passthrough.Intersects(originals), "projection still exposes a pre-fill target")
				}
				for i := 0; i < e.ChildCount(); i++ {
					check(e.Child(i))
				}
			}
			check(optimizer.Memo().RootExpr())
		})
	}
}

func TestTSFillLegacyConstantExpressions(t *testing.T) {
	defer leaktest.AfterTest(t)()
	const point = " AND ts = '2026-01-01 00:00:04'"
	for _, tc := range []struct {
		name, filter, code, pattern string
		result, grouped             bool
	}{
		{name: "literal", filter: "p = 1 AND q = 1" + point},
		{name: "literal-arithmetic", filter: "p = 1 + 0 AND q = 1" + point},
		{name: "cast-literal", filter: "p = CAST(1 AS INT8) AND q = 1" + point},
		{name: "typed-arithmetic", filter: "p = CAST(1 AS INT8) + 0 AND q = 1" + point},
		{name: "cast-arithmetic", filter: "p = CAST(CAST(1 AS INT8) + 0 AS INT8) AND q = 1" + point},
		{name: "function", filter: "p = length('a') AND q = 1" + point},
		{name: "cast-function", filter: "p = CAST(length('a') AS INT8) AND q = 1" + point},
		{name: "commuted", filter: "length('a') = p AND q = 1" + point},
		{name: "tag-in", filter: "p IN (length('a'), length('aa')) AND q = 1" + point},
		{name: "time-arithmetic", filter: "p = 1 AND q = 1 AND ts = CAST('2026-01-01 00:00:04' AS TIMESTAMPTZ) + INTERVAL '0s'"},
		{name: "range-control", filter: "p = 1 AND q = 1 AND ts >= '2026-01-01'", result: true},
		{name: "singleton-in-control", filter: "p = 1 AND q = 1 AND ts IN ('2026-01-01')", result: true},
		{name: "equal-range-control", filter: "p = 1 AND q = 1 AND ts BETWEEN '2026-01-01' AND '2026-01-01'", result: true},
		{name: "range-arithmetic", filter: "p = CAST(1 AS INT8) + 0 AND q = 1 AND ts >= '2026-01-01'", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "range-function", filter: "p = length('a') AND q = 1 AND ts >= '2026-01-01'", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "range-cast-function", filter: "p = CAST(length('a') AS INT8) AND q = 1 AND ts >= '2026-01-01'", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "singleton-in-function", filter: "p = length('a') AND q = 1 AND ts IN ('2026-01-01')", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "equal-range-function", filter: "p = length('a') AND q = 1 AND ts BETWEEN '2026-01-01' AND '2026-01-01'", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "without-time", filter: "p = length('a') AND q = 1", code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "data-filter", filter: "p = length('a') AND q = 1 AND v IS NULL" + point, code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "grouped", filter: "p = length('a') AND q = 1" + point, grouped: true, code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "input-column-function", filter: "p = length(CAST(q AS VARCHAR)) AND q = 1" + point, code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "input-column-cast", filter: "CAST(p AS INT8) = 1 AND q = 1" + point, code: pgcode.FeatureNotSupported, pattern: "unsupported expression"},
		{name: "unfolded-function", filter: "p = random() AND q = 1" + point, code: pgcode.Syntax, pattern: "single column and constant"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			catalog := testcat.New()
			_, err := catalog.ExecuteDDL(`CREATE TABLE t (ts TIMESTAMPTZ NOT NULL, v INT8) TAGS (p INT8 NOT NULL, q INT8 NOT NULL) PRIMARY TAGS(p,q)`)
			require.NoError(t, err)
			query := "SELECT v FROM t WHERE " + tc.filter
			if tc.grouped {
				query = "SELECT max(v) FROM t WHERE " + tc.filter + " GROUP BY ts,p,q"
			}
			stmt, err := parser.ParseOne(query + " FILL(PREVIOUS)")
			require.NoError(t, err)
			sema := tree.MakeSemaContext()
			eval := tree.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())
			defer eval.Stop(context.Background())
			var optimizer xform.Optimizer
			optimizer.Init(&eval, catalog)
			// Keep normalization enabled: legacy constants are checked after folding.
			b := New(context.Background(), &sema, &eval, catalog, optimizer.Factory(), stmt.AST)
			err = b.Build()
			if tc.code != "" {
				require.True(t, testutils.IsError(err, tc.pattern), "got %v", err)
				require.Equal(t, tc.code, pgerror.GetPGCode(err))
				return
			}
			require.NoError(t, err)
			pointFill, resultFill := false, false
			var visit func(opt.Expr)
			visit = func(e opt.Expr) {
				if scan, ok := e.(*memo.TSScanExpr); ok && scan.Flags.Fill != nil {
					pointFill = true
				}
				if _, ok := e.(*memo.TSFillExpr); ok {
					resultFill = true
				}
				for i := 0; i < e.ChildCount(); i++ {
					visit(e.Child(i))
				}
			}
			visit(optimizer.Memo().RootExpr())
			require.Equal(t, !tc.result, pointFill)
			require.Equal(t, tc.result, resultFill)
		})
	}
}

func TestTSFillComputedFilters(t *testing.T) {
	defer leaktest.AfterTest(t)()
	const tags = " AND q = '101'"
	const point = " AND ts = '2026-01-01'"
	for _, tc := range []struct {
		name, filter string
		code         string
		grouped      bool
	}{
		{name: "0129-function", filter: "p = lower('1002')" + tags, code: pgcode.FeatureNotSupported},
		{name: "0129-empty-concat", filter: "p = ('1000' || '2')" + tags, code: pgcode.FeatureNotSupported},
		{name: "matching-concat", filter: "p = ('100' || '2')" + tags, code: pgcode.FeatureNotSupported},
		{name: "0134-function", filter: "label = concat('nor', 'th') AND p = '1002'" + tags, code: pgcode.FeatureNotSupported},
		{name: "0134-concat", filter: "label = ('no' || 'rth') AND p = '1002'" + tags, code: pgcode.FeatureNotSupported},
		{name: "0134-cast-arithmetic", filter: "p = CAST(1000 + 2 AS VARCHAR)" + tags, code: pgcode.FeatureNotSupported},
		{name: "nested-cast", filter: "p = CAST(CAST(1000 + 2 AS INT8) AS VARCHAR)" + tags, code: pgcode.FeatureNotSupported},
		{name: "tuple", filter: "(p,q) IN (('100' || '2','101'))", code: pgcode.FeatureNotSupported},
		{name: "false", filter: "p = ('100' || '2')" + tags + " AND FALSE", code: pgcode.FeatureNotSupported},
		{name: "or", filter: "(p = ('100' || '2') OR p = '1003')" + tags, code: pgcode.FeatureNotSupported},
		{name: "not", filter: "NOT(p = ('100' || '2'))" + tags, code: pgcode.FeatureNotSupported},
		{name: "range", filter: "p = ('100' || '2')" + tags + " AND ts >= '2026-01-01'", code: pgcode.FeatureNotSupported},
		{name: "singleton-in", filter: "p = ('100' || '2')" + tags + " AND ts IN ('2026-01-01')", code: pgcode.FeatureNotSupported},
		{name: "equal-range", filter: "p = ('100' || '2')" + tags + " AND ts BETWEEN '2026-01-01' AND '2026-01-01'", code: pgcode.FeatureNotSupported},
		{name: "grouped", filter: "p = ('100' || '2')" + tags + point, grouped: true, code: pgcode.FeatureNotSupported},
		{name: "complement", filter: "v = ~1 AND p = '1002'" + tags, code: pgcode.FeatureNotSupported},
		{name: "negative-computation", filter: "v = -(1 + 2) AND p = '1002'" + tags, code: pgcode.FeatureNotSupported},
		{name: "literal", filter: "p = '1002'" + tags},
		{name: "cast-literal", filter: "p = CAST('1002' AS VARCHAR)" + tags},
		{name: "signed-literal", filter: "v = -1 AND p = '1002'" + tags},
		{name: "signed-parentheses", filter: "v = -(1) AND p = '1002'" + tags},
		{name: "legacy-concat", filter: "p = ('100' || '2')" + tags + point},
		{name: "legacy-function", filter: "p = lower('1002')" + tags + point},
		{name: "legacy-cast-arithmetic", filter: "p = CAST(1000 + 2 AS VARCHAR)" + tags + point},
		{name: "unknown-column", filter: "missing = ('100' || '2')" + tags, code: pgcode.UndefinedColumn},
		{name: "unknown-function", filter: "p = nonexistent_fill_function('1002')" + tags, code: pgcode.UndefinedFunction},
	} {
		for _, disable := range []bool{false, true} {
			// Legacy dealFill validates normalized memo filters, so it requires
			// the ordinary normalization rules even without this change.
			if disable && strings.HasPrefix(tc.name, "legacy-") {
				continue
			}
			t.Run(fmt.Sprintf("%s/disable-optimizations=%t", tc.name, disable), func(t *testing.T) {
				catalog := testcat.New()
				_, err := catalog.ExecuteDDL(`CREATE TABLE t (ts TIMESTAMPTZ NOT NULL,v INT8) TAGS(p VARCHAR NOT NULL,q VARCHAR NOT NULL,label VARCHAR) PRIMARY TAGS(p,q)`)
				require.NoError(t, err)
				projection, group := "v", ""
				if tc.grouped {
					projection, group = "max(v)", " GROUP BY ts,p,q"
				}
				stmt, err := parser.ParseOne("SELECT " + projection + " FROM t WHERE " + tc.filter + group + " FILL(PREVIOUS)")
				require.NoError(t, err)
				sema := tree.MakeSemaContext()
				eval := tree.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())
				defer eval.Stop(context.Background())
				var optimizer xform.Optimizer
				optimizer.Init(&eval, catalog)
				if disable {
					optimizer.DisableOptimizations()
				}
				b := New(context.Background(), &sema, &eval, catalog, optimizer.Factory(), stmt.AST)
				err = b.Build()
				if tc.code == "" {
					require.NoError(t, err)
					return
				}
				require.Error(t, err)
				require.Equal(t, tc.code, pgerror.GetPGCode(err))
				if tc.code == pgcode.FeatureNotSupported {
					require.True(t, testutils.IsError(err, "unsupported expression in FILL filter"), "got %v", err)
				}
			})
		}
	}
}

const fillStandaloneQuery = `SELECT ts FROM t WHERE device_id='d1' FILL(LINEAR)`

// newFillBuilder parses query against a single time-series table and returns
// a builder whose cleanup stops the test eval context.
func newFillBuilder(t *testing.T, query string) (*Builder, tree.Statement, func()) {
	t.Helper()
	catalog := testcat.New()
	_, err := catalog.ExecuteDDL(`CREATE TABLE t (ts TIMESTAMPTZ NOT NULL,v INT8,w INT8) TAGS(device_id VARCHAR NOT NULL,label VARCHAR) PRIMARY TAGS(device_id)`)
	require.NoError(t, err)
	stmt, err := parser.ParseOne(query)
	require.NoError(t, err)
	sema := tree.MakeSemaContext()
	eval := tree.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())
	var optimizer xform.Optimizer
	optimizer.Init(&eval, catalog)
	optimizer.DisableOptimizations()
	b := New(context.Background(), &sema, &eval, catalog, optimizer.Factory(), stmt.AST)
	return b, stmt.AST, func() { eval.Stop(context.Background()) }
}

// recoverFill runs fn and returns a panic that carries an error.
// A non-error panic is re-raised.
func recoverFill(fn func()) (err error) {
	defer func() {
		recovered := recover()
		if recovered == nil {
			return
		}
		var ok bool
		err, ok = recovered.(error)
		if !ok {
			panic(recovered)
		}
	}()
	fn()
	return nil
}

func requireStandaloneFillRejected(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	require.Equal(t, pgcode.FeatureNotSupported, pgerror.GetPGCode(err))
	require.True(t, testutils.IsError(err, "result-set FILL requires a standalone SELECT"), "got %v", err)
}

// bindParsedFill builds the FROM clause of a parsed SELECT and binds its FILL
// clause. Binding panics are returned as errors.
func bindParsedFill(t *testing.T, b *Builder, stmt tree.Statement) (*FillQueryInfo, error) {
	t.Helper()
	sel := stmt.(*tree.Select).Select.(*tree.SelectClause)
	from := b.buildFrom(sel.From, nil, b.allocScope())
	table := from.expr.(*memo.TSScanExpr).Table
	var info *FillQueryInfo
	err := recoverFill(func() {
		info = b.bindFillQuery(sel, from, table)
	})
	return info, err
}

// fillTriggerTable is a cat.Table whose trigger body is supplied by the test.
type fillTriggerTable struct {
	testTriggerTable
	event tree.TriggerEvent
	body  string
}

func (t *fillTriggerTable) GetTriggers(event tree.TriggerEvent) []cat.TriggerMeta {
	if t.body == "" || event != t.event {
		return nil
	}
	return []cat.TriggerMeta{{
		TriggerID:   1,
		TriggerName: "fill_trigger",
		ActionTime:  tree.TriggerActionTimeBefore,
		Event:       t.event,
		Body:        t.body,
	}}
}

// triggerMutation builds the minimum mutation state needed to compile a trigger body.
func triggerMutation(b *Builder, tab cat.Table) *mutationBuilder {
	outScope := b.allocScope()
	return &mutationBuilder{
		b:        b,
		tab:      tab,
		tabID:    opt.TableID(tab.ID()),
		outScope: outScope,
	}
}

func TestFillTriggerFlagRestore(t *testing.T) {
	defer leaktest.AfterTest(t)()
	const emptyBody = "CREATE TRIGGER fill_trigger BEFORE DELETE ON test_table FOR EACH ROW BEGIN END;"
	for _, tc := range []struct {
		name       string
		giveFlags  uint8
		body       string
		registered bool
		wantFlags  uint8
	}{
		{
			name:      "clear after delete trigger",
			giveFlags: InsideProcedureDef | InsideViewDef,
			body:      emptyBody,
			wantFlags: InsideProcedureDef | InsideViewDef,
		},
		{
			name:      "keep outer trigger bit",
			giveFlags: InsideProcedureDef | InsideTriggerDef | InsideViewDef,
			body:      emptyBody,
			wantFlags: InsideProcedureDef | InsideTriggerDef | InsideViewDef,
		},
		{
			name:      "no triggers leaves outer bit",
			giveFlags: InsideTriggerDef | InsideViewDef,
			wantFlags: InsideTriggerDef | InsideViewDef,
		},
		{
			name:       "duplicate table panics before setting",
			giveFlags:  InsideTriggerDef | InsideProcedureDef,
			body:       emptyBody,
			registered: true,
			wantFlags:  InsideTriggerDef | InsideProcedureDef,
		},
		{
			name:      "parse panic restores",
			giveFlags: InsideProcedureDef | InsideViewDef,
			body:      "not a trigger statement",
			wantFlags: InsideProcedureDef | InsideViewDef,
		},
		{
			name:      "nested parse panic keeps outer bit",
			giveFlags: InsideTriggerDef | InsideViewDef,
			body:      "not a trigger statement",
			wantFlags: InsideTriggerDef | InsideViewDef,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, _, stop := newFillBuilder(t, fillStandaloneQuery)
			defer stop()
			b.insideObjectDef.SetFlags(tc.giveFlags)
			if tc.registered {
				b.TriggerInfo.TriggerTab[1] = TriggerTab{}
			}
			tab := &fillTriggerTable{event: tree.TriggerEventDelete, body: tc.body}
			err := recoverFill(func() {
				triggerMutation(b, tab).buildProcCommandForTriggers(tree.TriggerEventDelete)
			})
			if tc.registered || tc.body == "not a trigger statement" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantFlags, b.insideObjectDef.GetFlags())
		})
	}
}

func TestFillCreateTriggerFlagRestore(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, tc := range []struct {
		name      string
		giveFlags uint8
		wantFlags uint8
	}{
		{name: "clear new bit", giveFlags: InsideViewDef, wantFlags: InsideViewDef},
		{
			name:      "keep entered bit",
			giveFlags: InsideTriggerDef | InsideViewDef,
			wantFlags: InsideTriggerDef | InsideViewDef,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, _, stop := newFillBuilder(t, fillStandaloneQuery)
			defer stop()
			b.insideObjectDef.SetFlags(tc.giveFlags)
			err := recoverFill(func() {
				b.buildCreateTrigger(&tree.CreateTrigger{
					Name:       "tr",
					ActionTime: tree.TriggerActionTimeBefore,
					Event:      tree.TriggerEventInsert,
					TableName:  tree.MakeTableName("t", "missing"),
				}, b.allocScope())
			})
			require.Error(t, err)
			require.Equal(t, tc.wantFlags, b.insideObjectDef.GetFlags())
			require.False(t, b.qualifyDataSourceNamesInAST)
		})
	}
}

func TestFillAfterTriggerDelete(t *testing.T) {
	defer leaktest.AfterTest(t)()
	b, stmt, stop := newFillBuilder(t, fillStandaloneQuery)
	defer stop()
	b.stmt = &tree.CallProcedure{}
	b.insideObjectDef.SetFlags(InsideProcedureDef | InsideViewDef)
	err := recoverFill(func() {
		tab := &fillTriggerTable{
			event: tree.TriggerEventDelete,
			body:  "CREATE TRIGGER fill_trigger BEFORE DELETE ON test_table FOR EACH ROW BEGIN END;",
		}
		triggerMutation(b, tab).buildProcCommandForTriggers(tree.TriggerEventDelete)
	})
	require.NoError(t, err)
	require.False(t, b.insideObjectDef.HasFlags(InsideTriggerDef))
	require.True(t, b.insideObjectDef.HasFlags(InsideProcedureDef))
	require.True(t, b.insideObjectDef.HasFlags(InsideViewDef))

	err = recoverFill(func() {
		b.buildProcStmt(stmt, nil, b.allocScope())
	})
	require.NoError(t, err)
	require.Nil(t, b.fillRoot)
}

func TestFillProcRootRestore(t *testing.T) {
	defer leaktest.AfterTest(t)()
	sentinel := &tree.Delete{}
	b, stmt, stop := newFillBuilder(t, fillStandaloneQuery)
	defer stop()
	b.stmt = &tree.CallProcedure{}
	b.fillRoot = sentinel
	b.insideObjectDef.SetFlags(InsideProcedureDef)
	err := recoverFill(func() {
		b.buildProcStmt(stmt, nil, b.allocScope())
	})
	require.NoError(t, err)
	require.Equal(t, tree.Statement(sentinel), b.fillRoot)

	err = recoverFill(func() {
		b.buildProcStmt(&tree.Select{}, nil, b.allocScope())
	})
	require.Error(t, err)
	require.Equal(t, tree.Statement(sentinel), b.fillRoot)

	second, secondStmt, stopSecond := newFillBuilder(t, `SELECT v FROM t WHERE device_id='d1'`)
	defer stopSecond()
	second.stmt = &tree.CallProcedure{}
	second.insideObjectDef.SetFlags(InsideProcedureDef)
	require.NoError(t, recoverFill(func() {
		second.buildProcStmt(stmt, nil, second.allocScope())
	}))
	require.Nil(t, second.fillRoot)
	require.NoError(t, recoverFill(func() {
		second.buildProcStmt(secondStmt, nil, second.allocScope())
	}))
	require.Nil(t, second.fillRoot)
}

func TestFillSelectIntoRootRestore(t *testing.T) {
	defer leaktest.AfterTest(t)()
	sentinel := &tree.Delete{}
	b, stmt, stop := newFillBuilder(t, `SELECT v FROM t WHERE device_id='d1'`)
	defer stop()
	b.stmt = &tree.CallProcedure{}
	b.fillRoot = sentinel
	b.insideObjectDef.SetFlags(InsideProcedureDef)
	targets := tree.SelectIntoTargets{{Udv: tree.UserDefinedVar{VarName: "@v"}}}
	err := recoverFill(func() {
		b.buildIntoCommand(stmt, targets, b.allocScope())
	})
	require.NoError(t, err)
	require.Equal(t, tree.Statement(sentinel), b.fillRoot)

	err = recoverFill(func() {
		b.buildIntoCommand(stmt, tree.SelectIntoTargets{{Udv: tree.UserDefinedVar{VarName: "bad"}}}, b.allocScope())
	})
	require.Error(t, err)
	require.Equal(t, tree.Statement(sentinel), b.fillRoot)
}

// TestFillTriggerBodyStandalone covers InsideProcedureDef and InsideTriggerDef
// together. UPDATE and DELETE were outside the old counter, so a trigger-body
// SELECT could pass that gate while both flags were set. The replacement
// refuses that shape. Creation of the trigger still has its own checks, so
// this is tightened protection rather than a reproduced end-to-end SQL hole.
func TestFillTriggerBodyStandalone(t *testing.T) {
	defer leaktest.AfterTest(t)()
	outer := &tree.Delete{}
	b, stmt, stop := newFillBuilder(t, fillStandaloneQuery)
	defer stop()
	b.stmt = &tree.CallProcedure{}
	b.fillRoot = outer
	b.insideObjectDef.SetFlags(InsideProcedureDef | InsideTriggerDef)
	err := recoverFill(func() {
		b.buildProcStmt(stmt, nil, b.allocScope())
	})
	requireStandaloneFillRejected(t, err)
	require.Equal(t, tree.Statement(outer), b.fillRoot)

	direct, directStmt, stopDirect := newFillBuilder(t, fillStandaloneQuery)
	defer stopDirect()
	direct.stmt = &tree.CallProcedure{}
	direct.insideObjectDef.SetFlags(InsideProcedureDef | InsideTriggerDef)
	_, err = bindParsedFill(t, direct, directStmt)
	requireStandaloneFillRejected(t, err)
	require.Nil(t, direct.fillRoot)
}

func TestFillMiddleWithStandalone(t *testing.T) {
	defer leaktest.AfterTest(t)()
	b, stmt, stop := newFillBuilder(t, fillStandaloneQuery)
	defer stop()
	sel := stmt.(*tree.Select).Select.(*tree.SelectClause)
	inner := &tree.Select{Select: sel}
	middle := &tree.Select{With: &tree.With{}, Select: &tree.ParenSelect{Select: inner}}
	b.stmt = &tree.Select{Select: &tree.ParenSelect{Select: middle}}
	_, err := bindParsedFill(t, b, stmt)
	requireStandaloneFillRejected(t, err)
}

func TestFillMultipleWithKeepsParenError(t *testing.T) {
	defer leaktest.AfterTest(t)()
	inner := &tree.Select{Select: &tree.SelectClause{}}
	middle := &tree.Select{With: &tree.With{}, Select: &tree.ParenSelect{Select: inner}}
	outer := &tree.Select{With: &tree.With{}, Select: &tree.ParenSelect{Select: middle}}
	b := &Builder{}
	err := recoverFill(func() {
		b.buildSelect(outer, noRowLocking, nil, b.allocScope())
	})
	require.Error(t, err)
	require.True(t, testutils.IsError(err, "multiple WITH clauses in parentheses"), "got %v", err)
	require.False(t, testutils.IsError(err, "result-set FILL requires a standalone SELECT"), "got %v", err)
}

func TestFillNilRootExplainAndPrepare(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, tc := range []struct {
		name  string
		wrap  func(tree.Statement) tree.Statement
		flags uint8
	}{
		{name: "select", wrap: func(stmt tree.Statement) tree.Statement { return stmt }},
		{name: "explain", wrap: func(stmt tree.Statement) tree.Statement {
			return &tree.Explain{Statement: stmt}
		}},
		{name: "explain-analyze-debug", wrap: func(stmt tree.Statement) tree.Statement {
			return &tree.ExplainAnalyzeDebug{Statement: stmt}
		}},
		{name: "prepare", wrap: func(stmt tree.Statement) tree.Statement { return stmt }, flags: InsidePrepareOfProcDef},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, stmt, stop := newFillBuilder(t, fillStandaloneQuery)
			defer stop()
			b.stmt = tc.wrap(stmt)
			b.insideObjectDef.SetFlags(tc.flags)
			info, err := bindParsedFill(t, b, stmt)
			require.NoError(t, err)
			require.NotNil(t, info)
			require.True(t, info.result)
			require.Nil(t, b.fillRoot)
		})
	}
}

// TestTSFillGroupWindow preserves the bound grouping keys when first/last
// introduce window-boundary helper columns during aggregation planning.
func TestTSFillGroupWindow(t *testing.T) {
	defer leaktest.AfterTest(t)()
	for _, tc := range []struct {
		name, query, pattern string
		groups               int
	}{
		{"first", `SELECT p,first(ts),avg(v) FROM t GROUP BY p,time_window(ts,'1s') FILL(CONSTANT,7)`, "", 2},
		{"last-order", `SELECT p,avg(v) FROM t GROUP BY p,time_window(ts,'1s') FILL(CONSTANT,7) ORDER BY last(ts)`, "", 2},
		{"both", `SELECT first(ts),last(ts),avg(v) FROM t GROUP BY p,time_window(ts,'1s') FILL(EXACT)`, "", 2},
		{"extra-key", `SELECT p,first(ts),avg(v) FROM t GROUP BY v,p,time_window(ts,'1s') FILL(CONSTANT,7)`, "", 3},
		{"directional", `SELECT p,first(ts),avg(v) FROM t GROUP BY p,time_window(ts,'1s') FILL(PREVIOUS)`, "", 2},
		{"missing-tag", `SELECT first(ts),avg(v) FROM t GROUP BY time_window(ts,'1s') FILL(CONSTANT,7)`, "FILL GROUP BY must include all primary tags", 0},
		{"invalid-projection", `SELECT p,time_window(ts,'1s'),avg(v) FROM t GROUP BY p,time_window(ts,'1s') FILL(CONSTANT,7)`, "can be only used in groupby", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			catalog := testcat.New()
			_, err := catalog.ExecuteDDL(`CREATE TABLE t (ts TIMESTAMPTZ NOT NULL,v INT8) TAGS(p VARCHAR NOT NULL) PRIMARY TAGS(p)`)
			require.NoError(t, err)
			stmt, err := parser.ParseOne(tc.query)
			require.NoError(t, err)
			sema := tree.MakeSemaContext()
			eval := tree.MakeTestingEvalContext(cluster.MakeTestingClusterSettings())
			defer eval.Stop(context.Background())
			var optimizer xform.Optimizer
			optimizer.Init(&eval, catalog)
			optimizer.DisableOptimizations()
			b := New(context.Background(), &sema, &eval, catalog, optimizer.Factory(), stmt.AST)
			err = b.Build()
			if tc.pattern != "" {
				require.True(t, testutils.IsError(err, tc.pattern), "got %v", err)
				return
			}
			require.NoError(t, err)
			var fill *memo.TSFillExpr
			var visit func(opt.Expr)
			visit = func(e opt.Expr) {
				if f, ok := e.(*memo.TSFillExpr); ok {
					fill = f
				}
				for i := 0; i < e.ChildCount(); i++ {
					visit(e.Child(i))
				}
			}
			visit(optimizer.Memo().RootExpr())
			require.NotNil(t, fill)
			require.Zero(t, fill.TimeCol, "group windows and first/last are not FILL time axes")
			require.Len(t, fill.PartitionCols, tc.groups)
			group, ok := fill.Input.(*memo.GroupByExpr)
			require.True(t, ok, "expected final aggregation before FILL, got %T", fill.Input)
			var partitions opt.ColSet
			for _, col := range fill.PartitionCols {
				partitions.Add(col)
				require.True(t, group.Relational().OutputCols.Contains(col), "partition column absent from aggregate output")
			}
			require.True(t, partitions.Equals(group.GroupingCols), "FILL must preserve every real grouping key")
			for _, col := range fill.SourceCols {
				require.False(t, partitions.Contains(col), "grouping keys must not be filled")
			}
		})
	}
}
