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

package rpc

import (
	"context"
	"testing"
	"time"

	"gitee.com/kwbasedb/kwbase/pkg/util"
	"gitee.com/kwbasedb/kwbase/pkg/util/hlc"
	"gitee.com/kwbasedb/kwbase/pkg/util/leaktest"
	"gitee.com/kwbasedb/kwbase/pkg/util/netutil"
	"gitee.com/kwbasedb/kwbase/pkg/util/stop"
	"gitee.com/kwbasedb/kwbase/pkg/util/uuid"
	"github.com/stretchr/testify/require"
)

func TestVerifyDialback(t *testing.T) {
	defer leaktest.AfterTest(t)()

	t.Run("skipped-when-not-requested", func(t *testing.T) {
		stopper := stop.NewStopper()
		defer stopper.Stop(context.Background())
		clock := hlc.NewClock(hlc.UnixNano, time.Nanosecond)
		rpcCtx := newTestContext(uuid.MakeV4(), clock, stopper)

		err := VerifyDialback(context.Background(), rpcCtx, &PingRequest{
			Addr:          "127.0.0.1:1",
			NeedsDialback: PingRequest_NONE,
		})
		require.NoError(t, err)
	})

	t.Run("succeeds-when-peer-reachable", func(t *testing.T) {
		stopper := stop.NewStopper()
		defer stopper.Stop(context.Background())
		clock := hlc.NewClock(hlc.UnixNano, time.Nanosecond)
		rpcCtx := newTestContext(uuid.MakeV4(), clock, stopper)
		rpcCtx.NodeID.Set(context.Background(), 1)

		peerCtx := newTestContext(rpcCtx.ClusterID.Get(), clock, stopper)
		peerCtx.NodeID.Set(context.Background(), 2)
		s := NewServer(peerCtx)
		ln, err := netutil.ListenAndServeGRPC(stopper, s, util.TestAddr)
		require.NoError(t, err)

		err = VerifyDialback(context.Background(), rpcCtx, &PingRequest{
			Addr:          ln.Addr().String(),
			OriginNodeID:  2,
			NeedsDialback: PingRequest_BLOCKING,
		})
		require.NoError(t, err)
	})

	t.Run("fails-when-peer-unreachable", func(t *testing.T) {
		stopper := stop.NewStopper()
		defer stopper.Stop(context.Background())
		clock := hlc.NewClock(hlc.UnixNano, time.Nanosecond)
		rpcCtx := newTestContext(uuid.MakeV4(), clock, stopper)

		err := VerifyDialback(context.Background(), rpcCtx, &PingRequest{
			Addr:          "127.0.0.1:1",
			OriginNodeID:  99,
			NeedsDialback: PingRequest_BLOCKING,
		})
		require.Error(t, err)
	})
}

func TestHeartbeatServiceDialbackHook(t *testing.T) {
	defer leaktest.AfterTest(t)()

	stopper := stop.NewStopper()
	defer stopper.Stop(context.Background())
	clock := hlc.NewClock(hlc.UnixNano, time.Nanosecond)

	serverCtx := newTestContext(uuid.MakeV4(), clock, stopper)
	serverCtx.NodeID.Set(context.Background(), 1)
	serverCtx.OnIncomingPing = func(ctx context.Context, req *PingRequest, _ *PingResponse) error {
		return VerifyDialback(ctx, serverCtx, req)
	}
	s := NewServer(serverCtx)
	ln, err := netutil.ListenAndServeGRPC(stopper, s, util.TestAddr)
	require.NoError(t, err)

	clientCtx := newTestContext(serverCtx.ClusterID.Get(), clock, stopper)
	clientCtx.NodeID.Set(context.Background(), 2)
	// Advertise an unreachable address so server dialback fails the heartbeat.
	clientCtx.Addr = "127.0.0.1:1"
	clientCtx.AdvertiseAddr = "127.0.0.1:1"
	clientCtx.NeedsDialback = true

	_, err = clientCtx.GRPCDialNode(ln.Addr().String(), 1, SystemClass).Connect(context.Background())
	require.Error(t, err)
}
