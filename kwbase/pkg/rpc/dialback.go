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
	"fmt"
	"net"
	"time"

	"gitee.com/kwbasedb/kwbase/pkg/roachpb"
	"gitee.com/kwbasedb/kwbase/pkg/settings"
	"gitee.com/kwbasedb/kwbase/pkg/util/contextutil"
	"gitee.com/kwbasedb/kwbase/pkg/util/log"
	"gitee.com/kwbasedb/kwbase/pkg/util/syncutil"
	"gitee.com/kwbasedb/kwbase/pkg/util/syncutil/singleflight"
	"gitee.com/kwbasedb/kwbase/pkg/util/timeutil"
	"github.com/pkg/errors"
)

// useDialback controls whether Ping recipients verify reverse connectivity.
var useDialback = settings.RegisterBoolSetting(
	"rpc.dialback.enabled",
	"if true, require bidirectional RPC connections between nodes to prevent one-way network unavailability",
	true,
)

// dialbackTimeout bounds the throwaway reverse TCP probe.
// Keep short: iptables DROP blackholes SYN and would otherwise stall Ping.
const dialbackTimeout = 500 * time.Millisecond

// dialbackFailureTTL caches reverse-path failures so NON_BLOCKING (and repeated
// BLOCKING) pings from a partitioned peer fail immediately instead of re-probing.
const dialbackFailureTTL = 10 * time.Second

type dialbackFailure struct {
	err    error
	expiry time.Time
}

// dialbackProbeFlight coalesces concurrent reverse probes to the same peer.
var dialbackProbeFlight singleflight.Group

// VerifyDialback verifies reverse connectivity to the Ping originator.
//
//	NONE: no-op.
//	Healthy reverse SystemClass: success (clears failure cache).
//	Cached reverse failure: fail immediately.
//	BLOCKING: TCP probe (singleflight); cache failure on error.
//	NON_BLOCKING: same as BLOCKING for the probe attempt, but callers send this
//	  only after a successful first heartbeat so healthy peers are not probed
//	  on every ping. Cached failures make partitioned peers cheap to reject.
func VerifyDialback(ctx context.Context, rpcCtx *Context, request *PingRequest) error {
	if request.NeedsDialback == PingRequest_NONE {
		return nil
	}
	if rpcCtx == nil || rpcCtx.settings == nil || !useDialback.Get(&rpcCtx.settings.SV) {
		return nil
	}
	target := request.Addr
	if target == "" {
		return nil
	}
	nodeID := request.OriginNodeID

	if err := reverseConnHealth(rpcCtx, target, nodeID); err == nil {
		rpcCtx.clearDialbackFailure(target, nodeID)
		return nil
	}

	if err := rpcCtx.dialbackCachedFailure(target, nodeID); err != nil {
		return err
	}

	log.VEventf(ctx, 2, "dialback: probing reverse path to %s (n%d) mode=%v",
		target, nodeID, request.NeedsDialback)

	key := dialbackKey(target, nodeID)
	_, _, err := dialbackProbeFlight.Do(key, func() (interface{}, error) {
		// Use Background so a canceled Ping ctx does not abort the reverse probe.
		err := contextutil.RunWithTimeout(context.Background(), "rpc dialback", dialbackTimeout,
			func(c context.Context) error {
				return dialThrowawayTCP(c, target)
			})
		return nil, err
	})
	if err != nil {
		log.Infof(ctx, "blocking dialback to %s (n%d) failed: %v", target, nodeID, err)
		rpcCtx.recordDialbackFailure(target, nodeID, err)
		return err
	}
	rpcCtx.clearDialbackFailure(target, nodeID)
	log.VEventf(ctx, 2, "blocking dialback to %s (n%d) succeeded", target, nodeID)
	return nil
}

func reverseConnHealth(rpcCtx *Context, target string, originNodeID roachpb.NodeID) error {
	if originNodeID == 0 {
		return rpcCtx.ConnHealth(target, 0, SystemClass)
	}
	return rpcCtx.ConnHealth(target, originNodeID, SystemClass)
}

func dialbackKey(target string, nodeID roachpb.NodeID) string {
	return fmt.Sprintf("%s|%d", target, nodeID)
}

func (rpcCtx *Context) dialbackCachedFailure(target string, nodeID roachpb.NodeID) error {
	key := dialbackKey(target, nodeID)
	now := timeutil.Now()
	rpcCtx.dialbackMu.Lock()
	defer rpcCtx.dialbackMu.Unlock()
	f, ok := rpcCtx.dialbackMu.failures[key]
	if !ok {
		return nil
	}
	if now.After(f.expiry) {
		delete(rpcCtx.dialbackMu.failures, key)
		return nil
	}
	return f.err
}

func (rpcCtx *Context) recordDialbackFailure(target string, nodeID roachpb.NodeID, err error) {
	if err == nil {
		return
	}
	key := dialbackKey(target, nodeID)
	rpcCtx.dialbackMu.Lock()
	defer rpcCtx.dialbackMu.Unlock()
	if rpcCtx.dialbackMu.failures == nil {
		rpcCtx.dialbackMu.failures = make(map[string]dialbackFailure)
	}
	rpcCtx.dialbackMu.failures[key] = dialbackFailure{
		err:    err,
		expiry: timeutil.Now().Add(dialbackFailureTTL),
	}
}

func (rpcCtx *Context) clearDialbackFailure(target string, nodeID roachpb.NodeID) {
	key := dialbackKey(target, nodeID)
	rpcCtx.dialbackMu.Lock()
	defer rpcCtx.dialbackMu.Unlock()
	delete(rpcCtx.dialbackMu.failures, key)
}

// dialThrowawayTCP probes reverse reachability with a raw TCP dial. Faster and
// cheaper than a throwaway gRPC dial under blackhole DROP.
func dialThrowawayTCP(ctx context.Context, target string) error {
	var d net.Dialer
	tcpConn, err := d.DialContext(ctx, "tcp", target)
	if err != nil {
		return errors.Wrap(err, "dialback tcp")
	}
	_ = tcpConn.Close()
	return nil
}

// dialbackMu is embedded in Context for reverse-probe failure caching.
type dialbackMu struct {
	syncutil.Mutex
	failures map[string]dialbackFailure
}
