// Copyright (c) 2022-present, Shanghai Yunxi Technology Co, Ltd.
//
// This software (KWDB) is licensed under Mulan PSL v2.
// You can use this software according to the terms and conditions of the Mulan PSL v2.
// You may obtain a copy of Mulan PSL v2 at:
//          http://license.coscl.org.cn/MulanPSL2
// THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
// MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
// See the Mulan PSL v2 for more details.

#include <any>  // must be parsed before the private/protected redefinition below
#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include "gtest/gtest.h"
// The callback accounting (pending_rpc_total_ / callback_in_flight_) is private
// implementation state; the ordering between it and operator teardown can only
// be verified from the inside.
#define private public
#define protected public
#include "ee_op_test_base.h"
#include "ee_sink_buffer.h"


namespace kwdbts {

class OutboundBufferTest : public OperatorTestBase {
 public:
  OutboundBufferTest() : OperatorTestBase() {
  }

 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();

    // Create fragment destinations
    FragmentDestination dest1;
    dest1.target_node_id = 1;
    dest1.brpc_addr.hostname_ = "localhost";
    dest1.brpc_addr.port_ = 8080;
    dest1.query_id = 123;

    FragmentDestination dest2;
    dest2.target_node_id = 2;
    dest2.brpc_addr.hostname_ = "localhost";
    dest2.brpc_addr.port_ = 8081;
    dest2.query_id = 123;

    // Create a destination with target_node_id = -1 (should be skipped)
    FragmentDestination dest3;
    dest3.target_node_id = -1;
    dest3.brpc_addr.hostname_ = "localhost";
    dest3.brpc_addr.port_ = 8082;
    dest3.query_id = 123;

    destinations_ = {dest1, dest2, dest3};
  }

  void TearDown() override {
    OperatorTestBase::TearDown();
  }

  std::vector<FragmentDestination> destinations_;
};

// Test constructor and initialization
TEST_F(OutboundBufferTest, TestConstructor) {
  // Create OutboundBuffer with is_dest_merge = false
  OutboundBuffer buffer(destinations_, false);

  // Test IncrSinker
  buffer.IncrSinker();

  // Test IsFull - should be false initially
  EXPECT_FALSE(buffer.IsFull());

  // Test IsFinished - should be false initially
  EXPECT_FALSE(buffer.IsFinished());

  // Test IsFinishedExtra - should be true if no RPCs are in flight
  EXPECT_TRUE(buffer.IsFinishedExtra());

  // Test CancelOneSinker
  buffer.CancelOneSinker();

  // Test IsFinished - should be true after canceling sinker
  EXPECT_TRUE(buffer.IsFinished());
}

// A brpc callback keeps running after it drops pending_rpc_total_: it still has
// to call notify_callback_() (ReceiveNotifyEx() -> wait_cond_.notify_one()) and
// then leave the callback window. Close() must not treat "pending_rpc_total_ ==
// 0" as "the callback is done", otherwise it destroys the buffer/operator under
// a live callback (SIGSEGV in pthread_cond_signal).
TEST_F(OutboundBufferTest, CallbackFinishedCoversAllInFlightCallbacks) {
  OutboundBuffer buffer(destinations_, false);
  EXPECT_TRUE(buffer.CallbackFinished());

  buffer.pending_rpc_total_ = 2;

  // RPC A enters the callback window, then drops its pending count.
  ++buffer.callback_in_flight_;
  --buffer.pending_rpc_total_;
  EXPECT_FALSE(buffer.IsFinishedExtra());
  EXPECT_FALSE(buffer.CallbackFinished());

  // RPC B enters the callback window, then drops the last pending count:
  // IsFinishedExtra() becomes true while both callbacks are still active.
  ++buffer.callback_in_flight_;
  --buffer.pending_rpc_total_;
  EXPECT_TRUE(buffer.IsFinishedExtra());
  EXPECT_FALSE(buffer.CallbackFinished());

  // Each callback leaving the window is counted individually.
  --buffer.callback_in_flight_;
  EXPECT_FALSE(buffer.CallbackFinished());
  --buffer.callback_in_flight_;
  EXPECT_TRUE(buffer.CallbackFinished());
}

}  // namespace kwdbts
