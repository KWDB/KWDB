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

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <future>
#include <memory>

#include "cm_kwdb_context.h"
#include "data_type.h"
#include "me_metadata.pb.h"
#include "settings.h"
#include "sys_utils.h"
#include "test_util.h"
#include "ts_engine_schema_manager.h"
#include "ts_table.h"
#include "ts_vgroup.h"

kwdbContext_t g_ctx_;
class Stopper {
 public:
  Stopper() { KWDBDynamicThreadPool::GetThreadPool().Init(8, &g_ctx_); }
  ~Stopper() { KWDBDynamicThreadPool::GetThreadPool().Stop(); }
};

static Stopper s;
using namespace roachpb;
using namespace kwdbts;
std::vector<roachpb::DataType> dtypes{DataType::TIMESTAMP, DataType::DOUBLE};
class VacuumTest : public testing::Test {
 protected:
  kwdbContext_p ctx_ = &g_ctx_;
  EngineOptions opts_;

  TSTableID table_id = 12315;
  roachpb::CreateTsTable meta;

  VacuumTest() {
    EngineOptions::vgroup_max_num = 1;
    EngineOptions::g_dedup_rule = DedupRule::KEEP_EXPERIMENTAL;
    EngineOptions::mem_segment_max_size = INT32_MAX;
    EngineOptions::max_last_segment_num = 0;
    EngineOptions::max_compact_num = 2;
    EngineOptions::min_rows_per_block = 1;
    opts_.db_path = "./tsdb";
  }

  std::unique_ptr<TsDBSchemaManager> db_schema_mgr = nullptr;
  std::unique_ptr<TsEngineSchemaManager> schema_mgr_;
  std::shared_ptr<TsTableSchemaManager> table_schema_mgr_;
  const std::vector<AttributeInfo>* metric_schema_{nullptr};
  std::vector<TagInfo> tag_schema_;

  std::shared_ptr<TsVGroup> vgroup_;
  std::shared_mutex wal_level_mutex;

  void SetUp() override {
    fs::remove_all("./tsdb");
    fs::remove_all("./schema");

    InitKWDBContext(ctx_);
    db_schema_mgr = std::make_unique<TsDBSchemaManager>(opts_.db_path);
    schema_mgr_ = std::make_unique<TsEngineSchemaManager>(opts_.db_path + "/schema", db_schema_mgr.get());
    schema_mgr_->Init(nullptr);
    db_schema_mgr->Init(schema_mgr_.get());

    ConstructRoachpbTableWithTypes(&meta, table_id, dtypes);
    std::shared_ptr<TsTable> ts_table;

    ASSERT_EQ(schema_mgr_->CreateTable(ctx_, 1, table_id, &meta), SUCCESS);
    ASSERT_EQ(schema_mgr_->GetTableSchemaMgr(table_id, table_schema_mgr_), KStatus::SUCCESS);
    ASSERT_EQ(table_schema_mgr_->GetMetricMeta(1, &metric_schema_), KStatus::SUCCESS);
    ASSERT_EQ(table_schema_mgr_->GetTagMeta(1, tag_schema_), KStatus::SUCCESS);

    vgroup_ = std::make_shared<TsVGroup>(&opts_, 1, schema_mgr_.get(), &wal_level_mutex, nullptr, false);
    ASSERT_EQ(vgroup_->Init(ctx_), KStatus::SUCCESS);
  }
  void TearDown() override { vgroup_.reset(); }

  ~VacuumTest() {}
};

TEST_F(VacuumTest, ZDP49302) {
  setenv("KW_VACUUM_TIME", "0", true);
  for (int i = 0; i < 2; ++i) {
    auto payload = GenRowPayload(*metric_schema_, tag_schema_, table_id, 1, 1, 100, 1864000000 * i, 1);
    TsRawPayloadRowParser parser{metric_schema_};
    TsRawPayload p{metric_schema_};
    p.ParsePayLoadStruct(payload);
    auto ptag = p.GetPrimaryTag();
    vgroup_->PutData(ctx_, table_schema_mgr_, 0, &ptag, 1, p, false);
    free(payload.data);
  }

  std::vector<KwTsSpan> ts_spans;
  ts_spans.push_back({0, 0});
  vgroup_->DeleteData(ctx_, table_id, 1, 5000, ts_spans);

  ASSERT_EQ(vgroup_->Flush(), SUCCESS);
  ASSERT_EQ(vgroup_->Vacuum(ctx_, false), SUCCESS);
  ASSERT_EQ(vgroup_->Vacuum(ctx_, false), SUCCESS);
  ASSERT_EQ(vgroup_->Vacuum(ctx_, false), SUCCESS);
  ASSERT_EQ(vgroup_->Vacuum(ctx_, false), SUCCESS);
  ASSERT_EQ(vgroup_->Vacuum(ctx_, false), SUCCESS);
  ASSERT_EQ(vgroup_->Vacuum(ctx_, false), SUCCESS);
  ASSERT_EQ(vgroup_->Vacuum(ctx_, false), SUCCESS);

  int nblock_file = 0;

  for (auto ent : fs::directory_iterator("tsdb/vg_001/db00001_+0000000000000")) {
    std::string name = ent.path().filename().string();
    nblock_file += name.find("block.ver") != std::string::npos;
  }

  EXPECT_LE(nblock_file, 1);
}

TEST_F(VacuumTest, ZDP51351) {
  // 设置参数
  EngineOptions::max_last_segment_num = 3;
  EngineOptions::min_rows_per_block = 1000;
  EngineOptions::max_rows_per_block = 1000;
  vgroup_ = std::make_shared<TsVGroup>(&opts_, 1, schema_mgr_.get(), &wal_level_mutex, nullptr, true);
  vgroup_->Init(nullptr);


  // Use a heap-allocated promise (shared_ptr) so the worker thread can safely
  // call set_value() even if TestBody() has already returned due to a timeout.
  // The lambda captures the shared_ptr by value, keeping the promise alive for
  // the lifetime of the thread.
  auto success = std::make_shared<std::promise<bool>>();
  auto f = success->get_future();

  auto worker = [this, success]() {
    // 执行5轮写入操作
    for (int round = 0; round < 5; ++round) {
      // 每轮写入8个设备，设备ID为 [1<<9, 2<<9, ..., 8<<9] = [512, 1024, 1536, 2048, 2560, 3072, 3584, 4096]
      for (int i = 1; i <= 8; ++i) {
        int device_id = i << 9;
        auto payload = GenRowPayload(*metric_schema_, tag_schema_, table_id, 1, device_id, 1, 0, 1);
        TsRawPayloadRowParser parser{metric_schema_};
        TsRawPayload p{metric_schema_};
        p.ParsePayLoadStruct(payload);
        auto ptag = p.GetPrimaryTag();
        vgroup_->PutData(ctx_, table_schema_mgr_, 0, &ptag, device_id, p, false);
        free(payload.data);
        EXPECT_EQ(vgroup_->Flush(), KStatus::SUCCESS);
        // EXPECT_EQ(vgroup_->Compact(), KStatus::SUCCESS);
      }
      auto payload = GenRowPayload(*metric_schema_, tag_schema_, table_id, 1, 1, 1, 30ULL * 24 * 3600 * 1000, 1);
      TsRawPayloadRowParser parser{metric_schema_};
      TsRawPayload p{metric_schema_};
      p.ParsePayLoadStruct(payload);
      auto ptag = p.GetPrimaryTag();
      vgroup_->PutData(ctx_, table_schema_mgr_, 0, &ptag, 1, p, false);
      free(payload.data);
      EXPECT_EQ(vgroup_->Flush(), KStatus::SUCCESS);
    }

    // 直接调用Vacuum，预期不会卡死
    vgroup_->Vacuum(ctx_, true);
    success->set_value(true);
  };

  std::thread t(worker);
  t.detach();

  auto status = f.wait_for(std::chrono::seconds{120});
  if (status == std::future_status::timeout) {
    FAIL() << "Vacuum is blocked";
  }
}
