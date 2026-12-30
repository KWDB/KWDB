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

#include <memory>
#include <numeric>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "ts_agg.h"
#include "ts_bitmap.h"
#include "ts_blkspan_type_convert.h"
#include "ts_block.h"
#include "ts_bufferbuilder.h"
#include "ts_compressor.h"
#include "ts_mem_segment_mgr.h"

namespace kwdbts {
inline bool TsBlock::HasPreAgg(uint32_t begin_row_idx, uint32_t row_num) {
  return false;
}

inline KStatus TsBlock::GetPreCount(uint32_t blk_col_idx,
                                    const std::vector<FixedBlockAggColumnLayout>* fixed_block_agg_layout,
                                    TsScanStats* ts_scan_stats, uint16_t& count) {
  return KStatus::FAIL;
}

inline KStatus TsBlock::GetPreSum(uint32_t blk_col_idx,
                                  const std::vector<FixedBlockAggColumnLayout>* fixed_block_agg_layout,
                                  int32_t size, TsScanStats* ts_scan_stats,
                                  void* &pre_sum, bool& is_overflow) {
  return KStatus::FAIL;
}

inline KStatus TsBlock::GetPreMax(uint32_t blk_col_idx,
                                  const std::vector<FixedBlockAggColumnLayout>* fixed_block_agg_layout,
                                  TsScanStats* ts_scan_stats, void* &pre_max) {
  return KStatus::FAIL;
}

inline KStatus TsBlock::GetPreMin(uint32_t blk_col_idx,
                                  const std::vector<FixedBlockAggColumnLayout>* fixed_block_agg_layout,
                                  int32_t size, TsScanStats* ts_scan_stats, void* &pre_min) {
  return KStatus::FAIL;
}


inline KStatus TsBlock::UpdateFirstLastCandidates(const std::vector<k_uint32>& ts_scan_cols,
                                                const std::vector<AttributeInfo>* schema,
                                                std::vector<k_uint32>& first_col_idxs,
                                                std::vector<k_uint32>& last_col_idxs,
                                                std::vector<AggCandidate>& candidates) {
  return KStatus::SUCCESS;
}

KStatus TsBlockSpan::GenDataConvert(uint32_t blk_version, uint32_t scan_version,
  const std::shared_ptr<TsTableSchemaManager>& tbl_schema_mgr, std::shared_ptr<TSBlkDataTypeConvert>& ret) {
  assert(blk_version > 0);
  if (scan_version > 0 && blk_version != scan_version) {
    ret = std::make_shared<TSBlkDataTypeConvert>(blk_version, scan_version, tbl_schema_mgr);
    auto s = ret->Init();
    if (s != SUCCESS) {
      LOG_ERROR("GenDataConvert Init failed!");
      return KStatus::FAIL;
    }
  } else {
    ret = nullptr;
  }
  return KStatus::SUCCESS;
}

KStatus TsBlockSpan::MakeNewBlockSpan(TsBlockSpan* src_blk_span, uint32_t vgroup_id, TSEntityID entity_id,
                                      std::shared_ptr<TsBlock> block, int start, int nrow,
                                      const std::shared_ptr<MMapMetricsTable>& scan_schema,
                                      const std::shared_ptr<TsTableSchemaManager>& tbl_schema_mgr,
                                      std::shared_ptr<TsBlockSpan>& ret) {
  if (src_blk_span == nullptr || (src_blk_span->block_->GetTableVersion() != block->GetTableVersion())) {
    std::shared_ptr<TSBlkDataTypeConvert> convert = nullptr;
    auto s = GenDataConvert(block->GetTableVersion(), scan_schema->GetVersion(), tbl_schema_mgr, convert);
    if (s != KStatus::SUCCESS) {
      LOG_ERROR("TsBlockSpan::MakeNewBlockSpan, entity_id=%lu", entity_id);
      return s;
    }
    ret = std::make_shared<TsBlockSpan>(vgroup_id, entity_id, std::move(block), start, nrow, convert, scan_schema);
  } else {
    ret = std::make_shared<TsBlockSpan>(*src_blk_span, std::move(block), start, nrow, entity_id);
  }
  return KStatus::SUCCESS;
}

KStatus TsBlockSpan::GenMergeRowData(std::list<std::shared_ptr<kwdbts::TsBlockSpan>>& dedup_block_spans,
                                     const std::shared_ptr<TsTableSchemaManager>& tbl_schema_manager,
                                     std::shared_ptr<TsSliceGuard>& row_data) {
  assert(!dedup_block_spans.empty());
  TSTableID table_id = dedup_block_spans.front()->GetTableID();
  uint32_t scan_version = dedup_block_spans.front()->GetScanVersion();
  std::shared_ptr<MMapMetricsTable> schema_tbl;
  auto s = tbl_schema_manager->GetMetricSchema(scan_version, &schema_tbl);
  if (s != KStatus::SUCCESS) {
    LOG_ERROR("TsBlockSpan::GenMergeRowData GetMetricSchema failed, table_id=%lu", table_id);
    return s;
  }

  auto& attrs = *schema_tbl->getSchemaInfoExcludeDroppedPtr();
  TsRawPayloadRowBuilder builder(attrs);
  for (uint32_t idx = 0; idx < attrs.size(); ++idx) {
    for (auto it = dedup_block_spans.rbegin(); it != dedup_block_spans.rend(); ++it) {
      bool is_valid = false;
      char* value = nullptr;
      size_t length = 0;
      std::unique_ptr<TsBitmapBase> bitmap;
      if (isVarLenType(attrs[idx].type)) {
        TSSlice result;
        DataFlags flag;
        s = (*it)->GetVarLenTypeColAddr(0, idx, flag, result);
        if (s != KStatus::SUCCESS) {
          LOG_ERROR("GetVarLenTypeColAddr failed.");
          return s;
        }
        if (flag == DataFlags::kValid) {
          is_valid = true;
          value = result.data;
          length = result.len;
        }
      } else {
        char* result;
        s = (*it)->GetFixLenColAddr(idx, &result, &bitmap);
        if (s != KStatus::SUCCESS) {
          LOG_ERROR("GetFixLenColAddr failed.");
          return s;
        }
        if (bitmap->At(0) == DataFlags::kValid) {
          is_valid = true;
          value = result;
          length = attrs[idx].size;
        }
      }
      if (is_valid) {
        builder.SetColValue(idx, {value, length});
        break;
      }
    }
  }

  size_t bitmap_len;
  size_t fixed_tuple_len;
  size_t var_part_len;
  builder.GetRowInfo(bitmap_len, fixed_tuple_len, var_part_len);

  // generate row struct just as
  TsBufferBuilder tmp_builder(8 + bitmap_len + fixed_tuple_len + var_part_len);
  row_data = std::make_shared<TsSliceGuard>(tmp_builder.GetBuffer());
  KUint32(row_data->data()) = MAX_PAYLOAD_VERSION;
  KUint16(row_data->data() + 4) = TSPayloadRowStructType::TS_PAYLOAD_ROW_TYPE_TUPLE;
  KUint16(row_data->data() + 6) = 0;
  TSSlice result{row_data->data() + 8, row_data->size() - 8};
  bool ret = builder.Build(&result, false);
  if (!ret) {
    LOG_ERROR("TSRowPayloadBuilder::BuildNoTagPayload failed.");
    return KStatus::FAIL;
  }
  return KStatus::SUCCESS;
}

KStatus TsBlockSpan::MakeMergeBlockSpan(std::list<std::shared_ptr<kwdbts::TsBlockSpan>>& dedup_block_spans,
                                        uint32_t scan_version,
                                        const std::shared_ptr<TsTableSchemaManager>& tbl_schema_manager,
                                        std::shared_ptr<kwdbts::TsBlockSpan>& block_span) {
  assert(!dedup_block_spans.empty());
  std::shared_ptr<TsBlockSpan>& first_block_span = dedup_block_spans.front();

  TsBlockSpan* template_blk_span = nullptr;
  std::shared_ptr<MMapMetricsTable> scan_schema;
  auto s = tbl_schema_manager->GetMetricSchema(scan_version, &scan_schema);
  if (s != KStatus::SUCCESS) {
    LOG_ERROR("get metric schema failed, table_id=%lu, table_version=%d",
              tbl_schema_manager->GetTableId(), scan_version)
    return s;
  }
  for (auto& dedup_block_span : dedup_block_spans) {
    if (dedup_block_span->GetScanVersion() != scan_version) {
      std::shared_ptr<TsBlockSpan> cur_span;
      s = MakeNewBlockSpan(template_blk_span, dedup_block_span->GetVGroupID(), dedup_block_span->GetEntityID(),
                           dedup_block_span->GetTsBlock(), 0, 1, scan_schema, tbl_schema_manager, cur_span);
      if (s != KStatus::SUCCESS) {
        LOG_ERROR("MakeNewBlockSpan failed.");
        return s;
      }
      dedup_block_span = cur_span;
    }
  }

  std::shared_ptr<TsSliceGuard> row_data_guard = nullptr;
  s = GenMergeRowData(dedup_block_spans, tbl_schema_manager, row_data_guard);
  if (s != KStatus::SUCCESS) {
    LOG_ERROR("GenMergeRowData failed.");
    return s;
  }

  std::shared_ptr<TsMemSegBlock> mem_block = std::make_shared<TsMemSegBlock>(std::shared_ptr<TsMemSegment>(nullptr));
  TSMemSegRowDataWithGuard& dedup_row_data = mem_block->AllocateRow(tbl_schema_manager->GetDbID(),
                                                                    first_block_span->GetTableID(), scan_version,
                                                                    first_block_span->GetEntityID(),
                                                                    scan_schema->getSchemaInfoExcludeDroppedPtr());
  dedup_row_data.SetData(first_block_span->GetTS(0), dedup_block_spans.back()->GetLastOSN());
  dedup_row_data.SetRowData(row_data_guard);
  mem_block->SetMemoryAddrSafe();
  mem_block->InsertRow(&dedup_row_data);

  std::shared_ptr<TSBlkDataTypeConvert> empty_convert = nullptr;
  const std::vector<AttributeInfo>* scan_attrs{nullptr};
  tbl_schema_manager->GetColumnsExcludeDroppedPtr(&scan_attrs, scan_version);
  block_span = std::make_shared<TsBlockSpan>(first_block_span->GetVGroupID(), first_block_span->GetEntityID(), mem_block, 0,
                                             1, empty_convert, scan_schema);
  return KStatus::SUCCESS;
}

TsBlockSpan::TsBlockSpan(uint32_t vgroup_id, TSEntityID entity_id, std::shared_ptr<TsBlock> tmp_block, int start, int nrow,
                         std::shared_ptr<TSBlkDataTypeConvert>& convert,
                         const std::shared_ptr<MMapMetricsTable>& scan_schema)
    : block_(std::move(tmp_block)),
      vgroup_id_(vgroup_id),
      entity_id_(entity_id),
      start_row_(start),
      nrow_(nrow),
      scan_schema_(scan_schema),
      convert_(convert) {
  uint32_t scan_version = 1;
  if (scan_schema) {
    scan_attrs_ = scan_schema->getSchemaInfoExcludeDroppedPtr();
    scan_version = scan_schema->GetVersion();
  }
  assert(nrow_ >= 1);
  if (convert == nullptr) {
    assert(block_->GetTableVersion() == scan_version);
  } else {
    assert(convert->scan_version_ == scan_version && convert->block_version_ == block_->GetTableVersion());
  }
  has_pre_agg_ = block_->HasPreAgg(start_row_, nrow_) && convert_ == nullptr;
  (void)scan_version;  // avoid "set but not used" warning in release build
}

TsBlockSpan::TsBlockSpan(const TsBlockSpan& src, std::shared_ptr<TsBlock> tmp_block, int start, int nrow, TSEntityID e_id)
    : block_(std::move(tmp_block)),
      vgroup_id_(src.vgroup_id_),
      entity_id_(e_id == 0 ? src.entity_id_ : e_id),
      start_row_(start),
      nrow_(nrow),
      scan_schema_(src.scan_schema_),
      scan_attrs_(src.scan_attrs_),
      convert_(src.convert_) {
  // NOTE: scan_schema_ MUST be copied together with scan_attrs_, because scan_attrs_ is a bare
  // pointer into the AttributeInfo vector owned by the MMapMetricsTable referenced by scan_schema_.
  // Without holding the shared_ptr here, this span would only borrow scan_attrs_ from `src` and
  // become dangling once `src` (or any other span sharing that schema) is destroyed.  That used to
  // crash background partition aggregation in TsEntityBlock::GetMetricColValue when LoadColData
  // cached the dangling schema pointer in TsEntityBlock::metric_schema_.
  assert(src.block_->GetTableVersion() == block_->GetTableVersion());
  has_pre_agg_ = block_->HasPreAgg(start_row_, nrow_) && convert_ == nullptr;
}

bool TsBlockSpan::operator<(const TsBlockSpan& other) const {
  if (entity_id_ != other.entity_id_) {
    return entity_id_ < other.entity_id_;
  } else {
    timestamp64 ts = block_->GetTS(start_row_);
    timestamp64 other_ts = other.block_->GetTS(other.start_row_);
    if (ts != other_ts) {
      return ts < other_ts;
    } else {
      uint64_t seq_no = *block_->GetOSNAddr(start_row_);
      uint64_t other_seq_no = *other.block_->GetOSNAddr(other.start_row_);
      return seq_no > other_seq_no;
    }
  }
}

KStatus TsBlockSpan::BuildCompressedData(TsBufferBuilder* data) {
  KStatus s = KStatus::SUCCESS;
  // compressor manager
  const auto& mgr = CompressorManager::GetInstance();
  // init col offsets
  uint32_t block_data_begin_offset = data->size();
  size_t col_offsets_len = (scan_attrs_->size() + 1) * sizeof(uint32_t);
  std::vector<uint32_t> col_offset((col_offsets_len / sizeof(uint32_t)), 0);
  data->append(reinterpret_cast<char*>(col_offset.data()), col_offsets_len);
  TsBufferBuilder agg_data;
  std::string sparse_agg_bitmap(GetSparseBlockAggBitmapSize(scan_attrs_->size()), '\0');
  // init lsn col data
  {
    DATATYPE d_type = DATATYPE::K_INT64;
    size_t d_size = sizeof(uint64_t);
    TsBufferBuilder lsn_data;
    for (int row_idx = 0; row_idx < nrow_; ++row_idx) {
      lsn_data.append(reinterpret_cast<const char*>(block_->GetOSNAddr(start_row_ + row_idx)), d_size);
    }
    TsBufferBuilder compressed;
    // LSN use default algorithm
    auto [first, second] = mgr.GetDefaultAlgorithm(d_type);
    TSSlice plain = lsn_data.AsSlice();
    mgr.CompressData(plain, nullptr, nrow_, &compressed, first, second, 0);
    data->append(compressed.AsSlice());
    // block data offset
    uint32_t column_block_offset = data->size() - block_data_begin_offset - col_offsets_len;
    memcpy(data->data() + block_data_begin_offset, &column_block_offset, sizeof(uint32_t));
  }
  // init column block data && column agg data
  for (uint32_t scan_idx = 0; scan_idx < scan_attrs_->size(); ++scan_idx) {
    bool has_bitmap = scan_idx > 0;
    DATATYPE col_type = scan_idx != 0 ? static_cast<DATATYPE>((*scan_attrs_)[scan_idx].type)
                      : DATATYPE::TIMESTAMP64;
    int32_t d_size = (*scan_attrs_)[scan_idx].size;
    bool is_var_col = isVarLenType(col_type);
    TsBitmapBase* b = nullptr;
    std::unique_ptr<TsBitmapBase> bitmap;
    std::string ts_col_data;
    std::string null_col_data;
    char* fixed_col_value_addr;
    std::string var_offset_data;
    var_offset_data.resize(nrow_ * sizeof(uint32_t));
    std::string var_data;
    std::vector<string> var_rows;
    if (!is_var_col) {
      s = GetFixLenColAddr(scan_idx, &fixed_col_value_addr, &bitmap);
      if (s != KStatus::SUCCESS) {
        LOG_ERROR("GetFixLenColAddr failed. col id [%u]", scan_idx);
        return s;
      }
      if (scan_idx == 0) {
        for (size_t i = 0; i < nrow_; ++i) {
          ts_col_data.append(fixed_col_value_addr + i * d_size, sizeof(timestamp64));
        }
        fixed_col_value_addr = ts_col_data.data();
      }
      if (fixed_col_value_addr == nullptr) {
        null_col_data.resize(static_cast<size_t>(nrow_) * static_cast<size_t>(d_size));
        fixed_col_value_addr = null_col_data.data();
        bitmap = std::make_unique<TsUniformBitmap<DataFlags::kNull>>(nrow_);
      } else if (bitmap->GetCount() == 0) {
        bitmap = std::make_unique<TsUniformBitmap<DataFlags::kValid>>(nrow_);
      }
    } else {
      if (!IsColExist(scan_idx)) {
        bitmap = std::make_unique<TsUniformBitmap<DataFlags::kNull>>(nrow_);
      } else {
        if (has_bitmap) {
          s = GetColBitmap(scan_idx, &bitmap);
          if (s != KStatus::SUCCESS) {
            LOG_ERROR("GetColBitmap failed. col id [%u]", scan_idx);
            return s;
          }
        }
        for (size_t i = 0; i < nrow_; ++i) {
          DataFlags flag;
          TSSlice var_slice;
          s = GetVarLenTypeColAddr(i, scan_idx, flag, var_slice);
          if (s != KStatus::SUCCESS) {
            LOG_ERROR("GetVarLenTypeColAddr failed. rowidx[%lu] colid[%u]", i, scan_idx)
            return s;
          }
          if (flag == kValid) {
            var_data.append(var_slice.data, var_slice.len);
            var_rows.emplace_back(var_slice.data, var_slice.len);
          }
          uint32_t var_offset = var_data.size();
          memcpy(var_offset_data.data() + i * sizeof(uint32_t), &var_offset, sizeof(uint32_t));
        }
      }
    }
    // compress bitmap
    if (has_bitmap) {
      mgr.CompressBitmap(bitmap.get(), data);
      b = bitmap.get();
    }
    auto [first, second] = mgr.GetAlgorithm(static_cast<DATATYPE>(col_type), (*scan_attrs_)[scan_idx]);
    // auto [first, second] = mgr.GetDefaultAlgorithm(static_cast<DATATYPE>(d_type));
    if (is_var_col) {
      // varchar use Gorilla algorithm
      first = EncodeAlgo::kSimple8B_V2_u32;
      // var offset data
      TsBufferBuilder compressed;
      bool ok = mgr.CompressData({var_offset_data.data(), var_offset_data.size()},
                                 nullptr, nrow_, &compressed, first, second, (*scan_attrs_)[scan_idx].compress_level);
      if (!ok) {
        LOG_ERROR("Compress var offset data failed. vg_id [%u] entity_id [%lu] col_id[%u]",
          vgroup_id_, entity_id_, scan_idx)
        return KStatus::FAIL;
      }
      uint32_t compressed_len = compressed.size();
      data->append(reinterpret_cast<const char *>(&compressed_len), sizeof(uint32_t));
      data->append(compressed.AsSlice());
      // var data
      compressed.clear();
      ok = mgr.CompressVarchar({var_data.data(), var_data.size()}, &compressed, EngineOptions::compression_algorithm,
        (*scan_attrs_)[scan_idx].compress_level);
      if (!ok) {
        LOG_ERROR("Compress var data failed. vg_id [%u] entity_id [%lu] col_id[%u]", vgroup_id_, entity_id_, scan_idx)
        return KStatus::FAIL;
      }
      data->append(compressed.AsSlice());
    } else {
      // compress col data & write to buffer
      TsBufferBuilder compressed;
      size_t col_size = scan_idx == 0 ? 8 : d_size;
      TSSlice plain{const_cast<char*>(fixed_col_value_addr), nrow_ * col_size};
      mgr.CompressData(plain, b, nrow_, &compressed, first, second, (*scan_attrs_)[scan_idx].compress_level);
      data->append(compressed.AsSlice());
    }
    // block data offset
    uint32_t column_block_offset = data->size() - block_data_begin_offset - col_offsets_len;
    memcpy(data->data() + block_data_begin_offset + sizeof(uint32_t) * (scan_idx + 1),
           &column_block_offset, sizeof(uint32_t));

    // column agg data
    TsBufferBuilder col_agg;
    uint16_t count = 0;
    if (!is_var_col && !IsBlockAggCountOnlyType(col_type)) {
      string max, min, sum;
      int32_t col_size = scan_idx == 0 ? 8 : d_size;
      max.resize(col_size, '\0');
      min.resize(col_size, '\0');
      // count: 2 bytes
      // max/min: col size
      // sum: 1 byte is_overflow + 8 byte result (int64_t or double)
      sum.resize(9, '\0');

      DATATYPE type = static_cast<DATATYPE>((*scan_attrs_)[scan_idx].type);
      AggCalculatorV2 aggCalc(fixed_col_value_addr, b, type, d_size, nrow_);
      auto is_not_null = (*scan_attrs_)[scan_idx].isFlag(AINFO_NOT_NULL);
      bool is_overflow = false;
      s = aggCalc.CalcAggForFlush(is_not_null, is_overflow, count, max.data(), min.data(), sum.data() + 1);
      if (s != KStatus::SUCCESS) {
        return s;
      }
      *reinterpret_cast<bool *>(sum.data()) = is_overflow;
      int agg_size = 0;
      if (isSumType(col_type)) {
        agg_size = sizeof(uint16_t) + 2 * static_cast<size_t>(col_size) + 9;
      } else {
        agg_size = sizeof(uint16_t) + 2 * static_cast<size_t>(col_size);
      }
      col_agg.resize(agg_size);
      memcpy(col_agg.data(), &count, sizeof(uint16_t));
      if (0 != count) {
        memcpy(col_agg.data() + sizeof(uint16_t), max.data(), col_size);
        memcpy(col_agg.data() + sizeof(uint16_t) + col_size, min.data(), col_size);
        if (isSumType(col_type)) {
          memcpy(col_agg.data() + sizeof(uint16_t) + static_cast<size_t>(col_size) * 2, sum.data(), 9);
        }
      }
    } else {
      count = is_var_col ? static_cast<uint16_t>(var_rows.size())
                         : static_cast<uint16_t>(bitmap->GetValidCount());
      col_agg.resize(sizeof(uint16_t));
      memcpy(col_agg.data(), &count, sizeof(uint16_t));
    }
    if (count != 0) {
      SetSparseBlockAggColumn(sparse_agg_bitmap.data(), scan_idx);
      agg_data.append(col_agg.AsSlice());
    }
  }
  // append column agg data
  data->append(sparse_agg_bitmap);
  data->append(agg_data.AsSlice());
  return s;
}

KStatus TsBlockSpan::GetCompressData(TsBufferBuilder* data) {
  assert(nrow_ > 0);
  // compressed data
  uint32_t table_version;
  if (!convert_) {
    table_version = block_->GetTableVersion();
  } else {
    table_version = convert_->scan_version_;
  }

  if (!EngineOptions::force_re_compress) {
    KStatus s = block_->GetCompressDataFromFile(table_version, nrow_, data);
    if (s == KStatus::SUCCESS) {
      return s;
    }
  }
  // build compressed data
  KStatus s = BuildCompressedData(data);
  if (s != KStatus::SUCCESS) {
    return s;
  }
  return KStatus::SUCCESS;
}

void TsBlockSpan::GetTSRange(timestamp64* min_ts, timestamp64* max_ts) {
  *min_ts = block_->GetTS(start_row_);
  *max_ts = block_->GetTS(start_row_ + nrow_ - 1);
}

KStatus TsBlockSpan::GetColBitmap(uint32_t scan_idx, std::unique_ptr<TsBitmapBase>* bitmap,
                                  TsScanStats* ts_scan_stats) const {
  if (!convert_) {
    if ((*scan_attrs_)[scan_idx].isFlag(AINFO_NOT_NULL)) {
      *bitmap = std::make_unique<TsUniformBitmap<DataFlags::kValid>>(nrow_);
      return SUCCESS;
    }
    std::unique_ptr<TsBitmapBase> blk_bitmap;
    auto s = block_->GetColBitmap(scan_idx, scan_attrs_, &blk_bitmap, ts_scan_stats);
    if (s != SUCCESS) {
      return s;
    }
    *bitmap = blk_bitmap->Slice(start_row_, nrow_);
    return SUCCESS;
  }
  return convert_->GetColBitmap(this, scan_idx, bitmap, ts_scan_stats);
}

KStatus TsBlockSpan::GetFixLenColAddr(uint32_t scan_idx, char** value, std::unique_ptr<TsBitmapBase>* bitmap,
                                      TsScanStats* ts_scan_stats, DirectColumnDataCopy* direct_copy) const {
  assert(direct_copy == nullptr || direct_copy->copied_to_dest == false);
  if (!convert_) {
    auto s = GetColBitmap(scan_idx, bitmap, ts_scan_stats);
    if (s != KStatus::SUCCESS) {
      LOG_ERROR("GetColBitmap failed. col id [%u]", scan_idx);
      return s;
    }
    char* blk_value;
    if (direct_copy) {
      // Update the start row since only TsBlockSpan knows
      direct_copy->start_row = start_row_;
    }
    s = block_->GetColAddr(scan_idx, scan_attrs_, &blk_value, ts_scan_stats, direct_copy);
    if (s != KStatus::SUCCESS) {
      LOG_ERROR("GetColAddr failed. col id [%u]", scan_idx);
      return s;
    }
    *value = blk_value + static_cast<size_t>((*scan_attrs_)[scan_idx].size) * static_cast<size_t>(start_row_);
    assert(bitmap->get() != nullptr);
    return SUCCESS;
  }
  return convert_->GetFixLenColAddr(this, scan_idx, value, bitmap, ts_scan_stats);
}

KStatus TsBlockSpan::GetVarLenTypeColAddr(uint32_t row_idx, uint32_t scan_idx, DataFlags& flag, TSSlice& data,
                                          TsScanStats* ts_scan_stats) const {
  if (!convert_) {
    std::unique_ptr<TsBitmapBase> blk_bitmap;
    auto s = block_->GetColBitmap(scan_idx, scan_attrs_, &blk_bitmap, ts_scan_stats);
    if (s != KStatus::SUCCESS) {
      LOG_ERROR("GetColBitmap failed. col id [%u]", scan_idx);
      return s;
    }
    flag = blk_bitmap->At(start_row_ + row_idx);
    if (flag != DataFlags::kValid) {
      data = {nullptr, 0};
      return KStatus::SUCCESS;
    }
    TSSlice orig_value;
    s = block_->GetValueSlice(start_row_ + row_idx, scan_idx, scan_attrs_, orig_value, ts_scan_stats);
    if (s != KStatus::SUCCESS) {
      LOG_ERROR("GetValueSlice failed. rowidx[%u] colid[%u]", row_idx, scan_idx);
      return s;
    }
    data = orig_value;
    return KStatus::SUCCESS;
  }
  return convert_->GetVarLenTypeColAddr(this, row_idx, scan_idx, flag, data, ts_scan_stats);
}

KStatus TsBlockSpan::GetVarLenTypeColAddr(uint32_t row_idx, uint32_t scan_idx, TSSlice& data,
                                          TsScanStats* ts_scan_stats) const {
  if (!convert_) {
    TSSlice orig_value;
    auto s = block_->GetValueSlice(start_row_ + row_idx, scan_idx, scan_attrs_, orig_value, ts_scan_stats);
    if (s != KStatus::SUCCESS) {
      LOG_ERROR("GetValueSlice failed. rowidx[%u] colid[%u]", row_idx, scan_idx);
      return s;
    }
    data = orig_value;
    return KStatus::SUCCESS;
  }
  DataFlags flag;
  return convert_->GetVarLenTypeColAddr(this, row_idx, scan_idx, flag, data, ts_scan_stats);
}

void TsBlockSpan::SplitFront(int row_num, shared_ptr<TsBlockSpan>& front_span) {
  assert(row_num <= nrow_);
  assert(block_ != nullptr);
  SplitFrontImpl(row_num, front_span);
}

void TsBlockSpan::SplitBack(int row_num, shared_ptr<TsBlockSpan>& back_span) {
  assert(row_num <= nrow_);
  assert(block_ != nullptr);
  SplitBackImpl(row_num, back_span);
}

KStatus TsBlockSpan::GetCount(uint32_t scan_idx, TsScanStats* ts_scan_stats, uint32_t& count) {
  if (has_pre_agg_) {
    uint16_t pre_count = 0;
    auto s = GetPreCount(scan_idx, ts_scan_stats, pre_count);
    if (s != KStatus::SUCCESS) {
      return s;
    }
    count = pre_count;
    return KStatus::SUCCESS;
  }

  std::unique_ptr<TsBitmapBase> bitmap;
  auto s = GetColBitmap(scan_idx, &bitmap, ts_scan_stats);
  if (s != KStatus::SUCCESS) {
    return s;
  }
  count = bitmap->GetValidCount();
  if (ts_scan_stats) {
    ++ts_scan_stats->block_pre_agg_miss_count;
  }
  return KStatus::SUCCESS;
}

template <class, class = void>
struct SumTypeHelper;

template <class T>
struct SumTypeHelper<T, std::enable_if_t<std::is_integral_v<T>>> {
  using type = __int128;
};

template <class T>
struct SumTypeHelper<T, std::enable_if_t<std::is_floating_point_v<T>>> {
  using type = double;
};

template <class T>
using sumtype_t = typename SumTypeHelper<T>::type;

template <DATATYPE type>
auto TypeMapping() {
  if constexpr (type == DATATYPE::K_INT8) return int8_t{0};
  if constexpr (type == DATATYPE::K_INT16) return int16_t{0};
  if constexpr (type == DATATYPE::K_INT32) return int32_t{0};
  if constexpr (type == DATATYPE::K_INT64) return int64_t{0};
  if constexpr (type == DATATYPE::K_FLOAT) return float{0};
  if constexpr (type == DATATYPE::K_DOUBLE) return double{0};
}

template <DATATYPE type>
using dtype_t = decltype(TypeMapping<type>());

template <DATATYPE type>
static void GetSumFastPathImpl(const char* rawdata, int64_t count, bool& is_overflow, int64_t& sum_i64,
                               double& sum_f64) {
  auto data = reinterpret_cast<const dtype_t<type>*>(rawdata);
  auto sum = std::accumulate(data, data + count, sumtype_t<dtype_t<type>>{0});
  if constexpr (std::is_floating_point_v<dtype_t<type>>) {
    sum_f64 = sum;
    return;
  }
  if (sum > std::numeric_limits<int64_t>::max() || sum < std::numeric_limits<int64_t>::min()) {
    is_overflow = true;
    sum_f64 = sum;
    return;
  }
  sum_i64 = sum;
}

static KStatus GetSumFastPath(DATATYPE type, const char* value, int64_t row_num, bool& is_overflow, int64_t& sum_i64,
                              double& sum_f64) {
  switch (type) {
    case DATATYPE::K_INT8:
      GetSumFastPathImpl<DATATYPE::K_INT8>(value, row_num, is_overflow, sum_i64, sum_f64);
      break;
    case DATATYPE::K_INT16:
      GetSumFastPathImpl<DATATYPE::K_INT16>(value, row_num, is_overflow, sum_i64, sum_f64);
      break;
    case DATATYPE::K_INT32:
      GetSumFastPathImpl<DATATYPE::K_INT32>(value, row_num, is_overflow, sum_i64, sum_f64);
      break;
    case DATATYPE::K_INT64:
      GetSumFastPathImpl<DATATYPE::K_INT64>(value, row_num, is_overflow, sum_i64, sum_f64);
      break;
    case DATATYPE::K_FLOAT:
      GetSumFastPathImpl<DATATYPE::K_FLOAT>(value, row_num, is_overflow, sum_i64, sum_f64);
      break;
    case DATATYPE::K_DOUBLE:
      GetSumFastPathImpl<DATATYPE::K_DOUBLE>(value, row_num, is_overflow, sum_i64, sum_f64);
      break;
    default:
      LOG_ERROR("Not supported for sum, datatype: %d", type);
      return KStatus::FAIL;
  }

  return SUCCESS;
}

KStatus TsBlockSpan::GetSum(uint32_t scan_idx, TsScanStats* ts_scan_stats, bool can_use_pre_agg,
                            int64_t& sum_i64, double& sum_f64, bool& has_sum_result, bool& is_overflow) {
  KStatus ret;
  sum_i64 = 0;
  sum_f64 = 0.0;
  has_sum_result = false;
  int32_t type = GetColType(scan_idx);
  if (can_use_pre_agg && has_pre_agg_) {
    void* pre_sum = nullptr;
    ret = GetPreSum(scan_idx, ts_scan_stats, pre_sum, is_overflow);
    if (ret != KStatus::SUCCESS) {
      return ret;
    }
    if (pre_sum) {
      has_sum_result = true;
      if (DATATYPE::K_FLOAT == type || DATATYPE::K_DOUBLE == type || is_overflow) {
        sum_f64 = KDouble64(pre_sum);
      } else {
        sum_i64 = KInt64(pre_sum);
      }
    }
    return KStatus::SUCCESS;
  }

  if (ts_scan_stats) {
    ++ts_scan_stats->block_pre_agg_miss_count;
  }

  TsBitmapBase *pbitmap = nullptr;
  std::unique_ptr<TsBitmapBase> bitmap;

  char* value = nullptr;
  auto s = GetFixLenColAddr(scan_idx, &value, &bitmap);
  if (s != KStatus::SUCCESS) {
    LOG_ERROR("GetFixLenColAddr failed.");
    return s;
  }
  pbitmap = bitmap.get();
  int row_num = GetRowNum();
  int32_t size = GetColSize(scan_idx);
  bool all_valid = pbitmap->IsAllValid();
  bool col_not_null = IsColNotNull(scan_idx);
  if (all_valid) {
    has_sum_result = true;
    return GetSumFastPath(static_cast<DATATYPE>(type), value, row_num, is_overflow, sum_i64, sum_f64);
  }

  for (int row_idx = 0; row_idx < row_num; ++row_idx) {
    if (!col_not_null && !all_valid && pbitmap->At(row_idx) != DataFlags::kValid) {
      continue;
    }
    has_sum_result = true;
    void* current = reinterpret_cast<void*>((intptr_t)(value + row_idx * size));
    switch (type) {
      case DATATYPE::K_INT8: {
        if (!is_overflow) {
          is_overflow = AddAggInteger<int64_t, int8_t>(sum_i64, *reinterpret_cast<int8_t*>(current));
          ConvertToDoubleIfOverflow(is_overflow, sum_f64, sum_i64);
        }
        if (is_overflow) {
          AddAggFloat<double, int8_t>(sum_f64, (*(static_cast<int8_t*>(current))));
        }
        break;
      }
      case DATATYPE::K_INT16: {
        if (!is_overflow) {
          is_overflow = AddAggInteger<int64_t, int16_t>(sum_i64, *reinterpret_cast<int16_t*>(current));
          ConvertToDoubleIfOverflow(is_overflow, sum_f64, sum_i64);
        }
        if (is_overflow) {
          AddAggFloat<double, int16_t>(sum_f64, (*(static_cast<int16_t*>(current))));
        }
        break;
      }
      case DATATYPE::K_INT32: {
        if (!is_overflow) {
          is_overflow = AddAggInteger<int64_t, int32_t>(sum_i64, *reinterpret_cast<int32_t*>(current));
          ConvertToDoubleIfOverflow(is_overflow, sum_f64, sum_i64);
        }
        if (is_overflow) {
          AddAggFloat<double, int32_t>(sum_f64, (*(static_cast<int32_t*>(current))));
        }
        break;
      }
      case DATATYPE::K_INT64: {
        if (!is_overflow) {
          is_overflow = AddAggInteger<int64_t, int64_t>(sum_i64, *reinterpret_cast<int64_t*>(current));
          ConvertToDoubleIfOverflow(is_overflow, sum_f64, sum_i64);
        }
        if (is_overflow) {
          AddAggFloat<double, int64_t>(sum_f64, (*(static_cast<int64_t*>(current))));
        }
        break;
      }
      case DATATYPE::K_FLOAT: {
        AddAggFloat<double, float>(sum_f64, (*(static_cast<float*>(current))));
        break;
      }
      case DATATYPE::K_DOUBLE: {
        AddAggFloat<double, double>(sum_f64, (*(static_cast<double*>(current))));
        break;
      }
      default:
        LOG_ERROR("Not supported for sum, datatype: %d", type);
        return KStatus::FAIL;
        break;
    }
  }
  return KStatus::SUCCESS;
}

KStatus TsBlockSpan::GetMax(uint32_t scan_idx, TsScanStats* ts_scan_stats,  bool can_use_pre_agg,
                            void* &max, int32_t& max_row_idx) {
  if (can_use_pre_agg && has_pre_agg_) {
    return GetPreMax(scan_idx, ts_scan_stats, max);
  }

  KStatus ret;
  TsBitmapBase *pbitmap = nullptr;
  std::unique_ptr<TsBitmapBase> bitmap;

  max = nullptr;
  max_row_idx = -1;
  int row_num = GetRowNum();
  int32_t type = GetColType(scan_idx);
  int32_t size = scan_idx == 0 ? 8 : GetColSize(scan_idx);

  if (!IsVarLenType(scan_idx)) {
    char* value = nullptr;
    auto s = GetFixLenColAddr(scan_idx, &value, &bitmap);
    if (s != KStatus::SUCCESS) {
      LOG_ERROR("GetFixLenColAddr failed.");
      return s;
    }
    pbitmap = bitmap.get();
    for (int row_idx = 0; row_idx < row_num; ++row_idx) {
      if (!IsColNotNull(scan_idx) && pbitmap->At(row_idx) != DataFlags::kValid) {
        continue;
      }
      void* current = reinterpret_cast<void*>((intptr_t)(value + row_idx * size));
      if (nullptr == max || cmp(current, max, type, size) > 0) {
        max = current;
        max_row_idx = row_idx;
      }
    }
  } else {
    std::vector<int> row_idxs;
    std::vector<string> var_rows;
    for (int row_idx = 0; row_idx < row_num; ++row_idx) {
      TSSlice slice;
      DataFlags flag;
      ret = GetVarLenTypeColAddr(row_idx, scan_idx, flag, slice, ts_scan_stats);
      if (ret != KStatus::SUCCESS) {
        LOG_ERROR("GetVarLenTypeColAddr failed.");
        return ret;
      }
      if (flag == DataFlags::kValid) {
        var_rows.emplace_back(slice.data, slice.len);
        row_idxs.push_back(row_idx);
      }
    }
    if (!var_rows.empty()) {
      auto max_it = std::max_element(var_rows.begin(), var_rows.end());
      uint16_t len = max_it->length();
      max = std::malloc(len + kStringLenLen);
      KUint16(max) = len;
      memcpy(static_cast<char*>(max) + kStringLenLen, max_it->c_str(), max_it->length());
      max_row_idx = row_idxs[max_it - var_rows.begin()];
    }
  }
  if (ts_scan_stats) {
    ++ts_scan_stats->block_pre_agg_miss_count;
  }
  return KStatus::SUCCESS;
}

KStatus TsBlockSpan::GetMin(uint32_t scan_idx, TsScanStats* ts_scan_stats,  bool can_use_pre_agg,
                            void* &min, int32_t& min_row_idx) {
  if (can_use_pre_agg && has_pre_agg_) {
    return GetPreMin(scan_idx, ts_scan_stats, min);
  }

  KStatus ret;
  TsBitmapBase *pbitmap = nullptr;
  std::unique_ptr<TsBitmapBase> bitmap;

  min = nullptr;
  min_row_idx = -1;
  int row_num = GetRowNum();
  int32_t type = GetColType(scan_idx);
  int32_t size = scan_idx == 0 ? 8 : GetColSize(scan_idx);

  if (!IsVarLenType(scan_idx)) {
    char* value = nullptr;
    auto s = GetFixLenColAddr(scan_idx, &value, &bitmap);
    if (s != KStatus::SUCCESS) {
      LOG_ERROR("GetFixLenColAddr failed.");
      return s;
    }
    pbitmap = bitmap.get();
    for (int row_idx = 0; row_idx < row_num; ++row_idx) {
      if (!IsColNotNull(scan_idx) && pbitmap->At(row_idx) != DataFlags::kValid) {
        continue;
      }
      void* current = reinterpret_cast<void*>((intptr_t)(value + row_idx * size));
      if (nullptr == min || cmp(current, min, type, size) < 0) {
        min = current;
        min_row_idx = row_idx;
      }
    }
  } else {
    std::vector<int> row_idxs;
    std::vector<string> var_rows;
    for (int row_idx = 0; row_idx < row_num; ++row_idx) {
      TSSlice slice;
      DataFlags flag;
      ret = GetVarLenTypeColAddr(row_idx, scan_idx, flag, slice, ts_scan_stats);
      if (ret != KStatus::SUCCESS) {
        LOG_ERROR("GetVarLenTypeColAddr failed.");
        return ret;
      }
      if (flag == DataFlags::kValid) {
        var_rows.emplace_back(slice.data, slice.len);
        row_idxs.push_back(row_idx);
      }
    }
    if (!var_rows.empty()) {
      auto min_it = std::min_element(var_rows.begin(), var_rows.end());
      uint16_t len = min_it->length();
      min = std::malloc(len + kStringLenLen);
      KUint16(min) = len;
      memcpy(static_cast<char*>(min) + kStringLenLen, min_it->c_str(), min_it->length());
      min_row_idx = row_idxs[min_it - var_rows.begin()];
    }
  }
  if (ts_scan_stats) {
    ++ts_scan_stats->block_pre_agg_miss_count;
  }
  return KStatus::SUCCESS;
}

}  // namespace kwdbts
