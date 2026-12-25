// Copyright (c) 2023 dingodb.com, Inc. All Rights Reserved
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "handler/raft_snapshot_handler.h"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

#include "butil/compiler_specific.h"
#include "butil/status.h"
#include "common/constant.h"
#include "common/failpoint.h"
#include "common/helper.h"
#include "config/config_manager.h"
#include "engine/txn_engine_helper.h"
#include "fmt/core.h"
#include "google/protobuf/message.h"
#include "mvcc/codec.h"
#include "proto/common.pb.h"
#include "proto/error.pb.h"
#include "proto/store.pb.h"
#include "proto/store_internal.pb.h"
#include "raft/store_state_machine.h"
#include "rocksdb/options.h"
#include "rocksdb/sst_file_reader.h"
#include "server/server.h"

namespace dingodb {

DEFINE_string(raft_snapshot_policy, "dingo", "raft snapshot policy, checkpoint or scan");

struct SaveRaftSnapshotArg {
  store::RegionPtr region;
  braft::SnapshotWriter* writer;
  braft::Closure* done;
  RaftSnapshot* raft_snapshot;
  int64_t region_version;
  int64_t term;
  int64_t log_index;
};

// Filter sst file by range
std::vector<pb::store_internal::SstFileInfo> FilterSstFile(  // NOLINT
    std::vector<pb::store_internal::SstFileInfo>& sst_files, const pb::common::Range& range) {
  std::vector<pb::store_internal::SstFileInfo> filter_sst_files;
  for (auto& sst_file : sst_files) {
    if (sst_file.level() == -1) {
      DINGO_LOG(INFO) << fmt::format("[raft.snapshot] sst file level is -1, add sst file info: {}",
                                     sst_file.ShortDebugString());
      filter_sst_files.push_back(sst_file);
      continue;
    }

    if (sst_file.start_key() < range.end_key() && range.start_key() < sst_file.end_key()) {
      DINGO_LOG(INFO) << fmt::format("[raft.snapshot] add sst file info: {}", sst_file.ShortDebugString());
      filter_sst_files.push_back(sst_file);
    }
  }

  return filter_sst_files;
}

// Do Checkpoint and hard link, generate sst snapshot file
butil::Status RaftSnapshot::GenSnapshotFileByCheckpoint(const std::string& checkpoint_path, store::RegionPtr region,
                                                        std::vector<pb::store_internal::SstFileInfo>& sst_files) {
  auto checkpoint = engine_->NewCheckpoint();

  auto encode_range = region->Range(true);
  std::vector<pb::store_internal::SstFileInfo> tmp_sst_files;
  auto status =
      checkpoint->Create(checkpoint_path, Helper::GetColumnFamilyNames(encode_range.start_key()), tmp_sst_files);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] Create checkpoint failed, path: {} error: {} {}",
                                    region->Id(), checkpoint_path, status.error_code(), status.error_str());
    return butil::Status();
  }

  // Get region actual range
  sst_files = FilterSstFile(tmp_sst_files, encode_range);
  for (const auto& sst_file : sst_files) {
    DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] sst file info: {}", region->Id(),
                                   sst_file.ShortDebugString());
  }

  return butil::Status();
}

// Add region meta to snapshot
bool AddRegionMetaFile(braft::SnapshotWriter* writer, store::RegionPtr region, int64_t term, int64_t log_index) {
  std::string filepath = writer->get_path() + "/" + Constant::kRaftSnapshotRegionMetaFileName;
  std::ofstream file(filepath);
  if (!file.is_open()) {
    DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] Open file {} failed", region->Id(), filepath);
    return false;
  }

  auto range = region->Range(false);
  pb::store_internal::RaftSnapshotRegionMeta meta;
  *(meta.mutable_epoch()) = region->Epoch();
  *(meta.mutable_range()) = range;
  meta.set_term(term);
  meta.set_log_index(log_index);

  DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] region meta epoch({}_{}) range{}", region->Id(),
                                 meta.epoch().conf_version(), meta.epoch().version(), Helper::RangeToString(range));

  file << meta.SerializeAsString();
  file.close();
  writer->add_file(Constant::kRaftSnapshotRegionMetaFileName);

  const int64_t region_gc_sp = std::max<int64_t>(0, region->TxnGcSafePointTs());
  {
    std::string sp_path = writer->get_path() + "/" + Constant::kRaftSnapshotTxnGcSafePointFileName;
    std::ofstream sp_file(sp_path, std::ios::out | std::ios::trunc);
    if (!sp_file.is_open()) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] Open file {} failed", region->Id(), sp_path);
      return false;
    }
    sp_file << std::to_string(region_gc_sp);
    sp_file.close();
    if (!sp_file) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] Write file {} failed", region->Id(), sp_path);
      return false;
    }
    writer->add_file(Constant::kRaftSnapshotTxnGcSafePointFileName);
  }

  return true;
}

bool RaftSnapshot::SaveSnapshot(braft::SnapshotWriter* writer, store::RegionPtr region,  // NOLINT
                                GenSnapshotFileFunc func, int64_t region_version, int64_t term, int64_t log_index) {
  auto range = region->Range(false);
  if (range.start_key().empty() || range.end_key().empty()) {
    DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] Save snapshot failed, range is invalid", region->Id());
    return false;
  }

  DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] Save snapshot range{}", region->Id(),
                                 Helper::RangeToString(range));

  // Add region meta to snapshot
  if (!AddRegionMetaFile(writer, region, term, log_index)) {
    return false;
  }

  std::string region_checkpoint_path =
      fmt::format("{}/{}_{}", Server::GetInstance().GetCheckpointPath(), region->Id(), Helper::TimestampNs());

  std::vector<pb::store_internal::SstFileInfo> sst_files;
  auto status = func(region_checkpoint_path, region, sst_files);
  if (!status.ok() && status.error_code() != pb::error::ENO_ENTRIES) {
    // Clean temp checkpoint file
    Helper::RemoveAllFileOrDirectory(region_checkpoint_path);
    return false;
  }

  for (auto& sst_file : sst_files) {
    std::string filename = Helper::CleanFirstSlash(sst_file.name());
    std::string snapshot_path = writer->get_path() + "/" + filename;
    DINGO_LOG(DEBUG) << fmt::format("snapshot_path: {} to {}", sst_file.path(), snapshot_path);
    if (!Helper::Link(sst_file.path(), snapshot_path) || !Helper::IsExistPath(snapshot_path)) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] link file failed, path: {}", region->Id(),
                                      snapshot_path);
      // Clean temp checkpoint file
      Helper::RemoveAllFileOrDirectory(region_checkpoint_path);
      return false;
    }

    auto filemeta = std::make_unique<braft::LocalFileMeta>();
    filemeta->set_user_meta(sst_file.SerializeAsString());
    filemeta->set_source(braft::FileSource::FILE_SOURCE_LOCAL);
    writer->add_file(filename, static_cast<google::protobuf::Message*>(filemeta.get()));
  }

  // Clean temp checkpoint file
  Helper::RemoveAllFileOrDirectory(region_checkpoint_path);

  // update snapshot epoch to store meta
  auto store_region_meta = GET_STORE_REGION_META;
  if (!store_region_meta) {
    DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] get store region meta failed", region->Id());
    return false;
  }

  DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] update snapshot_epoch_version, from: {} to: {}",
                                 region->Id(), region->SnapshotEpochVersion(), region_version);
  store_region_meta->UpdateSnapshotEpochVersion(region, region_version, "save snapshot");

  return true;
}

// Check snapshot region meta, especially region version.
butil::Status RaftSnapshot::HandleRaftSnapshotRegionMeta(braft::SnapshotReader* reader, store::RegionPtr region) {
  pb::store_internal::RaftSnapshotRegionMeta meta;
  auto status = Helper::ParseRaftSnapshotRegionMeta(reader->get_path(), meta);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] parse business snapshot meta failed, error: {}",
                                    region->Id(), status.error_str());
    return status;
  }

  DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] current region version({}) snapshot region version({})",
                                 region->Id(), region->Epoch().version(), meta.epoch().version());

  if (meta.epoch().version() < region->Epoch().version()) {
    DINGO_LOG(WARNING) << fmt::format("[raft.snapshot][region({})] snapshot version abnormal, abandon load snapshot",
                                      region->Id());
    return butil::Status(pb::error::EREGION_VERSION, "snapshot version abnormal, abandon load snapshot");
  }

  int64_t snap_gc_sp = 0;
  const std::string sp_filepath = reader->get_path() + "/" + Constant::kRaftSnapshotTxnGcSafePointFileName;
  if (Helper::IsExistPath(sp_filepath)) {
    std::ifstream sp_file(sp_filepath);
    std::string sp_raw((std::istreambuf_iterator<char>(sp_file)), std::istreambuf_iterator<char>());
    if (!store::Region::ParseTxnGcSafePointValue(sp_raw, snap_gc_sp) || snap_gc_sp < 0) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] invalid snapshot txn_gc_safe_point file: {}",
                                      region->Id(), Helper::StringToHex(sp_raw));
      return butil::Status(pb::error::ERAFT_LOAD_SNAPSHOT, "invalid snapshot txn_gc_safe_point");
    }
    if (snap_gc_sp > 0) {
      auto persist_st = region->PersistTxnGcSafePointTs(engine_, snap_gc_sp);
      if (!persist_st.ok()) {
        return persist_st;
      }
    }
  }

  if (meta.epoch().version() > region->Epoch().version()) {
    auto store_region_meta = GET_STORE_REGION_META;
    if (store_region_meta == nullptr ||
        !store_region_meta->UpdateEpochVersionRangeAndTxnGcSafePoint(region, meta.epoch().version(), meta.range(),
                                                                     snap_gc_sp, "load snapshot")) {
      return butil::Status(pb::error::ERAFT_LOAD_SNAPSHOT, "persist snapshot epoch/range/txn_gc_safe_point failed");
    }
  }

  // Delete old region datas
  std::vector<std::string> raw_cf_names;
  std::vector<std::string> txn_cf_names;

  auto encode_range = region->Range(true);
  Helper::GetColumnFamilyNames(encode_range.start_key(), raw_cf_names, txn_cf_names);

  if (!raw_cf_names.empty()) {
    status = engine_->Writer()->KvDeleteRange(raw_cf_names, encode_range);
    if (!status.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] delete old region data raw failed, error: {}",
                                      region->Id(), status.error_str());
      return status;
    }
  }

  if (!txn_cf_names.empty()) {
    status = engine_->Writer()->KvDeleteRange(txn_cf_names, encode_range);
    if (!status.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] delete old region data txn failed, error: {}",
                                      region->Id(), status.error_str());
      return status;
    }
  }

  return butil::Status();
}

// Load snapshot by ingest sst files
bool RaftSnapshot::LoadSnapshot(braft::SnapshotReader* reader, store::RegionPtr region) {
  DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] load snapshot...", region->Id());
  std::vector<std::string> files;
  reader->list_files(&files);
  if (files.empty()) {
    DINGO_LOG(WARNING) << fmt::format("[raft.snapshot][region({})] snapshot not include file", region->Id());
  }

  auto status = HandleRaftSnapshotRegionMeta(reader, region);
  if (!status.ok()) {
    if (status.error_code() == pb::error::EREGION_VERSION) {
      return true;
    }
    DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] handle region meta failed, error: {}", region->Id(),
                                    status.error_str());
    return false;
  }

  // Ingest sst to region
  if (files.empty()) {
    DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] snapshot not include file", region->Id());
    return true;
  }

  for (const auto& file : files) {
    DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] snapshot file: {}", region->Id(), file);
  }

  std::vector<std::string> sst_files;
  std::string current_path = reader->get_path() + "/" + "CURRENT";

  auto range = region->Range(true);
  auto cf_names = Helper::GetColumnFamilyNames(range.start_key());

  // The snapshot is generated by use checkpoint.
  if (Helper::IsExistPath(current_path)) {
    int count = 0;

    std::vector<std::string> merge_sst_file_paths;

    for (const auto& cf_name : cf_names) {
      std::string merge_sst_path = fmt::format("{}/merge_{}.sst", reader->get_path(), cf_name);
      merge_sst_file_paths.push_back(merge_sst_path);
    }

    DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] merge sst file paths: {}", region->Id(),
                                   merge_sst_file_paths.size());

    auto status = engine_->MergeCheckpointFiles(reader->get_path(), range, cf_names, merge_sst_file_paths);
    if (!status.ok()) {
      // Clean temp file
      for (const auto& merge_file_path : merge_sst_file_paths) {
        if (std::filesystem::exists(merge_file_path)) {
          Helper::RemoveFileOrDirectory(merge_file_path);
        }
      }

      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] merge checkpoint file failed, error: {} {}",
                                      region->Id(), status.error_code(), status.error_str())
                       << ", path: " << reader->get_path();

      return false;
    }

    for (const auto& merge_file_path : merge_sst_file_paths) {
      sst_files.push_back(merge_file_path);
    }
  } else {  // The snapshot is generated by use scan.
    DINGO_LOG(ERROR) << fmt::format(
        "[raft.snapshot][region({})] snapshot not include CURRENT file, snapshot by scan is not support now",
        region->Id());
    return false;

    for (auto& file : files) {
      if (file == Constant::kRaftSnapshotRegionMetaFileName) {
        continue;
      }
      std::string filepath = reader->get_path() + "/" + file;
      sst_files.push_back(filepath);
    }
  }

  FAIL_POINT("load_snapshot_suspend");

  for (int i = 0; i < cf_names.size(); i++) {
    const auto& cf_name = cf_names[i];
    const auto& sst_path = sst_files[i];

    if (sst_path.empty()) {
      DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] sst file is empty, skip ingest, cf_name: {}",
                                     region->Id(), cf_name);
      continue;
    }

    std::vector<std::string> sst_files_to_ingest{sst_path};

    auto status = engine_->IngestExternalFile(cf_name, sst_files_to_ingest);
    if (!status.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] ingest sst file failed, error: {} {}", region->Id(),
                                      status.error_code(), status.error_str())
                       << ", sst file: " << sst_path;
      return false;
    }

    DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] successfully ingest sst file: {}", region->Id(),
                                   sst_path);
  }

  for (const auto& sst_file : sst_files) {
    // Clean merge temp file
    if (sst_file.empty()) {
      continue;
    }
    Helper::RemoveFileOrDirectory(sst_file);
  }

  DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] load snapshot success", region->Id());

  return true;
}

static bool IsValidSnapshotRange(const pb::common::Range& range) {
  return !range.start_key().empty() && !range.end_key().empty() && range.start_key() < range.end_key();
}

// Reject snapshot SST files whose keys fall outside the target region range or whose non-inline Put records
// lack matching data_cf entries before local range cleanup.
static bool ValidateSnapshotTxnSstFilesInRange(int64_t region_id, const pb::common::Range& range,
                                               const std::vector<std::string>& cf_names,
                                               const std::vector<std::string>& sst_files) {
  if (!IsValidSnapshotRange(range)) {
    DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] invalid snapshot target range: {}", region_id,
                                    Helper::RangeToString(range));
    return false;
  }
  auto encode_range = mvcc::Codec::EncodeRange(range);
  rocksdb::Options options;
  std::string write_sst_path;
  std::string data_sst_path;
  std::string lock_sst_path;

  for (size_t i = 0; i < cf_names.size(); ++i) {
    const auto& cf_name = cf_names[i];
    if (cf_name != Constant::kTxnDataCF && cf_name != Constant::kTxnLockCF && cf_name != Constant::kTxnWriteCF) {
      continue;
    }
    const auto& sst_path = sst_files[i];
    if (sst_path.empty() || !Helper::IsExistPath(sst_path)) {
      continue;
    }
    auto file_size = Helper::GetFileSize(sst_path);
    if (file_size == 0) {
      continue;
    } else if (file_size < 0) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] get sst file size failed, file: {}, cf: {}",
                                      region_id, sst_path, cf_name);
      return false;
    }

    rocksdb::SstFileReader sst_reader(options);
    auto st = sst_reader.Open(sst_path);
    if (!st.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] open sst file {} failed, error: {}", region_id,
                                      sst_path, st.ToString());
      return false;
    }
    std::unique_ptr<rocksdb::Iterator> iter(sst_reader.NewIterator(rocksdb::ReadOptions()));
    if (iter == nullptr) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] create sst iterator failed, file: {}", region_id,
                                      sst_path);
      return false;
    }
    iter->SeekToFirst();
    if (!iter->status().ok()) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] seek first in sst {} failed, error: {}", region_id,
                                      sst_path, iter->status().ToString());
      return false;
    }
    if (!iter->Valid()) {
      continue;
    }
    std::string first_key(iter->key().data(), iter->key().size());
    iter->SeekToLast();
    if (!iter->status().ok()) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] seek last in sst {} failed, error: {}", region_id,
                                      sst_path, iter->status().ToString());
      return false;
    }
    if (!iter->Valid()) {
      continue;
    }
    std::string last_key(iter->key().data(), iter->key().size());
    if (first_key < encode_range.start_key() || last_key >= encode_range.end_key()) {
      DINGO_LOG(ERROR) << fmt::format(
          "[raft.snapshot][region({})] reject out-of-range sst file {}, cf: {}, expected_range: [{}, {}), "
          "actual_keys: [{}, {}]",
          region_id, sst_path, cf_name, Helper::StringToHex(encode_range.start_key()),
          Helper::StringToHex(encode_range.end_key()), Helper::StringToHex(first_key),
          Helper::StringToHex(last_key));
      return false;
    }

    if (cf_name == Constant::kTxnWriteCF) {
      write_sst_path = sst_path;
    } else if (cf_name == Constant::kTxnDataCF) {
      data_sst_path = sst_path;
    } else if (cf_name == Constant::kTxnLockCF) {
      lock_sst_path = sst_path;
    }
  }

  // Verify cross-CF reference integrity: every non-inline Put in write_cf or lock_cf must have its matching
  // (key, start_ts) entry present in the snapshot's data_cf SST.
  if (!write_sst_path.empty() || !lock_sst_path.empty()) {
    std::unique_ptr<rocksdb::SstFileReader> data_reader;
    std::unique_ptr<rocksdb::Iterator> data_iter;
    if (!data_sst_path.empty()) {
      data_reader = std::make_unique<rocksdb::SstFileReader>(options);
      auto st = data_reader->Open(data_sst_path);
      if (!st.ok()) {
        DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] open data sst {} failed: {}", region_id,
                                        data_sst_path, st.ToString());
        return false;
      }
      data_iter.reset(data_reader->NewIterator(rocksdb::ReadOptions()));
      if (data_iter == nullptr) {
        DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] create data sst iterator failed: {}", region_id,
                                        data_sst_path);
        return false;
      }
    }

    auto has_matching_data_key = [&](const std::string& user_key, int64_t start_ts, const char* src_cf) -> bool {
      std::string expected_data_key = mvcc::Codec::EncodeKey(user_key, start_ts);
      if (data_iter == nullptr) {
        DINGO_LOG(ERROR) << fmt::format(
            "[raft.snapshot][region({})] snapshot {} non-inline Put references missing data sst, key: {}, start_ts: {}",
            region_id, src_cf, Helper::StringToHex(user_key), start_ts);
        return false;
      }
      data_iter->Seek(expected_data_key);
      if (!data_iter->status().ok()) {
        DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] seek data sst failed: {}", region_id,
                                        data_iter->status().ToString());
        return false;
      }
      if (!data_iter->Valid() ||
          std::string_view(data_iter->key().data(), data_iter->key().size()) != expected_data_key) {
        DINGO_LOG(ERROR) << fmt::format(
            "[raft.snapshot][region({})] snapshot {} non-inline Put missing data_cf entry for key: {}, start_ts: {}",
            region_id, src_cf, Helper::StringToHex(user_key), start_ts);
        return false;
      }
      if (data_iter->value().empty()) {
        DINGO_LOG(ERROR) << fmt::format(
            "[raft.snapshot][region({})] snapshot {} non-inline Put references empty data_cf value for key: {}, "
            "start_ts: {}",
            region_id, src_cf, Helper::StringToHex(user_key), start_ts);
        return false;
      }
      return true;
    };

    if (!write_sst_path.empty()) {
      rocksdb::SstFileReader write_reader(options);
      if (!write_reader.Open(write_sst_path).ok()) {
        return false;
      }
      std::unique_ptr<rocksdb::Iterator> write_iter(write_reader.NewIterator(rocksdb::ReadOptions()));
      if (write_iter == nullptr) {
        return false;
      }
      for (write_iter->SeekToFirst(); write_iter->Valid(); write_iter->Next()) {
        std::string_view raw_k(write_iter->key().data(), write_iter->key().size());
        if (raw_k < encode_range.start_key() || raw_k >= encode_range.end_key()) {
          return false;
        }
        std::string user_key;
        int64_t write_ts = 0;
        if (!mvcc::Codec::DecodeKey(raw_k, user_key, write_ts) ||
            raw_k != mvcc::Codec::EncodeKey(user_key, write_ts)) {
          DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] decode write sst key failed: {}", region_id,
                                          Helper::StringToHex(raw_k));
          return false;
        }
        if (write_iter->value().empty()) {
          DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] empty write_info in sst: {}", region_id,
                                          Helper::StringToHex(raw_k));
          return false;
        }
        pb::store::WriteInfo write_info;
        if (!write_info.ParseFromArray(write_iter->value().data(), write_iter->value().size())) {
          DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] parse write_info in sst failed: {}", region_id,
                                          Helper::StringToHex(raw_k));
          return false;
        }
        auto write_valid_st = TxnEngineHelper::ValidateDecodedWritePayload(write_ts, write_info);
        if (!write_valid_st.ok()) {
          DINGO_LOG(ERROR) << fmt::format(
              "[raft.snapshot][region({})] invalid write_info in write sst, key: {}, write_ts: {}, start_ts: {}, "
              "op: {}, err: {}",
              region_id, Helper::StringToHex(user_key), write_ts, write_info.start_ts(),
              static_cast<int>(write_info.op()), write_valid_st.error_str());
          return false;
        }
        if (write_info.op() == pb::store::Op::Put && write_info.short_value().empty()) {
          if (!has_matching_data_key(user_key, write_info.start_ts(), "write_cf")) {
            return false;
          }
        }
      }
      if (!write_iter->status().ok()) {
        DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] iterate write sst failed: {}", region_id,
                                        write_iter->status().ToString());
        return false;
      }
    }

    if (!lock_sst_path.empty()) {
      rocksdb::SstFileReader lock_reader(options);
      if (!lock_reader.Open(lock_sst_path).ok()) {
        return false;
      }
      std::unique_ptr<rocksdb::Iterator> lock_iter(lock_reader.NewIterator(rocksdb::ReadOptions()));
      if (lock_iter == nullptr) {
        return false;
      }
      for (lock_iter->SeekToFirst(); lock_iter->Valid(); lock_iter->Next()) {
        std::string_view raw_k(lock_iter->key().data(), lock_iter->key().size());
        if (raw_k < encode_range.start_key() || raw_k >= encode_range.end_key()) {
          return false;
        }
        std::string lock_user_key;
        int64_t lock_ver = 0;
        if (!mvcc::Codec::DecodeKey(raw_k, lock_user_key, lock_ver) || lock_ver != Constant::kLockVer) {
          DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] invalid lock sst key: {}", region_id,
                                          Helper::StringToHex(raw_k));
          return false;
        }
        if (lock_iter->value().empty()) {
          DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] empty lock_info in sst: {}", region_id,
                                          Helper::StringToHex(raw_k));
          return false;
        }
        pb::store::LockInfo lock_info;
        if (!lock_info.ParseFromArray(lock_iter->value().data(), lock_iter->value().size())) {
          DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] parse lock_info in sst failed: {}", region_id,
                                          Helper::StringToHex(raw_k));
          return false;
        }
        if (lock_info.key().empty() || lock_user_key != lock_info.key() ||
            raw_k != mvcc::Codec::EncodeKey(lock_info.key(), Constant::kLockVer)) {
          DINGO_LOG(ERROR) << fmt::format(
              "[raft.snapshot][region({})] lock sst physical key {} mismatches LockInfo.key {}", region_id,
              Helper::StringToHex(lock_user_key), Helper::StringToHex(lock_info.key()));
          return false;
        }
        if (lock_info.primary_lock().empty() || lock_info.lock_ts() <= 0 ||
            (lock_info.lock_type() != pb::store::Op::Put && lock_info.lock_type() != pb::store::Op::Delete &&
             lock_info.lock_type() != pb::store::Op::PutIfAbsent && lock_info.lock_type() != pb::store::Op::Lock) ||
            (lock_info.lock_type() != pb::store::Op::Put && !lock_info.short_value().empty())) {
          DINGO_LOG(ERROR) << fmt::format(
              "[raft.snapshot][region({})] invalid lock_info payload in sst for key: {}, primary_len: {}, lock_ts: {}, "
              "lock_type: {}",
              region_id, Helper::StringToHex(lock_user_key), lock_info.primary_lock().size(), lock_info.lock_ts(),
              static_cast<int>(lock_info.lock_type()));
          return false;
        }
        if (lock_info.lock_type() == pb::store::Op::Put && lock_info.short_value().empty()) {
          if (!has_matching_data_key(lock_info.key(), lock_info.lock_ts(), "lock_cf")) {
            return false;
          }
        }
      }
      if (!lock_iter->status().ok()) {
        DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] iterate lock sst failed: {}", region_id,
                                        lock_iter->status().ToString());
        return false;
      }
    }
  }

  return true;
}

bool RaftSnapshot::LoadSnapshotDingo(braft::SnapshotReader* reader, store::RegionPtr region) {
  DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] load snapshot...", region->Id());
  std::vector<std::string> files;
  reader->list_files(&files);
  if (files.empty()) {
    DINGO_LOG(WARNING) << fmt::format("[raft.snapshot][region({})] snapshot not include file", region->Id());
  }

  pb::store_internal::RaftSnapshotRegionMeta meta;
  auto meta_status = Helper::ParseRaftSnapshotRegionMeta(reader->get_path(), meta);
  if (!meta_status.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] parse business snapshot meta failed, error: {}",
                                    region->Id(), meta_status.error_str());
    return false;
  }

  if (meta.epoch().version() < region->Epoch().version()) {
    DINGO_LOG(WARNING) << fmt::format("[raft.snapshot][region({})] snapshot version abnormal, abandon load snapshot",
                                      region->Id());
    return true;
  }

  auto local_range = region->Range(false);
  if (!IsValidSnapshotRange(local_range)) {
    DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] invalid local region range: {}", region->Id(),
                                    Helper::RangeToString(local_range));
    return false;
  }

  if (!meta.has_range() || !IsValidSnapshotRange(meta.range())) {
    DINGO_LOG(ERROR) << fmt::format(
        "[raft.snapshot][region({})] invalid or missing snapshot meta range at epoch({}), snapshot: {}", region->Id(),
        meta.epoch().version(), Helper::RangeToString(meta.range()));
    return false;
  }

  if (meta.epoch().version() == region->Epoch().version() &&
      (meta.range().start_key() != local_range.start_key() || meta.range().end_key() != local_range.end_key())) {
    DINGO_LOG(ERROR) << fmt::format(
        "[raft.snapshot][region({})] snapshot range mismatch at same epoch({}), local: {}, snapshot: {}", region->Id(),
        region->Epoch().version(), Helper::RangeToString(local_range), Helper::RangeToString(meta.range()));
    return false;
  }

  const pb::common::Range target_range = meta.range();
  auto cf_names = Helper::GetColumnFamilyNames(target_range.start_key());
  std::vector<std::string> sst_files;
  sst_files.reserve(cf_names.size());
  for (const auto& cf_name : cf_names) {
    sst_files.push_back(reader->get_path() + "/" + cf_name + Constant::kRaftSnapshotRegionDateFileNameSuffix);
  }

  int64_t snap_gc_sp = 0;
  const std::string sp_filepath = reader->get_path() + "/" + Constant::kRaftSnapshotTxnGcSafePointFileName;
  const bool sp_listed =
      (std::find(files.begin(), files.end(), Constant::kRaftSnapshotTxnGcSafePointFileName) != files.end());
  if (sp_listed || Helper::IsExistPath(sp_filepath)) {
    std::ifstream sp_file(sp_filepath);
    if (!sp_file.is_open()) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] missing listed txn_gc_safe_point file: {}",
                                      region->Id(), sp_filepath);
      return false;
    }
    std::string sp_raw((std::istreambuf_iterator<char>(sp_file)), std::istreambuf_iterator<char>());
    if (!store::Region::ParseTxnGcSafePointValue(sp_raw, snap_gc_sp) || snap_gc_sp < 0) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] invalid txn_gc_safe_point in snapshot: {}",
                                      region->Id(), Helper::StringToHex(sp_raw));
      return false;
    }
  }

  if (!files.empty()) {
    if (!ValidateSnapshotTxnSstFilesInRange(region->Id(), target_range, cf_names, sst_files)) {
      return false;
    }
  }

  if (snap_gc_sp > 0) {
    auto persist_st = region->PersistTxnGcSafePointTs(engine_, snap_gc_sp);
    if (!persist_st.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] persist snapshot txn_gc_safe_point {} failed: {}",
                                      region->Id(), snap_gc_sp, persist_st.error_str());
      return false;
    }
  }

  if (meta.epoch().version() > region->Epoch().version()) {
    auto store_region_meta = GET_STORE_REGION_META;
    if (store_region_meta == nullptr) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] store_region_meta is null when updating epoch",
                                      region->Id());
      return false;
    }
    if (!store_region_meta->UpdateEpochVersionRangeAndTxnGcSafePoint(region, meta.epoch().version(), target_range,
                                                                     snap_gc_sp, "load snapshot")) {
      DINGO_LOG(ERROR) << fmt::format(
          "[raft.snapshot][region({})] persist epoch({})/range/txn_gc_safe_point({}) failed", region->Id(),
          meta.epoch().version(), snap_gc_sp);
      return false;
    }
  }

  // Delete old region data using the validated authoritative range.
  std::vector<std::string> raw_cf_names;
  std::vector<std::string> txn_cf_names;
  auto encode_range = mvcc::Codec::EncodeRange(target_range);
  Helper::GetColumnFamilyNames(encode_range.start_key(), raw_cf_names, txn_cf_names);
  if (!raw_cf_names.empty()) {
    auto del_st = engine_->Writer()->KvDeleteRange(raw_cf_names, encode_range);
    if (!del_st.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] delete old region data raw failed, error: {}",
                                      region->Id(), del_st.error_str());
      return false;
    }
  }
  if (!txn_cf_names.empty()) {
    auto del_st = engine_->Writer()->KvDeleteRange(txn_cf_names, encode_range);
    if (!del_st.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] delete old region data txn failed, error: {}",
                                      region->Id(), del_st.error_str());
      return false;
    }
  }

  // Ingest sst to region
  if (files.empty()) {
    DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] snapshot not include file", region->Id());
    return true;
  }

  for (const auto& file : files) {
    DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] snapshot file: {}", region->Id(), file);
  }

  FAIL_POINT("load_snapshot_suspend");

  for (int i = 0; i < cf_names.size(); i++) {
    const auto& cf_name = cf_names[i];
    const auto& sst_path = sst_files[i];

    if (sst_path.empty()) {
      DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] sst file is empty, skip ingest, cf_name: {}",
                                     region->Id(), cf_name);
      continue;
    }

    if (!Helper::IsExistPath(sst_path)) {
      DINGO_LOG(INFO) << fmt::format(
          "[raft.snapshot][region({})] sst file is not exist, skip ingest, cf_name: {}, sst_path: {}", region->Id(),
          cf_name, sst_path);
      continue;
    }

    auto file_size = Helper::GetFileSize(sst_path);
    if (file_size == 0) {
      DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] sst file is empty, skip ingest, cf_name: {}",
                                     region->Id(), cf_name);
      continue;
    } else if (file_size < 0) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] sst file is invalid, skip ingest, cf_name: {}",
                                      region->Id(), cf_name);
      return false;
    }

    std::vector<std::string> sst_files_to_ingest{sst_path};

    auto status = engine_->IngestExternalFile(cf_name, sst_files_to_ingest);
    if (!status.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] ingest sst file failed, error: {} {}", region->Id(),
                                      status.error_code(), status.error_str())
                       << ", sst file: " << sst_path;
      return false;
    }

    DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] successfully ingest sst file: {}", region->Id(),
                                   sst_path);
  }

  for (const auto& sst_file : sst_files) {
    // Clean merge temp file
    if (sst_file.empty()) {
      continue;
    }
    Helper::RemoveFileOrDirectory(sst_file);
  }

  DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] load snapshot success", region->Id());

  return true;
}

// Use checkpoint save snapshot
void SaveSnapshotByCheckpoint(store::RegionPtr region, std::shared_ptr<RawEngine> engine, int64_t term,
                              int64_t log_index, braft::SnapshotWriter* writer, braft::Closure* done) {
  brpc::ClosureGuard done_guard(done);

  auto raft_snapshot = std::make_shared<RaftSnapshot>(engine, false);
  auto gen_snapshot_file_func = std::bind(&RaftSnapshot::GenSnapshotFileByCheckpoint, raft_snapshot,  // NOLINT
                                          std::placeholders::_1, std::placeholders::_2, std::placeholders::_3);
  if (!raft_snapshot->SaveSnapshot(writer, region, gen_snapshot_file_func, region->Epoch().version(), term,
                                   log_index)) {
    LOG(ERROR) << fmt::format("[raft.snapshot][region({})] save snapshot failed.", region->Id());
    if (done != nullptr) {
      done->status().set_error(pb::error::ERAFT_SAVE_SNAPSHOT, "save snapshot failed");
    }
  }
}

void SaveSnapshotByDingo(store::RegionPtr region, std::shared_ptr<RawEngine> /*engine*/, int64_t /*term*/,
                         int64_t /*log_index*/, braft::SnapshotWriter* writer, braft::Closure* done) {
  brpc::ClosureGuard done_guard(done);

  // this is a fake snapshot only used to trim raft log.
  // so here we add 7 file names to the snapshot writer:
  // snapshot_region.meta, default.sst, vector_scalar.sst, vector_table.sst, data.sst, lock.sst, write.sst
  writer->add_file(Constant::kRaftSnapshotRegionMetaFileName);

  auto cf_names = Helper::GetColumnFamilyNames(region->Range(false).start_key());
  for (const auto& cf_name : cf_names) {
    writer->add_file(cf_name + std::string(Constant::kRaftSnapshotRegionDateFileNameSuffix));
  }

  // Always register the virtual txn_gc_safe_point file (even when 0 at save time) so DingoFileSystemAdaptor serves
  // snapshot_context->txn_gc_safe_point_ts captured from the exact same SnapshotContext as the SST iterators and
  // region_meta during transfer.
  writer->add_file(Constant::kRaftSnapshotTxnGcSafePointFileName);
}

int RaftSaveSnapshotHandler::Handle(store::RegionPtr region, std::shared_ptr<RawEngine> engine, int64_t term,
                                    int64_t log_index, braft::SnapshotWriter* writer, braft::Closure* done) {
  auto config = ConfigManager::GetInstance().GetRoleConfig();
  std::string policy = FLAGS_raft_snapshot_policy;
  if (BAIDU_LIKELY(policy == Constant::kRaftSnapshotPolicyDingo)) {
    SaveSnapshotByDingo(region, engine, term, log_index, writer, done);
  } else {
    DINGO_LOG(FATAL) << fmt::format("[raft.snapshot][region({})] unknown snapshot policy: {}", region->Id(), policy);
  }

  return 0;
}

int RaftLoadSnapshotHandler::Handle(store::RegionPtr region, std::shared_ptr<RawEngine> engine,
                                    braft::SnapshotReader* reader) {
  auto raft_snapshot = std::make_unique<RaftSnapshot>(engine);
  if (FLAGS_raft_snapshot_policy == "dingo") {
    if (!raft_snapshot->LoadSnapshotDingo(reader, region)) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] load snapshot(dingo) failed.", region->Id());
      return -1;
    }
  } else {
    if (!raft_snapshot->LoadSnapshot(reader, region)) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] load snapshot failed.", region->Id());
      return -1;
    }
  }

  DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] load snapshot to raw_engine success.", region->Id());

  if (region->Definition().index_parameter().has_vector_index_parameter()) {
    DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] load snapshot to vector_engine.", region->Id());

    if (region == nullptr) {
      return 0;
    }

    auto vector_index_wrapper = region->VectorIndexWrapper();
    if (vector_index_wrapper == nullptr) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] vector index wrapper is null.", region->Id());
      return -1;
    }

    if (!vector_index_wrapper->IsPermanentHoldVectorIndex(vector_index_wrapper->Id()) &&
        !vector_index_wrapper->IsTempHoldVectorIndex()) {
      DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] vector index is not hold, skip load.", region->Id());
      return 0;
    }

    if (vector_index_wrapper->IsReady()) {
      DINGO_LOG(WARNING) << fmt::format(
          "[raft.handle][region({})] vector index is ready, clear index and do load again.", region->Id());
      vector_index_wrapper->ClearVectorIndex("LoadRaftSnapshot");
    }

    // use slow load
    VectorIndexManager::LaunchLoadOrBuildVectorIndex(vector_index_wrapper, false, false, 0, "loadRaftSnapshot");
#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
    auto document_index_wrapper = region->DocumentIndexWrapper();
    if (document_index_wrapper == nullptr) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] document index wrapper is null.", region->Id());
      return -1;
    }

    if (!document_index_wrapper->IsPermanentHoldDocumentIndex(document_index_wrapper->Id()) /*&&
        !document_index_wrapper->IsTempHoldDocumentIndex()*/) {
      DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] document index is not hold, skip load.",
                                     region->Id());
      return 0;
    }

    if (document_index_wrapper->IsReady()) {
      DINGO_LOG(WARNING) << fmt::format(
          "[raft.handle][region({})] document index is ready, clear index and do load again.", region->Id());
      document_index_wrapper->ClearDocumentIndex("LoadRaftSnapshot");
    }

    // use slow load
    DocumentIndexManager::LaunchLoadOrBuildDocumentIndex(document_index_wrapper, false, false, 0, "loadRaftSnapshot");
#endif
  } else if (region->Definition().index_parameter().has_document_index_parameter()) {
    DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] load snapshot to document_engine.", region->Id());

    if (region == nullptr) {
      return 0;
    }

    auto document_index_wrapper = region->DocumentIndexWrapper();
    if (document_index_wrapper == nullptr) {
      DINGO_LOG(ERROR) << fmt::format("[raft.snapshot][region({})] document index wrapper is null.", region->Id());
      return -1;
    }

    if (!document_index_wrapper->IsPermanentHoldDocumentIndex(document_index_wrapper->Id()) /*&&
        !document_index_wrapper->IsTempHoldDocumentIndex()*/) {
      DINGO_LOG(INFO) << fmt::format("[raft.snapshot][region({})] document index is not hold, skip load.",
                                     region->Id());
      return 0;
    }

    if (document_index_wrapper->IsReady()) {
      DINGO_LOG(WARNING) << fmt::format(
          "[raft.handle][region({})] document index is ready, clear index and do load again.", region->Id());
      document_index_wrapper->ClearDocumentIndex("LoadRaftSnapshot");
    }

    // use slow load
    DocumentIndexManager::LaunchLoadOrBuildDocumentIndex(document_index_wrapper, false, false, 0, "loadRaftSnapshot");
  }

  return 0;
}

}  // namespace dingodb