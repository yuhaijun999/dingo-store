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

#include "server/service_helper.h"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <regex>
#include <set>
#include <string>
#include <string_view>

#include "butil/status.h"
#include "common/helper.h"
#include "common/logging.h"
#include "document/codec.h"
#include "fmt/core.h"
#include "gflags/gflags.h"
#include "google/protobuf/util/json_util.h"
#include "mvcc/codec.h"
#include "proto/error.pb.h"
#include "proto/store.pb.h"
#include "server/server.h"
#include "vector/codec.h"

namespace dingodb {

DEFINE_int64(service_log_threshold_time_ns, 1000000000L, "service log threshold time ns");
BRPC_VALIDATE_GFLAG(service_log_threshold_time_ns, brpc::PositiveInteger);

DEFINE_int32(log_print_max_length, 512, "log print max length");
BRPC_VALIDATE_GFLAG(log_print_max_length, brpc::PositiveInteger);

DEFINE_bool(enable_dump_service_message, false, "dump service request/response");
BRPC_VALIDATE_GFLAG(enable_dump_service_message, brpc::PassValidate);

bvar::LatencyRecorder g_raw_latches_recorder("dingo_latches_raw");
bvar::LatencyRecorder g_txn_latches_recorder("dingo_latches_txn");

void ServiceHelper::SetError(pb::error::Error* error, int errcode, const std::string& errmsg) {
  error->set_errcode(static_cast<pb::error::Errno>(errcode));
  error->set_errmsg(errmsg);
}

void ServiceHelper::SetError(pb::error::Error* error, const std::string& errmsg) { error->set_errmsg(errmsg); }

butil::Status ServiceHelper::ValidateRegionEpoch(const pb::common::RegionEpoch& req_epoch, store::RegionPtr region) {
  if (region->Epoch().conf_version() != req_epoch.conf_version() || region->Epoch().version() != req_epoch.version()) {
    return butil::Status(pb::error::Errno::EREGION_VERSION,
                         fmt::format("Region({}) epoch is not match, region_epoch({}_{}) req_epoch({}_{})",
                                     region->Id(), region->Epoch().conf_version(), region->Epoch().version(),
                                     req_epoch.conf_version(), req_epoch.version()));
  }

  return butil::Status::OK();
}

butil::Status ServiceHelper::GetStoreRegionInfo(store::RegionPtr region, pb::error::Error* error) {
  assert(region != nullptr);

  if (error == nullptr) {
    return butil::Status(pb::error::EINTERNAL, "Error is nullptr");
  }

  if (error->errcode() != pb::error::EREGION_VERSION) {
    return butil::Status(pb::error::EINTERNAL, "Not need set store region info");
  }

  auto* store_region_info = error->mutable_store_region_info();
  store_region_info->set_region_id(region->Id());
  *(store_region_info->mutable_current_region_epoch()) = region->Epoch();
  *(store_region_info->mutable_current_range()) = region->Range(false);
  for (const auto& peer : region->Peers()) {
    *(store_region_info->add_peers()) = peer;
  }

  return butil::Status::OK();
}

// Validate region state
butil::Status ServiceHelper::ValidateRegionState(store::RegionPtr region) {
  // Check is exist region.
  if (region == nullptr) {
    return butil::Status(pb::error::EREGION_NOT_FOUND, "Not found region");
  }
  if (region->State() == pb::common::StoreRegionState::NEW) {
    return butil::Status(pb::error::EREGION_NEW, "Region(%lu) is new, waiting later", region->Id());
  }
  if (region->State() == pb::common::StoreRegionState::STANDBY) {
    return butil::Status(pb::error::EREGION_STANDBY, "Region(%lu) is standby, waiting later", region->Id());
  }
  if (region->State() == pb::common::StoreRegionState::DELETING) {
    return butil::Status(pb::error::EREGION_DELETING, "Region(%lu) is deleting", region->Id());
  }
  if (region->State() == pb::common::StoreRegionState::DELETED) {
    return butil::Status(pb::error::EREGION_DELETED, "Region(%lu) is deleted", region->Id());
  }
  if (region->State() == pb::common::StoreRegionState::MERGING) {
    return butil::Status(pb::error::EREGION_MERGEING, "Region(%lu) is merging", region->Id());
  }
  if (region->State() == pb::common::StoreRegionState::ORPHAN) {
    return butil::Status(pb::error::EREGION_ORPHAN, "Region(%lu) is orphan", region->Id());
  }
  if (region->State() == pb::common::StoreRegionState::TOMBSTONE) {
    return butil::Status(pb::error::EREGION_TOMBSTONE, "Region(%lu) is tombstone", region->Id());
  }

  return butil::Status();
}

butil::Status ServiceHelper::ValidateRange(const pb::common::Range& range) {
  if (BAIDU_UNLIKELY(range.start_key().empty() || range.end_key().empty())) {
    return butil::Status(pb::error::EILLEGAL_PARAMTETERS, "Range key is empty");
  }

  if (BAIDU_UNLIKELY(range.start_key() >= range.end_key())) {
    DINGO_LOG(ERROR) << fmt::format("pb::error::ERANGE_INVALID, Range is invalid range: {}",
                                    Helper::RangeToString(range));
    return butil::Status(pb::error::ERANGE_INVALID, "Range is invalid");
  }

  return butil::Status();
}

// Validate key in range
butil::Status ServiceHelper::ValidateKeyInRange(const pb::common::Range& range,
                                                const std::vector<std::string_view>& keys) {
  for (const auto& key : keys) {
    if (range.start_key().compare(key) > 0 || range.end_key().compare(key) <= 0) {
      return butil::Status(pb::error::EKEY_OUT_OF_RANGE,
                           fmt::format("Key out of range, region range{} key[{}]", Helper::RangeToString(range),
                                       Helper::StringToHex(key)));
    }
  }

  return butil::Status();
}

// Validate range in range [)
butil::Status ServiceHelper::ValidateRangeInRange(const pb::common::Range& region_range,
                                                  const pb::common::Range& req_range) {
  // Validate start_key
  int min_length = std::min(region_range.start_key().size(), req_range.start_key().size());
  std::string_view req_truncate_start_key(req_range.start_key().data(), min_length);
  std::string_view region_truncate_start_key(region_range.start_key().data(), min_length);
  if (req_truncate_start_key < region_truncate_start_key) {
    return butil::Status(pb::error::EKEY_OUT_OF_RANGE,
                         fmt::format("Key out of range, region range{} req range{}",
                                     Helper::RangeToString(region_range), Helper::RangeToString(req_range)));
  }

  // Validate end_key
  min_length = std::min(region_range.end_key().size(), req_range.end_key().size());
  std::string_view req_truncate_end_key(req_range.end_key().data(), min_length);
  std::string_view region_truncate_end_key(region_range.end_key().data(), min_length);

  std::string next_prefix_key;
  if (req_range.end_key().size() > region_range.end_key().size()) {
    next_prefix_key = Helper::PrefixNext(req_truncate_end_key);
    req_truncate_end_key = std::string_view(next_prefix_key.data(), next_prefix_key.size());
  } else if (req_range.end_key().size() < region_range.end_key().size()) {
    next_prefix_key = Helper::PrefixNext(region_truncate_end_key);
    region_truncate_end_key = std::string_view(next_prefix_key.data(), next_prefix_key.size());
  }

  if (req_truncate_end_key > region_truncate_end_key) {
    return butil::Status(pb::error::EKEY_OUT_OF_RANGE,
                         fmt::format("Key out of range, region range{} req range{}",
                                     Helper::RangeToString(region_range), Helper::RangeToString(req_range)));
  }

  return butil::Status();
}

butil::Status ServiceHelper::ValidateRegion(store::RegionPtr region, const std::vector<std::string_view>& keys) {
  auto status = ValidateRegionState(region);
  if (!status.ok()) {
    return status;
  }

  // for table region, Range is always equal to Range, so here we can use Range to validate
  status = ValidateKeyInRange(region->Range(false), keys);
  if (!status.ok()) {
    return status;
  }

  return butil::Status();
}

butil::Status ServiceHelper::ValidateIndexRegion(store::RegionPtr region, const std::vector<int64_t>& vector_ids) {
  auto status = ValidateRegionState(region);
  if (!status.ok()) {
    return status;
  }

  const auto& range = region->Range(false);
  int64_t min_vector_id = 0, max_vector_id = 0;
  VectorCodec::DecodeRangeToVectorId(false, range, min_vector_id, max_vector_id);
  for (auto vector_id : vector_ids) {
    if (vector_id < min_vector_id || vector_id >= max_vector_id) {
      return butil::Status(pb::error::EKEY_OUT_OF_RANGE,
                           fmt::format("EKEY_OUT_OF_RANGE, region range{} / [{}-{}) req vector id {}",
                                       Helper::RangeToString(range), min_vector_id, max_vector_id, vector_id));
    }
  }

  return butil::Status();
}

butil::Status ServiceHelper::ValidateDocumentRegion(store::RegionPtr region, const std::vector<int64_t>& document_ids) {
  auto status = ValidateRegionState(region);
  if (!status.ok()) {
    return status;
  }

  const auto& range = region->Range(false);
  int64_t min_document_id = 0, max_document_id = 0;
  DocumentCodec::DecodeRangeToDocumentId(false, range, min_document_id, max_document_id);
  for (auto document_id : document_ids) {
    if (document_id < min_document_id || document_id >= max_document_id) {
      return butil::Status(pb::error::EKEY_OUT_OF_RANGE,
                           fmt::format("EKEY_OUT_OF_RANGE, region range{} / [{}-{}) req vector id {}",
                                       Helper::RangeToString(range), min_document_id, max_document_id, document_id));
    }
  }

  return butil::Status();
}

// if one store is set to read-only, all stores are set to read-only
// this flag is set by coordinator and send to all stores using store heartbeat
butil::Status ServiceHelper::ValidateClusterReadOnly() {
  auto is_read_only_or_force_read_only = Server::GetInstance().IsClusterReadOnlyOrForceReadOnly();
  if (!is_read_only_or_force_read_only) {
    return butil::Status();
  }

  if (Server::GetInstance().IsClusterReadOnly()) {
    auto reason = Server::GetInstance().GetClusterReadOnlyReason();
    std::string s = fmt::format("cluster is set to read-only from coordinator, reason: {}", reason);

    DINGO_LOG(WARNING) << s;
    return butil::Status(pb::error::ESYSTEM_CLUSTER_READ_ONLY, s);
  }

  if (Server::GetInstance().IsClusterForceReadOnly()) {
    auto reason = Server::GetInstance().GetClusterForceReadOnlyReason();
    std::string s = fmt::format("cluster is set to read-only from coordinator, reason: {}", reason);

    DINGO_LOG(WARNING) << s;
    return butil::Status(pb::error::ESYSTEM_CLUSTER_READ_ONLY, s);
  }

  return butil::Status();
}

static bool ExtractFileParts(const std::string& file_name, std::string& region_id, std::string& region_epoch,
                             std::string& hash, std::string& backup_start_ts, std::string& cf_name) {
  std::regex pattern(R"(([^_]+)_([^_]+)_([^_]+)_([^_]+)_([^_]+)\.sst)");

  std::smatch match;
  if (std::regex_match(file_name, match, pattern)) {
    region_id = match[1];
    region_epoch = match[2];
    hash = match[3];
    backup_start_ts = match[4];
    cf_name = match[5];
    return true;
  }
  return false;
}

static butil::Status ValidFileMeta(const dingodb::pb::common::BackupDataFileValueSstMeta& sst_meta,
                                   store::RegionPtr region) {
  std::string region_id_string;
  std::string reigon_epoch;
  std::string hash_code;
  std::string backup_ts;
  std::string cf_name;
  int64_t region_id;

  if (!ExtractFileParts(sst_meta.file_name(), region_id_string, reigon_epoch, hash_code, backup_ts, cf_name)) {
    return butil::Status(pb::error::ERESTORE_PARSE_FILE_NAME_FAILED, "parse file name failed");
  }

  // check region id
  try {
    region_id = std::stoll(region_id_string);
    if (region_id != sst_meta.region_id()) {
      return butil::Status(pb::error::ERESTORE_FIELD_NOT_MATCH, "region id not match");
    }
  } catch (const std::invalid_argument& e) {
    DINGO_LOG(ERROR) << fmt::format("[restore][region{}] file name invalid, meta:{}, error:{}", sst_meta.region_id(),
                                    sst_meta.ShortDebugString(), e.what());
    return butil::Status(pb::error::EINTERNAL, "file name valid");
  } catch (const std::out_of_range& e) {
    DINGO_LOG(ERROR) << fmt::format("[restore][region{}] file name invalid, meta:{}, error:{}", sst_meta.region_id(),
                                    sst_meta.ShortDebugString(), e.what());
    return butil::Status(pb::error::EINTERNAL, "file name valid");
  }

  // check hash_code
  std::string region_hash_code;
  Helper::CalSha1CodeWithString(region->Range().start_key(), region_hash_code);

  if (hash_code != region_hash_code) {
    return butil::Status(pb::error::ERESTORE_FILE_CHECKSUM_NOT_MATCH, "checksum not match");
  }

  // check cf name
  if (cf_name != sst_meta.cf()) {
    return butil::Status(pb::error::ERESTORE_CF_NOT_MATCH, "cf not match");
  }

  return butil::Status();
}

butil::Status ServiceHelper::ValidSstMetas(const dingodb::pb::common::StorageBackend& storage_backend,
                                           const dingodb::pb::common::BackupDataFileValueSstMetaGroup& sst_metas,
                                           store::RegionPtr region) {
  std::string dir_path;
  std::string file_path;
  if (!storage_backend.has_local()) {
    return butil::Status(pb::error::ERESTORE_BACKEND_NOT_SUPPORT, "backend not support");
  }

  for (const auto& sst_meta : sst_metas.backup_data_file_value_sst_metas()) {
    dir_path = fmt::format("{}/{}", storage_backend.local().path(), sst_meta.dir_name());
    file_path = fmt::format("{}/{}", dir_path, sst_meta.file_name());
    std::filesystem::path file_path_check(file_path);

    if (!std::filesystem::exists(file_path_check)) {
      DINGO_LOG(ERROR) << fmt::format("[restore][region{}], sst_meta:{}, file:{} not exist, ", sst_meta.region_id(),
                                      sst_meta.ShortDebugString(), file_path);
      return butil::Status(pb::error::EFILE_NOT_EXIST, "file not exist");
    }

    if (!std::filesystem::is_regular_file(file_path_check)) {
      DINGO_LOG(ERROR) << fmt::format("[restore][region{}], sst_meta:{}, file:{} not regular file, ",
                                      sst_meta.region_id(), sst_meta.ShortDebugString(), file_path);
      return butil::Status(pb::error::EFILE_NOT_REGULAR, "not regular file");
    }

    auto file_size = std::filesystem::file_size(file_path_check);
    if (file_size != sst_meta.file_size()) {
      DINGO_LOG(ERROR) << fmt::format("[restore][region{}], sst_meta:{}, file:{} size not match {}/{}, ",
                                      sst_meta.region_id(), sst_meta.ShortDebugString(), file_path, file_size,
                                      sst_meta.file_size());
      return butil::Status(pb::error::ERESTORE_FIELD_NOT_MATCH, "file size not match");
    }

    auto encode_range = region->Range(true);

    auto column_family_names = Helper::GetColumnFamilyNames(encode_range.start_key());
    if (std::find(column_family_names.begin(), column_family_names.end(), sst_meta.cf()) == column_family_names.end()) {
      DINGO_LOG(ERROR) << fmt::format("[restore][region{}], sst_meta:{}, cf not match ", sst_meta.region_id(),
                                      sst_meta.ShortDebugString());
      return butil::Status(pb::error::ERESTORE_CF_NOT_MATCH, "cf not match");
    }

    // todo need to modify back_up_sst_file name.
    //  auto status = ValidFileMeta(sst_meta, region);
    //  if (!status.ok()) {
    //    DINGO_LOG(ERROR) << fmt::format("[restore][region{}], sst_meta:{}, ValidFileMeta error:{} ",
    //    sst_meta.region_id(),
    //                                    sst_meta.ShortDebugString(), status.error_cstr());
    //    return status;
    //  }

    std::string hash_code;
    auto status = dingodb::Helper::CalSha1CodeWithFileEx(file_path, hash_code);
    if (!status.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[restore][region{}], sst_meta:{}, calsha1 fialed error:{} ",
                                      sst_meta.region_id(), sst_meta.ShortDebugString(), status.error_cstr());
      return status;
    }

    if (hash_code != sst_meta.encryption()) {
      DINGO_LOG(ERROR) << fmt::format("[restore][region{}], sst_meta:{}, checksum not match {}/{} ",
                                      sst_meta.region_id(), sst_meta.ShortDebugString(), hash_code,
                                      sst_meta.encryption());
      return butil::Status(pb::error::ERESTORE_FILE_CHECKSUM_NOT_MATCH, "checksum not match");
    }
  }

  return butil::Status();
}

// LatchContextPtr ServiceHelper::LatchesAcquire(store::RegionPtr region, const std::vector<std::string>& keys,
//                                               bool is_txn) {
//   auto start_time_us = butil::gettimeofday_us();

//   auto latch_ctx = LatchContext::New(keys);

//   bool latch_got = false;
//   while (!latch_got) {
//     latch_got = region->LatchesAcquire(latch_ctx->GetLock(), latch_ctx->Cid());
//     if (!latch_got) {
//       latch_ctx->SyncCond().IncreaseWait();
//     }
//   }

//   if (is_txn) {
//     g_txn_latches_recorder << butil::gettimeofday_us() - start_time_us;
//   } else {
//     g_raw_latches_recorder << butil::gettimeofday_us() - start_time_us;
//   }

//   return latch_ctx;
// }

namespace {
std::mutex g_latch_test_hook_mutex;
std::function<void()> g_before_first_latch_acquire_hook;
std::function<void(const std::vector<std::string>&)> g_on_latch_blocked_hook;
}  // namespace

void ServiceHelper::LatchesAcquire(LatchContext& latch_ctx, bool is_txn) {
  auto start_time_us = butil::gettimeofday_us();

  store::RegionPtr region = latch_ctx.GetRegion();
  bool latch_got = false;
  while (!latch_got) {
    latch_got = region->LatchesAcquire(latch_ctx.GetLock(), latch_ctx.Cid());
    if (!latch_got) {
      std::function<void(const std::vector<std::string>&)> blocked_hook;
      {
        std::lock_guard<std::mutex> lg(g_latch_test_hook_mutex);
        blocked_hook = g_on_latch_blocked_hook;
      }
      if (BAIDU_UNLIKELY(static_cast<bool>(blocked_hook))) {
        blocked_hook(latch_ctx.Keys());
      }
      latch_ctx.SyncCond().IncreaseWait();
    }
  }

  if (is_txn) {
    g_txn_latches_recorder << butil::gettimeofday_us() - start_time_us;
  } else {
    g_raw_latches_recorder << butil::gettimeofday_us() - start_time_us;
  }
}

void ServiceHelper::LatchesRelease(LatchContext& latch_ctx) {
  store::RegionPtr region = latch_ctx.GetRegion();
  region->LatchesRelease(latch_ctx.GetLock(), latch_ctx.Cid());
}

std::vector<std::string> ServiceHelper::BuildTxnMutationLatchKeys(
    store::RegionPtr region, const google::protobuf::RepeatedPtrField<pb::store::Mutation>& mutations,
    const std::string& primary_lock, std::vector<std::string>* mutation_keys_out) {
  if (mutation_keys_out != nullptr) {
    mutation_keys_out->clear();
    mutation_keys_out->reserve(mutations.size());
  }
  std::vector<std::string> keys_for_lock;
  keys_for_lock.reserve(mutations.size() + 1);
  for (const auto& mutation : mutations) {
    if (mutation_keys_out != nullptr) {
      mutation_keys_out->push_back(mutation.key());
    }
    keys_for_lock.push_back(mutation.key());
  }
  if (region != nullptr && !primary_lock.empty()) {
    const auto region_range = region->Range(false);
    if (primary_lock >= region_range.start_key() && primary_lock < region_range.end_key()) {
      keys_for_lock.push_back(primary_lock);
    }
  }
  std::sort(keys_for_lock.begin(), keys_for_lock.end());
  keys_for_lock.erase(std::unique(keys_for_lock.begin(), keys_for_lock.end()), keys_for_lock.end());
  return keys_for_lock;
}

namespace {

butil::Status InspectLockForLatchExpansion(RawEngine::ReaderPtr& reader, SnapshotPtr snapshot,
                                           const pb::common::Range& region_range, const std::string& key,
                                           std::string& in_region_primary_out,
                                           std::vector<std::string>* in_region_secondaries_out) {
  in_region_primary_out.clear();
  if (in_region_secondaries_out != nullptr) {
    in_region_secondaries_out->clear();
  }
  const std::string encoded_lock_key = mvcc::Codec::EncodeKey(key, Constant::kLockVer);
  std::string lock_val;
  auto st = reader->KvGet(Constant::kTxnLockCF, snapshot, encoded_lock_key, lock_val);
  if (st.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
    return butil::Status::OK();
  }
  if (!st.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[latch] KvGet lock_cf failed for key: {}, err: {}", Helper::StringToHex(key),
                                    st.error_str());
    return st;
  }
  if (lock_val.empty()) {
    DINGO_LOG(ERROR) << fmt::format("[latch] empty lock_cf value for key: {}", Helper::StringToHex(key));
    return butil::Status(pb::error::Errno::EINTERNAL, "empty lock value");
  }

  pb::store::LockInfo lock_info;
  if (!lock_info.ParseFromString(lock_val)) {
    DINGO_LOG(ERROR) << fmt::format("[latch] parse LockInfo failed for key: {}, raw_val: {}", Helper::StringToHex(key),
                                    Helper::StringToHex(lock_val));
    return butil::Status(pb::error::Errno::EINTERNAL, "parse lock info failed");
  }
  if (lock_info.key().empty() || lock_info.key() != key ||
      mvcc::Codec::EncodeKey(lock_info.key(), Constant::kLockVer) != encoded_lock_key) {
    DINGO_LOG(ERROR) << fmt::format("[latch] lock physical key {} mismatches LockInfo.key {}",
                                    Helper::StringToHex(key), Helper::StringToHex(lock_info.key()));
    return butil::Status(pb::error::Errno::EINTERNAL, "lock physical key mismatches LockInfo.key");
  }
  if (lock_info.primary_lock().empty() || lock_info.lock_ts() <= 0 ||
      (lock_info.lock_type() != pb::store::Op::Put && lock_info.lock_type() != pb::store::Op::Delete &&
       lock_info.lock_type() != pb::store::Op::PutIfAbsent && lock_info.lock_type() != pb::store::Op::Lock) ||
      (lock_info.lock_type() != pb::store::Op::Put && !lock_info.short_value().empty())) {
    DINGO_LOG(ERROR) << fmt::format(
        "[latch] invalid LockInfo payload for key: {}, primary_len: {}, lock_ts: {}, lock_type: {}",
        Helper::StringToHex(key), lock_info.primary_lock().size(), lock_info.lock_ts(),
        static_cast<int>(lock_info.lock_type()));
    return butil::Status(pb::error::Errno::EINTERNAL, "invalid lock info payload");
  }

  if (lock_info.primary_lock() >= region_range.start_key() && lock_info.primary_lock() < region_range.end_key()) {
    in_region_primary_out = lock_info.primary_lock();
  }
  if (in_region_secondaries_out != nullptr && lock_info.primary_lock() == key && lock_info.secondaries_size() > 0) {
    in_region_secondaries_out->reserve(lock_info.secondaries_size());
    for (const auto& sec_key : lock_info.secondaries()) {
      if (!sec_key.empty() && sec_key >= region_range.start_key() && sec_key < region_range.end_key()) {
        in_region_secondaries_out->push_back(sec_key);
      }
    }
  }
  return butil::Status::OK();
}

butil::Status ExpandInRegionRelatedLatchKeys(RawEngine::ReaderPtr& reader, SnapshotPtr snapshot,
                                             const pb::common::Range& region_range,
                                             const std::vector<std::string>& explicit_keys,
                                             std::set<std::string>& latch_key_set, bool& added_any_out) {
  added_any_out = false;
  std::set<std::string> inspected_keys;
  std::set<std::string> pending_primaries;

  for (const auto& key : explicit_keys) {
    if (!inspected_keys.insert(key).second) {
      continue;
    }
    std::string primary_key;
    std::vector<std::string> primary_secondaries;
    auto st = InspectLockForLatchExpansion(reader, snapshot, region_range, key, primary_key, &primary_secondaries);
    if (!st.ok()) {
      return st;
    }
    if (!primary_key.empty()) {
      if (latch_key_set.insert(primary_key).second) {
        added_any_out = true;
      }
      if (primary_key != key) {
        pending_primaries.insert(primary_key);
      }
    }
    for (const auto& sec_key : primary_secondaries) {
      if (latch_key_set.insert(sec_key).second) {
        added_any_out = true;
      }
    }
  }

  for (const auto& pk : pending_primaries) {
    if (!inspected_keys.insert(pk).second) {
      continue;
    }
    std::string pk_primary;
    std::vector<std::string> pk_secondaries;
    auto st = InspectLockForLatchExpansion(reader, snapshot, region_range, pk, pk_primary, &pk_secondaries);
    if (!st.ok()) {
      return st;
    }
    for (const auto& sec_key : pk_secondaries) {
      if (latch_key_set.insert(sec_key).second) {
        added_any_out = true;
      }
    }
  }
  return butil::Status::OK();
}
}  // namespace

void ServiceHelper::SetLatchBeforeFirstAcquireHookForTest(std::function<void()> hook) {
  std::lock_guard<std::mutex> lg(g_latch_test_hook_mutex);
  g_before_first_latch_acquire_hook = std::move(hook);
}

void ServiceHelper::SetLatchOnBlockedHookForTest(std::function<void(const std::vector<std::string>&)> hook) {
  std::lock_guard<std::mutex> lg(g_latch_test_hook_mutex);
  g_on_latch_blocked_hook = std::move(hook);
}

butil::Status ServiceHelper::AcquireLatchesWithInRegionPrimaries(RawEnginePtr raw_engine, store::RegionPtr region,
                                                                 const std::vector<std::string>& explicit_keys,
                                                                 std::unique_ptr<LatchContext>& latch_ctx_out) {
  latch_ctx_out.reset();
  if (region == nullptr) {
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is null");
  }
  if (explicit_keys.empty()) {
    auto empty_ctx = std::make_unique<LatchContext>(region, explicit_keys);
    LatchesAcquire(*empty_ctx, true);
    latch_ctx_out = std::move(empty_ctx);
    return butil::Status::OK();
  }
  if (raw_engine == nullptr) {
    return butil::Status(pb::error::Errno::EINTERNAL, "raw_engine is null");
  }

  std::set<std::string> latch_key_set(explicit_keys.begin(), explicit_keys.end());
  const auto region_range = region->Range(false);
  auto reader = raw_engine->Reader();
  if (reader == nullptr) {
    return butil::Status(pb::error::Errno::EINTERNAL, "raw_engine reader is null");
  }

  {
    auto pre_snap = raw_engine->GetSnapshot();
    if (pre_snap == nullptr) {
      DINGO_LOG(ERROR) << "[latch] get pre-latch snapshot failed";
      return butil::Status(pb::error::Errno::EINTERNAL, "get pre-latch snapshot failed");
    }
    bool pre_expanded = false;
    auto st = ExpandInRegionRelatedLatchKeys(reader, pre_snap, region_range, explicit_keys, latch_key_set,
                                             pre_expanded);
    if (!st.ok()) {
      return st;
    }
  }

  std::function<void()> test_hook;
  {
    std::lock_guard<std::mutex> lg(g_latch_test_hook_mutex);
    test_hook = g_before_first_latch_acquire_hook;
  }
  if (BAIDU_UNLIKELY(static_cast<bool>(test_hook))) {
    test_hook();
  }

  while (true) {
    std::vector<std::string> sorted_keys(latch_key_set.begin(), latch_key_set.end());
    auto latch_ctx = std::make_unique<LatchContext>(region, sorted_keys);
    LatchesAcquire(*latch_ctx, true);

    auto post_snap = raw_engine->GetSnapshot();
    if (post_snap == nullptr) {
      DINGO_LOG(ERROR) << "[latch] get post-latch snapshot failed";
      LatchesRelease(*latch_ctx);
      return butil::Status(pb::error::Errno::EINTERNAL, "get post-latch snapshot failed");
    }
    bool need_expand = false;
    auto st = ExpandInRegionRelatedLatchKeys(reader, post_snap, region_range, explicit_keys, latch_key_set,
                                             need_expand);
    if (!st.ok()) {
      LatchesRelease(*latch_ctx);
      return st;
    }

    if (!need_expand) {
      latch_ctx_out = std::move(latch_ctx);
      return butil::Status::OK();
    }

    // Release the entire latch set before acquiring the expanded sorted key set to avoid nested latch deadlocks.
    LatchesRelease(*latch_ctx);
  }
}

void ServiceHelper::DumpRequest(const std::string& name, const google::protobuf::Message* request) {
  if (request == nullptr) return;

  const auto& dump_dir = Server::GetInstance().ServiceDumpDir();

  std::string path = fmt::format("{}/{}_request", dump_dir, name);
  std::ofstream out;
  out.open(path, std::ios::out);

  std::string json_str;
  google::protobuf::util::JsonOptions options;
  google::protobuf::util::MessageToJsonString(*request, &json_str, options);

  out << json_str;

  out.close();
}

void ServiceHelper::DumpResponse(const std::string& name, const google::protobuf::Message* response) {
  if (response == nullptr) return;

  const auto& dump_dir = Server::GetInstance().ServiceDumpDir();

  std::string path = fmt::format("{}/{}_response", dump_dir, name);
  std::ofstream out;
  out.open(path, std::ios::out);

  std::string json_str;
  google::protobuf::util::JsonOptions options;
  google::protobuf::util::MessageToJsonString(*response, &json_str, options);

  out << json_str;

  out.close();
}

}  // namespace dingodb