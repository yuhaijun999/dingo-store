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

#include "engine/txn_engine_helper.h"

#include <openssl/sha.h>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "butil/compiler_specific.h"
#include "butil/status.h"
#include "bvar/latency_recorder.h"
#include "common/constant.h"
#include "common/gflag_validator.h"
#include "common/helper.h"
#include "common/logging.h"
#include "common/stream.h"
#include "common/uuid.h"
#include "coprocessor/coprocessor_v2.h"
#include "document/codec.h"
#include "engine/gc_safe_point.h"
#include "engine/rocks_raw_engine.h"
#include "fmt/core.h"
#include "fmt/format.h"
#include "glog/logging.h"
#include "google/protobuf/unknown_field_set.h"
#include "meta/store_meta_manager.h"
#include "mvcc/codec.h"
#include "proto/common.pb.h"
#include "proto/error.pb.h"
#include "proto/raft.pb.h"
#include "proto/store.pb.h"
#include "rocksdb/sst_file_reader.h"
#include "server/server.h"
#include "server/service_helper.h"
#include "vector/codec.h"

namespace dingodb {

DEFINE_int64(max_short_value_in_write_cf, 256, "max short value in write cf");
DEFINE_int64(max_batch_get_count, 4096, "max batch get count");
DEFINE_int64(max_batch_get_memory_size, 60 * 1024 * 1024, "max batch get memory size");
DEFINE_int64(max_prewrite_count, 4096, "max prewrite count");
DEFINE_int64(max_commit_count, 4096, "max commit count");
DEFINE_int64(max_rollback_count, 4096, "max rollback count");
DEFINE_int64(max_resolve_count, 4096, "max rollback count");
DEFINE_int64(max_pessimistic_count, 4096, "max pessimistic count");
DEFINE_int64(gc_delete_batch_count, 32768, "gc delete batch count");

DEFINE_bool(dingo_log_switch_txn_detail, false, "txn detail log");
DEFINE_bool(dingo_log_switch_txn_gc_detail, false, "txn gc detail log");
DEFINE_bool(dingo_log_switch_backup_detail, false, "backup detail log");

DEFINE_int64(max_restore_data_memory_size, 10 * 1024 * 1024, "max restore data memory size");
BRPC_VALIDATE_GFLAG(max_restore_data_memory_size, brpc::PositiveInteger);
DEFINE_int64(max_restore_count, 32768, "max restore count");
BRPC_VALIDATE_GFLAG(max_restore_count, brpc::PositiveInteger);
DEFINE_int64(gc_max_cross_key_lock_ref_count, 262144, "max stale cross-key secondary lock refs tracked during txn GC");
BRPC_VALIDATE_GFLAG(gc_max_cross_key_lock_ref_count, brpc::PositiveInteger);
DEFINE_int64(gc_max_cross_key_lock_ref_bytes, 16 * 1024 * 1024,
             "max estimated hash-container memory budget in bytes for stale cross-key lock refs tracked during txn GC");
BRPC_VALIDATE_GFLAG(gc_max_cross_key_lock_ref_bytes, brpc::PositiveInteger);
DEFINE_int64(gc_max_single_key_lookahead_versions, 65536,
             "max write_cf versions scanned per single user key during txn GC lookahead");
BRPC_VALIDATE_GFLAG(gc_max_single_key_lookahead_versions, brpc::PositiveInteger);
DEFINE_int64(gc_delete_batch_max_bytes, 4 * 1024 * 1024,
             "max encoded delete key bytes accumulated per txn GC write batch");
BRPC_VALIDATE_GFLAG(gc_delete_batch_max_bytes, brpc::PositiveInteger);

DECLARE_int64(stream_message_max_bytes);
DECLARE_int64(stream_message_max_limit_size);

DEFINE_validator(dingo_log_switch_txn_detail, &PassBool);
DEFINE_validator(dingo_log_switch_txn_gc_detail, &PassBool);
DEFINE_validator(dingo_log_switch_backup_detail, &PassBool);

namespace {
// Wire-compatible boolean tag stored in WriteInfo's UnknownFieldSet (equivalent to `bool has_overlapped_rollback = 4;`)
// when a committed Put/Delete at commit_ts == T shares physical write_cf slot EncodeKey(key, T) with another
// transaction's Rollback tombstone at start_ts == T.
constexpr int kWriteInfoOverlappedRollbackFieldNumber = 4;
}  // namespace

bool TxnEngineHelper::WriteInfoHasOverlappedRollback(const pb::store::WriteInfo &write_info) {
  const auto &ufs = write_info.GetReflection()->GetUnknownFields(write_info);
  bool has_overlapped = false;
  for (int i = 0; i < ufs.field_count(); ++i) {
    const auto &field = ufs.field(i);
    if (field.number() == kWriteInfoOverlappedRollbackFieldNumber &&
        field.type() == google::protobuf::UnknownField::TYPE_VARINT) {
      has_overlapped = (field.varint() != 0);
    }
  }
  return has_overlapped;
}

void TxnEngineHelper::SetWriteInfoOverlappedRollback(pb::store::WriteInfo &write_info, bool has_overlapped_rollback) {
  auto *ufs = write_info.GetReflection()->MutableUnknownFields(&write_info);
  ufs->DeleteByNumber(kWriteInfoOverlappedRollbackFieldNumber);
  if (has_overlapped_rollback) {
    ufs->AddVarint(kWriteInfoOverlappedRollbackFieldNumber, 1);
  }
}

butil::Status TxnEngineHelper::ValidateDecodedWritePayload(int64_t write_ts, const pb::store::WriteInfo &write_info) {
  if (write_ts <= 0 || write_info.start_ts() <= 0) {
    return butil::Status(pb::error::Errno::EINTERNAL, "non-positive timestamp in WriteInfo");
  }
  const auto &ufs = write_info.GetReflection()->GetUnknownFields(write_info);
  bool saw_overlapped_rollback_true = false;
  for (int i = 0; i < ufs.field_count(); ++i) {
    const auto &field = ufs.field(i);
    if (field.number() == kWriteInfoOverlappedRollbackFieldNumber) {
      if (field.type() != google::protobuf::UnknownField::TYPE_VARINT || field.varint() > 1) {
        return butil::Status(pb::error::Errno::EINTERNAL, "invalid overlapped_rollback wire value in WriteInfo");
      }
      saw_overlapped_rollback_true = (field.varint() != 0);
    }
  }
  switch (write_info.op()) {
    case pb::store::Op::Put:
      if (write_ts <= write_info.start_ts()) {
        return butil::Status(pb::error::Errno::EINTERNAL, "invalid Put write_ts <= start_ts in WriteInfo");
      }
      return butil::Status::OK();
    case pb::store::Op::Delete:
      if (write_ts <= write_info.start_ts()) {
        return butil::Status(pb::error::Errno::EINTERNAL, "invalid Delete write_ts <= start_ts in WriteInfo");
      }
      if (!write_info.short_value().empty()) {
        return butil::Status(pb::error::Errno::EINTERNAL, "unexpected short_value on Delete WriteInfo");
      }
      return butil::Status::OK();
    case pb::store::Op::Rollback:
      if (write_ts != write_info.start_ts()) {
        return butil::Status(pb::error::Errno::EINTERNAL, "invalid Rollback write_ts != start_ts in WriteInfo");
      }
      if (!write_info.short_value().empty()) {
        return butil::Status(pb::error::Errno::EINTERNAL, "unexpected short_value on Rollback WriteInfo");
      }
      if (saw_overlapped_rollback_true) {
        return butil::Status(pb::error::Errno::EINTERNAL, "unexpected overlapped_rollback on Rollback WriteInfo");
      }
      return butil::Status::OK();
    default:
      return butil::Status(pb::error::Errno::EINTERNAL, "invalid write_info.op");
  }
}

namespace {

butil::Status ValidateDecodedLockPayload(const std::string &expected_user_key, std::string_view raw_lock_key,
                                         const pb::store::LockInfo &lock_info) {
  if (lock_info.key().empty() || lock_info.key() != expected_user_key ||
      raw_lock_key != mvcc::Codec::EncodeKey(lock_info.key(), Constant::kLockVer)) {
    return butil::Status(pb::error::Errno::EINTERNAL, "lock physical key mismatches LockInfo.key");
  }
  if (lock_info.primary_lock().empty()) {
    return butil::Status(pb::error::Errno::EINTERNAL, "lock primary_lock is empty");
  }
  if (lock_info.lock_ts() <= 0) {
    return butil::Status(pb::error::Errno::EINTERNAL, "lock lock_ts is non-positive");
  }
  if (lock_info.lock_type() != pb::store::Op::Put && lock_info.lock_type() != pb::store::Op::Delete &&
      lock_info.lock_type() != pb::store::Op::PutIfAbsent && lock_info.lock_type() != pb::store::Op::Lock) {
    return butil::Status(pb::error::Errno::EINTERNAL, "invalid lock_type in LockInfo");
  }
  if (lock_info.lock_type() != pb::store::Op::Put && !lock_info.short_value().empty()) {
    return butil::Status(pb::error::Errno::EINTERNAL, "unexpected short_value on non-Put LockInfo");
  }
  return butil::Status::OK();
}

}  // namespace

butil::Status TxnReader::Init() {
  if (is_initialized_) {
    return butil::Status::OK();
  }

  if (snapshot_ == nullptr) {
    snapshot_ = raw_engine_->GetSnapshot();
    if (snapshot_ == nullptr) {
      DINGO_LOG(ERROR) << "[txn]Scan GetSnapshot failed";
      return butil::Status(pb::error::Errno::EINTERNAL, "get snapshot failed");
    }
  }

  if (reader_ == nullptr) {
    reader_ = raw_engine_->Reader();
    if (reader_ == nullptr) {
      DINGO_LOG(ERROR) << "[txn]Scan Reader failed";
      return butil::Status(pb::error::Errno::EINTERNAL, "get reader failed");
    }
  }

  // construct write iter
  IteratorOptions write_iter_options;
  write_iter_ = reader_->NewIterator(Constant::kTxnWriteCF, snapshot_, write_iter_options);
  if (write_iter_ == nullptr) {
    DINGO_LOG(ERROR) << "[txn]Scan NewIterator write failed";
    return butil::Status(pb::error::Errno::EINTERNAL, "new iterator failed");
  }

  is_initialized_ = true;

  return butil::Status::OK();
}

butil::Status TxnReader::GetLockInfo(const std::string &key, pb::store::LockInfo &lock_info) {
  if (!is_initialized_) {
    return butil::Status(pb::error::Errno::EINTERNAL, "txn reader is not initialized");
  }

  const std::string encoded_lock_key = mvcc::Codec::EncodeKey(key, Constant::kLockVer);
  std::string lock_value;
  auto status = reader_->KvGet(Constant::kTxnLockCF, snapshot_, encoded_lock_key, lock_value);
  // if lock_value is not found or it is empty, then the key is not locked
  // else the key is locked, return WriteConflict
  if (status.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
    // key is not exists, the key is not locked
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]GetLockInfo key: " << Helper::StringToHex(key) << " is not locked, lock_key is not exist";
    return butil::Status::OK();
  }

  if (!status.ok()) {
    // other error, return error
    DINGO_LOG(ERROR) << "[txn]GetLockInfo read lock_key failed, lock_key: " << Helper::StringToHex(key)
                     << ", status: " << status.error_str();
    return butil::Status(status.error_code(), status.error_str());
  }

  if (lock_value.empty()) {
    DINGO_LOG(ERROR) << "[txn]GetLockInfo empty lock value in lock_cf, lock_key: " << Helper::StringToHex(key);
    return butil::Status(pb::error::Errno::EINTERNAL, "empty lock value");
  }

  auto ret = lock_info.ParseFromString(lock_value);
  if (!ret) {
    DINGO_LOG(ERROR) << "[txn]GetLockInfo parse lock info failed, lock_key: " << Helper::StringToHex(key)
                     << ", lock_value: " << Helper::StringToHex(lock_value);
    return butil::Status(pb::error::Errno::EINTERNAL, "parse lock info failed");
  }
  auto lock_valid_st = ValidateDecodedLockPayload(key, encoded_lock_key, lock_info);
  if (!lock_valid_st.ok()) {
    DINGO_LOG(ERROR) << "[txn]GetLockInfo invalid lock payload, lock_key: " << Helper::StringToHex(key)
                     << ", err: " << lock_valid_st.error_str() << ", lock_info: " << lock_info.ShortDebugString();
    lock_info.Clear();
    return lock_valid_st;
  }

  return butil::Status::OK();
}

butil::Status TxnReader::GetDataValue(const std::string &key, std::string &value) {
  if (!is_initialized_) {
    return butil::Status(pb::error::Errno::EINTERNAL, "txn reader is not initialized");
  }

  auto ret = reader_->KvGet(Constant::kTxnDataCF, snapshot_, key, value);
  if (ret.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
    // key is not exists, the key is not locked
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]GetDataValue key: " << Helper::StringToHex(key) << " key is not exist";
    return butil::Status(pb::error::Errno::EKEY_NOT_FOUND, "key is not exist");
  }
  if (!ret.ok()) {
    DINGO_LOG(ERROR) << "[txn]GetDataValue read data_key failed, key: " << Helper::StringToHex(key)
                     << ", status: " << ret.error_str();
    return ret;
  }

  if (value.empty()) {
    // value is empty, the key is not locked
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]GetDataValue key: " << Helper::StringToHex(key) << " value is null";
    return butil::Status::OK();
  }

  return butil::Status::OK();
}

butil::Status TxnReader::GetWriteInfo(int64_t min_commit_ts, int64_t max_commit_ts, int64_t start_ts,
                                      const std::string &key, bool include_rollback, bool include_delete,
                                      bool include_put, pb::store::WriteInfo &write_info, int64_t &commit_ts) {
  if (!is_initialized_) {
    return butil::Status(pb::error::Errno::EINTERNAL, "txn reader is not initialized");
  }

  IteratorOptions iter_options;
  iter_options.lower_bound = mvcc::Codec::EncodeKey(key, max_commit_ts);
  iter_options.upper_bound = mvcc::Codec::EncodeKey(key, min_commit_ts);

  // if the key is committed after start_ts, return WriteConflict
  pb::store::WriteInfo tmp_write_info;
  write_iter_->Seek(iter_options.lower_bound);
  while (write_iter_->Valid() && write_iter_->Key() < iter_options.upper_bound) {
    if (write_iter_->Key().length() <= 8) {
      DINGO_LOG(ERROR) << "invalid write_key, key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_key is less than 8 bytes: " << Helper::StringToHex(write_iter_->Key());
      return butil::Status(pb::error::Errno::EINTERNAL, "invalid write_key");
    }

    std::string write_key;
    int64_t write_ts;
    if (!mvcc::Codec::DecodeKey(write_iter_->Key(), write_key, write_ts) || write_key != key ||
        write_iter_->Key() != mvcc::Codec::EncodeKey(write_key, write_ts)) {
      DINGO_LOG(ERROR) << "invalid write_key encoding in GetWriteInfo, key: "
                       << Helper::StringToHex(write_iter_->Key());
      return butil::Status(pb::error::Errno::EINTERNAL, "invalid write_key");
    }

    if (write_ts < min_commit_ts) {
      break;
    }

    if (write_iter_->Value().empty()) {
      DINGO_LOG(ERROR) << "empty write_cf value in GetWriteInfo, key: " << Helper::StringToHex(write_iter_->Key());
      return butil::Status(pb::error::Errno::EINTERNAL, "empty write_info value");
    }
    auto ret = tmp_write_info.ParseFromArray(write_iter_->Value().data(), write_iter_->Value().size());
    if (!ret) {
      DINGO_LOG(ERROR) << "cannot parse tmp_write_info, key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_ts: " << write_ts << ", write_key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_value(hex): " << Helper::StringToHex(write_iter_->Value());
      return butil::Status(pb::error::Errno::EINTERNAL, "cannot parse tmp_write_info");
    }
    auto write_valid_st = TxnEngineHelper::ValidateDecodedWritePayload(write_ts, tmp_write_info);
    if (!write_valid_st.ok()) {
      DINGO_LOG(ERROR) << "invalid WriteInfo in GetWriteInfo, key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_ts: " << write_ts << ", write_info: " << tmp_write_info.ShortDebugString()
                       << ", err: " << write_valid_st.error_str();
      return write_valid_st;
    }

    if (start_ts > 0) {
      if (tmp_write_info.start_ts() != start_ts) {
        write_iter_->Next();
        continue;
      }
    }

    if (tmp_write_info.op() == pb::store::Op::Rollback) {
      if (!include_rollback) {
        write_iter_->Next();
        continue;
      }
    } else if (tmp_write_info.op() == pb::store::Op::Delete) {
      if (!include_delete) {
        write_iter_->Next();
        continue;
      }
    } else if (tmp_write_info.op() == pb::store::Op::Put) {
      if (!include_put) {
        write_iter_->Next();
        continue;
      }
    } else {
      DINGO_LOG(ERROR) << "invalid write op, key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_ts: " << write_ts << ", write_key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_value(hex): " << Helper::StringToHex(write_iter_->Value());
      return butil::Status(pb::error::Errno::EINTERNAL, "invalid write_info.op");
    }

    write_info = tmp_write_info;
    commit_ts = write_ts;
    break;
  }

  auto iter_status = write_iter_->Status();
  if (!iter_status.ok()) {
    DINGO_LOG(ERROR) << "write_iter status error in GetWriteInfo, key: " << Helper::StringToHex(key)
                     << ", start_ts: " << start_ts << ", status: " << iter_status.error_str();
    return iter_status;
  }

  return butil::Status::OK();
}

butil::Status TxnReader::CheckCommittedRecord(int64_t start_ts, const std::string &key,
                                              pb::store::WriteInfo &write_info, int64_t &commit_ts, bool &find_record) {
  if (!is_initialized_) {
    return butil::Status(pb::error::Errno::EINTERNAL, "txn reader is not initialized");
  }

  IteratorOptions iter_options;
  iter_options.lower_bound = mvcc::Codec::EncodeKey(key, Constant::kMaxVer);
  iter_options.upper_bound = mvcc::Codec::EncodeKey(key, start_ts);

  pb::store::WriteInfo tmp_write_info;
  write_iter_->Seek(iter_options.lower_bound);
  while (write_iter_->Valid() && write_iter_->Key() <= iter_options.upper_bound) {
    if (write_iter_->Key().length() <= 8) {
      DINGO_LOG(ERROR) << "invalid write_key, key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_key is less than 8 bytes: " << Helper::StringToHex(write_iter_->Key());
      return butil::Status(pb::error::Errno::EINTERNAL, "invalid write_key");
    }

    std::string write_key;
    int64_t write_ts;
    if (!mvcc::Codec::DecodeKey(write_iter_->Key(), write_key, write_ts) || write_key != key ||
        write_iter_->Key() != mvcc::Codec::EncodeKey(write_key, write_ts)) {
      DINGO_LOG(ERROR) << "invalid write_key encoding in CheckCommittedRecord, key: "
                       << Helper::StringToHex(write_iter_->Key());
      return butil::Status(pb::error::Errno::EINTERNAL, "invalid write_key");
    }

    if (write_iter_->Value().empty()) {
      DINGO_LOG(ERROR) << "empty write_cf value in CheckCommittedRecord, key: "
                       << Helper::StringToHex(write_iter_->Key());
      return butil::Status(pb::error::Errno::EINTERNAL, "empty write_info value");
    }
    auto ret = tmp_write_info.ParseFromArray(write_iter_->Value().data(), write_iter_->Value().size());
    if (!ret) {
      DINGO_LOG(ERROR) << "cannot parse tmp_write_info, key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_ts: " << write_ts << ", write_key: " << Helper::StringToHex(write_iter_->Key())
                       << ", write_value(hex): " << Helper::StringToHex(write_iter_->Value());
      return butil::Status(pb::error::Errno::EINTERNAL, "cannot parse tmp_write_info");
    }
    auto write_valid_st = TxnEngineHelper::ValidateDecodedWritePayload(write_ts, tmp_write_info);
    if (!write_valid_st.ok()) {
      DINGO_LOG(ERROR) << "invalid WriteInfo in CheckCommittedRecord, key: "
                       << Helper::StringToHex(write_iter_->Key()) << ", write_ts: " << write_ts
                       << ", write_info: " << tmp_write_info.ShortDebugString()
                       << ", err: " << write_valid_st.error_str();
      return write_valid_st;
    }

    if (tmp_write_info.start_ts() != start_ts) {
      write_iter_->Next();
      continue;
    }

    if (tmp_write_info.op() == pb::store::Op::Rollback) {
      write_iter_->Next();
      continue;
    }

    write_info = tmp_write_info;
    commit_ts = write_ts;
    find_record = true;
    break;
  }

  auto iter_status = write_iter_->Status();
  if (!iter_status.ok()) {
    DINGO_LOG(ERROR) << "write_iter status error in CheckCommittedRecord, key: " << Helper::StringToHex(key)
                     << ", start_ts: " << start_ts << ", status: " << iter_status.error_str();
    return iter_status;
  }

  return butil::Status::OK();
}
butil::Status TxnReader::GetRollbackInfo(int64_t start_ts, const std::string &key, pb::store::WriteInfo &write_info) {
  if (!is_initialized_) {
    return butil::Status(pb::error::Errno::EINTERNAL, "txn reader is not initialized");
  }

  std::string write_value;
  auto ret = reader_->KvGet(Constant::kTxnWriteCF, snapshot_, mvcc::Codec::EncodeKey(key, start_ts), write_value);
  if (ret.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
    // no rollback
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "not find a rollback write line, key: " << Helper::StringToHex(key) << ", start_ts: " << start_ts;

    return butil::Status::OK();
  }
  if (!ret.ok()) {
    DINGO_LOG(ERROR) << "GetRollbackInfo KvGet failed, key: " << Helper::StringToHex(key)
                     << ", start_ts: " << start_ts << ", status: " << ret.error_str();
    return ret;
  }

  if (write_value.empty()) {
    DINGO_LOG(ERROR) << "find a rollback write line, but write_value is empty, key: " << Helper::StringToHex(key)
                     << ", start_ts: " << start_ts;
    return butil::Status(pb::error::Errno::EINTERNAL, "write_value is empty");
  }

  pb::store::WriteInfo tmp_write_info;
  auto ret1 = tmp_write_info.ParseFromArray(write_value.data(), write_value.size());
  if (!ret1) {
    DINGO_LOG(ERROR) << "parse write info failed, key: " << Helper::StringToHex(key) << ", start_ts: " << start_ts
                     << ", tmp_write_info: " << tmp_write_info.ShortDebugString()
                     << ", write_value: " << Helper::StringToHex(write_value);
    return butil::Status(pb::error::Errno::EINTERNAL, "parse write info failed");
  }
  auto write_valid_st = TxnEngineHelper::ValidateDecodedWritePayload(start_ts, tmp_write_info);
  if (!write_valid_st.ok()) {
    DINGO_LOG(ERROR) << "invalid WriteInfo in GetRollbackInfo, key: " << Helper::StringToHex(key)
                     << ", start_ts: " << start_ts << ", write_info: " << tmp_write_info.ShortDebugString()
                     << ", err: " << write_valid_st.error_str();
    return write_valid_st;
  }

  if (tmp_write_info.op() == pb::store::Op::Rollback) {
    write_info = tmp_write_info;
    return butil::Status::OK();
  }
  if ((tmp_write_info.op() == pb::store::Op::Put || tmp_write_info.op() == pb::store::Op::Delete) &&
      TxnEngineHelper::WriteInfoHasOverlappedRollback(tmp_write_info)) {
    write_info.Clear();
    write_info.set_start_ts(start_ts);
    write_info.set_op(pb::store::Op::Rollback);
    return butil::Status::OK();
  }

  return butil::Status::OK();
}

namespace {

enum class KeyTxnWriteState {
  kNone = 0,
  kCommittedIntact = 1,
  kRolledBack = 2,
};

butil::Status InspectKeyTxnWriteState(TxnReader &txn_reader, int64_t region_id, const char *op_name, int64_t start_ts,
                                      const std::string &key, KeyTxnWriteState &state_out,
                                      pb::store::WriteInfo *committed_write_out = nullptr,
                                      int64_t *committed_ts_out = nullptr) {
  state_out = KeyTxnWriteState::kNone;

  pb::store::WriteInfo committed_write_info;
  int64_t committed_ts = 0;
  bool find_committed = false;
  auto st = txn_reader.CheckCommittedRecord(start_ts, key, committed_write_info, committed_ts, find_committed);
  if (!st.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] {}, CheckCommittedRecord failed, key: {}, start_ts: {}, err: {}",
                                    region_id, op_name, Helper::StringToHex(key), start_ts, st.error_str());
    return st;
  }

  pb::store::WriteInfo rollback_info;
  auto rb_st = txn_reader.GetRollbackInfo(start_ts, key, rollback_info);
  if (!rb_st.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] {}, GetRollbackInfo failed, key: {}, start_ts: {}, err: {}",
                                    region_id, op_name, Helper::StringToHex(key), start_ts, rb_st.error_str());
    return rb_st;
  }

  bool find_rollback = (rollback_info.start_ts() == start_ts && rollback_info.op() == pb::store::Op::Rollback);

  if (find_committed && find_rollback) {
    std::string msg = fmt::format(
        "[txn][region({})] {}, contradictory write records (both commit {} and rollback) exist for key: {}, "
        "start_ts: {}, preserve state",
        region_id, op_name, committed_ts, Helper::StringToHex(key), start_ts);
    DINGO_LOG(ERROR) << msg;
    return butil::Status(pb::error::Errno::EINTERNAL, msg);
  }

  if (find_committed) {
    if (committed_write_info.op() != pb::store::Op::Put && committed_write_info.op() != pb::store::Op::Delete) {
      std::string msg = fmt::format("[txn][region({})] {}, unexpected committed op {} for key: {}, start_ts: {}",
                                    region_id, op_name, static_cast<int>(committed_write_info.op()),
                                    Helper::StringToHex(key), start_ts);
      DINGO_LOG(ERROR) << msg;
      return butil::Status(pb::error::Errno::EINTERNAL, msg);
    }

    if (committed_write_info.op() == pb::store::Op::Put && committed_write_info.short_value().empty()) {
      std::string data_val;
      auto data_st = txn_reader.GetDataValue(mvcc::Codec::EncodeKey(key, start_ts), data_val);
      if (data_st.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
        DINGO_LOG(ERROR) << fmt::format(
            "[txn][region({})] {}, committed Put lacks data_cf for key: {}, start_ts: {}, committed_ts: {}, "
            "preserve state for diagnosis",
            region_id, op_name, Helper::StringToHex(key), start_ts, committed_ts);
        return butil::Status(pb::error::Errno::EINTERNAL, "data is illegally not found");
      } else if (!data_st.ok()) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] {}, GetDataValue failed, key: {}, start_ts: {}, err: {}",
                                        region_id, op_name, Helper::StringToHex(key), start_ts, data_st.error_str());
        return data_st;
      } else if (data_val.empty()) {
        DINGO_LOG(ERROR) << fmt::format(
            "[txn][region({})] {}, committed non-inline Put has illegally empty data_cf value for key: {}, start_ts: {}",
            region_id, op_name, Helper::StringToHex(key), start_ts);
        return butil::Status(pb::error::Errno::EINTERNAL, "data value is illegally empty");
      }
    }

    state_out = KeyTxnWriteState::kCommittedIntact;
    if (committed_write_out != nullptr) {
      *committed_write_out = committed_write_info;
    }
    if (committed_ts_out != nullptr) {
      *committed_ts_out = committed_ts;
    }
    return butil::Status::OK();
  }

  if (find_rollback) {
    state_out = KeyTxnWriteState::kRolledBack;
  }

  return butil::Status::OK();
}

butil::Status BuildCommittedWriteKvPreservingOverlappedRollback(RawEngine::ReaderPtr reader, int64_t region_id,
                                                                const char *op_name, const std::string &user_key,
                                                                int64_t start_ts, int64_t commit_ts, pb::store::Op op,
                                                                const std::string &short_value,
                                                                pb::common::KeyValue &kv_out) {
  if (reader == nullptr) {
    return butil::Status(pb::error::Errno::EINTERNAL, "raw_engine reader is null");
  }
  std::string write_key = mvcc::Codec::EncodeKey(user_key, commit_ts);
  std::string existing_val;
  auto get_st = reader->KvGet(Constant::kTxnWriteCF, write_key, existing_val);
  bool preserve_overlapped_rollback = false;
  if (get_st.ok()) {
    if (existing_val.empty()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] {}, empty existing write_cf value at commit_ts {} on key {}",
                                      region_id, op_name, commit_ts, Helper::StringToHex(user_key));
      return butil::Status(pb::error::Errno::EINTERNAL, "empty write_info value");
    }
    pb::store::WriteInfo existing_wi;
    if (!existing_wi.ParseFromString(existing_val)) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] {}, parse existing write_cf value failed at commit_ts {}",
                                      region_id, op_name, commit_ts);
      return butil::Status(pb::error::Errno::EINTERNAL, "cannot parse existing write_info");
    }
    auto valid_st = TxnEngineHelper::ValidateDecodedWritePayload(commit_ts, existing_wi);
    if (!valid_st.ok()) {
      return valid_st;
    }
    if (existing_wi.op() == pb::store::Op::Rollback) {
      preserve_overlapped_rollback = true;
    } else {
      if (existing_wi.start_ts() != start_ts) {
        std::string msg = fmt::format(
            "write_cf slot at commit_ts {} for key {} is already occupied by committed txn start_ts {} (incoming {})",
            commit_ts, Helper::StringToHex(user_key), existing_wi.start_ts(), start_ts);
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] {}, {}", region_id, op_name, msg);
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
      }
      preserve_overlapped_rollback = TxnEngineHelper::WriteInfoHasOverlappedRollback(existing_wi);
    }
  } else if (get_st.error_code() != pb::error::Errno::EKEY_NOT_FOUND) {
    return get_st;
  }

  pb::store::WriteInfo write_info;
  write_info.set_start_ts(start_ts);
  write_info.set_op(op);
  if (!short_value.empty()) {
    write_info.set_short_value(short_value);
  }
  if (preserve_overlapped_rollback) {
    TxnEngineHelper::SetWriteInfoOverlappedRollback(write_info, true);
  }
  kv_out.set_key(std::move(write_key));
  kv_out.set_value(write_info.SerializeAsString());
  return butil::Status::OK();
}

butil::Status BuildRollbackWriteKvPreservingCommittedSlot(RawEngine::ReaderPtr reader, SnapshotPtr snapshot,
                                                          int64_t region_id, const char *op_name,
                                                          const std::string &user_key, int64_t start_ts,
                                                          pb::common::KeyValue &kv_out, bool &should_write_out) {
  should_write_out = false;
  std::string slot_key = mvcc::Codec::EncodeKey(user_key, start_ts);
  if (reader == nullptr) {
    pb::store::WriteInfo write_info;
    write_info.set_start_ts(start_ts);
    write_info.set_op(pb::store::Op::Rollback);
    kv_out.set_key(std::move(slot_key));
    kv_out.set_value(write_info.SerializeAsString());
    should_write_out = true;
    return butil::Status::OK();
  }

  std::string existing_val;
  auto get_st = (snapshot != nullptr) ? reader->KvGet(Constant::kTxnWriteCF, snapshot, slot_key, existing_val)
                                      : reader->KvGet(Constant::kTxnWriteCF, slot_key, existing_val);
  if (get_st.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
    pb::store::WriteInfo write_info;
    write_info.set_start_ts(start_ts);
    write_info.set_op(pb::store::Op::Rollback);
    kv_out.set_key(std::move(slot_key));
    kv_out.set_value(write_info.SerializeAsString());
    should_write_out = true;
    return butil::Status::OK();
  }
  if (!get_st.ok()) {
    return get_st;
  }
  if (existing_val.empty()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] {}, empty existing write_cf value at rollback_ts {} on key {}",
                                    region_id, op_name, start_ts, Helper::StringToHex(user_key));
    return butil::Status(pb::error::Errno::EINTERNAL, "empty write_info value");
  }
  pb::store::WriteInfo existing_wi;
  if (!existing_wi.ParseFromString(existing_val)) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] {}, parse existing write_cf value failed at rollback_ts {}",
                                    region_id, op_name, start_ts);
    return butil::Status(pb::error::Errno::EINTERNAL, "cannot parse existing write_info");
  }
  auto valid_st = TxnEngineHelper::ValidateDecodedWritePayload(start_ts, existing_wi);
  if (!valid_st.ok()) {
    return valid_st;
  }
  if (existing_wi.op() == pb::store::Op::Rollback) {
    should_write_out = false;
    return butil::Status::OK();
  }
  if (TxnEngineHelper::WriteInfoHasOverlappedRollback(existing_wi)) {
    should_write_out = false;
    return butil::Status::OK();
  }
  TxnEngineHelper::SetWriteInfoOverlappedRollback(existing_wi, true);
  kv_out.set_key(std::move(slot_key));
  kv_out.set_value(existing_wi.SerializeAsString());
  should_write_out = true;
  return butil::Status::OK();
}

struct InRegionPrimaryGroupSummary {
  KeyTxnWriteState pk_state = KeyTxnWriteState::kNone;
  int64_t pk_committed_ts = 0;
  pb::store::LockInfo pk_lock;

  bool has_async_group = false;
  bool group_saw_committed = false;
  int64_t group_committed_ts = 0;
  std::string group_committed_key;

  bool group_saw_rollback = false;
  std::string group_rollback_key;

  bool has_in_region_2pc_fallback_secondary = false;
  std::string fallback_secondary_key;

  bool has_unprewritten_or_foreign_secondary = false;
  std::string unprewritten_secondary_key;
  pb::store::LockInfo unprewritten_secondary_lock;

  bool has_pessimistic_secondary_lock = false;
  pb::store::LockInfo pessimistic_secondary_lock;

  int64_t max_group_min_commit_ts = 0;
  std::string max_group_min_commit_ts_key;
  std::unordered_set<std::string> listed_secondaries;
};

butil::Status InspectInRegionPrimaryAndAsyncGroup(TxnReader &txn_reader, int64_t region_id, const char *op_name,
                                                  const pb::common::Range &region_range, int64_t start_ts,
                                                  const std::string &primary_key, bool verify_pending_put_data,
                                                  InRegionPrimaryGroupSummary &out) {
  out = InRegionPrimaryGroupSummary{};
  auto pk_st = InspectKeyTxnWriteState(txn_reader, region_id, op_name, start_ts, primary_key, out.pk_state, nullptr,
                                       &out.pk_committed_ts);
  if (!pk_st.ok()) {
    return pk_st;
  }
  if (out.pk_state == KeyTxnWriteState::kCommittedIntact) {
    out.group_saw_committed = true;
    out.group_committed_ts = out.pk_committed_ts;
    out.group_committed_key = primary_key;
  } else if (out.pk_state == KeyTxnWriteState::kRolledBack) {
    out.group_saw_rollback = true;
    out.group_rollback_key = primary_key;
  }

  auto pk_lock_st = txn_reader.GetLockInfo(primary_key, out.pk_lock);
  if (!pk_lock_st.ok()) {
    return pk_lock_st;
  }

  auto verify_pending_data = [&](const pb::store::LockInfo &li) -> butil::Status {
    if (!verify_pending_put_data || li.lock_type() != pb::store::Op::Put || !li.short_value().empty()) {
      return butil::Status::OK();
    }
    std::string data_val;
    auto data_st = txn_reader.GetDataValue(mvcc::Codec::EncodeKey(li.key(), start_ts), data_val);
    if (data_st.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
      return butil::Status(pb::error::Errno::EINTERNAL, "data is illegally not found");
    } else if (!data_st.ok()) {
      return data_st;
    } else if (data_val.empty()) {
      return butil::Status(pb::error::Errno::EINTERNAL, "data value is illegally empty");
    }
    return butil::Status::OK();
  };

  if (out.pk_state == KeyTxnWriteState::kNone && out.pk_lock.lock_ts() == start_ts) {
    if (out.pk_lock.min_commit_ts() > out.max_group_min_commit_ts) {
      out.max_group_min_commit_ts = out.pk_lock.min_commit_ts();
      out.max_group_min_commit_ts_key = primary_key;
    }
    if (out.pk_lock.lock_type() == pb::store::Op::Put) {
      auto data_st = verify_pending_data(out.pk_lock);
      if (!data_st.ok()) {
        return data_st;
      }
    }
  }

  if (out.pk_lock.lock_ts() == start_ts && (out.pk_lock.use_async_commit() || out.pk_lock.secondaries_size() > 0)) {
    out.has_async_group = true;
    for (const auto &sec_key : out.pk_lock.secondaries()) {
      out.listed_secondaries.insert(sec_key);
      if (sec_key.empty() || sec_key == primary_key || sec_key < region_range.start_key() ||
          sec_key >= region_range.end_key()) {
        continue;
      }
      KeyTxnWriteState sec_state = KeyTxnWriteState::kNone;
      int64_t sec_committed_ts = 0;
      auto sec_st = InspectKeyTxnWriteState(txn_reader, region_id, op_name, start_ts, sec_key, sec_state, nullptr,
                                            &sec_committed_ts);
      if (!sec_st.ok()) {
        return sec_st;
      }
      if (sec_state == KeyTxnWriteState::kCommittedIntact) {
        if (out.group_saw_rollback || (out.group_saw_committed && out.group_committed_ts != sec_committed_ts)) {
          std::string msg = fmt::format("contradictory async-commit resolution for start_ts {} between {} and {}",
                                        start_ts, Helper::StringToHex(primary_key), Helper::StringToHex(sec_key));
          return butil::Status(pb::error::Errno::EINTERNAL, msg);
        }
        out.group_saw_committed = true;
        out.group_committed_ts = sec_committed_ts;
        out.group_committed_key = sec_key;
      } else if (sec_state == KeyTxnWriteState::kRolledBack) {
        if (out.group_saw_committed) {
          std::string msg = fmt::format(
              "contradictory async-commit resolution (commit {} vs rollback) for start_ts {} on key {}",
              out.group_committed_ts, start_ts, Helper::StringToHex(sec_key));
          return butil::Status(pb::error::Errno::EINTERNAL, msg);
        }
        out.group_saw_rollback = true;
        if (out.group_rollback_key.empty()) {
          out.group_rollback_key = sec_key;
        }
      } else {
        pb::store::LockInfo sec_lock;
        auto sec_lock_st = txn_reader.GetLockInfo(sec_key, sec_lock);
        if (!sec_lock_st.ok()) {
          return sec_lock_st;
        }
        if (sec_lock.lock_ts() != start_ts || sec_lock.primary_lock() != primary_key) {
          out.has_in_region_2pc_fallback_secondary = true;
          if (out.fallback_secondary_key.empty()) {
            out.fallback_secondary_key = sec_key;
          }
          if (!out.has_unprewritten_or_foreign_secondary) {
            out.has_unprewritten_or_foreign_secondary = true;
            out.unprewritten_secondary_key = sec_key;
            out.unprewritten_secondary_lock = sec_lock;
          }
        } else if (sec_lock.lock_type() == pb::store::Op::Lock ||
                   (sec_lock.lock_type() != pb::store::Op::Put && sec_lock.lock_type() != pb::store::Op::Delete &&
                    sec_lock.lock_type() != pb::store::Op::PutIfAbsent)) {
          out.has_in_region_2pc_fallback_secondary = true;
          if (out.fallback_secondary_key.empty()) {
            out.fallback_secondary_key = sec_key;
          }
          if (!out.has_pessimistic_secondary_lock) {
            out.has_pessimistic_secondary_lock = true;
            out.pessimistic_secondary_lock = sec_lock;
          }
        } else {
          if (!sec_lock.use_async_commit()) {
            out.has_in_region_2pc_fallback_secondary = true;
            if (out.fallback_secondary_key.empty()) {
              out.fallback_secondary_key = sec_key;
            }
          }
          if (sec_lock.min_commit_ts() > out.max_group_min_commit_ts) {
            out.max_group_min_commit_ts = sec_lock.min_commit_ts();
            out.max_group_min_commit_ts_key = sec_key;
          }
          auto data_st = verify_pending_data(sec_lock);
          if (!data_st.ok()) {
            return data_st;
          }
        }
      }
    }
  }

  if (out.group_saw_committed && out.max_group_min_commit_ts > 0 &&
      out.group_committed_ts < out.max_group_min_commit_ts) {
    std::string msg = fmt::format("inconsistent async-commit state: committed_ts {} < lock min_commit_ts {} on key {}",
                                  out.group_committed_ts, out.max_group_min_commit_ts,
                                  Helper::StringToHex(out.max_group_min_commit_ts_key));
    return butil::Status(pb::error::Errno::EINTERNAL, msg);
  }
  return butil::Status::OK();
}

}  // namespace

butil::Status TxnReader::GetOldValue(const std::string &key, int64_t start_ts, bool prev_write_load,
                                     pb::store::WriteInfo &prev_write_info, std::vector<pb::common::KeyValue> &kvs) {
  pb::common::KeyValue kv;
  kv.set_key(key);
  if (prev_write_load) {
    if (prev_write_info.op() == pb::store::Op::Put) {
      if (!prev_write_info.short_value().empty()) {
        kv.set_value(prev_write_info.short_value());
        kvs.emplace_back(kv);
        return butil::Status::OK();
      }
      auto ret1 = GetDataValue(mvcc::Codec::EncodeKey(key, prev_write_info.start_ts()), *kv.mutable_value());
      if (!ret1.ok() && ret1.error_code() != pb::error::Errno::EKEY_NOT_FOUND) {
        DINGO_LOG(ERROR) << "[txn]GetOldValue read data failed, key: " << Helper::StringToHex(key)
                         << ", status: " << ret1.error_str();
        return ret1;
      } else if (ret1.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
        DINGO_LOG(ERROR) << "[txn]GetOldValue read data failed, data is illegally not found, key: "
                         << Helper::StringToHex(key) << ", status: " << ret1.error_str()
                         << ", ts: " << prev_write_info.start_ts();
        return butil::Status(pb::error::Errno::EINTERNAL, "data is illegally not found");
      } else if (kv.value().empty()) {
        DINGO_LOG(ERROR) << "[txn]GetOldValue read data failed, non-inline Put data value is illegally empty, key: "
                         << Helper::StringToHex(key) << ", ts: " << prev_write_info.start_ts();
        return butil::Status(pb::error::Errno::EINTERNAL, "data value is illegally empty");
      }
    } else {
      DINGO_LOG(INFO) << "[txn]GetOldValue prev_write op: " << prev_write_info.op()
                      << ", value should be empty, key: " << Helper::StringToHex(key)
                      << ", ts: " << prev_write_info.start_ts();
    }
  } else {
    pb::store::WriteInfo write_info;
    int64_t commit_ts = 0;
    auto ret2 = GetWriteInfo(0, start_ts, 0, key, false, true, true, write_info, commit_ts);
    if (!ret2.ok()) {
      DINGO_LOG(ERROR) << "[txn]GetOldValue get write info failed, key: " << Helper::StringToHex(key)
                       << ", start_ts: " << start_ts << ", status: " << ret2.error_str();
      return ret2;
    }
    if (write_info.op() == pb::store::Op::Put) {
      if (!write_info.short_value().empty()) {
        kv.set_value(write_info.short_value());
        kvs.emplace_back(kv);
        return butil::Status::OK();
      }
      auto ret3 = GetDataValue(mvcc::Codec::EncodeKey(key, write_info.start_ts()), *kv.mutable_value());
      if (!ret3.ok() && ret3.error_code() != pb::error::Errno::EKEY_NOT_FOUND) {
        DINGO_LOG(ERROR) << "[txn]GetOldValue read data failed, key: " << Helper::StringToHex(key)
                         << ", status: " << ret3.error_str();
        return ret3;
      } else if (ret3.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
        DINGO_LOG(ERROR) << "[txn]GetOldValue read data failed, data is illegally not found, key: "
                         << Helper::StringToHex(key) << ", status: " << ret3.error_str()
                         << ", ts: " << write_info.start_ts();
        return butil::Status(pb::error::Errno::EINTERNAL, "data is illegally not found");
      } else if (kv.value().empty()) {
        DINGO_LOG(ERROR) << "[txn]GetOldValue read data failed, non-inline Put data value is illegally empty, key: "
                         << Helper::StringToHex(key) << ", ts: " << write_info.start_ts();
        return butil::Status(pb::error::Errno::EINTERNAL, "data value is illegally empty");
      }
    } else {
      DINGO_LOG(INFO) << "[txn]GetOldValue read data failed, data is illegally not found, key: "
                      << Helper::StringToHex(key) << ", ts: " << write_info.start_ts();
    }
  }
  kvs.emplace_back(kv);
  return butil::Status::OK();
}

butil::Status TxnIterator::Init() {
  snapshot_ = raw_engine_->GetSnapshot();
  if (snapshot_ == nullptr) {
    DINGO_LOG(ERROR) << "[txn]Scan GetSnapshot failed";
    return butil::Status(pb::error::Errno::EINTERNAL, "get snapshot failed");
  }
  reader_ = raw_engine_->Reader();
  if (reader_ == nullptr) {
    DINGO_LOG(ERROR) << "[txn]Scan Reader failed";
    return butil::Status(pb::error::Errno::EINTERNAL, "get reader failed");
  }

  // construct write iter
  IteratorOptions write_iter_options;
  write_iter_options.lower_bound = mvcc::Codec::EncodeKey(range_.start_key(), Constant::kMaxVer);
  write_iter_options.upper_bound = mvcc::Codec::EncodeKey(range_.end_key(), Constant::kMaxVer);

  write_iter_ = reader_->NewIterator(Constant::kTxnWriteCF, snapshot_, write_iter_options);
  if (write_iter_ == nullptr) {
    DINGO_LOG(ERROR) << "[txn]Scan NewIterator write failed, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_;
    return butil::Status(pb::error::Errno::EINTERNAL, "new iterator failed");
  }

  // construct lock iter
  IteratorOptions lock_iter_options;
  lock_iter_options.lower_bound = mvcc::Codec::EncodeKey(range_.start_key(), Constant::kLockVer);
  lock_iter_options.upper_bound = mvcc::Codec::EncodeKey(range_.end_key(), Constant::kLockVer);

  lock_iter_ = reader_->NewIterator(Constant::kTxnLockCF, snapshot_, lock_iter_options);
  if (lock_iter_ == nullptr) {
    DINGO_LOG(ERROR) << "[txn]Scan NewIterator lock failed, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_;
    return butil::Status(pb::error::Errno::EINTERNAL, "new iterator failed");
  }

  // iter write and lock iter, if lock_ts < start_ts, return LockInfo
  write_iter_->Seek(write_iter_options.lower_bound);
  lock_iter_->Seek(lock_iter_options.lower_bound);

  if ((!write_iter_->Valid()) && (!lock_iter_->Valid())) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]write_iter is not valid and lock_iter is not valid, start_ts: " << start_ts_
        << ", seek_ts: " << seek_ts_ << ", write_iter->Valid(): " << write_iter_->Valid()
        << ", lock_iter->Valid(): " << lock_iter_->Valid();
  }

  return butil::Status::OK();
}

butil::Status TxnIterator::Seek(const std::string &key) {
  auto ret = InnerSeek(key);
  if (!ret.ok()) {
    if (ret.error_code() == pb::error::Errno::ETXN_LOCK_CONFLICT) {
      DINGO_LOG(INFO) << "[txn]InnerSeek failed, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
    } else {
      DINGO_LOG(ERROR) << "[txn]InnerSeek failed, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
    }
    return ret;
  }

  while (value_.empty()) {
    ret = InnerNext();
    if (ret.error_code() == pb::error::Errno::ETXN_SCAN_FINISH) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]InnerNext stopped, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
      return butil::Status::OK();
    } else if (!ret.ok()) {
      DINGO_LOG(ERROR) << "[txn]InnerNext failed, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
      return ret;
    }

    if (!value_.empty()) {
      return butil::Status::OK();
    } else {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]InnerNext value is empty, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_
          << ", key_: " << Helper::StringToHex(key_);
      continue;
    }
  }

  return butil::Status::OK();
}

butil::Status TxnIterator::InnerSeek(const std::string &key) {
  key_.clear();
  value_.clear();
  last_lock_key_.clear();
  last_write_key_.clear();

  lock_iter_->Seek(mvcc::Codec::EncodeKey(key, Constant::kLockVer));
  int64_t lock_ts = 0;
  if (lock_iter_->Valid()) {
    auto ret = mvcc::Codec::DecodeKey(lock_iter_->Key(), last_lock_key_, lock_ts);
    if (!ret) {
      DINGO_LOG(FATAL) << "[txn]Scan decode txn key failed, lock_iter->key: " << Helper::StringToHex(lock_iter_->Key())
                       << ", start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_;
    }
  } else {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]Scan lock_iter is invalid, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_
        << ", last_lock_key: " << Helper::StringToHex(last_lock_key_);
  }

  write_iter_->Seek(mvcc::Codec::EncodeKey(key, seek_ts_));
  int64_t write_ts = 0;
  if (write_iter_->Valid()) {
    auto ret = mvcc::Codec::DecodeKey(write_iter_->Key(), last_write_key_, write_ts);
    if (!ret) {
      DINGO_LOG(FATAL) << "[txn]Scan decode txn key failed, write_iter->key: "
                       << Helper::StringToHex(write_iter_->Key()) << ", start_ts: " << start_ts_
                       << ", seek_ts: " << seek_ts_;
    }
  } else {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]Scan write_iter is invalid, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_
        << ", last_write_key: " << Helper::StringToHex(last_write_key_);
  }

  if (last_lock_key_.empty() && last_write_key_.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]Scan last_lock_key_ and last_write_key_ are empty, start_ts: " << start_ts_
        << ", seek_ts: " << seek_ts_ << ", key: " << Helper::StringToHex(key);
    return butil::Status::OK();
  }

  auto ret = GetCurrentValue();
  if (ret.ok()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]GetCurrentValue OK, key_: " << Helper::StringToHex(key_) << ", value_: " << Helper::StringToHex(value_)
        << ", start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_;
    return butil::Status::OK();
  } else if (ret.error_code() == pb::error::Errno::ETXN_LOCK_CONFLICT) {
    DINGO_LOG(INFO) << "[txn]GetCurrentValue failed, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
    return ret;
  } else {
    DINGO_LOG(ERROR) << "[txn]GetCurrentValue failed, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
    return ret;
  }
}

butil::Status TxnIterator::Next() {
  butil::Status ret;

  while (ret.ok()) {
    ret = InnerNext();
    if (ret.error_code() == pb::error::Errno::ETXN_SCAN_FINISH) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]InnerNext stopped, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
      return butil::Status::OK();
    } else if (!ret.ok()) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]InnerNext stopped, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
      return ret;
    }

    if (!value_.empty()) {
      return butil::Status::OK();
    } else {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]InnerNext value is empty, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_
          << ", key_: " << Helper::StringToHex(key_);
      continue;
    }
  }

  return ret;
}

butil::Status TxnIterator::InnerNext() {
  if (key_.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]Scan Next key_ is empty, scan is finished, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_;
    return butil::Status(pb::error::Errno::ETXN_SCAN_FINISH, "key_ is empty");
  }

  if (txn_result_info_.ByteSizeLong() > 0) {
    DINGO_LOG(ERROR) << "[txn]Scan Next txn_result_info_ is not empty, start_ts: " << start_ts_
                     << ", seek_ts: " << seek_ts_;
    return butil::Status(pb::error::Errno::ETXN_RESULT_INFO_NOT_NULL, "key_ is empty");
  }

  value_.clear();

  if (lock_iter_->Valid() && key_ >= last_lock_key_) {
    while (lock_iter_->Valid()) {
      lock_iter_->Next();
      int64_t lock_ts = 0;
      if (lock_iter_->Valid()) {
        auto ret = mvcc::Codec::DecodeKey(lock_iter_->Key(), last_lock_key_, lock_ts);
        if (!ret) {
          DINGO_LOG(FATAL) << "[txn]Scan decode txn key failed, lock_iter->key: "
                           << Helper::StringToHex(lock_iter_->Key()) << ", start_ts: " << start_ts_
                           << ", seek_ts: " << seek_ts_;
        }
        if (last_lock_key_ > key_) {
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << "[txn]Scan last_lock_key_ > key_, find next key, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_
              << ", last_lock_key: " << Helper::StringToHex(last_lock_key_) << ", key_: " << Helper::StringToHex(key_);
          break;
        }
      } else {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << "[txn]Scan lock_iter is invalid, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_
            << ", last_lock_key: " << Helper::StringToHex(last_lock_key_) << ", will set last_lock_key to empty";
        last_lock_key_ = std::string();
      }
    }
  }

  if (key_ >= last_write_key_ && write_iter_->Valid()) {
    DINGO_LOG(FATAL) << "[txn]Scan write_iter is valid, start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_
                     << ", last_write_key: " << Helper::StringToHex(last_write_key_);
  }
  // // CAUTION: we do writer_iter_->Next() in GetCurrentValue(), so we don't need to do writer_iter_->Next() here
  // int64_t write_ts = 0;
  // if (write_iter_->Valid()) {
  //   auto ret = mvcc::Codec::DecodeKey(write_iter_->Key(), last_write_key_, write_ts);
  //   if (!ret) {
  //     DINGO_LOG(FATAL) << "[txn]Scan decode txn key failed, write_iter->key: "
  //                      << Helper::StringToHex(write_iter_->Key()) << ", start_ts: " << start_ts_
  //                      << ", seek_ts: " << seek_ts_;
  //   }
  //   CHECK(last_write_key_ > key_);
  // } else {
  //   DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << "[txn]Scan write_iter is invalid, start_ts: " <<
  //   start_ts_ << ", seek_ts: " << seek_ts_
  //                   << ", last_write_key: " << Helper::StringToHex(last_write_key_);
  // }

  if (last_lock_key_.empty() && last_write_key_.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]Scan last_lock_key_ and last_write_key_ are empty, start_ts: " << start_ts_
        << ", seek_ts: " << seek_ts_ << ", key_: " << Helper::StringToHex(key_);

    if (!lock_iter_->Valid() && !write_iter_->Valid()) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]Scan lock_iter_ and write_iter_ are invalid, the iterator is finished, start_ts: " << start_ts_
          << ", seek_ts: " << seek_ts_ << ", key_: " << Helper::StringToHex(key_);
      key_.clear();
      return butil::Status::OK();
    }

    return butil::Status::OK();
  }

  if (last_lock_key_ <= key_ && last_write_key_ <= key_) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]Scan last_lock_key_ <= key_ && last_write_key_ <= key_, no key found, start_ts: " << start_ts_
        << ", seek_ts: " << seek_ts_ << ", last_lock_key: " << Helper::StringToHex(last_lock_key_)
        << ", last_write_key: " << Helper::StringToHex(last_write_key_) << ", key_: " << Helper::StringToHex(key_);
    key_.clear();
    return butil::Status::OK();
  }

  auto ret = GetCurrentValue();
  if (ret.ok()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "[txn]GetCurrentValue OK, key_: " << Helper::StringToHex(key_) << ", value_: " << Helper::StringToHex(value_)
        << ", start_ts: " << start_ts_ << ", seek_ts: " << seek_ts_;
    return butil::Status::OK();
  } else if (ret.error_code() == pb::error::Errno::ETXN_LOCK_CONFLICT) {
    DINGO_LOG(INFO) << "[txn]GetCurrentValue failed, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
    return ret;
  } else {
    DINGO_LOG(ERROR) << "[txn]GetCurrentValue failed, errcode: " << ret.error_code() << ", errmsg: " << ret.error_str();
    return ret;
  }
}

butil::Status TxnIterator::GotoNextUserKeyInWriteIter(std::shared_ptr<Iterator> write_iter, std::string prev_user_key,
                                                      std::string &last_write_key) {
  while (write_iter->Valid()) {
    write_iter->Next();
    if (write_iter->Valid()) {
      int64_t commit_ts;
      auto ret = mvcc::Codec::DecodeKey(write_iter->Key(), last_write_key, commit_ts);
      if (!ret) {
        DINGO_LOG(FATAL) << "[txn]Scan decode txn key failed, write_iter->key: "
                         << Helper::StringToHex(write_iter->Key());
      }

      if (last_write_key > prev_user_key) {
        break;
      }
    }
  }

  return butil::Status::OK();
}

std::string TxnIterator::GetUserKey(std::shared_ptr<Iterator> write_iter) {
  std::string user_key;
  if (write_iter->Valid()) {
    int64_t commit_ts;
    auto ret = mvcc::Codec::DecodeKey(write_iter->Key(), user_key, commit_ts);
    if (!ret) {
      DINGO_LOG(FATAL) << "[txn]GetUserKey failed, write_iter->key: " << Helper::StringToHex(write_iter->Key());
    }
  }

  return std::move(user_key);
}

butil::Status TxnIterator::GetUserValueInWriteIter(std::shared_ptr<Iterator> write_iter, RawEngine::ReaderPtr reader,
                                                   SnapshotPtr snapshot, pb::store::IsolationLevel isolation_level,
                                                   int64_t seek_ts, int64_t start_ts, const std::string &user_key,
                                                   std::string &last_write_key, bool &is_value_found,
                                                   std::string &user_value) {
  is_value_found = false;
  while (write_iter->Valid()) {
    int64_t commit_ts;
    auto ret1 = mvcc::Codec::DecodeKey(write_iter->Key(), last_write_key, commit_ts);
    if (!ret1 || last_write_key.empty() || write_iter->Key() != mvcc::Codec::EncodeKey(last_write_key, commit_ts)) {
      DINGO_LOG(ERROR) << "[txn]Scan decode txn key failed, write_iter->key: " << Helper::StringToHex(write_iter->Key())
                       << ", start_ts: " << start_ts << ", seek_ts: " << seek_ts;
      return butil::Status(pb::error::Errno::EINTERNAL, "invalid write_key");
    }

    if (commit_ts <= 0) {
      DINGO_LOG(ERROR) << "[txn]Scan non-positive commit_ts in write_key: " << Helper::StringToHex(write_iter->Key())
                       << ", commit_ts: " << commit_ts;
      return butil::Status(pb::error::Errno::EINTERNAL, "non-positive commit_ts in write_key");
    }

    if (last_write_key > user_key) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]Scan last_write_key > user_key, means no value, start_ts: " << start_ts << ", seek_ts: " << seek_ts
          << ", last_write_key: " << Helper::StringToHex(last_write_key)
          << ", user_key: " << Helper::StringToHex(user_key);
      return butil::Status::OK();
    }

    // Check isolation_level visibility before parsing WriteInfo payload so invisible future versions
    // (commit_ts > start_ts under SnapshotIsolation) behave identically across Seek(key, start_ts) and sequential
    // Next() from preceding keys, while any visible malformed record still fails closed with EINTERNAL.
    if (isolation_level == pb::store::IsolationLevel::SnapshotIsolation) {
      if (commit_ts > start_ts) {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << "[txn]Scan commit_ts > start_ts, means this value is not accepted, will go to next, start_ts: "
            << start_ts << ", commit_ts: " << commit_ts << ", user_key: " << Helper::StringToHex(user_key);
        write_iter->Next();

        // we need to setup is_value_found to true, so that the caller can go to next user_key
        // is_value_found means the value is found, not means the value is valid
        // the user_value is not valid, so we need to go to next user_key
        is_value_found = true;
        user_value = std::string();
        continue;
      }
    } else if (isolation_level == pb::store::IsolationLevel::ReadCommitted) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]Scan RC, commit_ts: " << commit_ts << ", start_ts: " << start_ts << ", seek_ts: " << seek_ts
          << ", user_key: " << Helper::StringToHex(user_key);
    } else {
      DINGO_LOG(ERROR) << "[txn]BatchGet invalid isolation_level: " << isolation_level;
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "invalid isolation_level");
    }

    if (write_iter->Value().empty()) {
      DINGO_LOG(ERROR) << "[txn]Scan empty write_cf value, write_key: " << Helper::StringToHex(write_iter->Key());
      return butil::Status(pb::error::Errno::EINTERNAL, "empty write_info value");
    }
    pb::store::WriteInfo write_info;
    auto ret2 = write_info.ParseFromArray(write_iter->Value().data(), write_iter->Value().size());
    if (!ret2) {
      DINGO_LOG(ERROR) << "[txn]Scan parse write info failed, write_key: " << Helper::StringToHex(write_iter->Key())
                       << ", write_value(hex): " << Helper::StringToHex(write_iter->Value());
      return butil::Status(pb::error::Errno::EINTERNAL, "parse write info failed");
    }
    auto write_valid_st = TxnEngineHelper::ValidateDecodedWritePayload(commit_ts, write_info);
    if (!write_valid_st.ok()) {
      DINGO_LOG(ERROR) << "[txn]Scan invalid WriteInfo, write_key: " << Helper::StringToHex(write_iter->Key())
                       << ", commit_ts: " << commit_ts << ", write_info: " << write_info.ShortDebugString()
                       << ", err: " << write_valid_st.error_str();
      return write_valid_st;
    }

    if (write_info.op() == pb::store::Op::Delete) {
      // if op is delete, value is null
      user_value = std::string();

      // before return, go to next user_key
      GotoNextUserKeyInWriteIter(write_iter, last_write_key, last_write_key);
      is_value_found = true;
      return butil::Status::OK();
    } else if (write_info.op() == pb::store::Op::Rollback) {
      // if op is rollback, go to next write
      write_iter->Next();

      // we need to setup is_value_found to true, so that the caller can go to next user_key
      // is_value_found means the value is found, not means the value is valid
      // the user_value is not valid, so we need to go to next user_key
      is_value_found = true;
      user_value = std::string();
    } else if (write_info.op() == pb::store::Op::Put) {
      // use write_ts to get data from data_cf
      if (!write_info.short_value().empty()) {
        user_value = write_info.short_value();

        // before return, go to next user_key
        GotoNextUserKeyInWriteIter(write_iter, last_write_key, last_write_key);
        is_value_found = true;
        return butil::Status::OK();
      } else {
        auto ret3 = reader->KvGet(Constant::kTxnDataCF, snapshot,
                                  mvcc::Codec::EncodeKey(user_key, write_info.start_ts()), user_value);
        if (!ret3.ok() && ret3.error_code() != pb::error::Errno::EKEY_NOT_FOUND) {
          DINGO_LOG(ERROR) << "[txn]Scan read data failed, key: " << Helper::StringToHex(user_key)
                           << ", status: " << ret3.error_str();
          return ret3;
        } else if (ret3.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
          DINGO_LOG(ERROR) << "[txn]Scan read data failed, data is illegally not found, key: "
                           << Helper::StringToHex(user_key) << ", status: " << ret3.error_str()
                           << ", ts: " << write_info.start_ts();
          return butil::Status(pb::error::Errno::EINTERNAL, "data is illegally not found");
        } else if (user_value.empty()) {
          DINGO_LOG(ERROR) << "[txn]Scan read data failed, non-inline Put data value is illegally empty, key: "
                           << Helper::StringToHex(user_key) << ", ts: " << write_info.start_ts();
          return butil::Status(pb::error::Errno::EINTERNAL, "data value is illegally empty");
        } else {
          // before return, go to next user_key
          GotoNextUserKeyInWriteIter(write_iter, last_write_key, last_write_key);
          is_value_found = true;
          return ret3;
        }
      }
    } else {
      DINGO_LOG(ERROR) << "[txn]Scan write_iter meet invalid write_info.op: " << write_info.op()
                       << ", start_ts: " << start_ts << ", seek_ts: " << seek_ts
                       << ", last_write_key: " << Helper::StringToHex(last_write_key)
                       << ", user_key: " << Helper::StringToHex(user_key);
      return butil::Status(pb::error::Errno::EINTERNAL, "invalid write_info.op");
    }
  }

  return butil::Status::OK();
}

butil::Status TxnIterator::GetCurrentValue() {
  bool check_lock_cf_first = false;

  CHECK(!(last_write_key_.empty() && last_lock_key_.empty()));

  if (last_write_key_.empty()) {
    check_lock_cf_first = true;
  } else if (!last_lock_key_.empty()) {
    if (last_lock_key_ <= last_write_key_) {
      check_lock_cf_first = true;
    } else if (!write_iter_->Valid()) {
      check_lock_cf_first = true;
    }
  }

  if (check_lock_cf_first) {
    key_ = last_lock_key_;

    // get lock info
    pb::store::LockInfo lock_info;
    auto lock_value = lock_iter_->Value();
    if (lock_value.empty()) {
      DINGO_LOG(ERROR) << "[txn]Scan empty lock value, lock_key: " << Helper::StringToHex(lock_iter_->Key());
      key_.clear();
      value_.clear();
      return butil::Status(pb::error::Errno::EINTERNAL, "empty lock value");
    }
    auto ret1 = lock_info.ParseFromArray(lock_value.data(), lock_value.size());
    if (!ret1) {
      DINGO_LOG(ERROR) << "[txn]Scan parse lock info failed, lock_key: " << Helper::StringToHex(lock_iter_->Key())
                       << ", lock_value(hex): " << Helper::StringToHex(lock_value);
      key_.clear();
      value_.clear();
      return butil::Status(pb::error::Errno::EINTERNAL, "parse lock info failed");
    }
    auto lock_valid_st = ValidateDecodedLockPayload(key_, lock_iter_->Key(), lock_info);
    if (!lock_valid_st.ok()) {
      DINGO_LOG(ERROR) << "[txn]Scan invalid lock payload for key " << Helper::StringToHex(key_)
                       << ", err: " << lock_valid_st.error_str();
      key_.clear();
      value_.clear();
      return lock_valid_st;
    }

    auto is_lock_conflict =
        TxnEngineHelper::CheckLockConflict(lock_info, isolation_level_, start_ts_, resolved_locks_, txn_result_info_);
    if (is_lock_conflict) {
      DINGO_LOG(WARNING) << "[txn]Scan CheckLockConflict return conflict, key: " << Helper::StringToHex(lock_info.key())
                         << ", isolation_level: " << isolation_level_ << ", start_ts: " << start_ts_
                         << ", seek_ts: " << seek_ts_ << ", lock_info: " << lock_info.ShortDebugString()
                         << ", txn_result_info: " << txn_result_info_.ShortDebugString();
      key_.clear();
      value_.clear();
      return butil::Status(pb::error::Errno::ETXN_LOCK_CONFLICT, "lock conflict");
    }

    // if lock_key == write_key, then we can get data from write_cf
    if (last_lock_key_ == last_write_key_) {
      bool is_value_found = false;
      butil::Status status = GetUserValueInWriteIter(write_iter_, reader_, snapshot_, isolation_level_, seek_ts_,
                                                     start_ts_, key_, last_write_key_, is_value_found, value_);
      if (!status.ok()) {
        key_.clear();
        value_.clear();
        std::string s = fmt::format("[txn]Scan get user value in write_iter failed, key: {}, status: {}",
                                    Helper::StringToHex(key_), status.error_str());
        DINGO_LOG(ERROR) << s;
        return status;
      }

      if (is_value_found) {
        return butil::Status::OK();
      } else {
        // no valid value is found, so the txn iterator will be invalid
        // clear the key_ to make the txn iterator invalid
        key_.clear();
        return butil::Status::OK();
      }
    } else {
      // lock_key < write_key, there is no data
      return butil::Status::OK();
    }
  } else {
    key_ = last_write_key_;

    bool is_value_found = false;
    butil::Status status = GetUserValueInWriteIter(write_iter_, reader_, snapshot_, isolation_level_, seek_ts_,
                                                   start_ts_, key_, last_write_key_, is_value_found, value_);
    if (!status.ok()) {
      key_.clear();
      value_.clear();
      std::string s = fmt::format("[txn]Scan get user value in write_iter failed, key: {}, status: {}",
                                  Helper::StringToHex(key_), status.error_str());
      DINGO_LOG(ERROR) << s;
      return status;
    }

    if (is_value_found) {
      return butil::Status::OK();
    } else {
      // no valid value is found, so the txn iterator will be invalid
      // clear the key_ to make the txn iterator invalid
      key_.clear();
      return butil::Status::OK();
    }
  }

  return butil::Status::OK();
}

bool TxnIterator::Valid(pb::store::TxnResultInfo &txn_result_info) {
  if (txn_result_info_.ByteSizeLong() > 0) {
    txn_result_info = txn_result_info_;
    return false;
  }

  if (key_.empty()) {
    return false;
  }

  return true;
}

std::string TxnIterator::Key() { return key_; }

std::string TxnIterator::Value() { return value_; }

bool TxnEngineHelper::CheckLockConflict(const pb::store::LockInfo &lock_info, pb::store::IsolationLevel isolation_level,
                                        int64_t start_ts, const std::set<int64_t> &resolved_locks,
                                        pb::store::TxnResultInfo &txn_result_info) {
  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << "[txn]CheckLockConflict lock_info: " << lock_info.ShortDebugString()
      << ", isolation_level: " << isolation_level << ", start_ts: " << start_ts
      << ", resolved_locks size: " << resolved_locks.size();

  // if lock_info is resolved, return false, means the executor has used CheckTxnStatus to check the lock_info and
  // updated the min_commit_ts of the primary lock.
  if (!resolved_locks.empty() && resolved_locks.find(lock_info.lock_ts()) != resolved_locks.end()) {
    return false;
  }
  // Ignore lock when min_commit_ts > ts
  if (lock_info.min_commit_ts() > start_ts) {
    return false;
  }

  if (lock_info.lock_ts() > 0) {
    if (isolation_level == pb::store::IsolationLevel::SnapshotIsolation) {
      // for pessimistic, check for_update_ts
      if (lock_info.for_update_ts() > 0) {
        if (lock_info.for_update_ts() < start_ts) {
          // for_update_ts < start_ts, return lock_info
          *(txn_result_info.mutable_locked()) = lock_info;
          return true;
        }
      } else {
        if (lock_info.lock_ts() < start_ts) {
          // lock_ts < start_ts, return lock_info
          *(txn_result_info.mutable_locked()) = lock_info;
          return true;
        }
      }
      return false;

    } else if (isolation_level == pb::store::IsolationLevel::ReadCommitted) {
      // for pessimistic lock, if just on lock stage, there is no confict
      // if on prewrite stage, need to check the for_update_ts
      // for optimistic lock, need to check the lock_ts
      if (lock_info.for_update_ts() > 0) {
        if (lock_info.lock_type() == pb::store::Lock) {
          return false;
        }

        if (lock_info.for_update_ts() < start_ts) {
          // for_update_ts < start_ts, return lock_info
          *(txn_result_info.mutable_locked()) = lock_info;
          return true;
        }
        return false;
      }
    } else {
      DINGO_LOG(FATAL) << "[txn]CheckLockConflict invalid isolation_level: " << isolation_level;
    }
  }

  return false;
}

bvar::LatencyRecorder g_txn_scan_lock_latency("dingo_txn_scan_lock");

class TxnScanLockStreamState;
using TxnScanLockStreamStatePtr = std::shared_ptr<TxnScanLockStreamState>;

class TxnScanLockStreamState : public StreamState {
 public:
  TxnScanLockStreamState(IteratorPtr iter) : iter(iter) {}
  ~TxnScanLockStreamState() override = default;

  static TxnScanLockStreamStatePtr New(RawEnginePtr engine, const pb::common::Range &range) {
    IteratorOptions iter_options;
    iter_options.lower_bound = mvcc::Codec::EncodeKey(range.start_key(), Constant::kLockVer);
    iter_options.upper_bound = mvcc::Codec::EncodeKey(range.end_key(), Constant::kLockVer);

    auto iter = engine->Reader()->NewIterator(Constant::kTxnLockCF, iter_options);
    if (iter == nullptr) {
      DINGO_LOG(ERROR) << "[txn] ScanLockInfo NewIterator failed, range: " << Helper::RangeToString(range);
      return std::make_shared<TxnScanLockStreamState>(nullptr);
    }
    iter->Seek(iter_options.lower_bound);
    return std::make_shared<TxnScanLockStreamState>(iter);
  }

  IteratorPtr iter;
};

butil::Status TxnEngineHelper::ScanLockInfo(StreamPtr stream, RawEnginePtr engine, int64_t min_lock_ts,
                                            int64_t max_lock_ts, const pb::common::Range &range, int64_t limit,
                                            std::vector<pb::store::LockInfo> &lock_infos, bool &has_more,
                                            std::string &end_scan_key) {
  BvarLatencyGuard bvar_guard(&g_txn_scan_lock_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][{}] ScanLockInfo lock_ts: [{},{}] range: {} limit: {}.", stream->StreamId(), min_lock_ts,
                     max_lock_ts, Helper::RangeToString(range), limit);

  auto stream_state = std::dynamic_pointer_cast<TxnScanLockStreamState>(
      stream->GetOrNewStreamState([&]() -> StreamStatePtr { return TxnScanLockStreamState::New(engine, range); }));
  if (stream_state == nullptr || stream_state->iter == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][{}] ScanLockInfo stream_state->iter is nullptr.", stream->StreamId());
    return butil::Status(pb::error::Errno::EINTERNAL, "ScanLockInfo iterator is nullptr");
  }
  IteratorPtr iter = stream_state->iter;

  auto stop_checker = [&stream](size_t size, size_t bytes) -> bool { return stream->Check(size, bytes); };
  size_t bytes = 0;
  while (iter->Valid()) {
    auto lock_value = iter->Value();
    if (lock_value.empty()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][{}] invalid empty lock_value, key: {} min_lock_ts: {}.",
                                      stream->StreamId(), Helper::StringToHex(iter->Key()), min_lock_ts);
      return butil::Status(pb::error::Errno::EINTERNAL, "invalid empty lock_value");
    }

    pb::store::LockInfo lock_info;
    auto ret = lock_info.ParseFromArray(lock_value.data(), lock_value.size());
    if (!ret) {
      DINGO_LOG(ERROR) << fmt::format("[txn][{}] parse lock info failed, key: {} lock_value(hex): {}.",
                                      stream->StreamId(), Helper::StringToHex(iter->Key()),
                                      Helper::StringToHex(lock_value));
      return butil::Status(pb::error::Errno::EINTERNAL, "parse lock info failed");
    }
    std::string decoded_lock_user_key;
    int64_t decoded_lock_ver = 0;
    if (!mvcc::Codec::DecodeKey(iter->Key(), decoded_lock_user_key, decoded_lock_ver) ||
        decoded_lock_ver != Constant::kLockVer) {
      DINGO_LOG(ERROR) << fmt::format("[txn][{}] ScanLockInfo decode lock_cf key failed: {}.", stream->StreamId(),
                                      Helper::StringToHex(iter->Key()));
      return butil::Status(pb::error::Errno::EINTERNAL, "invalid lock_cf key");
    }
    auto lock_valid_st = ValidateDecodedLockPayload(decoded_lock_user_key, iter->Key(), lock_info);
    if (!lock_valid_st.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][{}] ScanLockInfo invalid lock payload for key {}: {}.", stream->StreamId(),
                                      Helper::StringToHex(decoded_lock_user_key), lock_valid_st.error_str());
      return lock_valid_st;
    }

    end_scan_key = lock_info.key();

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][{}] get lock_info lock_ts: {} lock_info: {} iter->key: {} lock_key: {}.",
                       stream->StreamId(), lock_info.lock_ts(), lock_info.ShortDebugString(),
                       Helper::StringToHex(iter->Key()), Helper::StringToHex(lock_info.key()));

    if (lock_info.lock_ts() < min_lock_ts || lock_info.lock_ts() >= max_lock_ts) {
      DINGO_LOG(WARNING) << fmt::format(
          "[txn][{}] txn_not_found with lock_info.lock_ts not in range, iter->key:  lock_ts: [{},{}] lock_info: {}.",
          stream->StreamId(), Helper::StringToHex(iter->Key()), min_lock_ts, max_lock_ts, lock_info.ShortDebugString());
      iter->Next();
      continue;
    }

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][{}] ScanLock push_back lock_info: {}.", stream->StreamId(), lock_info.ShortDebugString());

    bytes += lock_info.ByteSizeLong();
    lock_infos.push_back(std::move(lock_info));

    if (stop_checker(lock_infos.size(), bytes)) {
      has_more = true;

      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format(
          "[txn][{}] ScanLockInfo has_more: {} lock_infos size: {} limit: {} max_scan_lock_limit: {} "
          "max_scan_memory_size: {}.",
          stream->StreamId(), has_more, lock_infos.size(), limit, FLAGS_stream_message_max_limit_size, bytes,
          FLAGS_stream_message_max_bytes);
      break;
    }

    iter->Next();
  }

  auto iter_st = iter->Status();
  if (!iter_st.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][{}] ScanLockInfo lock_iter status error: {}.", stream->StreamId(),
                                    iter_st.error_str());
    return iter_st;
  }

  return butil::Status::OK();
}

bvar::LatencyRecorder g_txn_batch_get_latency("dingo_txn_batch_get");

butil::Status TxnEngineHelper::BatchGet(RawEnginePtr engine, const pb::store::IsolationLevel &isolation_level,
                                        int64_t start_ts, const std::vector<std::string> &keys,
                                        const std::set<int64_t> &resolved_locks,
                                        pb::store::TxnResultInfo &txn_result_info,
                                        std::vector<pb::common::KeyValue> &kvs) {
  BvarLatencyGuard bvar_guard(&g_txn_batch_get_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << "[txn]BatchGet keys_count: " << keys.size() << ", isolation_level: " << isolation_level
      << ", start_ts: " << start_ts << ", first_key: " << Helper::StringToHex(keys[0])
      << ", last_key: " << Helper::StringToHex(keys[keys.size() - 1]);

  if (keys.empty()) {
    return butil::Status::OK();
  }

  if (engine == nullptr) {
    DINGO_LOG(FATAL) << "[txn]BatchGet engine is null";
  }

  if (!kvs.empty()) {
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "kvs is not empty");
  }

  if (keys.size() > FLAGS_max_batch_get_count) {
    DINGO_LOG(ERROR) << "[txn]BatchGet keys_count: " << keys.size()
                     << " is too large, max_batch_get_count: " << FLAGS_max_batch_get_count;
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "keys_count is too large");
  }

  if (isolation_level != pb::store::SnapshotIsolation && isolation_level != pb::store::ReadCommitted) {
    DINGO_LOG(ERROR) << "[txn]BatchGet invalid isolation_level: " << isolation_level;
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "invalid isolation_level");
  }

  if (txn_result_info.ByteSizeLong() > 0) {
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "txn_result_info is not empty");
  }

  TxnReader txn_reader(engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << "[txn]BatchGet txn_reader.Init failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "txn_reader.Init failed");
  }

  int64_t response_memory_size = 0;

  auto write_iter = txn_reader.GetWriteIter();
  if (write_iter == nullptr) {
    DINGO_LOG(ERROR) << "[txn]BatchGet GetWriteIter failed, start_ts: " << start_ts;
    return butil::Status(pb::error::Errno::EINTERNAL, "GetWriteIter failed");
  }

  // for every key in keys, get lock info, if lock_ts < start_ts, return LockInfo
  // else find the latest write below our start_ts
  // then read data from data_cf
  for (const auto &key : keys) {
    pb::common::KeyValue kv;
    kv.set_key(key);

    pb::store::LockInfo lock_info;
    auto ret = txn_reader.GetLockInfo(key, lock_info);
    if (!ret.ok()) {
      DINGO_LOG(ERROR) << "[txn]BatchGet GetLockInfo failed, key: " << Helper::StringToHex(key)
                       << ", status: " << ret.error_str();
      return ret;
    }

    auto is_lock_conflict = CheckLockConflict(lock_info, isolation_level, start_ts, resolved_locks, txn_result_info);
    if (is_lock_conflict) {
      DINGO_LOG(WARNING) << "[txn]BatchGet CheckLockConflict return conflict, key: " << Helper::StringToHex(key)
                         << ", isolation_level: " << isolation_level << ", start_ts: " << start_ts
                         << ", lock_info: " << lock_info.ShortDebugString()
                         << ", txn_result_info: " << txn_result_info.ShortDebugString();
      return butil::Status::OK();
    }

    int64_t iter_start_ts;
    bool is_valid = false;
    if (isolation_level == pb::store::IsolationLevel::SnapshotIsolation) {
      iter_start_ts = start_ts;
    } else if (isolation_level == pb::store::IsolationLevel::ReadCommitted) {
      iter_start_ts = Constant::kMaxVer;
    } else {
      DINGO_LOG(ERROR) << "[txn]BatchGet invalid isolation_level: " << isolation_level;
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "invalid isolation_level");
    }

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "key: " << Helper::StringToHex(key) << ", iter_start_ts: " << iter_start_ts;

    IteratorOptions iter_options;
    iter_options.lower_bound = mvcc::Codec::EncodeKey(key, iter_start_ts);
    iter_options.upper_bound = mvcc::Codec::EncodeKey(key, 0);

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << "iter_options.lower_bound: " << Helper::StringToHex(iter_options.lower_bound)
        << ", iter_options.upper_bound: " << Helper::StringToHex(iter_options.upper_bound);

    // check isolation level and return value
    write_iter->Seek(iter_options.lower_bound);
    while (write_iter->Valid() && write_iter->Key() < iter_options.upper_bound) {
      if (write_iter->Key().length() <= 8) {
        DINGO_LOG(ERROR) << ", invalid write_key, key: " << Helper::StringToHex(write_iter->Key())
                         << ", start_ts: " << start_ts
                         << ", write_key is less than 8 bytes: " << Helper::StringToHex(write_iter->Key());
        return butil::Status(pb::error::Errno::EINTERNAL, "invalid write_key");
      }
      std::string write_key;
      int64_t write_ts;
      if (!mvcc::Codec::DecodeKey(write_iter->Key(), write_key, write_ts) || write_key != key ||
          write_iter->Key() != mvcc::Codec::EncodeKey(write_key, write_ts)) {
        DINGO_LOG(ERROR) << "[txn]BatchGet invalid write_key encoding: " << Helper::StringToHex(write_iter->Key());
        return butil::Status(pb::error::Errno::EINTERNAL, "invalid write_key");
      }

      if (write_iter->Value().empty()) {
        DINGO_LOG(ERROR) << "[txn]BatchGet empty write_cf value, key: " << Helper::StringToHex(key)
                         << ", write_key: " << Helper::StringToHex(write_iter->Key());
        return butil::Status(pb::error::Errno::EINTERNAL, "empty write_info value");
      }
      pb::store::WriteInfo parsed_write_info;
      if (!parsed_write_info.ParseFromArray(write_iter->Value().data(), write_iter->Value().size())) {
        DINGO_LOG(ERROR) << "[txn]BatchGet parse write info failed, key: " << Helper::StringToHex(key)
                         << ", write_key: " << Helper::StringToHex(write_iter->Key())
                         << ", write_value(hex): " << Helper::StringToHex(write_iter->Value());
        return butil::Status(pb::error::Errno::EINTERNAL, "parse write info failed");
      }
      auto write_valid_st = ValidateDecodedWritePayload(write_ts, parsed_write_info);
      if (!write_valid_st.ok()) {
        DINGO_LOG(ERROR) << "[txn]BatchGet invalid WriteInfo, key: " << Helper::StringToHex(key)
                         << ", write_ts: " << write_ts << ", write_info: " << parsed_write_info.ShortDebugString()
                         << ", err: " << write_valid_st.error_str();
        return write_valid_st;
      }

      bool is_valid = false;
      if (isolation_level == pb::store::IsolationLevel::SnapshotIsolation) {
        if (write_ts <= start_ts) {
          is_valid = true;
        }
      } else if (isolation_level == pb::store::IsolationLevel::ReadCommitted) {
        is_valid = true;
      } else {
        DINGO_LOG(ERROR) << "[txn]BatchGet invalid isolation_level: " << isolation_level;
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "invalid isolation_level");
      }

      if (is_valid) {
        // write_ts <= start_ts, return write_info
        const pb::store::WriteInfo &write_info = parsed_write_info;

        // check the op type of write_info
        if (write_info.op() == pb::store::Op::Rollback) {
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << "[txn]BatchGet write_info.op() == pb::store::Op::Rollback, go to next line, key: "
              << Helper::StringToHex(key) << ", write_key: " << Helper::StringToHex(write_iter->Key())
              << ", write_info: " << write_info.ShortDebugString();
          // goto next write line
          write_iter->Next();
          continue;
        } else if (write_info.op() == pb::store::Op::Delete) {
          // if op is delete, value is null
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << "[txn]BatchGet write_info.op() == pb::store::Op::Delete, so value is null, key: "
              << Helper::StringToHex(key) << ", write_key: " << Helper::StringToHex(write_iter->Key())
              << ", write_info: " << write_info.ShortDebugString();
          kv.set_value(std::string());
          break;
        } else if (write_info.op() != pb::store::Op::Put) {
          DINGO_LOG(ERROR) << "[txn]BatchGet meet invalid write_info.op: " << write_info.op()
                           << ", key: " << Helper::StringToHex(key)
                           << ", write_info: " << write_info.ShortDebugString();
          return butil::Status(pb::error::Errno::EINTERNAL, "invalid write_info.op");
        }

        if (!write_info.short_value().empty()) {
          kv.set_value(write_info.short_value());
          break;
        }

        auto ret1 = txn_reader.GetDataValue(mvcc::Codec::EncodeKey(key, write_info.start_ts()), *kv.mutable_value());
        if (!ret1.ok() && ret1.error_code() != pb::error::Errno::EKEY_NOT_FOUND) {
          DINGO_LOG(ERROR) << "[txn]BatchGet read data failed, key: " << Helper::StringToHex(key)
                           << ", status: " << ret1.error_str();
          return ret1;
        } else if (ret1.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
          DINGO_LOG(ERROR) << "[txn]BatchGet read data failed, data is illegally not found, key: "
                           << Helper::StringToHex(key) << ", status: " << ret1.error_str()
                           << ", ts: " << write_info.start_ts();
          return butil::Status(pb::error::Errno::EINTERNAL, "data is illegally not found");
        } else if (kv.value().empty()) {
          DINGO_LOG(ERROR) << "[txn]BatchGet read data failed, non-inline Put data value is illegally empty, key: "
                           << Helper::StringToHex(key) << ", ts: " << write_info.start_ts();
          return butil::Status(pb::error::Errno::EINTERNAL, "data value is illegally empty");
        }
        break;
      } else {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << "[txn]BatchGet is_valid = false, go to next line, write_ts: " << write_ts << " >= start_ts: " << start_ts
            << ", key: " << Helper::StringToHex(key) << ", write_key: " << Helper::StringToHex(write_iter->Key());
      }

      write_iter->Next();
    }

    auto iter_status = write_iter->Status();
    if (!iter_status.ok()) {
      DINGO_LOG(ERROR) << "[txn]BatchGet write_iter status error, key: " << Helper::StringToHex(key)
                       << ", status: " << iter_status.error_str();
      return iter_status;
    }

    kvs.emplace_back(kv);
    response_memory_size += kv.ByteSizeLong();

    if (response_memory_size >= FLAGS_max_batch_get_memory_size) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << "[txn]BatchGet kvs.size: " << kvs.size() << ", response_memory_size: " << response_memory_size
          << ", max_batch_get_count: " << FLAGS_max_batch_get_count
          << ", max_batch_get_memory_size: " << FLAGS_max_batch_get_memory_size;
      break;
    }
  }

  return butil::Status::OK();
}

bvar::LatencyRecorder g_txn_scan_latency("dingo_txn_scan");

class TxnScanStreamState;
using TxnScanStreamStatePtr = std::shared_ptr<TxnScanStreamState>;

class TxnScanStreamState : public StreamState {
 public:
  TxnScanStreamState(TxnIteratorPtr iter) : iter(iter) {}
  ~TxnScanStreamState() override = default;

  static TxnScanStreamStatePtr New(TxnIteratorPtr iter) { return std::make_shared<TxnScanStreamState>(iter); }

  TxnIteratorPtr iter;
};

butil::Status TxnEngineHelper::Scan(StreamPtr stream, RawEnginePtr raw_engine,
                                    const pb::store::IsolationLevel &isolation_level, int64_t start_ts,
                                    const pb::common::Range &range, int64_t limit, bool key_only, bool is_reverse,
                                    const std::set<int64_t> &resolved_locks, bool disable_coprocessor,
                                    const pb::common::CoprocessorV2 &coprocessor,
                                    pb::store::TxnResultInfo &txn_result_info, std::vector<pb::common::KeyValue> &kvs,
                                    bool &has_more, std::string &end_scan_key) {
  BvarLatencyGuard bvar_guard(&g_txn_scan_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format(
      "[txn][{}] Scan start_ts: {} range: {} isolation_level: {} start_ts: {} limit: {} key_only: {} is_reverse: {} "
      "resolved_locks size: {} disable_coprocessor: {} coprocessor: {} txn_result_info: {}.",
      stream->StreamId(), start_ts, Helper::RangeToString(range), pb::store::IsolationLevel_Name(isolation_level),
      start_ts, limit, key_only, is_reverse, resolved_locks.size(), disable_coprocessor, coprocessor.ShortDebugString(),
      txn_result_info.ShortDebugString());

  if (isolation_level != pb::store::SnapshotIsolation && isolation_level != pb::store::ReadCommitted) {
    DINGO_LOG(ERROR) << fmt::format("[txn][{}] TxnScan invalid isolation_level: {}.", stream->StreamId(),
                                    pb::store::IsolationLevel_Name(isolation_level));
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "invalid isolation_level");
  }

  if (!kvs.empty()) {
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "kvs is not empty");
  }

  // get or new TxnIterator.
  StreamStatePtr current_stream_state = stream->StreamState();
  if (!current_stream_state) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format(
        "[txn][{}] Scan current_stream_state is null, need to create new TxnIterator.", stream->StreamId());

    auto iter = std::make_shared<TxnIterator>(raw_engine, range, start_ts, isolation_level, resolved_locks);
    butil::Status status = iter->Init();
    if (!status.ok()) {
      std::string s = fmt::format("[txn][{}] Scan init txn_iter failed, start_ts: {} range: {}  status: {}.",
                                  stream->StreamId(), start_ts, Helper::RangeToString(range), status.error_str());
      DINGO_LOG(ERROR) << s;
      return butil::Status(status.error_code(), s);
    }

    status = iter->Seek(range.start_key());
    if (!status.ok()) {
      if (status.error_code() == pb::error::Errno::ETXN_LOCK_CONFLICT) {
        DINGO_LOG(INFO) << fmt::format("[txn][{}] Scan seek meet lock conflict, start_ts: {} range: {}  status: {}.",
                                       stream->StreamId(), start_ts, Helper::RangeToString(range), status.error_str());

        CHECK(!iter->Valid(txn_result_info)) << fmt::format(
            "[txn][{}] Scan Seek meet pb::error::Errno::ETXN_LOCK_CONFLICT, but iter->Valid = true. txn_result_info: "
            "{}",
            stream->StreamId(), txn_result_info.DebugString());
        has_more = true;
        return butil::Status::OK();

      } else {
        std::string s = fmt::format("[txn][{}] Scan seek txn_iter failed, start_ts: {} range: {}  status: {}.",
                                    stream->StreamId(), start_ts, Helper::RangeToString(range), status.error_str());
        DINGO_LOG(ERROR) << s;
        return butil::Status(status.error_code(), s);
      }
    }

    StreamStatePtr new_stream_state = TxnScanStreamState::New(iter);
    stream->SetStreamState(new_stream_state);
  }  // if (!current_stream_state)

  TxnScanStreamStatePtr stream_state = std::dynamic_pointer_cast<TxnScanStreamState>(stream->StreamState());
  TxnIteratorPtr iter = stream_state->iter;
  CHECK(iter != nullptr) << fmt::format("[txn][{}] Scan stream_state->iter is nullptr.", stream->StreamId());

  RawCoprocessor::StopChecker stop_checker = [&stream](size_t size, size_t bytes) -> bool {
    return stream->Check(size, bytes);
  };

  if (!disable_coprocessor) {
    RawCoprocessorPtr txn_coprocessor = CoprocessorV2::New(Helper::GetKeyPrefix(range.start_key()));
    butil::Status status = txn_coprocessor->Open(CoprocessorPbWrapper{coprocessor});
    if (!status.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][{}] Scan coprocessor::Open failed, error: {}.", stream->StreamId(),
                                      status.error_cstr());
      return status;
    }

    status = txn_coprocessor->Execute(iter, key_only, is_reverse, stop_checker, txn_result_info, kvs, has_more);
    if (!status.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][{}] Scan coprocessor::Execute failed, error: {}.", stream->StreamId(),
                                      status.error_cstr());
      return status;
    }

    txn_coprocessor->Close();
    txn_coprocessor.reset();

  } else {
    size_t bytes = 0;
    while (iter->Valid(txn_result_info)) {
      auto key = iter->Key();
      auto value = iter->Value();

      pb::common::KeyValue kv;
      kv.set_key(key);
      if (!key_only) kv.set_value(value);
      bytes += kv.ByteSizeLong();
      kvs.push_back(std::move(kv));

      if (stop_checker(kvs.size(), bytes)) {
        has_more = true;

        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format(
            "[txn][{}] ScanLockInfo has_more: {} kv size: {} limit: {} max_scan_lock_limit: {} response_memory_size: "
            "{} max_scan_memory_size: {}.",
            stream->StreamId(), has_more, kvs.size(), limit, FLAGS_stream_message_max_limit_size, bytes,
            FLAGS_stream_message_max_bytes);

        break;
      }

      butil::Status status = iter->Next();
      if (!status.ok()) {
        if (status.error_code() == pb::error::Errno::ETXN_LOCK_CONFLICT) {
          DINGO_LOG(INFO) << fmt::format("[txn][{}] Scan Next meet lock conflict, start_ts: {} range: {}  status: {}.",
                                         stream->StreamId(), start_ts, Helper::RangeToString(range),
                                         status.error_str());

          CHECK(!iter->Valid(txn_result_info)) << fmt::format(
              "[txn][{}] Scan Next meet pb::error::Errno::ETXN_LOCK_CONFLICT, but iter->Valid = true. txn_result_info: "
              "{}",
              stream->StreamId(), txn_result_info.DebugString());
          has_more = true;
          return butil::Status::OK();

        } else {
          std::string s = fmt::format("[txn][{}] Scan iter->Next() failed, start_ts: {} range: {}  status: {}.",
                                      stream->StreamId(), start_ts, Helper::RangeToString(range), status.error_str());
          DINGO_LOG(ERROR) << s;
          return butil::Status(status.error_code(), s);
        }
      }
    }
  }

  if (iter->Valid(txn_result_info)) {
    end_scan_key = iter->Key();
    butil::Status status = iter->Next();
    if (!status.ok()) {
      if (status.error_code() == pb::error::Errno::ETXN_LOCK_CONFLICT) {
        DINGO_LOG(INFO) << fmt::format("[txn][{}] Scan Next meet lock conflict, start_ts: {} range: {}  status: {}.",
                                       stream->StreamId(), start_ts, Helper::RangeToString(range), status.error_str());

        CHECK(!iter->Valid(txn_result_info)) << fmt::format(
            "[txn][{}] Scan Next meet pb::error::Errno::ETXN_LOCK_CONFLICT, but iter->Valid = true. txn_result_info: "
            "{}",
            stream->StreamId(), txn_result_info.DebugString());
        has_more = true;
        return butil::Status::OK();

      } else {
        std::string s = fmt::format("[txn][{}] Scan iter->Next() failed, start_ts: {} range: {}  status: {}.",
                                    stream->StreamId(), start_ts, Helper::RangeToString(range), status.error_str());
        DINGO_LOG(ERROR) << s;
        return butil::Status(status.error_code(), s);
      }
    }
  }

  return butil::Status::OK();
}

bvar::LatencyRecorder g_txn_pessimistic_lock_latency("dingo_txn_pessimistic_lock");

butil::Status TxnEngineHelper::PessimisticLock(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                               std::shared_ptr<Context> ctx,
                                               const std::vector<pb::store::Mutation> &mutations,
                                               const std::string &primary_lock, int64_t start_ts, int64_t lock_ttl,
                                               int64_t for_update_ts, bool return_values,
                                               std::vector<pb::common::KeyValue> &kvs) {
  BvarLatencyGuard bvar_guard(&g_txn_pessimistic_lock_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", mutations_size: " << mutations.size()
      << ", primary_lock: " << Helper::StringToHex(primary_lock) << ", lock_ttl: " << lock_ttl
      << ", for_update_ts: " << for_update_ts << ", return_values: " << return_values;

  if (BAIDU_UNLIKELY(mutations.size() > FLAGS_max_pessimistic_count)) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString()
                     << ", mutations_size: " << mutations.size()
                     << ", primary_lock: " << Helper::StringToHex(primary_lock) << ", lock_ttl: " << lock_ttl
                     << ", for_update_ts: " << for_update_ts << ", mutations.size() > FLAGS_max_pessimistic_count";
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                         "pessimistic lock mutations.size() > FLAGS_max_pessimistic_count");
  }

  std::vector<pb::common::KeyValue> kv_puts_lock;
  auto *response = dynamic_cast<pb::store::TxnPessimisticLockResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", for_update_ts: " << for_update_ts << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }

  auto *error = response->mutable_error();
  auto pes_region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (pes_region != nullptr) {
    auto sp_st = pes_region->ValidateNewLockGcSafePoint(start_ts);
    if (!sp_st.ok()) {
      DINGO_LOG(WARNING) << fmt::format("[txn][region({})] PessimisticLock rejected by GC safe point fence: {}",
                                        ctx->RegionId(), sp_st.error_str());
      error->set_errcode(static_cast<pb::error::Errno>(sp_st.error_code()));
      error->set_errmsg(sp_st.error_str());
      return sp_st;
    }
  }

  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", init txn_reader failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  if (pes_region != nullptr && !primary_lock.empty()) {
    const auto pes_range = pes_region->Range(false);
    if (primary_lock >= pes_range.start_key() && primary_lock < pes_range.end_key()) {
      KeyTxnWriteState pk_state = KeyTxnWriteState::kNone;
      auto pk_st = InspectKeyTxnWriteState(txn_reader, ctx->RegionId(), "PessimisticLockPrimaryCheck", start_ts,
                                           primary_lock, pk_state);
      if (!pk_st.ok()) {
        error->set_errcode(static_cast<pb::error::Errno>(pk_st.error_code()));
        error->set_errmsg(pk_st.error_str());
        return pk_st;
      }
      if (pk_state == KeyTxnWriteState::kRolledBack) {
        auto *txn_result = response->add_txn_result();
        auto *write_conflict = txn_result->mutable_write_conflict();
        write_conflict->set_reason(::dingodb::pb::store::WriteConflict_Reason::WriteConflict_Reason_SelfRolledBack);
        write_conflict->set_start_ts(start_ts);
        write_conflict->set_conflict_ts(start_ts);
        write_conflict->set_key(primary_lock);
        return butil::Status::OK();
      }
      if (pk_state == KeyTxnWriteState::kCommittedIntact) {
        std::string msg = fmt::format(
            "cannot acquire new pessimistic lock for start_ts {} after in-region primary {} is already committed",
            start_ts, Helper::StringToHex(primary_lock));
        DINGO_LOG(WARNING) << fmt::format("[txn][region({})] PessimisticLock, {}", ctx->RegionId(), msg);
        error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
        error->set_errmsg(msg);
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
      }
    }
  }

  // for every mutation, check and do lock, if any one of the mutation is failed, the whole lock is failed
  // 1. check if a lock is exists:
  for (const auto &mutation : mutations) {
    if (mutation.op() != pb::store::Op::Lock) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
                       << ", invalid mutation op, op: " << mutation.op();
      error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
      error->set_errmsg("invalid mutation op");
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "invalid mutation op");
    }

    // 1.check if the key is locked
    //   if the key is locked, return LockInfo
    pb::store::LockInfo lock_info;
    auto ret = txn_reader.GetLockInfo(mutation.key(), lock_info);
    if (!ret.ok()) {
      // Now we need to fatal exit to prevent data inconsistency between raft peers
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(), start_ts)
                       << ", get lock info failed, key: " << Helper::StringToHex(mutation.key())
                       << ", status: " << ret.error_str();

      error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
      error->set_errmsg(ret.error_str());

      // need response to client
      return ret;
    }

    if (!lock_info.primary_lock().empty()) {
      if (lock_info.for_update_ts() == 0) {
        // this is a optimistic lock, return lock_info
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
                         << ", key: " << Helper::StringToHex(mutation.key())
                         << " is locked by optimistic lock, lock_info: " << lock_info.ShortDebugString();
        // return lock_info
        *response->add_txn_result()->mutable_locked() = lock_info;
        continue;
      } else if (lock_info.lock_ts() == start_ts) {
        if (lock_info.for_update_ts() == for_update_ts) {
          // this is same pessimistic lock request, just do nothing.
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
              << ", key: " << Helper::StringToHex(mutation.key())
              << " is locked by self, lock_info: " << lock_info.ShortDebugString();

          if (return_values) {
            pb::store::WriteInfo write_info;
            auto ret2 = txn_reader.GetOldValue(mutation.key(), start_ts, false, write_info, kvs);
            if (!ret2.ok()) {
              // Now we need to fatal exit to prevent data inconsistency between raft peers
              DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(),
                                              start_ts)
                               << ", get old value failed, key: " << Helper::StringToHex(mutation.key())
                               << ", status: " << ret2.error_str();

              error->set_errcode(static_cast<pb::error::Errno>(ret2.error_code()));
              error->set_errmsg(ret2.error_str());

              // need response to client
              return ret2;
            }
          }

          continue;
        } else if (lock_info.for_update_ts() < for_update_ts) {
          // this is a same pessimistic lock with a new for_update_ts, we need to update the lock
          pb::common::KeyValue kv;
          kv.set_key(mvcc::Codec::EncodeKey(mutation.key(), Constant::kLockVer));

          lock_info.set_primary_lock(primary_lock);
          lock_info.set_lock_ts(start_ts);
          lock_info.set_for_update_ts(for_update_ts);
          lock_info.set_key(mutation.key());
          lock_info.set_lock_ttl(lock_ttl);
          lock_info.set_lock_type(pb::store::Op::Lock);
          lock_info.set_extra_data(mutation.value());
          kv.set_value(lock_info.SerializeAsString());
          kv_puts_lock.push_back(kv);

          if (return_values) {
            pb::store::WriteInfo write_info;
            auto ret3 = txn_reader.GetOldValue(mutation.key(), start_ts, false, write_info, kvs);
            if (!ret3.ok()) {
              // Now we need to fatal exit to prevent data inconsistency between raft peers
              DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(),
                                              start_ts)
                               << ", get old value failed, key: " << Helper::StringToHex(mutation.key())
                               << ", status: " << ret3.error_str();

              error->set_errcode(static_cast<pb::error::Errno>(ret3.error_code()));
              error->set_errmsg(ret3.error_str());

              // need response to client
              return ret3;
            }
          }
        } else {
          // lock_info.for_update_ts() > for_update_ts, this is a illegal request, we return lock_info
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
                           << ", key: " << Helper::StringToHex(mutation.key())
                           << " is locked by pessimistic with larger for_update_ts, lock_info: "
                           << lock_info.ShortDebugString();

          // return lock_info
          *response->add_txn_result()->mutable_locked() = lock_info;
          continue;
        }
      } else {
        // this is a lock conflict, return lock_info
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
            << ", key: " << Helper::StringToHex(mutation.key())
            << " is locked conflict, lock_info: " << lock_info.ShortDebugString();

        // add txn_result for response
        // setup lock_info
        *response->add_txn_result()->mutable_locked() = lock_info;

        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
            << ", lock_conflict, key: " << Helper::StringToHex(mutation.key())
            << ", lock_info: " << lock_info.ShortDebugString();

        // need response to client
        continue;
      }
    } else {
      // there is not lock exists, we need to check if for_update_ts will confict with commit_ts
      pb::store::WriteInfo write_info;
      int64_t commit_ts = 0;
      int64_t min_commit_ts = start_ts;
      if (return_values) {
        min_commit_ts = 0;
      }
      auto ret4 = txn_reader.GetWriteInfo(min_commit_ts, Constant::kMaxVer, 0, mutation.key(), false, true, true,
                                          write_info, commit_ts);
      if (!ret4.ok()) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
                         << ", get write info failed, key: " << Helper::StringToHex(mutation.key())
                         << ", min_commit_ts: " << min_commit_ts << ", status: " << ret4.error_str();
        error->set_errcode(static_cast<pb::error::Errno>(ret4.error_code()));
        error->set_errmsg(ret4.error_str());
        return ret4;
      }
      if (commit_ts >= for_update_ts) {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << "find this transaction is committed,return  WriteConflict with for_update_ts: " << for_update_ts
            << ", start_ts: " << start_ts << ", commit_ts: " << commit_ts
            << ", write_info: " << write_info.ShortDebugString();

        // pessimistic lock meet write_conflict here
        // add txn_result for response
        // setup write_conflict ( this may not be necessary, when lock_info is set)
        auto *txn_result = response->add_txn_result();
        auto *write_conflict = txn_result->mutable_write_conflict();
        write_conflict->set_reason(::dingodb::pb::store::WriteConflict_Reason::WriteConflict_Reason_PessimisticRetry);
        write_conflict->set_start_ts(start_ts);
        write_conflict->set_conflict_ts(commit_ts);
        write_conflict->set_key(mutation.key());
        write_conflict->set_primary_key(lock_info.primary_lock());

        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
            << ", write_conflict, start_ts: " << start_ts << ", commit_ts: " << commit_ts
            << ", write_info: " << write_info.ShortDebugString();

        continue;
      } else {
        // there is no lock and no write_confict, we can do lock
        pb::common::KeyValue kv;
        kv.set_key(mvcc::Codec::EncodeKey(mutation.key(), Constant::kLockVer));

        pb::store::LockInfo lock_info;
        lock_info.set_primary_lock(primary_lock);
        lock_info.set_lock_ts(start_ts);
        lock_info.set_for_update_ts(for_update_ts);
        lock_info.set_key(mutation.key());
        lock_info.set_lock_ttl(lock_ttl);
        lock_info.set_lock_type(pb::store::Op::Lock);
        lock_info.set_extra_data(mutation.value());
        kv.set_value(lock_info.SerializeAsString());

        kv_puts_lock.push_back(kv);
        if (return_values) {
          auto ret5 = txn_reader.GetOldValue(mutation.key(), start_ts, true, write_info, kvs);
          if (!ret5.ok()) {
            // Now we need to fatal exit to prevent data inconsistency between raft peers
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", ctx->RegionId(),
                                            start_ts)
                             << ", get old value failed, key: " << Helper::StringToHex(mutation.key())
                             << ", status: " << ret5.error_str();

            error->set_errcode(static_cast<pb::error::Errno>(ret5.error_code()));
            error->set_errmsg(ret5.error_str());

            // need response to client
            return ret5;
          }
        }
      }
    }
  }

  if (response->txn_result_size() > 0) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] PessimisticLock return txn_result,", ctx->RegionId())
        << ", txn_result_size: " << response->txn_result_size() << ", start_ts: " << start_ts
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", mutations_size: " << mutations.size();
    return butil::Status::OK();
  }

  if (kv_puts_lock.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] PessimisticLock return empty kv_puts_lock,", ctx->RegionId())
        << ", kv_puts_lock_size: " << kv_puts_lock.size() << ", start_ts: " << start_ts
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", mutations_size: " << mutations.size();
    return butil::Status::OK();
  }

  // after all mutations is processed, write into raft engine
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
  auto *lock_puts = cf_put_delete->add_puts_with_cf();
  lock_puts->set_cf_name(Constant::kTxnLockCF);
  for (auto &kv_put : kv_puts_lock) {
    auto *kv = lock_puts->add_kvs();
    kv->set_key(kv_put.key());
    kv->set_value(kv_put.value());

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
        << ", add lock kv, key: " << Helper::StringToHex(kv_put.key())
        << ", value: " << Helper::StringToHex(kv_put.value());
  }

  if (ctx != nullptr) {
    ctx->SetTxnLockCreateStartTs(start_ts);
  }
  DEFER(if (ctx != nullptr) ctx->SetTxnLockCreateStartTs(0));
  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock,", ctx->RegionId())
                     << ", write raft engine failed, status: " << ret.error_str();
    ret = butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }
  if (!ret.ok() && error->errcode() == pb::error::Errno::OK) {
    error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
    error->set_errmsg(ret.error_str());
  }

  return ret;
}

bvar::LatencyRecorder g_txn_do_update_lock_latency("dingo_txn_do_update_lock");

butil::Status TxnEngineHelper::DoUpdateLock(std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
                                            const pb::store::LockInfo &lock_info) {
  BvarLatencyGuard bvar_guard(&g_txn_do_update_lock_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] UpdateLock, start_ts: {}", ctx->RegionId(), lock_info.lock_ts())
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", lock_info: " << lock_info.ShortDebugString();

  auto region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format("[txn][region({})] UpdateLock", region->Id())
                                                          << ", region is not found, region_id: " << ctx->RegionId();

    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
  }

  std::vector<pb::common::KeyValue> kv_puts_lock;

  // update lock_info
  pb::common::KeyValue kv;
  kv.set_key(mvcc::Codec::EncodeKey(lock_info.key(), Constant::kLockVer));
  kv.set_value(lock_info.SerializeAsString());

  kv_puts_lock.push_back(kv);

  if (kv_puts_lock.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] UpdateLock return empty kv_puts_lock,", region->Id())
        << ", kv_puts_lock_size: " << kv_puts_lock.size() << ", start_ts: " << lock_info.lock_ts()
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString()
        << ", lock_info: " << lock_info.ShortDebugString();

    return butil::Status::OK();
  }

  // write lock_info into raft engine
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
  auto *lock_puts = cf_put_delete->add_puts_with_cf();
  lock_puts->set_cf_name(Constant::kTxnLockCF);
  for (auto &kv_put : kv_puts_lock) {
    auto *kv = lock_puts->add_kvs();
    kv->set_key(kv_put.key());
    kv->set_value(kv_put.value());

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format("[txn][region({})] UpdateLock,", region->Id())
                                                          << ", add lock kv, key: " << Helper::StringToHex(kv_put.key())
                                                          << ", value: " << Helper::StringToHex(kv_put.value());
  }

  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] UpdateLock,", region->Id())
                     << ", write raft engine failed, status: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  return ret;
}

bvar::LatencyRecorder g_txn_pessimistic_rollback_latency("dingo_txn_pessimistic_rollback");

butil::Status TxnEngineHelper::PessimisticRollback(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                                   std::shared_ptr<Context> ctx, store::RegionPtr region,
                                                   int64_t start_ts, int64_t for_update_ts,
                                                   const std::vector<std::string> &keys) {
  BvarLatencyGuard bvar_guard(&g_txn_pessimistic_rollback_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] PessimisticRollback, start_ts: {}", ctx->RegionId(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", for_update_ts: " << for_update_ts
      << ", keys_size: " << keys.size();

  if (BAIDU_UNLIKELY(keys.size() > FLAGS_max_pessimistic_count)) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticRollback, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString()
                     << ", for_update_ts: " << for_update_ts << ", keys_size: " << keys.size()
                     << ", keys.size() > FLAGS_max_pessimistic_count";
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                         "pessimistic rollback keys.size() > FLAGS_max_pessimistic_count");
  }

  std::vector<std::string> kv_dels_lock;

  auto *response = dynamic_cast<pb::store::TxnPessimisticRollbackResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticLock, start_ts: {}", region->Id(), start_ts)
                     << ", for_update_ts: " << for_update_ts << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }

  auto *error = response->mutable_error();

  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticRollback, start_ts: {}", region->Id(), start_ts)
                     << ", init txn_reader failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  // for every key, check and do rollback lock, if any one of the rollback is failed, the whole lock is failed
  // 1. check if a lock is exists:
  //    if a lock exists: a)  if start_ts
  for (const auto &key : keys) {
    // 1.check if the key is locked
    //   if the key is locked, return LockInfo
    pb::store::LockInfo lock_info;
    auto ret = txn_reader.GetLockInfo(key, lock_info);
    if (!ret.ok()) {
      // Now we need to fatal exit to prevent data inconsistency between raft peers
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticRollback, start_ts: {}", region->Id(), start_ts)
                       << ", get lock info failed, key: " << Helper::StringToHex(key)
                       << ", status: " << ret.error_str();

      error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
      error->set_errmsg(ret.error_str());

      // need response to client
      return ret;
    }

    if (!lock_info.primary_lock().empty()) {
      if (lock_info.lock_type() != pb::store::Op::Lock) {
        // this is a optimistic lock or pessimistic lock in prewrite stage, return lock_info
        DINGO_LOG(WARNING) << fmt::format("[txn][region({})] PessimisticRollback,", region->Id())
                           << ", key: " << Helper::StringToHex(key)
                           << " is locked by optimistic lock or pessimistic lock in prewrite stage, lock_info: "
                           << lock_info.ShortDebugString();
        // return lock_info
        *response->add_txn_result()->mutable_locked() = lock_info;
        continue;
      } else if (lock_info.lock_ts() == start_ts) {
        if (lock_info.for_update_ts() <= for_update_ts) {
          // this is same pessimistic lock request, just do rollback.
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] PessimisticRollback,", region->Id())
              << ", key: " << Helper::StringToHex(key)
              << " is locked by self, can do rollback, lock_info: " << lock_info.ShortDebugString();
          kv_dels_lock.push_back(mvcc::Codec::EncodeKey(key, Constant::kLockVer));
          continue;
        } else {
          // this is a same pessimistic lock with a not equal for_update_ts, there may be some error
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticRollback,", region->Id())
                           << ", key: " << Helper::StringToHex(key)
                           << " is locked by pessimistic with not equal for_update_ts, lock_info: "
                           << lock_info.ShortDebugString() << ", for_update_ts: " << for_update_ts;
          // return lock_info
          *response->add_txn_result()->mutable_locked() = lock_info;
          continue;
        }
      } else {
        // this is a lock conflict, return lock_info
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] PessimisticRollback,", region->Id())
            << ", key: " << Helper::StringToHex(key)
            << " is locked conflict, lock_info: " << lock_info.ShortDebugString();

        // add txn_result for response
        // setup lock_info
        *response->add_txn_result()->mutable_locked() = lock_info;
        continue;
      }
    } else {
      // there is not lock exists, rollback need to do nothing, just return ok.
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << fmt::format("[txn][region({})] PessimisticRollback,", region->Id())
          << ", key: " << Helper::StringToHex(key)
          << " is not locked, can do rollback, lock_info: " << lock_info.ShortDebugString();
      continue;
    }
  }

  if (response->txn_result_size() > 0) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] PessimisticRollback return txn_result,", region->Id())
        << ", txn_result_size: " << response->txn_result_size() << ", start_ts: " << start_ts
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", keys_size: " << keys.size();
    return butil::Status::OK();
  }

  if (kv_dels_lock.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] PessimisticRollback,", region->Id())
        << ", kv_dels_lock is empty, start_ts: " << start_ts
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", keys_size: " << keys.size();
    return butil::Status::OK();
  }

  // after all mutations is processed, write into raft engine
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
  auto *lock_dels = cf_put_delete->add_deletes_with_cf();
  lock_dels->set_cf_name(Constant::kTxnLockCF);
  for (auto &kv_del : kv_dels_lock) {
    lock_dels->add_keys(kv_del);
  }

  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] PessimisticRollback,", region->Id())
                     << ", write raft engine failed, status: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  return ret;
}

bvar::LatencyRecorder g_txn_prewrite_latency("dingo_txn_prewrite");

int64_t TxnEngineHelper::GenFinalMinCommitTs(store::RegionPtr region, pb::store::LockInfo &lock_info, std::string key,
                                             int64_t start_ts, int64_t for_update_ts, int64_t max_commit_ts,
                                             int64_t latest_commit_ts) {
  int64_t region_id = region->Id();
  auto new_entry = std::make_shared<ConcurrencyManager::LockEntry>();
  RWLockWriteGuard guard(&new_entry->rw_lock);
  new_entry->lock_info = lock_info;
  region->LockKey(key, new_entry);

  int64_t region_max_ts = region->TxnAccessMaxTs();
  int64_t min_commit_ts = std::max({region_max_ts, start_ts, for_update_ts, latest_commit_ts}) + 1;
  int64_t final_min_commit_ts = std::max(min_commit_ts, lock_info.min_commit_ts());
  final_min_commit_ts = (max_commit_ts != 0 && final_min_commit_ts > max_commit_ts) ? 0 : final_min_commit_ts;

  if (final_min_commit_ts > 0) {
    lock_info.set_min_commit_ts(final_min_commit_ts);
    new_entry->lock_info.set_min_commit_ts(final_min_commit_ts);
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})]", region_id) << " GenFinalMinCommitTs, region_max_ts:" << region_max_ts
      << " , start_ts:" << start_ts << " , for_update_ts:" << for_update_ts
      << ", latest_commit_ts:" << latest_commit_ts << ", lock_min_commit_ts:" << lock_info.min_commit_ts()
      << ", final_min_commit_ts:" << final_min_commit_ts;

  return final_min_commit_ts;
}

butil::Status TxnEngineHelper::GenPrewriteDataAndLock(
    store::RegionPtr region, const pb::store::Mutation &mutation, const pb::store::LockInfo &prev_lock_info,
    const pb::store::WriteInfo &write_info, const std::string &primary_lock, int64_t start_ts, int64_t for_update_ts,
    int64_t lock_ttl, int64_t txn_size, const std::string &lock_extra_data, int64_t min_commit_ts,
    int64_t max_commit_ts, int64_t latest_commit_ts, bool need_check_pessimistic_lock, bool &try_one_pc,
    bool &use_async_commit, const std::vector<std::string> &secondaries,
    std::vector<pb::common::KeyValue> &kv_puts_data, std::vector<pb::common::KeyValue> &kv_puts_lock,
    std::vector<std::tuple<std::string, std::string, pb::store::LockInfo, bool>> &locks_for_1pc,
    int64_t &final_min_commit_ts) {
  int64_t region_id = region->Id();

  // do Put/Delete/PutIfAbsent
  if (mutation.op() == pb::store::Op::Put) {
    // put data
    if (mutation.value().length() > FLAGS_max_short_value_in_write_cf) {
      pb::common::KeyValue kv;
      std::string data_key = mvcc::Codec::EncodeKey(mutation.key(), start_ts);
      kv.set_key(data_key);
      kv.set_value(mutation.value());

      kv_puts_data.push_back(kv);
    }

    // put lock
    {
      pb::store::LockInfo lock_info = prev_lock_info;
      lock_info.set_primary_lock(primary_lock);
      lock_info.set_lock_ts(start_ts);
      lock_info.set_key(mutation.key());
      lock_info.set_lock_ttl(lock_ttl);
      lock_info.set_txn_size(txn_size);
      if (lock_info.min_commit_ts() < min_commit_ts) {
        lock_info.set_min_commit_ts(min_commit_ts);
      }
      lock_info.set_lock_type(pb::store::Op::Put);
      if (BAIDU_UNLIKELY(mutation.value().empty())) {
        return butil::Status(pb::error::Errno::EVALUE_EMPTY, "value is empty");
      }
      if (mutation.value().length() <= FLAGS_max_short_value_in_write_cf) {
        lock_info.set_short_value(mutation.value());
      }
      if (!lock_extra_data.empty()) {
        lock_info.set_extra_data(lock_extra_data);
      }
      if (use_async_commit) {
        lock_info.set_use_async_commit(true);
        if (mutation.key() == primary_lock) {
          *lock_info.mutable_secondaries() = {secondaries.begin(), secondaries.end()};
        }
      }
      if (try_one_pc || use_async_commit) {
        final_min_commit_ts = GenFinalMinCommitTs(region, lock_info, mutation.key(), start_ts, for_update_ts,
                                                  max_commit_ts, latest_commit_ts);
        if (final_min_commit_ts == 0) {
          // fallback_to_2PC
          try_one_pc = false;
          use_async_commit = false;
          lock_info.set_use_async_commit(false);
          lock_info.clear_secondaries();
        }
      }

      if (try_one_pc) {
        locks_for_1pc.push_back(
            std::make_tuple(mutation.key(), mutation.value(), lock_info, need_check_pessimistic_lock));
      } else {
        pb::common::KeyValue kv;
        kv.set_key(mvcc::Codec::EncodeKey(mutation.key(), Constant::kLockVer));
        kv.set_value(lock_info.SerializeAsString());
        kv_puts_lock.push_back(kv);
      }
    }
  } else if (mutation.op() == pb::store::PutIfAbsent) {
    if (write_info.op() == pb::store::Op::Put) {
      // this mutation is success with key_exist, go to next mutation
      // put lock with op=PutIfAbsent
      // CAUTION: we do nothing in commit if lock.lock_type is PutIfAbsent, this is just a placeholder of a lock
      // with nothing to do
      {
        pb::store::LockInfo lock_info = prev_lock_info;
        lock_info.set_primary_lock(primary_lock);
        lock_info.set_lock_ts(start_ts);
        lock_info.set_key(mutation.key());
        lock_info.set_lock_ttl(lock_ttl);
        lock_info.set_txn_size(txn_size);
        if (lock_info.min_commit_ts() < min_commit_ts) {
          lock_info.set_min_commit_ts(min_commit_ts);
        }
        lock_info.set_lock_type(pb::store::Op::PutIfAbsent);
        if (!lock_extra_data.empty()) {
          lock_info.set_extra_data(lock_extra_data);
        }
        if (use_async_commit) {
          lock_info.set_use_async_commit(true);
          if (mutation.key() == primary_lock) {
            *lock_info.mutable_secondaries() = {secondaries.begin(), secondaries.end()};
          }
        }

        if (try_one_pc || use_async_commit) {
          final_min_commit_ts = GenFinalMinCommitTs(region, lock_info, mutation.key(), start_ts, for_update_ts,
                                                    max_commit_ts, latest_commit_ts);
          if (final_min_commit_ts == 0) {
            // fallback_to_2PC
            try_one_pc = false;
            use_async_commit = false;
            lock_info.set_use_async_commit(false);
            lock_info.clear_secondaries();
          }
        }

        if (try_one_pc) {
          locks_for_1pc.push_back(
              std::make_tuple(mutation.key(), mutation.value(), lock_info, need_check_pessimistic_lock));
        } else {
          pb::common::KeyValue kv;
          kv.set_key(mvcc::Codec::EncodeKey(mutation.key(), Constant::kLockVer));
          kv.set_value(lock_info.SerializeAsString());
          kv_puts_lock.push_back(kv);
        }
      }
    } else {
      // put data
      if (mutation.value().length() > FLAGS_max_short_value_in_write_cf) {
        pb::common::KeyValue kv;
        std::string data_key = mvcc::Codec::EncodeKey(mutation.key(), start_ts);
        kv.set_key(data_key);
        kv.set_value(mutation.value());

        kv_puts_data.push_back(kv);
      }

      // put lock
      {
        pb::store::LockInfo lock_info = prev_lock_info;
        lock_info.set_primary_lock(primary_lock);
        lock_info.set_lock_ts(start_ts);
        lock_info.set_key(mutation.key());
        lock_info.set_lock_ttl(lock_ttl);
        lock_info.set_txn_size(txn_size);
        if (lock_info.min_commit_ts() < min_commit_ts) {
          lock_info.set_min_commit_ts(min_commit_ts);
        }
        lock_info.set_lock_type(pb::store::Op::Put);
        if (BAIDU_UNLIKELY(mutation.value().empty())) {
          return butil::Status(pb::error::Errno::EVALUE_EMPTY, "value is empty");
        }
        if (mutation.value().length() <= FLAGS_max_short_value_in_write_cf) {
          lock_info.set_short_value(mutation.value());
        }
        if (!lock_extra_data.empty()) {
          lock_info.set_extra_data(lock_extra_data);
        }
        if (use_async_commit) {
          lock_info.set_use_async_commit(true);
          if (mutation.key() == primary_lock) {
            *lock_info.mutable_secondaries() = {secondaries.begin(), secondaries.end()};
          }
        }

        if (try_one_pc || use_async_commit) {
          final_min_commit_ts = GenFinalMinCommitTs(region, lock_info, mutation.key(), start_ts, for_update_ts,
                                                    max_commit_ts, latest_commit_ts);
          if (final_min_commit_ts == 0) {
            // fallback_to_2PC
            try_one_pc = false;
            use_async_commit = false;
            lock_info.set_use_async_commit(false);
            lock_info.clear_secondaries();
          }
        }
        if (try_one_pc) {
          locks_for_1pc.push_back(
              std::make_tuple(mutation.key(), mutation.value(), lock_info, need_check_pessimistic_lock));
        } else {
          pb::common::KeyValue kv;
          kv.set_key(mvcc::Codec::EncodeKey(mutation.key(), Constant::kLockVer));
          kv.set_value(lock_info.SerializeAsString());
          kv_puts_lock.push_back(kv);
        }
      }
    }
  } else if (mutation.op() == pb::store::CheckNotExists) {
    // For CheckNotExists, this op is equal to PutIfAbsent, but we do not need to write anything, just check if key is
    // exist. So it is more likely to be a get op in prewrite.
    // do nothing;
    if (try_one_pc || use_async_commit) {
      final_min_commit_ts = std::max({region->TxnAccessMaxTs(), start_ts, latest_commit_ts}) + 1;
      if (min_commit_ts > final_min_commit_ts) {
        final_min_commit_ts = min_commit_ts;
      }
    }
  } else if (mutation.op() == pb::store::Op::Delete) {
    // put data
    // for delete, we don't write anything to kTxnDataCf.
    // when doing commit, we read op from lock_info, and write op to kTxnWriteCf with write_info.

    // put lock
    {
      pb::store::LockInfo lock_info = prev_lock_info;
      lock_info.set_primary_lock(primary_lock);
      lock_info.set_lock_ts(start_ts);
      lock_info.set_key(mutation.key());
      lock_info.set_lock_ttl(lock_ttl);
      lock_info.set_txn_size(txn_size);
      if (lock_info.min_commit_ts() < min_commit_ts) {
        lock_info.set_min_commit_ts(min_commit_ts);
      }
      lock_info.set_lock_type(pb::store::Op::Delete);
      if (!lock_extra_data.empty()) {
        lock_info.set_extra_data(lock_extra_data);
      }
      if (use_async_commit) {
        lock_info.set_use_async_commit(true);
        if (mutation.key() == primary_lock) {
          *lock_info.mutable_secondaries() = {secondaries.begin(), secondaries.end()};
        }
      }

      if (try_one_pc || use_async_commit) {
        final_min_commit_ts = GenFinalMinCommitTs(region, lock_info, mutation.key(), start_ts, for_update_ts,
                                                  max_commit_ts, latest_commit_ts);
        if (final_min_commit_ts == 0) {
          // fallback_to_2PC
          try_one_pc = false;
          use_async_commit = false;
          lock_info.set_use_async_commit(false);
          lock_info.clear_secondaries();
        }
      }

      if (try_one_pc) {
        locks_for_1pc.push_back(
            std::make_tuple(mutation.key(), mutation.value(), lock_info, need_check_pessimistic_lock));
      } else {
        pb::common::KeyValue kv;
        kv.set_key(mvcc::Codec::EncodeKey(mutation.key(), Constant::kLockVer));
        kv.set_value(lock_info.SerializeAsString());
        kv_puts_lock.push_back(kv);
      }
    }
  } else {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite,", region_id)
                     << ", invalid op, key: " << Helper::StringToHex(mutation.key()) << ", start_ts: " << start_ts
                     << ", op: " << mutation.op();
    return butil::Status(pb::error::Errno::EINTERNAL, "invalid op");
  }
  return butil::Status::OK();
}

void TxnEngineHelper::FallbackTo1PCLocks(
    std::vector<pb::common::KeyValue> &kv_puts_lock,
    std::vector<std::tuple<std::string, std::string, pb::store::LockInfo, bool>> &locks_for_1pc) {
  for (auto const &[key, data_value, lock_info, is_pessimistic_lock] : locks_for_1pc) {
    // pessimistic and optimistic lock all need to record
    pb::common::KeyValue kv;
    kv.set_key(mvcc::Codec::EncodeKey(key, Constant::kLockVer));
    kv.set_value(lock_info.SerializeAsString());
    kv_puts_lock.push_back(kv);
  }
}

// Commit and delete all 1pc locks in txn.
butil::Status TxnEngineHelper::OnePCommit(
    RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
    store::RegionPtr region, int64_t start_ts, int64_t final_commit_ts,
    std::vector<std::tuple<std::string, std::string, pb::store::LockInfo, bool>> &locks_for_1pc,
    std::vector<pb::common::KeyValue> &kv_puts_data) {
  auto reader = (raw_engine != nullptr) ? raw_engine->Reader() : nullptr;
  std::vector<pb::common::KeyValue> kv_puts_write;
  std::vector<std::string> kv_deletes_lock;
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
  // for vector index region, commit to vector index
  auto *vector_add = cf_put_delete->mutable_vector_add();
  auto *vector_del = cf_put_delete->mutable_vector_del();

  // for document index region, commit to document index
  auto *document_add = cf_put_delete->mutable_document_add();
  auto *document_del = cf_put_delete->mutable_document_del();

  for (auto const &[key, data_value, lock_info, is_pessimistic_lock] : locks_for_1pc) {
    if (is_pessimistic_lock) {
      kv_deletes_lock.push_back(mvcc::Codec::EncodeKey(key, Constant::kLockVer));
    }
    if (lock_info.lock_type() == pb::store::Op::PutIfAbsent) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(), start_ts,
                         final_commit_ts)
          << ", lock_type is PutIfAbsent, skip it, lock_info: " << lock_info.ShortDebugString();
      continue;
    }

    pb::common::KeyValue kv;
    auto build_st = BuildCommittedWriteKvPreservingOverlappedRollback(
        reader, region->Id(), "OnePCCommit", key, start_ts, final_commit_ts, lock_info.lock_type(),
        !lock_info.short_value().empty() ? data_value : std::string(), kv);
    if (!build_st.ok()) {
      return build_st;
    }

    kv_puts_write.push_back(std::move(kv));

    if (region->Type() == pb::common::INDEX_REGION &&
        region->Definition().index_parameter().has_vector_index_parameter()) {
      if (lock_info.lock_type() == pb::store::Op::Put) {
        pb::common::VectorWithId vector_with_id;
        auto ret = vector_with_id.ParseFromString(data_value);
        if (!ret) {
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(),
                                          start_ts, final_commit_ts)
                           << ", parse vector_with_id failed, key: " << Helper::StringToHex(key)
                           << ", data_value: " << Helper::StringToHex(data_value)
                           << ", lock_info: " << lock_info.ShortDebugString();
          return butil::Status(pb::error::Errno::EINTERNAL, "parse vector_with_id failed");
        }

        *(vector_add->add_vectors()) = vector_with_id;
      } else if (lock_info.lock_type() == pb::store::Op::Delete) {
        auto vector_id = VectorCodec::UnPackageVectorId(lock_info.key());
        if (vector_id == 0) {
          DINGO_LOG(FATAL) << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(),
                                          start_ts, final_commit_ts)
                           << ", decode vector_id failed, key: " << Helper::StringToHex(lock_info.key())
                           << ", lock_info: " << lock_info.ShortDebugString();
        }

        vector_del->add_ids(vector_id);
      } else {
        DINGO_LOG(FATAL) << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(),
                                        start_ts, final_commit_ts)
                         << ", invalid lock_type, key: " << Helper::StringToHex(lock_info.key())
                         << ", lock_info: " << lock_info.ShortDebugString();
      }
    }

    if (region->Type() == pb::common::DOCUMENT_REGION &&
        region->Definition().index_parameter().has_document_index_parameter()) {
      if (lock_info.lock_type() == pb::store::Op::Put) {
        pb::common::DocumentWithId document_with_id;
        auto ret = document_with_id.ParseFromString(data_value);
        if (!ret) {
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(),
                                          start_ts, final_commit_ts)
                           << ", parse document_with_id failed, key: " << Helper::StringToHex(lock_info.key())
                           << ", data_value: " << Helper::StringToHex(data_value)
                           << ", lock_info: " << lock_info.ShortDebugString();
          return butil::Status(pb::error::Errno::EINTERNAL, "parse document_with_id failed");
        }

        *(document_add->add_documents()) = document_with_id;
      } else if (lock_info.lock_type() == pb::store::Op::Delete) {
        auto document_id = DocumentCodec::UnPackageDocumentId(lock_info.key());
        if (document_id == 0) {
          DINGO_LOG(FATAL) << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(),
                                          start_ts, final_commit_ts)
                           << ", decode document_id failed, key: " << Helper::StringToHex(lock_info.key())
                           << ", lock_info: " << lock_info.ShortDebugString();
        }

        document_del->add_ids(document_id);
      } else {
        DINGO_LOG(FATAL) << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(),
                                        start_ts, final_commit_ts)
                         << ", invalid lock_type, key: " << Helper::StringToHex(lock_info.key())
                         << ", lock_info: " << lock_info.ShortDebugString();
      }
    }
  }
  if (kv_puts_data.empty() && kv_puts_write.empty() && kv_deletes_lock.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] OnePCCommit, start_ts: {} commit_ts: {}", region->Id(), start_ts,
                       final_commit_ts)
        << ", kv_puts_data is empty and kv_puts_write is empty and kv_deletes_lock is empty";
    return butil::Status::OK();
  }

  if (!kv_puts_data.empty()) {
    auto *data_puts = cf_put_delete->add_puts_with_cf();
    data_puts->set_cf_name(Constant::kTxnDataCF);
    for (auto &kv_put : kv_puts_data) {
      auto *kv = data_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
    }
  }

  if (!kv_puts_write.empty()) {
    auto *write_puts = cf_put_delete->add_puts_with_cf();
    write_puts->set_cf_name(Constant::kTxnWriteCF);
    for (auto &kv_put : kv_puts_write) {
      auto *kv = write_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
    }
  }

  if (!kv_deletes_lock.empty()) {
    auto *lock_dels = cf_put_delete->add_deletes_with_cf();
    lock_dels->set_cf_name(Constant::kTxnLockCF);
    for (auto &kv_del : kv_deletes_lock) {
      lock_dels->add_keys(kv_del);
    }
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] OnePCCommit", region->Id()) << ", kv_puts_data_size: " << kv_puts_data.size()
      << ", kv_puts_write_size: " << kv_puts_write.size() << ", kv_deletes_lock_size: " << kv_deletes_lock.size()
      << ", start_ts: " << start_ts << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString();

  if (ctx != nullptr) {
    ctx->SetTxnLockCreateStartTs(start_ts);
  }
  DEFER(if (ctx != nullptr) ctx->SetTxnLockCreateStartTs(0));
  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] OnePCCommit", region->Id())
                     << ", write raft engine failed, status: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }
  return ret;
}

butil::Status TxnEngineHelper::DoPreWrite(std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
                                          int64_t region_id, int64_t start_ts, int64_t mutation_size,
                                          std::vector<pb::common::KeyValue> &kv_puts_data,
                                          std::vector<pb::common::KeyValue> &kv_puts_lock) {
  if (kv_puts_data.empty() && kv_puts_lock.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] Prewrite return empty kv_puts_data and kv_puts_lock,", region_id)
        << ", kv_puts_data_size: " << kv_puts_data.size() << ", kv_puts_lock_size: " << kv_puts_lock.size()
        << ", start_ts: " << start_ts << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString()
        << ", mutations_size: " << mutation_size;
    return butil::Status::OK();
  }

  // after all mutations is processed, write into raft engine
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();

  if (!kv_puts_data.empty()) {
    auto *data_puts = cf_put_delete->add_puts_with_cf();
    data_puts->set_cf_name(Constant::kTxnDataCF);
    for (auto &kv_put : kv_puts_data) {
      auto *kv = data_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
    }
  }

  if (!kv_puts_lock.empty()) {
    auto *lock_puts = cf_put_delete->add_puts_with_cf();
    lock_puts->set_cf_name(Constant::kTxnLockCF);
    for (auto &kv_put : kv_puts_lock) {
      auto *kv = lock_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
    }
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] Prewrite", region_id) << ", kv_puts_data_size: " << kv_puts_data.size()
      << ", kv_puts_lock_size: " << kv_puts_lock.size() << ", start_ts: " << start_ts
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", mutations_size: " << mutation_size;

  if (ctx != nullptr) {
    ctx->SetTxnLockCreateStartTs(start_ts);
  }
  DEFER(if (ctx != nullptr) ctx->SetTxnLockCreateStartTs(0));
  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite", region_id)
                     << ", write raft engine failed, status: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  return ret;
}

butil::Status TxnEngineHelper::Prewrite(
    RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx, store::RegionPtr region,
    const std::vector<pb::store::Mutation> &mutations, const std::string &primary_lock, int64_t start_ts,
    int64_t lock_ttl, int64_t txn_size, bool try_one_pc, int64_t min_commit_ts, int64_t max_commit_ts,
    const std::vector<int64_t> &pessimistic_checks, const std::map<int64_t, int64_t> &for_update_ts_checks,
    const std::map<int64_t, std::string> &lock_extra_datas, const std::vector<std::string> &secondaries,
    bool use_async_commit) {
  BvarLatencyGuard bvar_guard(&g_txn_prewrite_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] Prewrite, start_ts: {}", ctx->RegionId(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", mutations_size: " << mutations.size()
      << ", primary_lock: " << Helper::StringToHex(primary_lock) << ", lock_ttl: " << lock_ttl
      << ", txn_size: " << txn_size << ", try_one_pc: " << try_one_pc << ", min_commit_ts: " << min_commit_ts
      << ", max_commit_ts: " << max_commit_ts << ", pessimistic_checks_size: " << pessimistic_checks.size()
      << ", for_update_ts_checks_size: " << for_update_ts_checks.size()
      << ", lock_extra_datas_size: " << lock_extra_datas.size() << ", secondaries_size: " << secondaries.size();

  if (BAIDU_UNLIKELY(mutations.size() > FLAGS_max_prewrite_count)) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString()
                     << ", mutations_size: " << mutations.size()
                     << ", primary_lock: " << Helper::StringToHex(primary_lock) << ", lock_ttl: " << lock_ttl
                     << ", txn_size: " << txn_size << ", try_one_pc: " << try_one_pc
                     << ", max_commit_ts: " << max_commit_ts
                     << ", pessimistic_checks_size: " << pessimistic_checks.size()
                     << ", for_update_ts_checks_size: " << for_update_ts_checks.size()
                     << ", lock_extra_datas_size: " << lock_extra_datas.size() << ", secondaries_size"
                     << secondaries.size() << ", mutations.size() > FLAGS_max_prewrite_count";
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                         "prewrite mutations.size() > FLAGS_max_prewrite_count");
  }

  if (!pessimistic_checks.empty()) {
    if (mutations.size() != pessimistic_checks.size()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite, start_ts: {}", ctx->RegionId(), start_ts)
                       << ", mutations_size: " << mutations.size()
                       << ", pessimistic_checks_size: " << pessimistic_checks.size()
                       << ", mutations_size != pessimistic_checks_size";
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "mutations_size != pessimistic_checks_size");
    }
  }

  std::vector<pb::common::KeyValue> kv_puts_data;
  std::vector<pb::common::KeyValue> kv_puts_lock;
  std::vector<std::string> kv_dels_lock;  // for PutIfAbsent on pessimistic lock, if key is exists, no put will be
                                          // done, need to delete the lock in prewrite
  int64_t final_min_commit_ts = 0;
  // When 1PC is enabled, locks will be collected here and put into
  // `writes`, so it can be further processed. The elements are map representing
  // ((key, value, lock_info, is_pessimistic_lock))
  std::vector<std::tuple<std::string, std::string, pb::store::LockInfo, bool>> locks_for_1pc;

  use_async_commit = use_async_commit || !secondaries.empty();
  auto *response = dynamic_cast<pb::store::TxnPrewriteResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite, start_ts: {}", region->Id(), start_ts)
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *error = response->mutable_error();

  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite, start_ts: {}", region->Id(), start_ts)
                     << ", init txn_reader failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  // Pre-verify duplicate keys and write_cf state across all mutations before per-key processing so:
  // 1. Duplicate keys in a single Prewrite batch are rejected identically on first execution and replay.
  // 2. An already-committed key cannot silently short-circuit and drop uncommitted mutations in a mixed batch.
  // 3. Pure read-check operations (CheckNotExists) are verified against historical MVCC state at <= start_ts
  //    on committed replay so mutated retry batches adding an existing key are rejected while legitimate exact
  //    replays remain unaffected by post-start_ts writes from other transactions.
  std::unordered_set<std::string> seen_mutation_keys;
  seen_mutation_keys.reserve(mutations.size());
  int64_t expected_write_mutation_count = 0;
  int64_t batch_committed_count = 0;
  int64_t batch_committed_ts = 0;
  std::vector<KeyTxnWriteState> mutation_write_states(mutations.size(), KeyTxnWriteState::kNone);
  std::string rolled_back_conflict_key;
  for (int64_t i = 0; i < mutations.size(); i++) {
    const auto &mutation = mutations[i];
    if (!seen_mutation_keys.insert(mutation.key()).second) {
      std::string msg = fmt::format("duplicate mutation key {} in Prewrite for start_ts {}",
                                    Helper::StringToHex(mutation.key()), start_ts);
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite, {}", region->Id(), msg);
      error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
      error->set_errmsg(msg);
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
    }

    const bool produces_write = (mutation.op() != pb::store::Op::CheckNotExists);
    if (produces_write) {
      ++expected_write_mutation_count;
    }

    KeyTxnWriteState key_state = KeyTxnWriteState::kNone;
    pb::store::WriteInfo prev_write_info;
    int64_t prev_commit_ts = 0;
    auto state_st = InspectKeyTxnWriteState(txn_reader, region->Id(), "Prewrite", start_ts, mutation.key(), key_state,
                                            &prev_write_info, &prev_commit_ts);
    if (!state_st.ok()) {
      error->set_errcode(static_cast<pb::error::Errno>(state_st.error_code()));
      error->set_errmsg(state_st.error_str());
      return state_st;
    }
    mutation_write_states[i] = key_state;
    if (key_state == KeyTxnWriteState::kRolledBack) {
      if (batch_committed_count > 0) {
        std::string msg = fmt::format("inconsistent transaction state in Prewrite for key {}",
                                      Helper::StringToHex(mutation.key()));
        error->set_errcode(pb::error::Errno::EINTERNAL);
        error->set_errmsg(msg);
        return butil::Status(pb::error::Errno::EINTERNAL, msg);
      }
      if (rolled_back_conflict_key.empty()) {
        rolled_back_conflict_key = mutation.key();
      }
    }
    if (key_state == KeyTxnWriteState::kCommittedIntact) {
      if (!rolled_back_conflict_key.empty()) {
        std::string msg = fmt::format("inconsistent transaction state in Prewrite for key {}",
                                      Helper::StringToHex(mutation.key()));
        error->set_errcode(pb::error::Errno::EINTERNAL);
        error->set_errmsg(msg);
        return butil::Status(pb::error::Errno::EINTERNAL, msg);
      }
      if (!produces_write) {
        std::string msg = fmt::format("CheckNotExists key {} unexpectedly has committed WriteInfo for start_ts {}",
                                      Helper::StringToHex(mutation.key()), start_ts);
        error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
        error->set_errmsg(msg);
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
      }
      if (batch_committed_count > 0 && batch_committed_ts != prev_commit_ts) {
        std::string msg = fmt::format("inconsistent committed timestamps ({} vs {}) in Prewrite for start_ts {}",
                                      batch_committed_ts, prev_commit_ts, start_ts);
        error->set_errcode(pb::error::Errno::EINTERNAL);
        error->set_errmsg(msg);
        return butil::Status(pb::error::Errno::EINTERNAL, msg);
      }
      batch_committed_ts = prev_commit_ts;
      ++batch_committed_count;
    }
  }

  // Inspect in-region primary_lock resolution even when primary_lock is omitted from mutations so:
  // 1. Secondary-only Prewrite after primary rollback returns SelfRolledBack without writing orphan locks/data.
  // 2. Secondary-only Prewrite after primary commit rejects appending brand-new keys that lack any existing lock or
  //    committed record for start_ts, while preserving idempotent replay and existing-lock recovery.
  KeyTxnWriteState in_region_pk_state = KeyTxnWriteState::kNone;
  int64_t in_region_pk_commit_ts = 0;
  if (region != nullptr && !primary_lock.empty()) {
    const auto region_range = region->Range(false);
    if (primary_lock >= region_range.start_key() && primary_lock < region_range.end_key()) {
      auto pk_st = InspectKeyTxnWriteState(txn_reader, region->Id(), "PrewritePrimaryCheck", start_ts, primary_lock,
                                           in_region_pk_state, nullptr, &in_region_pk_commit_ts);
      if (!pk_st.ok()) {
        error->set_errcode(static_cast<pb::error::Errno>(pk_st.error_code()));
        error->set_errmsg(pk_st.error_str());
        return pk_st;
      }
      if (in_region_pk_state == KeyTxnWriteState::kRolledBack) {
        if (batch_committed_count > 0) {
          std::string msg = fmt::format(
              "contradictory Prewrite state: secondary committed at {} while in-region primary {} rolled back for {}",
              batch_committed_ts, Helper::StringToHex(primary_lock), start_ts);
          error->set_errcode(pb::error::Errno::EINTERNAL);
          error->set_errmsg(msg);
          return butil::Status(pb::error::Errno::EINTERNAL, msg);
        }
        if (rolled_back_conflict_key.empty()) {
          rolled_back_conflict_key = primary_lock;
        }
      }
      if (in_region_pk_state == KeyTxnWriteState::kCommittedIntact && !rolled_back_conflict_key.empty()) {
        std::string msg = fmt::format(
            "contradictory Prewrite state: key {} rolled back while in-region primary {} committed at {} for {}",
            Helper::StringToHex(rolled_back_conflict_key), Helper::StringToHex(primary_lock), in_region_pk_commit_ts,
            start_ts);
        error->set_errcode(pb::error::Errno::EINTERNAL);
        error->set_errmsg(msg);
        return butil::Status(pb::error::Errno::EINTERNAL, msg);
      }
      if (in_region_pk_state == KeyTxnWriteState::kCommittedIntact && batch_committed_count > 0 &&
          batch_committed_ts != in_region_pk_commit_ts) {
        std::string msg = fmt::format(
            "inconsistent committed timestamps (batch {} vs primary {}) in Prewrite for start_ts {}",
            batch_committed_ts, in_region_pk_commit_ts, start_ts);
        error->set_errcode(pb::error::Errno::EINTERNAL);
        error->set_errmsg(msg);
        return butil::Status(pb::error::Errno::EINTERNAL, msg);
      }
    }
  }

  auto verify_check_not_exists_at_start_ts = [&](size_t mutation_idx,
                                                 const pb::store::Mutation &mutation) -> butil::Status {
    if (!pessimistic_checks.empty() && pessimistic_checks[mutation_idx] == 1) {
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                           "CheckNotExists should not appear in a pessimistic prewrite");
    }
    pb::store::WriteInfo hist_write_info;
    int64_t hist_commit_ts = 0;
    auto hist_st = txn_reader.GetWriteInfo(0, start_ts, 0, mutation.key(), /*include_rollback=*/false,
                                           /*include_delete=*/true, /*include_put=*/true, hist_write_info,
                                           hist_commit_ts);
    if (!hist_st.ok()) {
      return hist_st;
    }
    if (hist_commit_ts > 0 && hist_write_info.op() == pb::store::Op::Put) {
      std::string msg = fmt::format(
          "CheckNotExists key {} already existed at commit_ts {} <= start_ts {} and cannot belong to committed "
          "Prewrite batch",
          Helper::StringToHex(mutation.key()), hist_commit_ts, start_ts);
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
    }
    return butil::Status::OK();
  };

  auto verify_existing_prewrite_lock_after_commit = [&](const pb::store::Mutation &mutation,
                                                        int64_t committed_ts) -> butil::Status {
    pb::store::LockInfo existing_lock;
    auto lock_st = txn_reader.GetLockInfo(mutation.key(), existing_lock);
    if (!lock_st.ok()) {
      return lock_st;
    }
    if (existing_lock.primary_lock().empty() || existing_lock.lock_ts() != start_ts ||
        existing_lock.primary_lock() != primary_lock || existing_lock.lock_type() == pb::store::Op::Lock) {
      std::string msg = fmt::format(
          "cannot append previously unprewritten secondary key {} after in-region primary {} committed at {} for "
          "start_ts {}",
          Helper::StringToHex(mutation.key()), Helper::StringToHex(primary_lock), committed_ts, start_ts);
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
    }
    if (existing_lock.min_commit_ts() > 0 && committed_ts < existing_lock.min_commit_ts()) {
      std::string msg = fmt::format(
          "inconsistent existing secondary lock min_commit_ts {} > committed primary commit_ts {} on key {}",
          existing_lock.min_commit_ts(), committed_ts, Helper::StringToHex(mutation.key()));
      return butil::Status(pb::error::Errno::EINTERNAL, msg);
    }
    const bool op_compatible =
        (mutation.op() == pb::store::Op::Put && existing_lock.lock_type() == pb::store::Op::Put) ||
        (mutation.op() == pb::store::Op::Delete && existing_lock.lock_type() == pb::store::Op::Delete) ||
        (mutation.op() == pb::store::Op::PutIfAbsent &&
         (existing_lock.lock_type() == pb::store::Op::Put || existing_lock.lock_type() == pb::store::Op::PutIfAbsent));
    if (!op_compatible) {
      std::string msg = fmt::format("post-commit Prewrite replay op mismatch on existing secondary lock {}",
                                    Helper::StringToHex(mutation.key()));
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
    }
    if (existing_lock.lock_type() == pb::store::Op::Put) {
      if (!existing_lock.short_value().empty()) {
        if (mutation.value() != existing_lock.short_value()) {
          return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                               "post-commit Prewrite replay value mismatches inline lock short_value");
        }
      } else {
        std::string data_val;
        auto data_st = txn_reader.GetDataValue(mvcc::Codec::EncodeKey(mutation.key(), start_ts), data_val);
        if (data_st.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
          return butil::Status(pb::error::Errno::EINTERNAL, "data is illegally not found");
        }
        if (!data_st.ok()) {
          return data_st;
        }
        if (data_val.empty()) {
          return butil::Status(pb::error::Errno::EINTERNAL, "data value is illegally empty");
        }
        if (data_val != mutation.value()) {
          return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                               "post-commit Prewrite replay value mismatches existing data_cf payload");
        }
      }
    }
    return butil::Status::OK();
  };

  if (batch_committed_count > 0 || in_region_pk_state == KeyTxnWriteState::kCommittedIntact) {
    const int64_t authoritative_commit_ts =
        (batch_committed_count > 0) ? batch_committed_ts : in_region_pk_commit_ts;
    for (size_t idx = 0; idx < mutations.size(); ++idx) {
      if (mutations[idx].op() == pb::store::Op::CheckNotExists) {
        auto check_st = verify_check_not_exists_at_start_ts(idx, mutations[idx]);
        if (!check_st.ok()) {
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite, {}", region->Id(), check_st.error_str());
          error->set_errcode(static_cast<pb::error::Errno>(check_st.error_code()));
          error->set_errmsg(check_st.error_str());
          return check_st;
        }
        continue;
      }
      if (mutation_write_states[idx] == KeyTxnWriteState::kCommittedIntact) {
        continue;
      }
      auto lock_verify_st = verify_existing_prewrite_lock_after_commit(mutations[idx], authoritative_commit_ts);
      if (!lock_verify_st.ok()) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite, {}", region->Id(), lock_verify_st.error_str());
        error->set_errcode(static_cast<pb::error::Errno>(lock_verify_st.error_code()));
        error->set_errmsg(lock_verify_st.error_str());
        return lock_verify_st;
      }
    }
    if (use_async_commit) {
      response->set_min_commit_ts(authoritative_commit_ts);
    }
    if (try_one_pc && expected_write_mutation_count > 0 && batch_committed_count == expected_write_mutation_count) {
      response->set_one_pc_commit_ts(authoritative_commit_ts);
    }
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << fmt::format(
        "[txn][region({})] Prewrite idempotent replay against committed primary/batch (0 new writes), start_ts:{}, "
        "commit_ts:{}",
        region->Id(), start_ts, authoritative_commit_ts);
    return butil::Status::OK();
  }

  // Gate new lock creation on both the persisted Region physical GC safe-point floor and the authoritative tenant GC
  // safe point (distinguishing uninitialized cold-start safe point from confirmed initial safe_point_ts == 0).
  // Note: if start_ts <= GC safe point (EILLEGAL_PARAMTETERS), reject permanently even if a Rollback tombstone has not
  // yet been deleted; if the transaction is already rolled back above the GC floor, return SelfRolledBack (0 locks).
  if (region != nullptr) {
    auto sp_st = region->ValidateNewLockGcSafePoint(start_ts);
    if (!sp_st.ok()) {
      if (!rolled_back_conflict_key.empty() && sp_st.error_code() == pb::error::Errno::EREGION_UNAVAILABLE) {
        auto *txn_result = response->add_txn_result();
        auto *write_conflict = txn_result->mutable_write_conflict();
        write_conflict->set_reason(::dingodb::pb::store::WriteConflict_Reason::WriteConflict_Reason_SelfRolledBack);
        write_conflict->set_start_ts(start_ts);
        write_conflict->set_conflict_ts(start_ts);
        write_conflict->set_key(rolled_back_conflict_key);
        return butil::Status::OK();
      }
      DINGO_LOG(WARNING) << fmt::format("[txn][region({})] Prewrite rejected by GC safe point fence: {}", region->Id(),
                                        sp_st.error_str());
      error->set_errcode(static_cast<pb::error::Errno>(sp_st.error_code()));
      error->set_errmsg(sp_st.error_str());
      return sp_st;
    }
  }
  if (!rolled_back_conflict_key.empty()) {
    auto *txn_result = response->add_txn_result();
    auto *write_conflict = txn_result->mutable_write_conflict();
    write_conflict->set_reason(::dingodb::pb::store::WriteConflict_Reason::WriteConflict_Reason_SelfRolledBack);
    write_conflict->set_start_ts(start_ts);
    write_conflict->set_conflict_ts(start_ts);
    write_conflict->set_key(rolled_back_conflict_key);
    return butil::Status::OK();
  }

  // for every mutation, check and do prewrite, if any one of the mutation is failed, the whole prewrite is failed
  for (int64_t i = 0; i < mutations.size(); i++) {
    const auto &mutation = mutations[i];

    // 1.check if the key is locked
    //   if the key is locked, return LockInfo
    pb::store::LockInfo prev_lock_info;
    auto ret = txn_reader.GetLockInfo(mutation.key(), prev_lock_info);
    if (!ret.ok()) {
      // TODO: do read before write to raft state machine
      // Now we need to fatal exit to prevent data inconsistency between raft peers
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite, start_ts: {}", region->Id(), start_ts)
                       << ", get lock info failed, key: " << Helper::StringToHex(mutation.key())
                       << ", status: " << ret.error_str();

      error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
      error->set_errmsg(ret.error_str());

      // need response to client
      return ret;
    }

    // if the mutation request is a repeated (already prewrited beforce, maybe just a retry from executor), will to do
    // all check and setup response, but do not apply to raft to save time and I/O
    bool is_repeated_prewrite = false;

    // if need to check pessimistic lock
    bool need_check_pessimistic_lock = false;
    if (!pessimistic_checks.empty() && pessimistic_checks[i] == 1) {
      need_check_pessimistic_lock = true;
    }

    // for optimistic prewrite
    if (!need_check_pessimistic_lock) {
      if (prev_lock_info.lock_type() == pb::store::Op::Lock) {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] Prewrite, start_ts: {}", region->Id(), start_ts)
            << ", optimistic prewrite meet pessimistic lock, key: " << Helper::StringToHex(mutation.key())
            << ", lock_info: " << prev_lock_info.ShortDebugString();
        *response->add_txn_result()->mutable_locked() = prev_lock_info;
        continue;
      }

      if (!prev_lock_info.primary_lock().empty()) {
        // for optimistic prewrite, if the key is locked by same start_ts, this is a repeated prewrite, will skip
        // write to raft state machine
        if (prev_lock_info.lock_ts() == start_ts) {
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] Prewrite,", region->Id())
              << ", key: " << Helper::StringToHex(mutation.key())
              << " is locked by same start_ts, this is a repeated prewrite, skip it, lock_info: "
              << prev_lock_info.ShortDebugString();

          // this is a repeated prewrite, will skip write to raft state machine
          is_repeated_prewrite = true;
        } else {
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] Prewrite,", region->Id())
              << ", key: " << Helper::StringToHex(mutation.key())
              << " is locked conflict, lock_info: " << prev_lock_info.ShortDebugString();

          // add txn_result for response
          // setup lock_info
          *response->add_txn_result()->mutable_locked() = prev_lock_info;

          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] Prewrite,", region->Id())
              << ", lock_conflict, key: " << Helper::StringToHex(mutation.key())
              << ", lock_info: " << prev_lock_info.ShortDebugString();

          // need response to client
          continue;
        }
      }
    }
    // for pessimistic prewrite
    else {
      if (!prev_lock_info.primary_lock().empty()) {
        if (prev_lock_info.lock_ts() == start_ts) {
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] Prewrite,", region->Id())
              << ", key: " << Helper::StringToHex(mutation.key())
              << " is locked by same start_ts, lock_info: " << prev_lock_info.ShortDebugString();

          // if this is not a PessimisticLock, it is a repeated prewrite, will skip write to raft state machine
          if (prev_lock_info.lock_type() != pb::store::Op::Lock) {
            DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
                << fmt::format("[txn][region({})] Prewrite, start_ts: {}", region->Id(), start_ts)
                << ", pessimistic prewrite meet optimistic lock, this is a repeated prewrite, skip it, key: "
                << Helper::StringToHex(mutation.key()) << ", lock_info: " << prev_lock_info.ShortDebugString();

            // this is a repeated prewrite, will skip write to raft state machine
            is_repeated_prewrite = true;
          }
          // do pessimistic check
          else if (for_update_ts_checks.find(i) != for_update_ts_checks.end()) {
            if (prev_lock_info.for_update_ts() != for_update_ts_checks.at(i)) {
              DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
                  << fmt::format("[txn][region({})] Prewrite,", region->Id())
                  << ", key: " << Helper::StringToHex(mutation.key())
                  << " is locked by same start_ts, but for_update_ts is not equal, lock_info: "
                  << prev_lock_info.ShortDebugString() << ", for_update_ts: " << for_update_ts_checks.at(i);

              // add txn_result for response
              // setup lock_info
              *response->add_txn_result()->mutable_locked() = prev_lock_info;

              // need response to client
              continue;
            }
          }
        } else {
          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] Prewrite,", region->Id())
              << ", key: " << Helper::StringToHex(mutation.key())
              << " is locked conflict, lock_info: " << prev_lock_info.ShortDebugString();

          // add txn_result for response
          // setup lock_info
          *response->add_txn_result()->mutable_locked() = prev_lock_info;

          DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
              << fmt::format("[txn][region({})] Prewrite,", region->Id())
              << ", lock_conflict, key: " << Helper::StringToHex(mutation.key())
              << ", lock_info: " << prev_lock_info.ShortDebugString();

          // need response to client
          continue;
        }
      }
    }

    // 2. check if the key is committed after start_ts
    //    (self-rollback and self-commit were already verified in the batch pre-check above)
    pb::store::WriteInfo write_info;
    int64_t commit_ts = 0;
    auto ret2 =
        txn_reader.GetWriteInfo(0, Constant::kMaxVer, 0, mutation.key(), false, true, true, write_info, commit_ts);
    if (!ret2.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite", region->Id())
                       << ", get write info failed, key: " << Helper::StringToHex(mutation.key())
                       << ", start_ts: " << start_ts << ", status: " << ret2.error_str();
      error->set_errcode(static_cast<pb::error::Errno>(ret2.error_code()));
      error->set_errmsg(ret2.error_str());
      return ret2;
    }

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] Prewrite", region->Id()) << ", key: " << Helper::StringToHex(mutation.key())
        << ", start_ts: " << start_ts << ", commit_ts: " << commit_ts
        << ", write_info: " << write_info.ShortDebugString();

    if (commit_ts >= start_ts) {
      if (!need_check_pessimistic_lock) {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << "Optimistic Prewrite find this transaction is committed after start_ts,return "
               "WriteConflict start_ts: "
            << start_ts << ", commit_ts: " << commit_ts << ", write_info: " << write_info.ShortDebugString();

        // prewrite meet write_conflict here
        // add txn_result for response
        // setup write_conflict ( this may not be necessary, when lock_info is set)
        auto *txn_result = response->add_txn_result();
        auto *write_conflict = txn_result->mutable_write_conflict();
        write_conflict->set_reason(::dingodb::pb::store::WriteConflict_Reason::WriteConflict_Reason_Optimistic);
        write_conflict->set_start_ts(start_ts);
        write_conflict->set_conflict_ts(commit_ts);
        write_conflict->set_key(mutation.key());
        // write_conflict->set_primary_key(lock_info.primary_lock());

        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] Prewrite", region->Id()) << ", write_conflict, start_ts: " << start_ts
            << ", commit_ts: " << commit_ts << ", write_info: " << write_info.ShortDebugString();
        break;
      } else {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << "Pessimistic Prewrite find this transaction is committed after start_ts, it's ok. start_ts: " << start_ts
            << ", commit_ts: " << commit_ts;
      }
    }

    // 3.check special mutation op.
    if (mutation.op() == pb::store::Op::PutIfAbsent) {
      // check if key is exist
      if (write_info.op() == pb::store::Op::Put) {
        response->add_keys_already_exist()->set_key(mutation.key());
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] Prewrite", region->Id()) << ", put_if_absent, start_ts: " << start_ts
            << ", key: " << Helper::StringToHex(mutation.key()) << ", write_info: " << write_info.ShortDebugString();
        break;
      }
    } else if (mutation.op() == pb::store::Op::CheckNotExists) {
      // For CheckNotExists, this op is equal to PutIfAbsent, but we do not need to write anything, just check if key
      // is exist. So it is more likely to be a get op in prewrite.

      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << fmt::format("[txn][region({})] Prewrite", region->Id()) << ", key: " << Helper::StringToHex(mutation.key())
          << " is CheckNotExists, start_ts: " << start_ts << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString()
          << ", mutations_size: " << mutations.size() << ", prev_write_info is: " << write_info.ShortDebugString();
      // CheckNotExists should not appear in a pessimistic prewrite, so check this here
      if (need_check_pessimistic_lock) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Prewrite", region->Id())
                         << ", CheckNotExists should not appear in a pessimistic prewrite, key: "
                         << Helper::StringToHex(mutation.key()) << ", start_ts: " << start_ts
                         << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString()
                         << ", mutations_size: " << mutations.size()
                         << ", prev_write_info is: " << write_info.ShortDebugString();

        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                             "CheckNotExists should not appear in a pessimistic prewrite");
      }

      // check if key is exist
      if (write_info.op() == pb::store::Op::Put) {
        response->add_keys_already_exist()->set_key(mutation.key());
      }
    }

    if (BAIDU_UNLIKELY(is_repeated_prewrite)) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << fmt::format("[txn][region({})] Prewrite,", region->Id())
          << ", key: " << Helper::StringToHex(mutation.key())
          << " is locked by same start_ts, this is a repeated prewrite, skip it, lock_info: "
          << prev_lock_info.ShortDebugString() << ", mutation: " << mutation.ShortDebugString();
      // if enable 1pc need to fallback to 2pc
      try_one_pc = false;
      use_async_commit = false;
      continue;
    }

    std::string lock_extra_data = lock_extra_datas.find(i) != lock_extra_datas.end() ? lock_extra_datas.at(i) : "";
    int64_t for_update_ts = for_update_ts_checks.find(i) != for_update_ts_checks.end() ? for_update_ts_checks.at(i) : 0;
    int64_t temp_min_commit_ts = 0;
    // 3.1 write data and lock
    auto ret3 = GenPrewriteDataAndLock(region, mutation, prev_lock_info, write_info, primary_lock, start_ts,
                                       for_update_ts, lock_ttl, txn_size, lock_extra_data, min_commit_ts, max_commit_ts,
                                       commit_ts, need_check_pessimistic_lock, try_one_pc, use_async_commit,
                                       secondaries, kv_puts_data, kv_puts_lock, locks_for_1pc, temp_min_commit_ts);
    if (!ret3.ok()) {
      if (ret3.error_code() == pb::error::Errno::EVALUE_EMPTY) {
        error->set_errcode(pb::error::Errno::EVALUE_EMPTY);
        error->set_errmsg("value is empty");
        return ret3;
      }
      return ret3;
    }
    if (try_one_pc || use_async_commit) {
      if (final_min_commit_ts < temp_min_commit_ts) {
        final_min_commit_ts = temp_min_commit_ts;
      }
    } else {
      final_min_commit_ts = 0;
    }
  }

  if (use_async_commit) {
    response->set_min_commit_ts(final_min_commit_ts);
  }
  if (response->txn_result_size() > 0) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] Prewrite return txn_result,", region->Id())
        << ", txn_result_size: " << response->txn_result_size() << ", start_ts: " << start_ts
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", mutations_size: " << mutations.size();
    return butil::Status::OK();
  }
  if (response->keys_already_exist_size() > 0) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] Prewrite return already_exist,", region->Id())
        << ", already_exist_size: " << response->keys_already_exist_size() << ", start_ts: " << start_ts
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", mutations_size: " << mutations.size();
    return butil::Status::OK();
  }

  if (try_one_pc) {
    auto ret4 =
        OnePCommit(raw_engine, raft_engine, ctx, region, start_ts, final_min_commit_ts, locks_for_1pc, kv_puts_data);
    if (!ret4.ok()) {
      if (error->errcode() == pb::error::Errno::OK) {
        error->set_errcode(static_cast<pb::error::Errno>(ret4.error_code()));
        error->set_errmsg(ret4.error_str());
      }
      return ret4;
    }
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] Prewrite 1PC commit", region->Id()) << ", start_ts:" << start_ts
        << " ,final_min_commit_ts:" << final_min_commit_ts;
    response->set_one_pc_commit_ts(final_min_commit_ts);
    return ret4;
  }
  FallbackTo1PCLocks(kv_puts_lock, locks_for_1pc);
  if (!use_async_commit) {
    for (auto &lock_kv : kv_puts_lock) {
      pb::store::LockInfo normalized_lock;
      if (normalized_lock.ParseFromString(lock_kv.value()) &&
          (normalized_lock.use_async_commit() || normalized_lock.secondaries_size() > 0)) {
        normalized_lock.set_use_async_commit(false);
        normalized_lock.clear_secondaries();
        lock_kv.set_value(normalized_lock.SerializeAsString());
      }
    }
  }
  auto pre_ret = DoPreWrite(raft_engine, ctx, region->Id(), start_ts, mutations.size(), kv_puts_data, kv_puts_lock);
  if (!pre_ret.ok() && error->errcode() == pb::error::Errno::OK) {
    error->set_errcode(static_cast<pb::error::Errno>(pre_ret.error_code()));
    error->set_errmsg(pre_ret.error_str());
  }
  return pre_ret;
}

bvar::LatencyRecorder g_txn_commit_latency("dingo_txn_commit");

butil::Status TxnEngineHelper::Commit(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                      std::shared_ptr<Context> ctx, store::RegionPtr region, int64_t start_ts,
                                      int64_t commit_ts, const std::vector<std::string> &keys) {
  BvarLatencyGuard bvar_guard(&g_txn_commit_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] Commit, start_ts: {}", ctx->RegionId(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", commit_ts: " << commit_ts
      << ", keys_size: " << keys.size() << ", keys[0]: " << Helper::StringToHex(keys[0]);

  // print keys and index
  for (int i = 0; i < keys.size(); i++) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] Commit, start_ts: {}", ctx->RegionId(), start_ts)
        << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", commit_ts: " << commit_ts << ", keys[" << i
        << "]: " << Helper::StringToHex(keys[i]);
  }

  if (BAIDU_UNLIKELY(keys.size() > FLAGS_max_commit_count)) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", commit_ts: " << commit_ts
                     << ", keys_size: " << keys.size() << ", keys.size() > FLAGS_max_commit_count";
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "commit keys.size() > FLAGS_max_commit_count");
  }

  if (commit_ts <= start_ts) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit", region->Id())
                     << ", commit_ts is less than start_ts, region_id: " << ctx->RegionId()
                     << ", start_ts: " << start_ts << ", commit_ts: " << commit_ts;
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "commit_ts is less than start_ts");
  }

  // create reader and writer
  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit", region->Id())
                     << ", init txn_reader failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  std::vector<pb::common::KeyValue> kv_puts_write;
  std::vector<std::string> kv_deletes_lock;

  auto *response = dynamic_cast<pb::store::TxnCommitResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, start_ts: {}, commit_ts: {}", region->Id(), start_ts,
                                    commit_ts)
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *error = response->mutable_error();
  auto *txn_result = response->mutable_txn_result();

  // Canonicalize keys into sorted deduplicated order so any permutation of the same key set produces
  // identical validation, error/TxnResultInfo reporting, and final column-family state.
  std::vector<std::string> sorted_keys = keys;
  std::sort(sorted_keys.begin(), sorted_keys.end());
  sorted_keys.erase(std::unique(sorted_keys.begin(), sorted_keys.end()), sorted_keys.end());

  const pb::common::Range region_range = region->Range(false);
  const std::unordered_set<std::string> commit_key_set(sorted_keys.begin(), sorted_keys.end());
  bool saw_committed_evidence = false;
  int64_t known_committed_ts = 0;
  bool saw_rollback_evidence = false;
  std::unordered_map<std::string, InRegionPrimaryGroupSummary> cached_primaries;

  std::vector<pb::store::LockInfo> lock_infos;
  std::vector<std::string> keys_to_delete_orphan_lock;
  for (const auto &key : sorted_keys) {
    pb::store::LockInfo lock_info;
    auto ret = txn_reader.GetLockInfo(key, lock_info);
    if (!ret.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, start_Ts: {}, commit_ts: {}", region->Id(), start_ts,
                                      commit_ts)
                       << ", get lock info failed, status: " << ret.error_str();
      error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
      error->set_errmsg(ret.error_str());
      return ret;
    }

    KeyTxnWriteState key_state = KeyTxnWriteState::kNone;
    pb::store::WriteInfo committed_write_info;
    int64_t prev_commit_ts = 0;
    auto state_ret = InspectKeyTxnWriteState(txn_reader, region->Id(), "Commit", start_ts, key, key_state,
                                             &committed_write_info, &prev_commit_ts);
    if (!state_ret.ok()) {
      error->set_errcode(static_cast<pb::error::Errno>(state_ret.error_code()));
      error->set_errmsg(state_ret.error_str());
      return state_ret;
    }

    // When a lock belongs to start_ts and references an in-region primary key (including when key itself is primary),
    // verify the primary key and any in-region Async Commit secondaries listed on it so neither conflicting commit_ts,
    // post-rollback commits, nor commits below an in-region secondary's min_commit_ts can succeed.
    if (lock_info.lock_ts() == start_ts && !lock_info.primary_lock().empty() &&
        lock_info.primary_lock() >= region_range.start_key() && lock_info.primary_lock() < region_range.end_key()) {
      auto [pk_it, inserted] = cached_primaries.try_emplace(lock_info.primary_lock());
      auto &pk_summary = pk_it->second;
      if (inserted) {
        auto grp_st =
            InspectInRegionPrimaryAndAsyncGroup(txn_reader, region->Id(), "CommitPrimaryCheck", region_range, start_ts,
                                                lock_info.primary_lock(), /*verify_pending_put_data=*/true, pk_summary);
        if (!grp_st.ok()) {
          error->set_errcode(static_cast<pb::error::Errno>(grp_st.error_code()));
          error->set_errmsg(grp_st.error_str());
          return grp_st;
        }
        if (pk_summary.group_saw_committed) {
          if ((saw_committed_evidence && known_committed_ts != pk_summary.group_committed_ts) ||
              saw_rollback_evidence) {
            std::string msg = fmt::format("contradictory transaction resolution for start_ts {} on primary group {}",
                                          start_ts, Helper::StringToHex(lock_info.primary_lock()));
            error->set_errcode(pb::error::Errno::EINTERNAL);
            error->set_errmsg(msg);
            return butil::Status(pb::error::Errno::EINTERNAL, msg);
          }
          saw_committed_evidence = true;
          known_committed_ts = pk_summary.group_committed_ts;
          if (pk_summary.group_committed_ts != commit_ts) {
            std::string msg = fmt::format(
                "commit_ts {} conflicts with already committed commit_ts {} on key {} for primary {}", commit_ts,
                pk_summary.group_committed_ts, Helper::StringToHex(pk_summary.group_committed_key),
                Helper::StringToHex(lock_info.primary_lock()));
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, start_Ts: {}, {}", region->Id(), start_ts, msg);
            error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
            error->set_errmsg(msg);
            return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
          }
        }
        if (pk_summary.group_saw_rollback) {
          if (saw_committed_evidence) {
            std::string msg = fmt::format("contradictory transaction resolution (commit vs rollback) for {}", start_ts);
            error->set_errcode(pb::error::Errno::EINTERNAL);
            error->set_errmsg(msg);
            return butil::Status(pb::error::Errno::EINTERNAL, msg);
          }
          saw_rollback_evidence = true;
          DINGO_LOG(WARNING) << fmt::format(
              "[txn][region({})] Commit rejected because key {} in primary group {} is already rolled back for "
              "start_ts {}",
              region->Id(), Helper::StringToHex(pk_summary.group_rollback_key),
              Helper::StringToHex(lock_info.primary_lock()), start_ts);
          auto *write_conflict = txn_result->mutable_write_conflict();
          write_conflict->set_reason(::dingodb::pb::store::WriteConflict_Reason::WriteConflict_Reason_SelfRolledBack);
          write_conflict->set_start_ts(start_ts);
          write_conflict->set_conflict_ts(start_ts);
          write_conflict->set_key(pk_summary.group_rollback_key);
          return butil::Status::OK();
        }
      }

      if (pk_summary.pk_state == KeyTxnWriteState::kNone) {
        if (pk_summary.has_pessimistic_secondary_lock) {
          *txn_result->mutable_locked() = pk_summary.pessimistic_secondary_lock;
          return butil::Status::OK();
        }
        if (pk_summary.has_unprewritten_or_foreign_secondary && !pk_summary.group_saw_committed) {
          if (pk_summary.unprewritten_secondary_lock.lock_ts() > 0) {
            *txn_result->mutable_locked() = pk_summary.unprewritten_secondary_lock;
          } else {
            auto *txn_not_found = txn_result->mutable_txn_not_found();
            txn_not_found->set_start_ts(start_ts);
            txn_not_found->set_key(pk_summary.unprewritten_secondary_key);
          }
          return butil::Status::OK();
        }
        if (pk_summary.max_group_min_commit_ts > 0 && commit_ts < pk_summary.max_group_min_commit_ts) {
          auto *commit_ts_expired = txn_result->mutable_commit_ts_expired();
          commit_ts_expired->set_start_ts(start_ts);
          commit_ts_expired->set_attempted_commit_ts(commit_ts);
          commit_ts_expired->set_key(pk_summary.max_group_min_commit_ts_key);
          commit_ts_expired->set_min_commit_ts(pk_summary.max_group_min_commit_ts);
          return butil::Status::OK();
        }
        if (commit_key_set.find(lock_info.primary_lock()) == commit_key_set.end() && !pk_summary.group_saw_committed) {
          std::string msg = fmt::format(
              "cannot commit secondary key {} before in-region primary {} is committed for start_ts {}",
              Helper::StringToHex(key), Helper::StringToHex(lock_info.primary_lock()), start_ts);
          DINGO_LOG(WARNING) << fmt::format("[txn][region({})] Commit, {}", region->Id(), msg);
          error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
          error->set_errmsg(msg);
          return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
        }
      }
    }

    if (key_state == KeyTxnWriteState::kCommittedIntact) {
      if ((saw_committed_evidence && known_committed_ts != prev_commit_ts) || saw_rollback_evidence) {
        std::string msg = fmt::format("contradictory transaction resolution for start_ts {} on key {}", start_ts,
                                      Helper::StringToHex(key));
        error->set_errcode(pb::error::Errno::EINTERNAL);
        error->set_errmsg(msg);
        return butil::Status(pb::error::Errno::EINTERNAL, msg);
      }
      saw_committed_evidence = true;
      known_committed_ts = prev_commit_ts;
      if (prev_commit_ts != commit_ts) {
        std::string msg =
            fmt::format("commit_ts {} conflicts with already committed commit_ts {} for key {}", commit_ts,
                        prev_commit_ts, Helper::StringToHex(key));
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, start_Ts: {}, {}", region->Id(), start_ts, msg);
        error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
        error->set_errmsg(msg);
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
      }

      if (lock_info.lock_ts() == start_ts) {
        DINGO_LOG(WARNING) << fmt::format(
            "[txn][region({})] Commit, orphan lock on already committed key at same commit_ts {}, "
            "clean lock_cf only, key: {}, start_ts: {}",
            region->Id(), commit_ts, Helper::StringToHex(key), start_ts);
        keys_to_delete_orphan_lock.push_back(key);
      } else {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] Commit, start_Ts: {}, commit_ts: {}", region->Id(), start_ts, commit_ts)
            << ", key: " << Helper::StringToHex(key) << " is already committed, prev_commit_ts: " << prev_commit_ts;
      }
      continue;
    }

    if (key_state == KeyTxnWriteState::kRolledBack) {
      if (saw_committed_evidence) {
        std::string msg =
            fmt::format("contradictory transaction resolution (commit vs rollback) for start_ts {}", start_ts);
        error->set_errcode(pb::error::Errno::EINTERNAL);
        error->set_errmsg(msg);
        return butil::Status(pb::error::Errno::EINTERNAL, msg);
      }
      saw_rollback_evidence = true;
      DINGO_LOG(WARNING) << fmt::format(
          "[txn][region({})] Commit rejected because key {} is already rolled back for start_ts {}", region->Id(),
          Helper::StringToHex(key), start_ts);
      auto *write_conflict = txn_result->mutable_write_conflict();
      write_conflict->set_reason(::dingodb::pb::store::WriteConflict_Reason::WriteConflict_Reason_SelfRolledBack);
      write_conflict->set_start_ts(start_ts);
      write_conflict->set_conflict_ts(start_ts);
      write_conflict->set_key(key);
      return butil::Status::OK();
    }

    if (lock_info.lock_ts() == start_ts) {
      // lock_ts match start_ts, check if lock_type is Put/Delete/PutIfAbsent
      // If this is a pessimistic lock in Lock phase, return LockInfo
      // If this is not a Put/Delete/PutIfAbsent, return LockInfo
      if (lock_info.lock_type() == pb::store::Op::Lock) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, start_Ts: {}, commit_ts: {}", region->Id(), start_ts,
                                        commit_ts)
                         << ", meet a pessimistic lock, there must BUG in executor, key: " << Helper::StringToHex(key)
                         << ", lock_info: " << lock_info.ShortDebugString();
        *txn_result->mutable_locked() = lock_info;
        return butil::Status::OK();
      } else if (lock_info.lock_type() != pb::store::Op::Put && lock_info.lock_type() != pb::store::Op::Delete &&
                 lock_info.lock_type() != pb::store::Op::PutIfAbsent) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, start_Ts: {}, commit_ts: {}", region->Id(), start_ts,
                                        commit_ts)
                         << ", meet a invalid lock_type, there must BUG in executor, key: " << Helper::StringToHex(key)
                         << ", lock_info: " << lock_info.ShortDebugString();
        *txn_result->mutable_locked() = lock_info;
        return butil::Status::OK();
      }

      // check if the commit_ts is bigger than min_commit_ts, if not, return CommitTsExpired, the executor should
      // get a new tso from coordinator, then commit again.
      if (lock_info.min_commit_ts() > 0 && commit_ts < lock_info.min_commit_ts()) {
        // the min_commit_ts is already setup and commit_ts is less than min_commit_ts, return CommitTsExpired
        auto *commit_ts_expired = txn_result->mutable_commit_ts_expired();
        commit_ts_expired->set_start_ts(start_ts);
        commit_ts_expired->set_attempted_commit_ts(commit_ts);
        commit_ts_expired->set_key(key);
        commit_ts_expired->set_min_commit_ts(lock_info.min_commit_ts());

        return butil::Status::OK();
      }
    } else {
      // if lock is exists but start_ts is not equal to lock_ts, return locked
      if (lock_info.lock_ts() > 0) {
        DINGO_LOG(WARNING) << fmt::format("[txn][region({})] Commit, start_Ts: {}, commit_ts: {}", region->Id(),
                                          start_ts, commit_ts)
                           << ", txn_not_found with lock_info.lock_ts not equal to start_ts, key: "
                           << Helper::StringToHex(key) << ", lock_info: " << lock_info.ShortDebugString();

        *txn_result->mutable_locked() = lock_info;
        return butil::Status::OK();
      }

      // no committed and no rollbacked, there may be BUG
      auto *txn_not_found = txn_result->mutable_txn_not_found();
      txn_not_found->set_start_ts(start_ts);
      txn_not_found->set_key(key);

      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, start_Ts: {}, commit_ts: {}", region->Id(), start_ts,
                                      commit_ts)
                       << ", no committed and no rollbacked, there may be BUG, key: " << Helper::StringToHex(key)
                       << ", start_ts: " << start_ts;

      return butil::Status::OK();
    }
    // now txn is match, prepare to commit
    lock_infos.push_back(lock_info);
  }

  if (!lock_infos.empty()) {
    auto ret = DoTxnCommit(raw_engine, raft_engine, ctx, region, lock_infos, start_ts, commit_ts);
    if (!ret.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, commit_ts: {}, start_ts: {}", region->Id(), commit_ts,
                                      start_ts)
                       << ", do txn commit failed, status: " << ret.error_str();
      error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
      error->set_errmsg(ret.error_str());
      return ret;
    }
  }

  if (!keys_to_delete_orphan_lock.empty()) {
    auto del_ret = DoDeleteOrphanLocks(raft_engine, ctx, keys_to_delete_orphan_lock);
    if (!del_ret.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] Commit, commit_ts: {}, start_ts: {}", region->Id(), commit_ts,
                                      start_ts)
                       << ", delete orphan locks failed, status: " << del_ret.error_str();
      error->set_errcode(static_cast<pb::error::Errno>(del_ret.error_code()));
      error->set_errmsg(del_ret.error_str());
      return del_ret;
    }
  }

  return butil::Status::OK();
}

bvar::LatencyRecorder g_txn_do_commit_latency("dingo_txn_do_commit");

butil::Status TxnEngineHelper::DoTxnCommit(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                           std::shared_ptr<Context> ctx, store::RegionPtr region,
                                           const std::vector<pb::store::LockInfo> &lock_infos, int64_t start_ts,
                                           int64_t commit_ts) {
  BvarLatencyGuard bvar_guard(&g_txn_do_commit_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {}", region->Id(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", commit_ts: " << commit_ts
      << ", lock_infos_size: " << lock_infos.size();

  // create reader and writer
  auto reader = raw_engine->Reader();

  std::vector<pb::common::KeyValue> kv_puts_write;
  std::vector<std::string> kv_deletes_lock;

  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();

  // for vector index region, commit to vector index
  auto *vector_add = cf_put_delete->mutable_vector_add();
  auto *vector_del = cf_put_delete->mutable_vector_del();

  // for document index region, commit to document index
  auto *document_add = cf_put_delete->mutable_document_add();
  auto *document_del = cf_put_delete->mutable_document_del();

  // for every key, check and do commit, if primary key is failed, the whole commit is failed
  for (const auto &lock_info : lock_infos) {
    // 1.delete lock from lock_cf
    { kv_deletes_lock.push_back(mvcc::Codec::EncodeKey(lock_info.key(), Constant::kLockVer)); }

    if (lock_info.lock_type() == pb::store::Op::PutIfAbsent) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(), start_ts, commit_ts)
          << ", lock_type is PutIfAbsent, skip it, lock_info: " << lock_info.ShortDebugString();
      continue;
    }

    // 2.put data to write_cf
    std::string data_value;
    if (!lock_info.short_value().empty()) {
      data_value = lock_info.short_value();
    } else if (lock_info.lock_type() == pb::store::Put) {
      auto ret = reader->KvGet(Constant::kTxnDataCF, mvcc::Codec::EncodeKey(lock_info.key(), start_ts), data_value);
      if (ret.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(),
                                        start_ts, commit_ts)
                         << ", data is illegally not found, key: " << Helper::StringToHex(lock_info.key())
                         << ", start_ts: " << start_ts << ", lock_info: " << lock_info.ShortDebugString();
        return butil::Status(pb::error::Errno::EINTERNAL, "data is illegally not found");
      } else if (!ret.ok()) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(),
                                        start_ts, commit_ts)
                         << ", get data failed, key: " << Helper::StringToHex(lock_info.key())
                         << ", start_ts: " << start_ts << ", status: " << ret.error_str()
                         << ", lock_info: " << lock_info.ShortDebugString();
        return ret;
      } else if (data_value.empty()) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(),
                                        start_ts, commit_ts)
                         << ", non-inline Put data value is illegally empty, key: "
                         << Helper::StringToHex(lock_info.key()) << ", start_ts: " << start_ts;
        return butil::Status(pb::error::Errno::EINTERNAL, "data value is illegally empty");
      }
    }

    {
      pb::common::KeyValue kv;
      auto build_st = BuildCommittedWriteKvPreservingOverlappedRollback(
          reader, region->Id(), "DoTxnCommit", lock_info.key(), start_ts, commit_ts, lock_info.lock_type(),
          !lock_info.short_value().empty() ? data_value : std::string(), kv);
      if (!build_st.ok()) {
        return build_st;
      }

      kv_puts_write.push_back(std::move(kv));

      if (region->Type() == pb::common::INDEX_REGION &&
          region->Definition().index_parameter().has_vector_index_parameter()) {
        if (lock_info.lock_type() == pb::store::Op::Put) {
          pb::common::VectorWithId vector_with_id;
          auto ret = vector_with_id.ParseFromString(data_value);
          if (!ret) {
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(),
                                            start_ts, commit_ts)
                             << ", parse vector_with_id failed, key: " << Helper::StringToHex(lock_info.key())
                             << ", data_value: " << Helper::StringToHex(data_value)
                             << ", lock_info: " << lock_info.ShortDebugString();
            return butil::Status(pb::error::Errno::EINTERNAL, "parse vector_with_id failed");
          }

          *(vector_add->add_vectors()) = vector_with_id;
        } else if (lock_info.lock_type() == pb::store::Op::Delete) {
          auto vector_id = VectorCodec::UnPackageVectorId(lock_info.key());
          if (vector_id == 0) {
            DINGO_LOG(FATAL) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(),
                                            start_ts, commit_ts)
                             << ", decode vector_id failed, key: " << Helper::StringToHex(lock_info.key())
                             << ", lock_info: " << lock_info.ShortDebugString();
          }

          vector_del->add_ids(vector_id);
        } else {
          DINGO_LOG(FATAL) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(),
                                          start_ts, commit_ts)
                           << ", invalid lock_type, key: " << Helper::StringToHex(lock_info.key())
                           << ", lock_info: " << lock_info.ShortDebugString();
        }
      }

      if (region->Type() == pb::common::DOCUMENT_REGION &&
          region->Definition().index_parameter().has_document_index_parameter()) {
        if (lock_info.lock_type() == pb::store::Op::Put) {
          pb::common::DocumentWithId document_with_id;
          auto ret = document_with_id.ParseFromString(data_value);
          if (!ret) {
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(),
                                            start_ts, commit_ts)
                             << ", parse document_with_id failed, key: " << Helper::StringToHex(lock_info.key())
                             << ", data_value: " << Helper::StringToHex(data_value)
                             << ", lock_info: " << lock_info.ShortDebugString();
            return butil::Status(pb::error::Errno::EINTERNAL, "parse document_with_id failed");
          }

          *(document_add->add_documents()) = document_with_id;
        } else if (lock_info.lock_type() == pb::store::Op::Delete) {
          auto document_id = DocumentCodec::UnPackageDocumentId(lock_info.key());
          if (document_id == 0) {
            DINGO_LOG(FATAL) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(),
                                            start_ts, commit_ts)
                             << ", decode document_id failed, key: " << Helper::StringToHex(lock_info.key())
                             << ", lock_info: " << lock_info.ShortDebugString();
          }

          document_del->add_ids(document_id);
        } else {
          DINGO_LOG(FATAL) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(),
                                          start_ts, commit_ts)
                           << ", invalid lock_type, key: " << Helper::StringToHex(lock_info.key())
                           << ", lock_info: " << lock_info.ShortDebugString();
        }
      }
    }
  }

  if (kv_puts_write.empty() && kv_deletes_lock.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(), start_ts, commit_ts)
        << ", kv_puts_write is empty and kv_deletes_lock is empty";
    return butil::Status::OK();
  }

  // after all mutations is processed, write into raft engine
  if (!kv_puts_write.empty()) {
    auto *write_puts = cf_put_delete->add_puts_with_cf();
    write_puts->set_cf_name(Constant::kTxnWriteCF);
    for (auto &kv_put : kv_puts_write) {
      auto *kv = write_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
    }
  }

  if (!kv_deletes_lock.empty()) {
    auto *lock_dels = cf_put_delete->add_deletes_with_cf();
    lock_dels->set_cf_name(Constant::kTxnLockCF);
    for (auto &kv_del : kv_deletes_lock) {
      lock_dels->add_keys(kv_del);
    }
  }

  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] DoTxnCommit, start_ts: {} commit_ts: {}", region->Id(), start_ts,
                                    commit_ts)
                     << ", write to raft engine failed, status: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  return ret;
}

bvar::LatencyRecorder g_txn_check_txn_status_latency("dingo_txn_check_txn_status");

butil::Status TxnEngineHelper::CheckTxnStatus(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                              std::shared_ptr<Context> ctx, const std::string &primary_key,
                                              int64_t lock_ts, int64_t caller_start_ts, int64_t current_ts,
                                              bool force_sync_commit, bool rollback_if_not_exist) {
  BvarLatencyGuard bvar_guard(&g_txn_check_txn_status_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] CheckTxnStatus, primary_key: {}", ctx->RegionId(),
                     Helper::StringToHex(primary_key))
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", lock_ts: " << lock_ts
      << ", caller_start_ts: " << caller_start_ts << ", current_ts: " << current_ts
      << ", force_sync_commit: " << force_sync_commit << ", rollback_if_not_exist: " << rollback_if_not_exist;

  // we need to do if primay_key is in this region'range in service before apply to raft state machine
  // use reader to get if the lock is exists, if lock is exists, check if the lock is expired its ttl, if expired do
  // rollback and return if not expired, return conflict if the lock is not exists, return commited the the lock's
  // ts is matched, but it is not a primary_key, return PrimaryMismatch
  // In the read-write conflict scenario, we may need to update the min_commit_ts of the primary_lock to reduce the
  // read-write confict. The executor will receive MinCommitTSPushed in CheckTxnStatus response, and will add the
  // lock_ts to Get and Scan requests's context, after this, the read-write conflict will be resolved. And the store
  // will bypass the lock conflict for the lock_ts. And if the executor commit lock in a commit_ts smaller than the
  // new min_commit_ts, it will received CommitTsExpired in TxnResultInfo. Executor need to get a new tso from
  // coordinator, then retry the commit.

  auto region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus", region->Id())
                     << ", region is not found, region_id: " << ctx->RegionId();
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
  }

  // create reader and writer
  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus", region->Id()) << ", init txn_reader failed";
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  auto *response = dynamic_cast<pb::store::TxnCheckTxnStatusResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus, primary_key: {}", region->Id(), primary_key)
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *error = response->mutable_error();
  auto *txn_result = response->mutable_txn_result();

  // get lock info
  pb::store::LockInfo lock_info;
  auto ret = txn_reader.GetLockInfo(primary_key, lock_info);
  if (!ret.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus, ", region->Id())
                     << ", get lock info failed, primary_key: " << Helper::StringToHex(primary_key)
                     << ", lock_ts: " << lock_ts << ", status: " << ret.error_str();
    error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
    error->set_errmsg(ret.error_str());
    return ret;
  }

  if (lock_info.lock_ts() == lock_ts && lock_info.key() != lock_info.primary_lock()) {
    DINGO_LOG(WARNING) << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
                       << ", primary mismatch, primary_key: " << Helper::StringToHex(primary_key)
                       << ", lock_ts: " << lock_ts << ", lock_info: " << lock_info.ShortDebugString();

    auto *primary_mismatch = txn_result->mutable_primary_mismatch();
    *(primary_mismatch->mutable_lock_info()) = lock_info;
    return butil::Status::OK();
  }

  KeyTxnWriteState key_state = KeyTxnWriteState::kNone;
  int64_t committed_ts = 0;
  auto state_st = InspectKeyTxnWriteState(txn_reader, region->Id(), "CheckTxnStatus", lock_ts, primary_key, key_state,
                                          nullptr, &committed_ts);
  if (!state_st.ok()) {
    error->set_errcode(static_cast<pb::error::Errno>(state_st.error_code()));
    error->set_errmsg(state_st.error_str());
    return state_st;
  }

  if (key_state == KeyTxnWriteState::kCommittedIntact) {
    if (lock_info.lock_ts() == lock_ts) {
      auto del_ret = DoDeleteOrphanLocks(raft_engine, ctx, {primary_key});
      if (!del_ret.ok()) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
                         << ", delete orphan lock failed, primary_key: " << Helper::StringToHex(primary_key)
                         << ", lock_ts: " << lock_ts << ", status: " << del_ret.error_str();
        error->set_errcode(static_cast<pb::error::Errno>(del_ret.error_code()));
        error->set_errmsg(del_ret.error_str());
        return del_ret;
      }
    }
    response->set_lock_ttl(0);
    response->set_commit_ts(committed_ts);
    response->set_action(pb::store::Action::LockNotExistDoNothing);
    return butil::Status::OK();
  }

  if (key_state == KeyTxnWriteState::kRolledBack) {
    if (lock_info.lock_ts() == lock_ts) {
      butil::Status del_ret;
      if (lock_info.lock_type() == pb::store::Op::Put && lock_info.short_value().empty()) {
        std::vector<std::string> keys_with_data = {primary_key};
        std::vector<std::string> empty_keys;
        del_ret = DoRollback(raw_engine, raft_engine, ctx, keys_with_data, empty_keys, empty_keys, lock_ts);
      } else {
        del_ret = DoDeleteOrphanLocks(raft_engine, ctx, {primary_key});
      }
      if (!del_ret.ok()) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
                         << ", delete rolled-back orphan lock failed, primary_key: " << Helper::StringToHex(primary_key)
                         << ", lock_ts: " << lock_ts << ", status: " << del_ret.error_str();
        error->set_errcode(static_cast<pb::error::Errno>(del_ret.error_code()));
        error->set_errmsg(del_ret.error_str());
        return del_ret;
      }
    }
    response->set_lock_ttl(0);
    response->set_commit_ts(0);
    response->set_action(pb::store::Action::LockNotExistRollback);
    return butil::Status::OK();
  }

  // if the lock_ts is matched, we will check if we can update the min_commit_ts. The new commit_ts will be the
  // caller_start_ts.
  if (lock_info.lock_ts() == lock_ts) {
    if (lock_info.use_async_commit() || lock_info.secondaries_size() > 0) {
      InRegionPrimaryGroupSummary async_summary;
      auto grp_st =
          InspectInRegionPrimaryAndAsyncGroup(txn_reader, region->Id(), "CheckTxnStatusAsyncCheck",
                                              region->Range(false), lock_ts, primary_key,
                                              /*verify_pending_put_data=*/false, async_summary);
      if (!grp_st.ok()) {
        error->set_errcode(static_cast<pb::error::Errno>(grp_st.error_code()));
        error->set_errmsg(grp_st.error_str());
        return grp_st;
      }
      if (async_summary.group_saw_committed) {
        if (force_sync_commit) {
          std::string msg = fmt::format(
              "cannot force_sync_commit primary {} for start_ts {} because in-region async-commit secondary {} "
              "already committed at {}",
              Helper::StringToHex(primary_key), lock_ts, Helper::StringToHex(async_summary.group_committed_key),
              async_summary.group_committed_ts);
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus, {}", region->Id(), msg);
          error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
          error->set_errmsg(msg);
          return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
        }
        *txn_result->mutable_locked() = lock_info;
        response->set_lock_ttl(0);
        return butil::Status::OK();
      }
    }

    // for async commit
    if (lock_info.use_async_commit()) {
      if (force_sync_commit) {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
            << "fallback is set, check_txn_status treats it as a non-async-commit txn"
            << "primary_key: " << primary_key << ", lock_info: " << lock_info.ShortDebugString()
            << ", lock_ts: " << lock_ts << ", caller_start_ts: " << caller_start_ts << ", current_ts: " << current_ts;
      } else {
        *txn_result->mutable_locked() = lock_info;
        // async-commit locks can't be resolved until they expire.
        response->set_lock_ttl(0);
        return butil::Status::OK();
      }
    }

    // for pessimistic lock, we just return lock_info, let executor decide to backoff or unlock
    if (lock_info.lock_type() == pb::store::Op::Lock) {
      DINGO_LOG(WARNING) << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
                         << ", pessimistic lock, found locked for executor, primary_key: " << primary_key
                         << ", lock_info: " << lock_info.ShortDebugString() << ", lock_ts: " << lock_ts
                         << ", caller_start_ts: " << caller_start_ts << ", current_ts: " << current_ts;
      ;
      *txn_result->mutable_locked() = lock_info;

      // if the lock is not expired, try to update the min_commit_ts in the next code block, so we cannot return
      // now.

    } else if (lock_info.lock_type() != pb::store::Op::Put && lock_info.lock_type() != pb::store::Op::Delete &&
               lock_info.lock_type() != pb::store::Op::PutIfAbsent) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
                       << ", invalid lock_type, key: " << lock_info.key() << ", caller_start_ts: " << caller_start_ts
                       << ", current_ts: " << current_ts << ", lock_info: " << lock_info.ShortDebugString();

      *txn_result->mutable_locked() = lock_info;
      response->set_action(pb::store::Action::NoAction);
      response->set_lock_ttl(lock_info.lock_ttl());

      return butil::Status::OK();
    }

    int64_t current_ms = current_ts >> 18;

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
        << "lock is exists, check ttl, lock_info: " << lock_info.ShortDebugString() << ", current_ms: " << current_ms;

    if (lock_info.lock_ttl() >= current_ms) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
          << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
          << "lock is not expired, return conflict, lock_info: " << lock_info.ShortDebugString()
          << ", current_ms: " << current_ms;

      response->set_lock_ttl(lock_info.lock_ttl());
      response->set_commit_ts(0);

      // check if we need to update the min_commit_ts
      // for valid lock, we can update min_commit_ts to reduce read-write conflict.
      if (lock_info.min_commit_ts() < caller_start_ts) {
        lock_info.set_min_commit_ts(caller_start_ts);

        auto ret = DoUpdateLock(raft_engine, ctx, lock_info);
        if (!ret.ok()) {
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
                           << ", update lock failed, primary_key: " << Helper::StringToHex(primary_key)
                           << ", lock_ts: " << lock_ts << ", status: " << ret.error_str();
          error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
          error->set_errmsg(ret.error_str());
          return ret;
        }

        response->set_action(pb::store::Action::MinCommitTSPushed);

        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
            << ", update min_commit_ts, primary_key: " << Helper::StringToHex(primary_key)
            << ", Action: " << pb::store::Action_Name(pb::store::Action::MinCommitTSPushed);
      } else {
        response->set_action(pb::store::Action::NoAction);

        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
            << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
            << ", no need to update min_commit_ts, primary_key: " << Helper::StringToHex(primary_key)
            << ", Action: " << pb::store::Action_Name(pb::store::Action::NoAction);
      }

      return butil::Status::OK();
    }

    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
        << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
        << "lock is expired, do rollback, lock_info: " << lock_info.ShortDebugString()
        << ", current_ms: " << current_ms;

    // lock is expired, do rollback
    std::vector<std::string> keys_to_rollback_with_data;
    std::vector<std::string> keys_to_rollback_without_data;
    std::vector<std::string> keys_miss_lock_to_rollback;
    if (lock_info.short_value().empty()) {
      keys_to_rollback_with_data.push_back(primary_key);
    } else {
      keys_to_rollback_without_data.push_back(primary_key);
    }
    DINGO_LOG(INFO) << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
                    << ", do rollback, primary_key: " << Helper::StringToHex(primary_key) << ", lock_ts: " << lock_ts
                    << ", lock_info: " << lock_info.ShortDebugString();
    auto ret = DoRollback(raw_engine, raft_engine, ctx, keys_to_rollback_with_data, keys_to_rollback_without_data,
                          keys_miss_lock_to_rollback, lock_ts);
    if (!ret.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
                       << ", rollback failed, primary_key: " << Helper::StringToHex(primary_key)
                       << ", lock_ts: " << lock_ts << ", status: " << ret.error_str();
      if (error->errcode() == pb::error::Errno::OK) {
        error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
        error->set_errmsg(ret.error_str());
      }
      return ret;
    }

    response->set_lock_ttl(0);
    response->set_commit_ts(0);
    response->set_action(::dingodb::pb::store::Action::TTLExpireRollback);
    return butil::Status::OK();
  } else {
    if (rollback_if_not_exist) {
      auto ret3 = MarkRollBackOnMissingLock(raw_engine, raft_engine, ctx, primary_key, lock_ts);
      if (!ret3.ok()) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckTxnStatus", region->Id())
                         << ", MarkRollBackOnMissingLock failed: " << ret3.error_str();
        if (error->errcode() == pb::error::Errno::OK) {
          error->set_errcode(static_cast<pb::error::Errno>(ret3.error_code()));
          error->set_errmsg(ret3.error_str());
        }
        return ret3;
      }
      response->set_lock_ttl(0);
      response->set_commit_ts(0);
      response->set_action(pb::store::Action::LockNotExistRollback);
      return butil::Status::OK();
    }

    // it seems there is a lock previously exists, but it is not committed, and there is no rollback, there must
    // be some error, return TxnNotFound
    auto *txn_not_found = txn_result->mutable_txn_not_found();
    txn_not_found->set_primary_key(primary_key);
    txn_not_found->set_start_ts(lock_ts);
    DINGO_LOG(ERROR)
        << fmt::format("[txn][region({})] CheckTxnStatus,", region->Id())
        << ", cannot found the transaction, maybe some error ocurred, return txn_not_found, primary_key: "
        << Helper::StringToHex(primary_key) << ", lock_ts: " << lock_ts
        << ", lock_info: " << lock_info.ShortDebugString();
    return butil::Status::OK();
  }
}

bvar::LatencyRecorder g_txn_batch_rollback_latency("dingo_txn_batch_rollback");

butil::Status TxnEngineHelper::BatchRollback(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                             std::shared_ptr<Context> ctx, int64_t start_ts,
                                             const std::vector<std::string> &keys) {
  BvarLatencyGuard bvar_guard(&g_txn_batch_rollback_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] BatchRollback, start_ts: {}", ctx->RegionId(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", keys_size: " << keys.size();

  if (BAIDU_UNLIKELY(keys.size() > FLAGS_max_rollback_count)) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchRollback, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", keys_size: " << keys.size()
                     << ", keys.size() > FLAGS_max_rollback_count";
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "rollback keys.size() > FLAGS_max_rollback_count");
  }

  auto region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchRollback", region->Id())
                     << ", region is not found, region_id: " << ctx->RegionId();
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
  }

  // create reader and writer
  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchRollback", region->Id())
                     << ", init txn_reader failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  std::vector<pb::common::KeyValue> kv_puts_write;
  std::vector<std::string> kv_deletes_lock;

  auto *response = dynamic_cast<pb::store::TxnBatchRollbackResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchRollback, start_ts: {}", region->Id(), start_ts)
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *error = response->mutable_error();
  auto *txn_result = response->mutable_txn_result();

  std::vector<std::string> keys_to_rollback;

  // if keys is not empty, we only do resolve lock for these keys
  if (keys.empty()) {
    DINGO_LOG(WARNING) << fmt::format("[txn][region({})] BatchRollback, ", region->Id()) << ", nothing to do";
    return butil::Status::OK();
  }

  std::vector<std::string> sorted_keys = keys;
  std::sort(sorted_keys.begin(), sorted_keys.end());
  sorted_keys.erase(std::unique(sorted_keys.begin(), sorted_keys.end()), sorted_keys.end());
  const std::unordered_set<std::string> rollback_key_set(sorted_keys.begin(), sorted_keys.end());

  const pb::common::Range region_range = region->Range(false);
  bool saw_committed_evidence = false;
  int64_t known_committed_ts = 0;
  bool saw_rollback_evidence = false;
  std::unordered_map<std::string, InRegionPrimaryGroupSummary> cached_primaries;
  std::set<std::string> extra_missing_lock_primaries;

  std::vector<std::string> keys_to_rollback_with_data;
  std::vector<std::string> keys_to_rollback_without_data;
  std::vector<std::string> keys_miss_lock_to_rollback;
  std::vector<std::string> keys_to_delete_orphan_lock;
  for (const auto &key : sorted_keys) {
    pb::store::LockInfo lock_info;
    auto ret = txn_reader.GetLockInfo(key, lock_info);
    if (!ret.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchRollback, ", region->Id())
                       << ", get lock info failed, key: " << Helper::StringToHex(key) << ", start_ts: " << start_ts
                       << ", status: " << ret.error_str();
      error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
      error->set_errmsg(ret.error_str());
      return ret;
    }

    KeyTxnWriteState key_state = KeyTxnWriteState::kNone;
    int64_t key_committed_ts = 0;
    auto state_st = InspectKeyTxnWriteState(txn_reader, region->Id(), "BatchRollback", start_ts, key, key_state,
                                            nullptr, &key_committed_ts);
    if (!state_st.ok()) {
      error->set_errcode(static_cast<pb::error::Errno>(state_st.error_code()));
      error->set_errmsg(state_st.error_str());
      return state_st;
    }

    if (key_state == KeyTxnWriteState::kCommittedIntact) {
      if ((saw_committed_evidence && known_committed_ts != key_committed_ts) || saw_rollback_evidence) {
        std::string msg = fmt::format("contradictory transaction resolution in BatchRollback for start_ts {} on key {}",
                                      start_ts, Helper::StringToHex(key));
        error->set_errcode(pb::error::Errno::EINTERNAL);
        error->set_errmsg(msg);
        return butil::Status(pb::error::Errno::EINTERNAL, msg);
      }
      saw_committed_evidence = true;
      known_committed_ts = key_committed_ts;
      if (lock_info.lock_ts() == start_ts) {
        keys_to_delete_orphan_lock.push_back(key);
      }
      continue;
    }

    if (lock_info.lock_ts() == start_ts && !lock_info.primary_lock().empty() &&
        lock_info.primary_lock() >= region_range.start_key() && lock_info.primary_lock() < region_range.end_key()) {
      auto [pk_it, inserted] = cached_primaries.try_emplace(lock_info.primary_lock());
      auto &pk_summary = pk_it->second;
      if (inserted) {
        auto grp_st =
            InspectInRegionPrimaryAndAsyncGroup(txn_reader, region->Id(), "BatchRollbackPrimaryCheck", region_range,
                                                start_ts, lock_info.primary_lock(),
                                                /*verify_pending_put_data=*/false, pk_summary);
        if (!grp_st.ok()) {
          error->set_errcode(static_cast<pb::error::Errno>(grp_st.error_code()));
          error->set_errmsg(grp_st.error_str());
          return grp_st;
        }
        if (pk_summary.group_saw_committed) {
          if ((saw_committed_evidence && known_committed_ts != pk_summary.group_committed_ts) ||
              saw_rollback_evidence) {
            std::string msg = fmt::format("contradictory transaction resolution in BatchRollback for start_ts {}",
                                          start_ts);
            error->set_errcode(pb::error::Errno::EINTERNAL);
            error->set_errmsg(msg);
            return butil::Status(pb::error::Errno::EINTERNAL, msg);
          }
          saw_committed_evidence = true;
          known_committed_ts = pk_summary.group_committed_ts;
        }
        if (pk_summary.group_saw_rollback) {
          if (saw_committed_evidence) {
            std::string msg = fmt::format("contradictory transaction resolution in BatchRollback for start_ts {}",
                                          start_ts);
            error->set_errcode(pb::error::Errno::EINTERNAL);
            error->set_errmsg(msg);
            return butil::Status(pb::error::Errno::EINTERNAL, msg);
          }
          saw_rollback_evidence = true;
        }
      }

      if (key_state == KeyTxnWriteState::kNone && lock_info.lock_type() != pb::store::Op::Lock &&
          lock_info.primary_lock() != key && !pk_summary.group_saw_committed &&
          pk_summary.pk_state == KeyTxnWriteState::kNone &&
          rollback_key_set.find(lock_info.primary_lock()) == rollback_key_set.end()) {
        if (pk_summary.pk_lock.lock_ts() == start_ts) {
          std::string msg = fmt::format(
              "cannot rollback secondary key {} while in-region primary {} is uncommitted and omitted from keys for "
              "start_ts {}",
              Helper::StringToHex(key), Helper::StringToHex(lock_info.primary_lock()), start_ts);
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchRollback, {}", region->Id(), msg);
          error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
          error->set_errmsg(msg);
          return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
        }
        extra_missing_lock_primaries.insert(lock_info.primary_lock());
      }
    }

    if (key_state == KeyTxnWriteState::kRolledBack) {
      if (saw_committed_evidence) {
        std::string msg = fmt::format("contradictory transaction resolution in BatchRollback for start_ts {} on key {}",
                                      start_ts, Helper::StringToHex(key));
        error->set_errcode(pb::error::Errno::EINTERNAL);
        error->set_errmsg(msg);
        return butil::Status(pb::error::Errno::EINTERNAL, msg);
      }
      saw_rollback_evidence = true;
      if (lock_info.lock_ts() == start_ts) {
        if (lock_info.lock_type() == pb::store::Op::Put && lock_info.short_value().empty()) {
          keys_to_rollback_with_data.push_back(key);
        } else {
          keys_to_delete_orphan_lock.push_back(key);
        }
      }
      continue;
    }

    if (lock_info.primary_lock().empty()) {
      keys_miss_lock_to_rollback.push_back(key);
      DINGO_LOG(INFO) << fmt::format("[txn][region({})] BatchRollback,start_ts:{} key:{} MarkRollBackOnMissingLock.",
                                     region->Id(), start_ts, Helper::StringToHex(key));
      continue;
    }

    if (lock_info.lock_ts() != start_ts) {
      DINGO_LOG(WARNING) << fmt::format("[txn][region({})] BatchRollback, ", region->Id())
                         << ", txn_not_found with lock_info.lock_ts not equal to start_ts, key: "
                         << Helper::StringToHex(key) << ", start_ts: " << start_ts
                         << ", lock_info: " << lock_info.ShortDebugString();

      // it's not a legal rollback, return lock_info
      auto *locked = txn_result->mutable_locked();
      *locked = lock_info;
      return butil::Status::OK();
    }

    // if the lock is a pessimistic lock, can't do rollback
    if (lock_info.lock_type() == pb::store::Op::Lock) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchRollback, ", region->Id())
                       << ", pessimistic lock, can't do rollback, key: " << Helper::StringToHex(key)
                       << ", start_ts: " << start_ts << ", lock_info: " << lock_info.ShortDebugString();

      // it's not a legal rollback, return lock_info
      auto *locked = txn_result->mutable_locked();
      *locked = lock_info;
      return butil::Status::OK();
    } else if (lock_info.lock_type() != pb::store::Op::Put && lock_info.lock_type() != pb::store::Op::Delete &&
               lock_info.lock_type() != pb::store::Op::PutIfAbsent) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock,", region->Id())
                       << ", invalid lock_type, key: " << lock_info.key() << ", start_ts: " << start_ts
                       << ", lock_info: " << lock_info.ShortDebugString();
      *txn_result->mutable_locked() = lock_info;
      return butil::Status::OK();
    }

    if (lock_info.short_value().empty()) {
      keys_to_rollback_with_data.push_back(key);
    } else {
      keys_to_rollback_without_data.push_back(key);
    }
  }

  // If any key (or in-region primary / async-commit secondary) proves start_ts already committed, never destructively
  // roll back uncommitted keys of start_ts; only pure orphan-lock cleanup on already-committed keys is permitted.
  if (saw_committed_evidence && (!keys_to_rollback_with_data.empty() || !keys_to_rollback_without_data.empty() ||
                                 !keys_miss_lock_to_rollback.empty())) {
    std::string msg = fmt::format(
        "cannot rollback transaction {} because commit record already exists at commit_ts {}", start_ts,
        known_committed_ts);
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchRollback, {}", region->Id(), msg);
    error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
    error->set_errmsg(msg);
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
  }

  if (!saw_committed_evidence) {
    for (const auto &pk : extra_missing_lock_primaries) {
      keys_miss_lock_to_rollback.push_back(pk);
    }
  }

  // do rollback
  auto ret = DoRollbackWithOrphanCleanup(raw_engine, raft_engine, ctx, keys_to_rollback_with_data,
                                         keys_to_rollback_without_data, keys_miss_lock_to_rollback,
                                         keys_to_delete_orphan_lock, start_ts);
  if (!ret.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchRollback, ", region->Id())
                     << ", rollback failed, status: " << ret.error_str();
    if (error->errcode() == pb::error::Errno::OK) {
      error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
      error->set_errmsg(ret.error_str());
    }
    return ret;
  }

  return butil::Status::OK();
}

bvar::LatencyRecorder g_txn_do_rollback_latency("dingo_txn_do_rollback");

// DoRollback
butil::Status TxnEngineHelper::DoRollback(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                          std::shared_ptr<Context> ctx,
                                          std::vector<std::string> &keys_to_rollback_with_data,
                                          std::vector<std::string> &keys_to_rollback_without_data,
                                          std::vector<std::string> &keys_miss_lock_to_rollback, int64_t start_ts) {
  std::vector<std::string> empty_orphan_locks;
  return DoRollbackWithOrphanCleanup(raw_engine, raft_engine, ctx, keys_to_rollback_with_data,
                                     keys_to_rollback_without_data, keys_miss_lock_to_rollback, empty_orphan_locks,
                                     start_ts);
}

butil::Status TxnEngineHelper::DoDeleteOrphanLocks(std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
                                                   const std::vector<std::string> &keys_to_delete_lock) {
  if (keys_to_delete_lock.empty()) {
    return butil::Status::OK();
  }
  std::vector<std::string> empty_with_data;
  std::vector<std::string> empty_without_data;
  std::vector<std::string> empty_miss_lock;
  return DoRollbackWithOrphanCleanup(nullptr, raft_engine, ctx, empty_with_data, empty_without_data, empty_miss_lock,
                                     keys_to_delete_lock, 0);
}

butil::Status TxnEngineHelper::DoRollbackWithOrphanCleanup(
    RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
    std::vector<std::string> &keys_to_rollback_with_data, std::vector<std::string> &keys_to_rollback_without_data,
    std::vector<std::string> &keys_miss_lock_to_rollback, const std::vector<std::string> &keys_to_delete_orphan_lock,
    int64_t start_ts) {
  BvarLatencyGuard bvar_guard(&g_txn_do_rollback_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << "[txn]Rollback start_ts: " << start_ts << ", keys_count_with_data: " << keys_to_rollback_with_data.size()
      << ", keys_count_without_data: " << keys_to_rollback_without_data.size()
      << ", keys_miss_lock_to_rollback:" << keys_miss_lock_to_rollback.size()
      << ", keys_to_delete_orphan_lock:" << keys_to_delete_orphan_lock.size();

  if (keys_to_rollback_without_data.empty() && keys_to_rollback_with_data.empty() &&
      keys_miss_lock_to_rollback.empty() && keys_to_delete_orphan_lock.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << "[txn]Rollback nothing to do, start_ts: " << start_ts;
    return butil::Status::OK();
  }

  std::unique_ptr<TxnReader> txn_reader;
  if (raw_engine != nullptr && (!keys_to_rollback_with_data.empty() || !keys_to_rollback_without_data.empty() ||
                                !keys_miss_lock_to_rollback.empty())) {
    txn_reader = std::make_unique<TxnReader>(raw_engine);
    auto ret_init = txn_reader->Init();
    if (!ret_init.ok()) {
      DINGO_LOG(ERROR) << "[txn]DoRollback init txn_reader failed, start_ts: " << start_ts
                       << ", status: " << ret_init.error_str();
      return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
    }
  }

  auto verify_uncommitted_for_rollback = [&](const std::string &key, bool &is_committed_out) -> butil::Status {
    is_committed_out = false;
    if (txn_reader == nullptr) {
      return butil::Status::OK();
    }
    KeyTxnWriteState key_state = KeyTxnWriteState::kNone;
    int64_t committed_ts = 0;
    auto st = InspectKeyTxnWriteState(*txn_reader, ctx != nullptr ? ctx->RegionId() : 0, "DoRollback", start_ts, key,
                                      key_state, nullptr, &committed_ts);
    if (!st.ok()) {
      return st;
    }
    if (key_state == KeyTxnWriteState::kCommittedIntact) {
      DINGO_LOG(ERROR) << "[txn]DoRollback intercepted rollback on already-committed key, key: "
                       << Helper::StringToHex(key) << ", start_ts: " << start_ts << ", committed_ts: " << committed_ts;
      is_committed_out = true;
    }
    return butil::Status::OK();
  };

  const int64_t rollback_region_id = (ctx != nullptr) ? ctx->RegionId() : 0;
  RawEngine::ReaderPtr raw_reader = (raw_engine != nullptr) ? raw_engine->Reader() : nullptr;
  SnapshotPtr rollback_snap = (txn_reader != nullptr) ? txn_reader->GetSnapshot() : nullptr;

  std::vector<pb::common::KeyValue> kv_puts_write;
  std::vector<std::string> kv_deletes_lock;
  std::vector<std::string> kv_deletes_data;

  for (const auto &key : keys_to_delete_orphan_lock) {
    kv_deletes_lock.emplace_back(mvcc::Codec::EncodeKey(key, Constant::kLockVer));
  }

  for (const auto &key : keys_to_rollback_without_data) {
    // delete lock
    kv_deletes_lock.emplace_back(mvcc::Codec::EncodeKey(key, Constant::kLockVer));
    bool is_committed = false;
    auto verify_st = verify_uncommitted_for_rollback(key, is_committed);
    if (!verify_st.ok()) {
      return verify_st;
    }
    if (is_committed) {
      continue;
    }

    pb::common::KeyValue kv;
    bool should_write = false;
    auto build_st = BuildRollbackWriteKvPreservingCommittedSlot(raw_reader, rollback_snap, rollback_region_id,
                                                                "DoRollback", key, start_ts, kv, should_write);
    if (!build_st.ok()) {
      return build_st;
    }
    if (should_write) {
      kv_puts_write.emplace_back(std::move(kv));
    }
  }

  for (const auto &key : keys_to_rollback_with_data) {
    // delete lock
    kv_deletes_lock.emplace_back(mvcc::Codec::EncodeKey(key, Constant::kLockVer));
    bool is_committed = false;
    auto verify_st = verify_uncommitted_for_rollback(key, is_committed);
    if (!verify_st.ok()) {
      return verify_st;
    }
    if (is_committed) {
      continue;
    }

    // delete data
    kv_deletes_data.emplace_back(mvcc::Codec::EncodeKey(key, start_ts));

    pb::common::KeyValue kv;
    bool should_write = false;
    auto build_st = BuildRollbackWriteKvPreservingCommittedSlot(raw_reader, rollback_snap, rollback_region_id,
                                                                "DoRollback", key, start_ts, kv, should_write);
    if (!build_st.ok()) {
      return build_st;
    }
    if (should_write) {
      kv_puts_write.emplace_back(std::move(kv));
    }
  }

  for (const auto &key : keys_miss_lock_to_rollback) {
    bool is_committed = false;
    auto verify_st = verify_uncommitted_for_rollback(key, is_committed);
    if (!verify_st.ok()) {
      return verify_st;
    }
    if (is_committed) {
      continue;
    }

    pb::common::KeyValue kv;
    bool should_write = false;
    auto build_st = BuildRollbackWriteKvPreservingCommittedSlot(raw_reader, rollback_snap, rollback_region_id,
                                                                "DoRollback", key, start_ts, kv, should_write);
    if (!build_st.ok()) {
      return build_st;
    }
    if (should_write) {
      kv_puts_write.emplace_back(std::move(kv));
    }
  }

  if (kv_puts_write.empty() && kv_deletes_lock.empty() && kv_deletes_data.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << "[txn]Rollback nothing to do, start_ts: " << start_ts;
    return butil::Status::OK();
  }

  // after all mutations is processed, write into raft engine
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();

  if (!kv_puts_write.empty()) {
    auto *write_puts = cf_put_delete->add_puts_with_cf();
    write_puts->set_cf_name(Constant::kTxnWriteCF);
    for (auto &kv_put : kv_puts_write) {
      auto *kv = write_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
    }
  }

  if (!kv_deletes_lock.empty()) {
    auto *lock_dels = cf_put_delete->add_deletes_with_cf();
    lock_dels->set_cf_name(Constant::kTxnLockCF);
    for (auto &key_del : kv_deletes_lock) {
      lock_dels->add_keys(key_del);
    }
  }

  if (!kv_deletes_data.empty()) {
    auto *data_dels = cf_put_delete->add_deletes_with_cf();
    data_dels->set_cf_name(Constant::kTxnDataCF);
    for (auto &key_del : kv_deletes_data) {
      data_dels->add_keys(key_del);
    }
  }

  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << "[txn]Rollback failed, start_ts: " << start_ts << ", error_code: " << ret.error_code()
                     << ", error_msg: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  return ret;
}

// MarkRollBackOnMissingLock
butil::Status TxnEngineHelper::MarkRollBackOnMissingLock(RawEnginePtr raw_engine,
                                                         std::shared_ptr<Engine> raft_engine,
                                                         std::shared_ptr<Context> ctx, std::string primary_key,
                                                         int64_t start_ts) {
  BvarLatencyGuard bvar_guard(&g_txn_do_rollback_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail) << "[txn]MarkRollBackOnMissingLock start_ts: " << start_ts
                                                        << ", primary_key: " << Helper::StringToHex(primary_key);

  const int64_t region_id = (ctx != nullptr) ? ctx->RegionId() : 0;
  SnapshotPtr snap = nullptr;
  if (raw_engine != nullptr) {
    TxnReader txn_reader(raw_engine);
    auto init_st = txn_reader.Init();
    if (!init_st.ok()) {
      return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
    }
    KeyTxnWriteState key_state = KeyTxnWriteState::kNone;
    int64_t committed_ts = 0;
    auto state_st = InspectKeyTxnWriteState(txn_reader, region_id, "MarkRollBackOnMissingLock", start_ts, primary_key,
                                            key_state, nullptr, &committed_ts);
    if (!state_st.ok()) {
      return state_st;
    }
    if (key_state == KeyTxnWriteState::kCommittedIntact) {
      std::string msg = fmt::format("cannot mark rollback on already committed key {} (commit_ts {}) for start_ts {}",
                                    Helper::StringToHex(primary_key), committed_ts, start_ts);
      DINGO_LOG(ERROR) << "[txn]MarkRollBackOnMissingLock " << msg;
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
    }
    if (key_state == KeyTxnWriteState::kRolledBack) {
      return butil::Status::OK();
    }
    snap = txn_reader.GetSnapshot();
  }

  pb::common::KeyValue kv_put;
  bool should_write = false;
  auto build_st = BuildRollbackWriteKvPreservingCommittedSlot(
      raw_engine != nullptr ? raw_engine->Reader() : nullptr, snap, region_id, "MarkRollBackOnMissingLock",
      primary_key, start_ts, kv_put, should_write);
  if (!build_st.ok()) {
    return build_st;
  }
  if (!should_write) {
    return butil::Status::OK();
  }

  // after all mutations is processed, write into raft engine
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();

  auto *write_puts = cf_put_delete->add_puts_with_cf();
  write_puts->set_cf_name(Constant::kTxnWriteCF);
  auto *kv = write_puts->add_kvs();
  kv->set_key(kv_put.key());
  kv->set_value(kv_put.value());

  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << "[txn]MarkRollBackOnMissingLock failed, start_ts: " << start_ts
                     << ", error_code: " << ret.error_code() << ", error_msg: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  return ret;
}

bvar::LatencyRecorder g_txn_check_secondary_locks_latency("dingo_txn_check_secondary_locks");

/// Check secondary locks of an async commit transaction.
///
/// If all prewritten locks exist, the lock information is returned.
/// Otherwise, it returns the commit timestamp of the transaction.
butil::Status TxnEngineHelper::TxnCheckSecondaryLocks(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                                      std::shared_ptr<Context> ctx, store::RegionPtr region,
                                                      int64_t start_ts, const std::vector<std::string> &keys) {
  BvarLatencyGuard bvar_guard(&g_txn_check_secondary_locks_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] CheckSecondaryLocks, start_ts: {}", ctx->RegionId(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", keys_size: " << keys.size();

  if (BAIDU_UNLIKELY(keys.size() > FLAGS_max_resolve_count)) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckSecondaryLocks, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", keys_size: " << keys.size()
                     << ", keys.size() > FLAGS_max_resolve_count";
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "resolve keys.size() > FLAGS_max_resolve_count");
  }

  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckSecondaryLocks", region->Id())
                     << ", init txn_reader failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  std::vector<pb::common::KeyValue> kv_puts_write;
  std::vector<std::string> kv_deletes_lock;

  auto *response = dynamic_cast<pb::store::TxnCheckSecondaryLocksResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckSecondaryLocks, start_ts: {}", region->Id(), start_ts)
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *error = response->mutable_error();
  auto *txn_result = response->mutable_txn_result();

  for (const auto &key : keys) {
    pb::store::LockInfo lock_info;
    auto ret = txn_reader.GetLockInfo(key, lock_info);
    if (!ret.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckSecondaryLocks", region->Id())
                       << ", get lock info failed, key: " << Helper::StringToHex(key) << ", start_ts: " << start_ts
                       << ", status: " << ret.error_str();
      error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
      error->set_errmsg(ret.error_str());
      return ret;
    }

    KeyTxnWriteState key_state = KeyTxnWriteState::kNone;
    int64_t committed_ts = 0;
    auto state_st = InspectKeyTxnWriteState(txn_reader, region->Id(), "CheckSecondaryLocks", start_ts, key, key_state,
                                            nullptr, &committed_ts);
    if (!state_st.ok()) {
      error->set_errcode(static_cast<pb::error::Errno>(state_st.error_code()));
      error->set_errmsg(state_st.error_str());
      return state_st;
    }

    if (key_state == KeyTxnWriteState::kCommittedIntact) {
      if (lock_info.lock_ts() == start_ts) {
        auto del_ret = DoDeleteOrphanLocks(raft_engine, ctx, {key});
        if (!del_ret.ok()) {
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckSecondaryLocks,", region->Id())
                           << ", delete orphan lock failed, key: " << Helper::StringToHex(key)
                           << ", start_ts: " << start_ts << ", status: " << del_ret.error_str();
          error->set_errcode(static_cast<pb::error::Errno>(del_ret.error_code()));
          error->set_errmsg(del_ret.error_str());
          return del_ret;
        }
      }
      response->clear_locks();
      response->set_commit_ts(committed_ts);
      return butil::Status::OK();
    }

    if (key_state == KeyTxnWriteState::kRolledBack) {
      if (lock_info.lock_ts() == start_ts) {
        butil::Status del_ret;
        if (lock_info.lock_type() == pb::store::Op::Put && lock_info.short_value().empty()) {
          std::vector<std::string> keys_with_data = {key};
          std::vector<std::string> empty_keys;
          del_ret = DoRollback(raw_engine, raft_engine, ctx, keys_with_data, empty_keys, empty_keys, start_ts);
        } else {
          del_ret = DoDeleteOrphanLocks(raft_engine, ctx, {key});
        }
        if (!del_ret.ok()) {
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckSecondaryLocks,", region->Id())
                           << ", delete rolled-back orphan lock failed, key: " << Helper::StringToHex(key)
                           << ", start_ts: " << start_ts << ", status: " << del_ret.error_str();
          error->set_errcode(static_cast<pb::error::Errno>(del_ret.error_code()));
          error->set_errmsg(del_ret.error_str());
          return del_ret;
        }
      }
      response->clear_locks();
      response->set_commit_ts(0);
      return butil::Status::OK();
    }

    if (lock_info.lock_ts() == start_ts) {
      if (lock_info.lock_type() != pb::store::Op::Put && lock_info.lock_type() != pb::store::Op::Delete &&
          lock_info.lock_type() != pb::store::Op::PutIfAbsent) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckSecondaryLocks, start_Ts: {}", region->Id(), start_ts)
                         << ", meet a invalid lock_type, there must BUG in executor, key: " << Helper::StringToHex(key)
                         << ", lock_info: " << lock_info.ShortDebugString();
        *txn_result->mutable_locked() = lock_info;
        return butil::Status::OK();
      }
      response->add_locks()->Swap(&lock_info);
      continue;
    } else {
      auto ret3 = MarkRollBackOnMissingLock(raw_engine, raft_engine, ctx, key, start_ts);
      if (!ret3.ok()) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] CheckSecondaryLocks", region->Id())
                         << ", MarkRollBackOnMissingLock failed: " << ret3.error_str();
        if (error->errcode() == pb::error::Errno::OK) {
          error->set_errcode(static_cast<pb::error::Errno>(ret3.error_code()));
          error->set_errmsg(ret3.error_str());
        }
        return ret3;
      }

      auto *txn_not_found = txn_result->mutable_txn_not_found();
      txn_not_found->set_primary_key(key);
      txn_not_found->set_start_ts(start_ts);
      DINGO_LOG(WARNING)
          << fmt::format("[txn][region({})] CheckSecondaryLocks,", region->Id())
          << ", cannot found the transaction, mark rollback on missing lock, return txn_not_found, secondary_key: "
          << Helper::StringToHex(key) << ", start_ts: " << start_ts
          << ", lock_info: " << lock_info.ShortDebugString();
      return butil::Status::OK();
    }
  }
  return butil::Status::OK();
}

bvar::LatencyRecorder g_txn_resolve_lock_latency("dingo_txn_resolve_lock");

butil::Status TxnEngineHelper::BatchResolveLock(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                                std::shared_ptr<Context> ctx, store::RegionPtr region,
                                                const std::map<int64_t, int64_t> &txn_infos,
                                                pb::store::TxnResultInfo *txn_result) {
  if (txn_infos.empty()) return butil::Status::OK();

  const pb::common::Range region_range = region->Range(false);

  for (const auto &[start_ts, commit_ts] : txn_infos) {
    bool txn_saw_committed = false;
    int64_t txn_known_committed_ts = 0;
    bool txn_saw_rollback = false;

    auto check_min_commit_ts_bound = [&](const pb::store::LockInfo &li, bool has_committed_evidence,
                                         int64_t committed_ts_evidence) -> butil::Status {
      if (commit_ts > 0 && li.min_commit_ts() > 0 && commit_ts < li.min_commit_ts()) {
        if (has_committed_evidence) {
          std::string msg = fmt::format(
              "inconsistent transaction state: committed_ts {} / resolve commit_ts {} < lock min_commit_ts {} for key {}",
              committed_ts_evidence, commit_ts, li.min_commit_ts(), Helper::StringToHex(li.key()));
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, start_ts: {}, {}", region->Id(),
                                          start_ts, msg);
          return butil::Status(pb::error::Errno::EINTERNAL, msg);
        }
        auto *expired = txn_result->mutable_commit_ts_expired();
        expired->set_start_ts(start_ts);
        expired->set_attempted_commit_ts(commit_ts);
        expired->set_key(li.key());
        expired->set_min_commit_ts(li.min_commit_ts());
        std::string msg = fmt::format("resolve commit_ts {} < pushed min_commit_ts {} for key {}", commit_ts,
                                      li.min_commit_ts(), Helper::StringToHex(li.key()));
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, start_ts: {}, {}", region->Id(), start_ts,
                                        msg);
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
      }
      return butil::Status::OK();
    };

    auto validate_pending_commit_lock = [&](TxnReader &reader, const pb::store::LockInfo &li,
                                            bool has_committed_evidence,
                                            int64_t committed_ts_evidence) -> butil::Status {
      auto min_st = check_min_commit_ts_bound(li, has_committed_evidence, committed_ts_evidence);
      if (!min_st.ok()) {
        return min_st;
      }
      if (commit_ts > 0 && li.lock_type() == pb::store::Op::Put && li.short_value().empty()) {
        std::string data_val;
        auto data_st = reader.GetDataValue(mvcc::Codec::EncodeKey(li.key(), start_ts), data_val);
        if (data_st.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
          DINGO_LOG(ERROR) << fmt::format(
              "[txn][region({})] BatchResolveLock, pending Put lock lacks data_cf for key {}, start_ts {}",
              region->Id(), Helper::StringToHex(li.key()), start_ts);
          return butil::Status(pb::error::Errno::EINTERNAL, "data is illegally not found");
        } else if (!data_st.ok()) {
          return data_st;
        } else if (data_val.empty()) {
          DINGO_LOG(ERROR) << fmt::format(
              "[txn][region({})] BatchResolveLock, pending non-inline Put has empty data_cf for key {}, start_ts {}",
              region->Id(), Helper::StringToHex(li.key()), start_ts);
          return butil::Status(pb::error::Errno::EINTERNAL, "data value is illegally empty");
        }
      }
      return butil::Status::OK();
    };

    auto validate_key_resolution = [&](TxnReader &reader, const std::string &check_key, bool &saw_committed_flag,
                                       int64_t &known_committed_val, bool &saw_rollback_flag,
                                       KeyTxnWriteState &state_out, int64_t &committed_ts_out) -> butil::Status {
      auto st = InspectKeyTxnWriteState(reader, region->Id(), "BatchResolveLock", start_ts, check_key, state_out,
                                        nullptr, &committed_ts_out);
      if (!st.ok()) {
        return st;
      }
      if (state_out == KeyTxnWriteState::kCommittedIntact) {
        if ((saw_committed_flag && known_committed_val != committed_ts_out) || saw_rollback_flag) {
          std::string msg = fmt::format("contradictory transaction resolution across keys for start_ts {} on key {}",
                                        start_ts, Helper::StringToHex(check_key));
          return butil::Status(pb::error::Errno::EINTERNAL, msg);
        }
        saw_committed_flag = true;
        known_committed_val = committed_ts_out;
        if (commit_ts > 0 && committed_ts_out != commit_ts) {
          std::string msg = fmt::format("resolve commit_ts {} conflicts with already committed commit_ts {} for key {}",
                                        commit_ts, committed_ts_out, Helper::StringToHex(check_key));
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, start_ts: {}, {}", region->Id(),
                                          start_ts, msg);
          return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
        }
      } else if (state_out == KeyTxnWriteState::kRolledBack) {
        if (saw_committed_flag) {
          std::string msg = fmt::format("contradictory transaction resolution (commit vs rollback) for start_ts {}",
                                        start_ts);
          return butil::Status(pb::error::Errno::EINTERNAL, msg);
        }
        saw_rollback_flag = true;
        if (commit_ts > 0) {
          std::string msg = fmt::format("cannot commit already rolled back transaction {} for key {}", start_ts,
                                        Helper::StringToHex(check_key));
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, start_ts: {}, {}", region->Id(),
                                          start_ts, msg);
          return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
        }
      }
      return butil::Status::OK();
    };

    bool preflight_done = false;
    pb::common::Range scan_range = region_range;
    while (scan_range.start_key() < scan_range.end_key()) {
      std::vector<pb::store::LockInfo> lock_infos_to_commit;
      std::vector<std::string> keys_to_rollback_with_data;
      std::vector<std::string> keys_to_rollback_without_data;
      std::vector<std::string> keys_miss_lock_to_rollback;
      std::vector<std::string> keys_to_delete_orphan_lock;

      auto stream = Stream::New(FLAGS_stream_message_max_limit_size);
      std::vector<pb::store::LockInfo> tmp_lock_infos;
      bool has_more = false;
      std::string end_key{};
      auto ret = ScanLockInfo(stream, raw_engine, start_ts, start_ts + 1, scan_range, 0, tmp_lock_infos, has_more,
                              end_key);
      if (!ret.ok()) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, ", region->Id())
                         << ", get lock info failed, start_ts: " << start_ts << ", status: " << ret.error_str();
        return ret;
      }

      if (tmp_lock_infos.empty()) {
        if (!has_more || end_key.empty()) {
          break;
        }
        scan_range.set_start_key(end_key + std::string(1, '\0'));
        continue;
      }

      // When multiple pages of locks exist for start_ts, pre-validate later pages before mutating page 1 so
      // cross-page timestamp conflicts, rollback-vs-commit conflicts, min_commit_ts violations, or missing
      // pending data_cf entries cannot partially write page 1, while keeping pre-flight memory O(1) beyond
      // the single active scan page.
      if (!preflight_done && has_more && !end_key.empty()) {
        preflight_done = true;
        TxnReader preflight_reader(raw_engine);
        auto pre_init = preflight_reader.Init();
        if (!pre_init.ok()) {
          return butil::Status(pb::error::Errno::EINTERNAL, "init preflight txn_reader failed");
        }
        constexpr size_t kMaxCachedCheckedPrimaries = 64;
        bool pre_saw_committed = false;
        int64_t pre_known_committed_ts = 0;
        bool pre_saw_rollback = false;
        bool pre_has_uncommitted_lock = false;
        bool pre_saw_min_ts_violation = false;
        std::string pre_min_violation_key;
        int64_t pre_min_violation_ts = 0;
        std::optional<pb::store::LockInfo> pre_first_invalid_lock;
        std::unordered_set<std::string> checked_primaries;
        std::vector<std::string> uncommitted_in_region_primaries;
        std::unordered_set<std::string> seen_uncommitted_primaries;

        auto record_pre_min_ts_violation_raw = [&](const std::string &vkey, int64_t min_ts) {
          if (commit_ts > 0 && min_ts > 0 && commit_ts < min_ts && !pre_saw_min_ts_violation) {
            pre_saw_min_ts_violation = true;
            pre_min_violation_key = vkey;
            pre_min_violation_ts = min_ts;
          }
        };

        auto record_pre_min_ts_violation = [&](const pb::store::LockInfo &li) {
          record_pre_min_ts_violation_raw(li.key(), li.min_commit_ts());
        };

        auto integrate_group_summary = [&](const InRegionPrimaryGroupSummary &grp, bool &saw_committed_flag,
                                           int64_t &known_committed_val, bool &saw_rollback_flag) -> butil::Status {
          if (grp.group_saw_committed) {
            if ((saw_committed_flag && known_committed_val != grp.group_committed_ts) || saw_rollback_flag) {
              std::string msg = fmt::format("contradictory transaction resolution across keys for start_ts {} on {}",
                                            start_ts, Helper::StringToHex(grp.group_committed_key));
              return butil::Status(pb::error::Errno::EINTERNAL, msg);
            }
            saw_committed_flag = true;
            known_committed_val = grp.group_committed_ts;
            if (commit_ts > 0 && grp.group_committed_ts != commit_ts) {
              std::string msg = fmt::format(
                  "resolve commit_ts {} conflicts with already committed commit_ts {} for key {}", commit_ts,
                  grp.group_committed_ts, Helper::StringToHex(grp.group_committed_key));
              DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, start_ts: {}, {}", region->Id(),
                                              start_ts, msg);
              return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
            }
          }
          if (grp.group_saw_rollback) {
            if (saw_committed_flag) {
              std::string msg =
                  fmt::format("contradictory transaction resolution (commit vs rollback) for start_ts {}", start_ts);
              return butil::Status(pb::error::Errno::EINTERNAL, msg);
            }
            saw_rollback_flag = true;
            if (commit_ts > 0) {
              std::string msg = fmt::format("cannot commit already rolled back transaction {} for key {}", start_ts,
                                            Helper::StringToHex(grp.group_rollback_key));
              DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, start_ts: {}, {}", region->Id(),
                                              start_ts, msg);
              return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
            }
          }
          return butil::Status::OK();
        };

        auto preflight_check_locks = [&](const std::vector<pb::store::LockInfo> &locks) -> butil::Status {
          for (const auto &li : locks) {
            if (!li.primary_lock().empty() && li.primary_lock() >= region_range.start_key() &&
                li.primary_lock() < region_range.end_key()) {
              bool already_checked = (checked_primaries.find(li.primary_lock()) != checked_primaries.end());
              if (!already_checked) {
                if (checked_primaries.size() < kMaxCachedCheckedPrimaries) {
                  checked_primaries.insert(li.primary_lock());
                }
                InRegionPrimaryGroupSummary pk_summary;
                auto grp_st = InspectInRegionPrimaryAndAsyncGroup(preflight_reader, region->Id(),
                                                                  "BatchResolveLockPreflight", region_range, start_ts,
                                                                  li.primary_lock(),
                                                                  /*verify_pending_put_data=*/(commit_ts > 0),
                                                                  pk_summary);
                if (!grp_st.ok()) {
                  return grp_st;
                }
                auto int_st =
                    integrate_group_summary(pk_summary, pre_saw_committed, pre_known_committed_ts, pre_saw_rollback);
                if (!int_st.ok()) {
                  return int_st;
                }
                if (pk_summary.pk_state == KeyTxnWriteState::kNone) {
                  if (commit_ts > 0) {
                    if (pk_summary.pk_lock.lock_ts() != start_ts && !pk_summary.group_saw_committed) {
                      std::string msg = fmt::format(
                          "cannot commit secondary lock {} when in-region primary {} has neither commit record nor "
                          "matching lock for start_ts {}",
                          Helper::StringToHex(li.key()), Helper::StringToHex(li.primary_lock()), start_ts);
                      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, {}", region->Id(), msg);
                      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
                    }
                    if (pk_summary.pk_lock.lock_ts() == start_ts &&
                        pk_summary.pk_lock.lock_type() == pb::store::Op::Lock) {
                      if (!pre_first_invalid_lock.has_value()) {
                        pre_first_invalid_lock = pk_summary.pk_lock;
                      }
                    } else if (pk_summary.has_pessimistic_secondary_lock) {
                      if (!pre_first_invalid_lock.has_value()) {
                        pre_first_invalid_lock = pk_summary.pessimistic_secondary_lock;
                      }
                    } else if (pk_summary.has_unprewritten_or_foreign_secondary && !pk_summary.group_saw_committed) {
                      std::string msg = fmt::format(
                          "cannot commit async-commit transaction {} because in-region secondary {} lacks matching "
                          "prewrite lock",
                          start_ts, Helper::StringToHex(pk_summary.unprewritten_secondary_key));
                      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, {}", region->Id(), msg);
                      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
                    } else {
                      record_pre_min_ts_violation_raw(pk_summary.max_group_min_commit_ts_key,
                                                      pk_summary.max_group_min_commit_ts);
                      if (pk_summary.pk_lock.lock_ts() == start_ts &&
                          seen_uncommitted_primaries.insert(li.primary_lock()).second) {
                        uncommitted_in_region_primaries.push_back(li.primary_lock());
                      }
                    }
                  } else {
                    if (pk_summary.pk_lock.lock_ts() == start_ts &&
                        pk_summary.pk_lock.lock_type() == pb::store::Op::Lock) {
                      if (!pre_first_invalid_lock.has_value()) {
                        pre_first_invalid_lock = pk_summary.pk_lock;
                      }
                    } else if (!pk_summary.group_saw_committed &&
                               seen_uncommitted_primaries.insert(li.primary_lock()).second) {
                      uncommitted_in_region_primaries.push_back(li.primary_lock());
                    }
                  }
                }
              }
            }
            KeyTxnWriteState li_state = KeyTxnWriteState::kNone;
            int64_t li_committed_ts = 0;
            auto li_st = validate_key_resolution(preflight_reader, li.key(), pre_saw_committed, pre_known_committed_ts,
                                                 pre_saw_rollback, li_state, li_committed_ts);
            if (!li_st.ok()) {
              return li_st;
            }
            if (li_state == KeyTxnWriteState::kNone) {
              pre_has_uncommitted_lock = true;
              if (li.lock_type() == pb::store::Op::Lock ||
                  (li.lock_type() != pb::store::Op::Put && li.lock_type() != pb::store::Op::Delete &&
                   li.lock_type() != pb::store::Op::PutIfAbsent)) {
                if (!pre_first_invalid_lock.has_value()) {
                  pre_first_invalid_lock = li;
                }
                continue;
              }
              record_pre_min_ts_violation(li);
              if (commit_ts > 0 && li.lock_type() == pb::store::Op::Put && li.short_value().empty()) {
                std::string data_val;
                auto data_st = preflight_reader.GetDataValue(mvcc::Codec::EncodeKey(li.key(), start_ts), data_val);
                if (data_st.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
                  DINGO_LOG(ERROR) << fmt::format(
                      "[txn][region({})] BatchResolveLock, pending Put lock lacks data_cf for key {}, start_ts {}",
                      region->Id(), Helper::StringToHex(li.key()), start_ts);
                  return butil::Status(pb::error::Errno::EINTERNAL, "data is illegally not found");
                } else if (!data_st.ok()) {
                  return data_st;
                } else if (data_val.empty()) {
                  DINGO_LOG(ERROR) << fmt::format(
                      "[txn][region({})] BatchResolveLock, pending non-inline Put has empty data_cf for key {}, "
                      "start_ts {}",
                      region->Id(), Helper::StringToHex(li.key()), start_ts);
                  return butil::Status(pb::error::Errno::EINTERNAL, "data value is illegally empty");
                }
              }
            }
          }
          return butil::Status::OK();
        };

        auto pre_st = preflight_check_locks(tmp_lock_infos);
        if (!pre_st.ok()) {
          return pre_st;
        }
        pb::common::Range pre_range = region_range;
        pre_range.set_start_key(end_key + std::string(1, '\0'));
        while (pre_range.start_key() < pre_range.end_key()) {
          auto pre_stream = Stream::New(FLAGS_stream_message_max_limit_size);
          std::vector<pb::store::LockInfo> next_locks;
          bool next_more = false;
          std::string next_end{};
          auto next_ret = ScanLockInfo(pre_stream, raw_engine, start_ts, start_ts + 1, pre_range, 0, next_locks,
                                       next_more, next_end);
          if (!next_ret.ok()) {
            return next_ret;
          }
          if (!next_locks.empty()) {
            pre_st = preflight_check_locks(next_locks);
            if (!pre_st.ok()) {
              return pre_st;
            }
          }
          if (!next_more || next_end.empty()) {
            break;
          }
          pre_range.set_start_key(next_end + std::string(1, '\0'));
        }

        if (commit_ts == 0 && pre_saw_committed && pre_has_uncommitted_lock) {
          std::string msg = fmt::format(
              "cannot rollback transaction {} because commit record already exists at commit_ts {}", start_ts,
              pre_known_committed_ts);
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, {}", region->Id(), msg);
          return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
        }
        if (pre_saw_min_ts_violation) {
          if (pre_saw_committed) {
            std::string msg = fmt::format(
                "inconsistent transaction state: committed_ts {} / resolve commit_ts {} < lock min_commit_ts {} for "
                "key {}",
                pre_known_committed_ts, commit_ts, pre_min_violation_ts, Helper::StringToHex(pre_min_violation_key));
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, start_ts: {}, {}", region->Id(),
                                            start_ts, msg);
            return butil::Status(pb::error::Errno::EINTERNAL, msg);
          }
          auto *expired = txn_result->mutable_commit_ts_expired();
          expired->set_start_ts(start_ts);
          expired->set_attempted_commit_ts(commit_ts);
          expired->set_key(pre_min_violation_key);
          expired->set_min_commit_ts(pre_min_violation_ts);
          std::string msg = fmt::format("resolve commit_ts {} < pushed min_commit_ts {} for key {}", commit_ts,
                                        pre_min_violation_ts, Helper::StringToHex(pre_min_violation_key));
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, start_ts: {}, {}", region->Id(),
                                          start_ts, msg);
          return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
        }
        if (pre_first_invalid_lock.has_value()) {
          *txn_result->mutable_locked() = *pre_first_invalid_lock;
          return butil::Status::OK();
        }

        // Persist any unresolved in-region primary decision (for BOTH commit_ts > 0 and commit_ts == 0) BEFORE
        // modifying Page 1 secondaries so a mid-pagination write failure on Page 2+ can never leave resolved
        // secondaries alongside an unresolved primary that could later take the opposite decision.
        if (!uncommitted_in_region_primaries.empty()) {
          std::unordered_set<std::string> page1_key_set;
          page1_key_set.reserve(tmp_lock_infos.size());
          for (const auto &p1_li : tmp_lock_infos) {
            page1_key_set.insert(p1_li.key());
          }
          std::sort(uncommitted_in_region_primaries.begin(), uncommitted_in_region_primaries.end());
          for (const auto &pk : uncommitted_in_region_primaries) {
            if (page1_key_set.find(pk) != page1_key_set.end()) {
              continue;
            }
            std::unique_ptr<LatchContext> pk_latch_ctx;
            auto pk_latch_st =
                ServiceHelper::AcquireLatchesWithInRegionPrimaries(raw_engine, region, {pk}, pk_latch_ctx);
            if (!pk_latch_st.ok()) {
              return pk_latch_st;
            }
            DEFER(if (pk_latch_ctx != nullptr) ServiceHelper::LatchesRelease(*pk_latch_ctx));

            TxnReader pk_reader(raw_engine);
            auto pk_init_st = pk_reader.Init();
            if (!pk_init_st.ok()) {
              return butil::Status(pb::error::Errno::EINTERNAL, "init primary pre-persist txn_reader failed");
            }
            InRegionPrimaryGroupSummary pk_summary;
            auto grp_st =
                InspectInRegionPrimaryAndAsyncGroup(pk_reader, region->Id(), "BatchResolveLockPrimaryPersist",
                                                    region_range, start_ts, pk,
                                                    /*verify_pending_put_data=*/(commit_ts > 0), pk_summary);
            if (!grp_st.ok()) {
              return grp_st;
            }
            auto int_st =
                integrate_group_summary(pk_summary, txn_saw_committed, txn_known_committed_ts, txn_saw_rollback);
            if (!int_st.ok()) {
              return int_st;
            }

            if (commit_ts > 0) {
              if (pk_summary.pk_state == KeyTxnWriteState::kCommittedIntact) {
                if (pk_summary.pk_lock.lock_ts() == start_ts) {
                  std::vector<std::string> empty_vec;
                  auto clean_st =
                      DoRollbackWithOrphanCleanup(raw_engine, raft_engine, ctx, empty_vec, empty_vec, empty_vec, {pk},
                                                  start_ts);
                  if (!clean_st.ok()) {
                    return clean_st;
                  }
                }
                continue;
              }
              if (pk_summary.pk_lock.lock_ts() != start_ts) {
                std::string msg = fmt::format(
                    "in-region primary {} lost matching lock before BatchResolveLock primary commit for start_ts {}",
                    Helper::StringToHex(pk), start_ts);
                return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
              }
              if (pk_summary.pk_lock.lock_type() == pb::store::Op::Lock ||
                  (pk_summary.pk_lock.lock_type() != pb::store::Op::Put &&
                   pk_summary.pk_lock.lock_type() != pb::store::Op::Delete &&
                   pk_summary.pk_lock.lock_type() != pb::store::Op::PutIfAbsent)) {
                *txn_result->mutable_locked() = pk_summary.pk_lock;
                return butil::Status::OK();
              }
              if (pk_summary.has_pessimistic_secondary_lock) {
                *txn_result->mutable_locked() = pk_summary.pessimistic_secondary_lock;
                return butil::Status::OK();
              }
              if (pk_summary.has_unprewritten_or_foreign_secondary && !pk_summary.group_saw_committed) {
                std::string msg = fmt::format(
                    "cannot commit async-commit transaction {} because in-region secondary {} lacks matching lock",
                    start_ts, Helper::StringToHex(pk_summary.unprewritten_secondary_key));
                return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
              }
              if (pk_summary.max_group_min_commit_ts > 0 && commit_ts < pk_summary.max_group_min_commit_ts) {
                if (txn_saw_committed) {
                  return butil::Status(pb::error::Errno::EINTERNAL,
                                       "inconsistent committed_ts < async group min_commit_ts");
                }
                auto *expired = txn_result->mutable_commit_ts_expired();
                expired->set_start_ts(start_ts);
                expired->set_attempted_commit_ts(commit_ts);
                expired->set_key(pk_summary.max_group_min_commit_ts_key);
                expired->set_min_commit_ts(pk_summary.max_group_min_commit_ts);
                return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS,
                                     "resolve commit_ts < async group min_commit_ts");
              }
              auto pend_st = validate_pending_commit_lock(pk_reader, pk_summary.pk_lock, txn_saw_committed,
                                                          txn_known_committed_ts);
              if (!pend_st.ok()) {
                return pend_st;
              }
              auto commit_pk_st =
                  DoTxnCommit(raw_engine, raft_engine, ctx, region, {pk_summary.pk_lock}, start_ts, commit_ts);
              if (!commit_pk_st.ok()) {
                return commit_pk_st;
              }
              txn_saw_committed = true;
              txn_known_committed_ts = commit_ts;
            } else {
              if (txn_saw_committed) {
                std::string msg = fmt::format(
                    "cannot rollback transaction {} because commit record already exists at commit_ts {}", start_ts,
                    txn_known_committed_ts);
                DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, {}", region->Id(), msg);
                return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
              }
              if (pk_summary.pk_state == KeyTxnWriteState::kRolledBack) {
                if (pk_summary.pk_lock.lock_ts() == start_ts) {
                  std::vector<std::string> with_data;
                  std::vector<std::string> without_data;
                  std::vector<std::string> miss_lock;
                  std::vector<std::string> orphan_dels;
                  if (pk_summary.pk_lock.lock_type() == pb::store::Op::Put &&
                      pk_summary.pk_lock.short_value().empty()) {
                    with_data.push_back(pk);
                  } else {
                    orphan_dels.push_back(pk);
                  }
                  auto clean_st = DoRollbackWithOrphanCleanup(raw_engine, raft_engine, ctx, with_data, without_data,
                                                              miss_lock, orphan_dels, start_ts);
                  if (!clean_st.ok()) {
                    return clean_st;
                  }
                }
                txn_saw_rollback = true;
                continue;
              }
              std::vector<std::string> pk_with_data;
              std::vector<std::string> pk_without_data;
              std::vector<std::string> pk_miss_lock;
              std::vector<std::string> pk_orphan_dels;
              if (pk_summary.pk_lock.lock_ts() == start_ts) {
                if (pk_summary.pk_lock.lock_type() == pb::store::Op::Lock ||
                    (pk_summary.pk_lock.lock_type() != pb::store::Op::Put &&
                     pk_summary.pk_lock.lock_type() != pb::store::Op::Delete &&
                     pk_summary.pk_lock.lock_type() != pb::store::Op::PutIfAbsent)) {
                  *txn_result->mutable_locked() = pk_summary.pk_lock;
                  return butil::Status::OK();
                }
                if (pk_summary.pk_lock.short_value().empty()) {
                  pk_with_data.push_back(pk);
                } else {
                  pk_without_data.push_back(pk);
                }
              } else {
                pk_miss_lock.push_back(pk);
              }
              auto rb_pk_st = DoRollbackWithOrphanCleanup(raw_engine, raft_engine, ctx, pk_with_data, pk_without_data,
                                                          pk_miss_lock, pk_orphan_dels, start_ts);
              if (!rb_pk_st.ok()) {
                return rb_pk_st;
              }
              txn_saw_rollback = true;
            }
          }
        }
      } else {
        preflight_done = true;
      }

      std::vector<std::string> candidate_keys;
      candidate_keys.reserve(tmp_lock_infos.size());
      for (const auto &lock_info : tmp_lock_infos) {
        candidate_keys.push_back(lock_info.key());
      }

      {
        // Acquire per-page key latches (and dynamically verified in-region primary latches) before re-reading state.
        std::unique_ptr<LatchContext> latch_ctx;
        auto latch_st =
            ServiceHelper::AcquireLatchesWithInRegionPrimaries(raw_engine, region, candidate_keys, latch_ctx);
        if (!latch_st.ok()) {
          return latch_st;
        }
        DEFER(if (latch_ctx != nullptr) ServiceHelper::LatchesRelease(*latch_ctx));

        TxnReader txn_reader(raw_engine);
        auto ret_init = txn_reader.Init();
        if (!ret_init.ok()) {
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock,", region->Id())
                           << ", init txn_reader failed, start_ts: " << start_ts << ", status: " << ret_init.error_str();
          return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
        }

        std::unordered_set<std::string> page_checked_primaries;
        for (const auto &key : candidate_keys) {
          pb::store::LockInfo lock_info;
          auto lock_ret = txn_reader.GetLockInfo(key, lock_info);
          if (!lock_ret.ok()) {
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock,", region->Id())
                             << ", get lock info failed, key: " << Helper::StringToHex(key)
                             << ", start_ts: " << start_ts << ", status: " << lock_ret.error_str();
            return lock_ret;
          }

          if (lock_info.lock_ts() == start_ts && !lock_info.primary_lock().empty() &&
              lock_info.primary_lock() >= region_range.start_key() &&
              lock_info.primary_lock() < region_range.end_key() &&
              page_checked_primaries.insert(lock_info.primary_lock()).second) {
            InRegionPrimaryGroupSummary pk_summary;
            auto grp_st =
                InspectInRegionPrimaryAndAsyncGroup(txn_reader, region->Id(), "BatchResolveLockPageCheck", region_range,
                                                    start_ts, lock_info.primary_lock(),
                                                    /*verify_pending_put_data=*/(commit_ts > 0), pk_summary);
            if (!grp_st.ok()) {
              return grp_st;
            }
            if (pk_summary.group_saw_committed) {
              if ((txn_saw_committed && txn_known_committed_ts != pk_summary.group_committed_ts) || txn_saw_rollback) {
                return butil::Status(pb::error::Errno::EINTERNAL,
                                     "contradictory transaction resolution across async group in BatchResolveLock");
              }
              txn_saw_committed = true;
              txn_known_committed_ts = pk_summary.group_committed_ts;
              if (commit_ts > 0 && pk_summary.group_committed_ts != commit_ts) {
                std::string msg = fmt::format(
                    "resolve commit_ts {} conflicts with already committed commit_ts {} for key {}", commit_ts,
                    pk_summary.group_committed_ts, Helper::StringToHex(pk_summary.group_committed_key));
                DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, start_ts: {}, {}", region->Id(),
                                                start_ts, msg);
                return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
              }
            }
            if (pk_summary.group_saw_rollback) {
              if (txn_saw_committed) {
                return butil::Status(pb::error::Errno::EINTERNAL,
                                     "contradictory transaction resolution (commit vs rollback) in BatchResolveLock");
              }
              txn_saw_rollback = true;
              if (commit_ts > 0) {
                std::string msg = fmt::format("cannot commit already rolled back transaction {} for key {}", start_ts,
                                              Helper::StringToHex(pk_summary.group_rollback_key));
                DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, start_ts: {}, {}", region->Id(),
                                                start_ts, msg);
                return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
              }
            }
            if (commit_ts > 0 && pk_summary.pk_state == KeyTxnWriteState::kNone) {
              if (pk_summary.pk_lock.lock_ts() != start_ts && !pk_summary.group_saw_committed) {
                std::string msg = fmt::format(
                    "cannot commit secondary lock {} when in-region primary {} has neither commit record nor matching "
                    "lock for start_ts {}",
                    Helper::StringToHex(key), Helper::StringToHex(lock_info.primary_lock()), start_ts);
                DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, {}", region->Id(), msg);
                return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
              }
              if (pk_summary.pk_lock.lock_ts() == start_ts && pk_summary.pk_lock.lock_type() == pb::store::Op::Lock) {
                *txn_result->mutable_locked() = pk_summary.pk_lock;
                return butil::Status::OK();
              }
              if (pk_summary.has_pessimistic_secondary_lock) {
                *txn_result->mutable_locked() = pk_summary.pessimistic_secondary_lock;
                return butil::Status::OK();
              }
              if (pk_summary.has_unprewritten_or_foreign_secondary && !pk_summary.group_saw_committed) {
                std::string msg = fmt::format(
                    "cannot commit async-commit transaction {} because in-region secondary {} lacks matching lock",
                    start_ts, Helper::StringToHex(pk_summary.unprewritten_secondary_key));
                DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, {}", region->Id(), msg);
                return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
              }
              if (pk_summary.max_group_min_commit_ts > 0 && commit_ts < pk_summary.max_group_min_commit_ts) {
                if (txn_saw_committed) {
                  return butil::Status(pb::error::Errno::EINTERNAL,
                                       "inconsistent committed_ts < async group min_commit_ts");
                }
                auto *expired = txn_result->mutable_commit_ts_expired();
                expired->set_start_ts(start_ts);
                expired->set_attempted_commit_ts(commit_ts);
                expired->set_key(pk_summary.max_group_min_commit_ts_key);
                expired->set_min_commit_ts(pk_summary.max_group_min_commit_ts);
                std::string msg = fmt::format("resolve commit_ts {} < pushed min_commit_ts {} for key {}", commit_ts,
                                              pk_summary.max_group_min_commit_ts,
                                              Helper::StringToHex(pk_summary.max_group_min_commit_ts_key));
                return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
              }
            }
          }

          KeyTxnWriteState key_state = KeyTxnWriteState::kNone;
          int64_t committed_ts = 0;
          auto val_st = validate_key_resolution(txn_reader, key, txn_saw_committed, txn_known_committed_ts,
                                                txn_saw_rollback, key_state, committed_ts);
          if (!val_st.ok()) {
            return val_st;
          }

          if (key_state == KeyTxnWriteState::kCommittedIntact) {
            if (lock_info.lock_ts() == start_ts) {
              keys_to_delete_orphan_lock.push_back(key);
            }
            continue;
          }

          if (key_state == KeyTxnWriteState::kRolledBack) {
            if (lock_info.lock_ts() == start_ts) {
              if (lock_info.lock_type() == pb::store::Op::Put && lock_info.short_value().empty()) {
                keys_to_rollback_with_data.push_back(key);
              } else {
                keys_to_delete_orphan_lock.push_back(key);
              }
            }
            continue;
          }

          if (lock_info.primary_lock().empty() || lock_info.lock_ts() != start_ts) {
            continue;
          }

          // if the lock is a pessimistic lock, can't do resolvelock
          if (lock_info.lock_type() == pb::store::Op::Lock) {
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock,", region->Id())
                             << ", pessimistic lock, can't do resolvelock, key: " << Helper::StringToHex(lock_info.key())
                             << ", start_ts: " << start_ts << ", lock_info: " << lock_info.ShortDebugString();
            *txn_result->mutable_locked() = lock_info;
            return butil::Status::OK();
          } else if (lock_info.lock_type() != pb::store::Op::Put && lock_info.lock_type() != pb::store::Op::Delete &&
                     lock_info.lock_type() != pb::store::Op::PutIfAbsent) {
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock,", region->Id())
                             << ", invalid lock_type, key: " << Helper::StringToHex(lock_info.key())
                             << ", start_ts: " << start_ts << ", lock_info: " << lock_info.ShortDebugString();
            *txn_result->mutable_locked() = lock_info;
            return butil::Status::OK();
          }

          // prepare to do rollback or commit
          if (commit_ts > 0) {
            auto pend_st = validate_pending_commit_lock(txn_reader, lock_info, txn_saw_committed, txn_known_committed_ts);
            if (!pend_st.ok()) {
              return pend_st;
            }
            lock_infos_to_commit.push_back(lock_info);
          } else {
            if (lock_info.short_value().empty()) {
              keys_to_rollback_with_data.push_back(key);
            } else {
              keys_to_rollback_without_data.push_back(key);
            }
          }
        }

        if (commit_ts == 0 && txn_saw_committed &&
            (!keys_to_rollback_with_data.empty() || !keys_to_rollback_without_data.empty() ||
             !keys_miss_lock_to_rollback.empty())) {
          std::string msg = fmt::format(
              "cannot rollback transaction {} because commit record already exists at commit_ts {}", start_ts,
              txn_known_committed_ts);
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, {}", region->Id(), msg);
          return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
        }

        if (!lock_infos_to_commit.empty()) {
          auto ret = DoTxnCommit(raw_engine, raft_engine, ctx, region, lock_infos_to_commit, start_ts, commit_ts);
          if (!ret.ok()) {
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, ", region->Id())
                             << ", do txn commit failed, start_ts: " << start_ts << ", status: " << ret.error_str();
            return ret;
          }
        }

        if (!keys_to_rollback_with_data.empty() || !keys_to_rollback_without_data.empty() ||
            !keys_to_delete_orphan_lock.empty()) {
          for (auto const &key : keys_to_rollback_with_data) {
            DINGO_LOG(INFO) << fmt::format("[txn][region({})] BatchResolveLock, ", region->Id())
                            << "key:" << Helper::StringToHex(key) << ", do rollback with data, start_ts: " << start_ts;
          }
          for (auto const &key : keys_to_rollback_without_data) {
            DINGO_LOG(INFO) << fmt::format("[txn][region({})] BatchResolveLock, ", region->Id())
                            << "key:" << Helper::StringToHex(key)
                            << ", do rollback without data, start_ts: " << start_ts;
          }
          auto ret = DoRollbackWithOrphanCleanup(raw_engine, raft_engine, ctx, keys_to_rollback_with_data,
                                                 keys_to_rollback_without_data, keys_miss_lock_to_rollback,
                                                 keys_to_delete_orphan_lock, start_ts);
          if (!ret.ok()) {
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] BatchResolveLock, ", region->Id())
                             << ", rollback failed, start_ts: " << start_ts << ", status: " << ret.error_str();
            return ret;
          }
        }
      }

      if (!has_more || end_key.empty()) {
        break;
      }
      scan_range.set_start_key(end_key + std::string(1, '\0'));
    }
  }
  return butil::Status::OK();
}

butil::Status TxnEngineHelper::ResolveLock(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                           std::shared_ptr<Context> ctx, int64_t start_ts, int64_t commit_ts,
                                           const std::vector<std::string> &keys,
                                           const std::map<int64_t, int64_t> &txn_infos) {
  BvarLatencyGuard bvar_guard(&g_txn_resolve_lock_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] ResolveLock, start_ts: {}", ctx->RegionId(), start_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", commit_ts: " << commit_ts
      << ", keys_size: " << keys.size();

  if (BAIDU_UNLIKELY(keys.size() > FLAGS_max_resolve_count)) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock, start_ts: {}", ctx->RegionId(), start_ts)
                     << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", commit_ts: " << commit_ts
                     << ", keys_size: " << keys.size() << ", keys.size() > FLAGS_max_resolve_count";
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "resolve keys.size() > FLAGS_max_resolve_count");
  }

  auto region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock", region->Id())
                     << ", region is not found, region_id: " << ctx->RegionId();
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
  }

  // if commit_ts = 0, do rollback else do commit
  // scan lock_cf to search if transaction with start_ts is exists, if exists, do rollback or commit
  // if not exists, do nothing
  // create reader and writer
  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock", region->Id())
                     << ", init txn_reader failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  std::vector<pb::common::KeyValue> kv_puts_write;
  std::vector<std::string> kv_deletes_lock;

  auto *response = dynamic_cast<pb::store::TxnResolveLockResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock, start_ts: {}", region->Id(), start_ts)
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *error = response->mutable_error();
  auto *txn_result = response->mutable_txn_result();

  std::vector<pb::store::LockInfo> lock_infos_to_commit;
  std::vector<std::string> keys_to_rollback_with_data;
  std::vector<std::string> keys_to_rollback_without_data;
  std::vector<std::string> keys_miss_lock_to_rollback;
  std::vector<std::string> keys_to_delete_orphan_lock;

  // if keys is not empty, we only do resolve lock for these keys
  if (!keys.empty()) {
    if (commit_ts < 0) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock", region->Id())
                       << ", commit_ts < 0, region_id: " << ctx->RegionId() << ", start_ts: " << start_ts
                       << ", commit_ts: " << commit_ts;
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "commit_ts < 0");
    }

    if (commit_ts > 0 && commit_ts <= start_ts) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock", region->Id())
                       << ", commit_ts <= start_ts, region_id: " << ctx->RegionId() << ", start_ts: " << start_ts
                       << ", commit_ts: " << commit_ts;
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "commit_ts <= start_ts");
    }

    // Canonicalize explicit keys into sorted deduplicated order so any permutation of keys produces
    // identical validation results, error/TxnResultInfo reporting, and column-family state.
    std::vector<std::string> sorted_keys = keys;
    std::sort(sorted_keys.begin(), sorted_keys.end());
    sorted_keys.erase(std::unique(sorted_keys.begin(), sorted_keys.end()), sorted_keys.end());

    const pb::common::Range region_range = region->Range(false);
    const std::unordered_set<std::string> resolve_key_set(sorted_keys.begin(), sorted_keys.end());
    bool saw_committed_evidence = false;
    int64_t known_committed_ts = 0;
    bool saw_rollback_evidence = false;

    std::unordered_map<std::string, InRegionPrimaryGroupSummary> cached_primaries;
    std::set<std::string> extra_missing_lock_primaries;

    auto record_and_validate_state = [&](const std::string &check_key, KeyTxnWriteState st_kind,
                                         int64_t committed_ts) -> butil::Status {
      if (st_kind == KeyTxnWriteState::kCommittedIntact) {
        if ((saw_committed_evidence && known_committed_ts != committed_ts) || saw_rollback_evidence) {
          std::string msg = fmt::format("contradictory transaction resolution across keys for start_ts {} on key {}",
                                        start_ts, Helper::StringToHex(check_key));
          error->set_errcode(pb::error::Errno::EINTERNAL);
          error->set_errmsg(msg);
          return butil::Status(pb::error::Errno::EINTERNAL, msg);
        }
        saw_committed_evidence = true;
        known_committed_ts = committed_ts;
        if (commit_ts > 0 && committed_ts != commit_ts) {
          std::string msg = fmt::format("resolve commit_ts {} conflicts with already committed commit_ts {} for key {}",
                                        commit_ts, committed_ts, Helper::StringToHex(check_key));
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock, start_ts: {}, {}", region->Id(), start_ts,
                                          msg);
          error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
          error->set_errmsg(msg);
          return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
        }
      } else if (st_kind == KeyTxnWriteState::kRolledBack) {
        if (saw_committed_evidence) {
          std::string msg = fmt::format("contradictory transaction resolution (commit vs rollback) for start_ts {}",
                                        start_ts);
          error->set_errcode(pb::error::Errno::EINTERNAL);
          error->set_errmsg(msg);
          return butil::Status(pb::error::Errno::EINTERNAL, msg);
        }
        saw_rollback_evidence = true;
        if (commit_ts > 0) {
          std::string msg = fmt::format("cannot commit already rolled back transaction {} for key {}", start_ts,
                                        Helper::StringToHex(check_key));
          DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock, start_ts: {}, {}", region->Id(), start_ts,
                                          msg);
          error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
          error->set_errmsg(msg);
          return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
        }
      }
      return butil::Status::OK();
    };

    auto check_explicit_min_commit_ts_raw = [&](const std::string &mkey, int64_t min_ts) -> butil::Status {
      if (commit_ts > 0 && min_ts > 0 && commit_ts < min_ts) {
        if (saw_committed_evidence) {
          std::string msg = fmt::format(
              "inconsistent transaction state: committed_ts {} / resolve commit_ts {} < lock min_commit_ts {} for key {}",
              known_committed_ts, commit_ts, min_ts, Helper::StringToHex(mkey));
          error->set_errcode(pb::error::Errno::EINTERNAL);
          error->set_errmsg(msg);
          return butil::Status(pb::error::Errno::EINTERNAL, msg);
        }
        auto *expired = txn_result->mutable_commit_ts_expired();
        expired->set_start_ts(start_ts);
        expired->set_attempted_commit_ts(commit_ts);
        expired->set_key(mkey);
        expired->set_min_commit_ts(min_ts);
        std::string msg = fmt::format("resolve commit_ts {} < pushed min_commit_ts {} for key {}", commit_ts, min_ts,
                                      Helper::StringToHex(mkey));
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock, start_ts: {}, {}", region->Id(), start_ts, msg);
        error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
        error->set_errmsg(msg);
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
      }
      return butil::Status::OK();
    };

    auto check_explicit_min_commit_ts = [&](const pb::store::LockInfo &li) -> butil::Status {
      return check_explicit_min_commit_ts_raw(li.key(), li.min_commit_ts());
    };

    for (const auto &key : sorted_keys) {
      pb::store::LockInfo lock_info;
      auto ret = txn_reader.GetLockInfo(key, lock_info);
      if (!ret.ok()) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock", region->Id())
                         << ", get lock info failed, key: " << Helper::StringToHex(key) << ", start_ts: " << start_ts
                         << ", status: " << ret.error_str();
        error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
        error->set_errmsg(ret.error_str());
        return ret;
      }

      // Inspect write_cf state for every explicit key (even if unlocked or locked by another transaction)
      // so conflicting commit_ts or prior rollback is caught before committing remaining keys.
      KeyTxnWriteState key_state = KeyTxnWriteState::kNone;
      int64_t committed_ts = 0;
      auto state_st = InspectKeyTxnWriteState(txn_reader, region->Id(), "ResolveLock", start_ts, key, key_state,
                                              nullptr, &committed_ts);
      if (!state_st.ok()) {
        error->set_errcode(static_cast<pb::error::Errno>(state_st.error_code()));
        error->set_errmsg(state_st.error_str());
        return state_st;
      }
      auto res_st = record_and_validate_state(key, key_state, committed_ts);
      if (!res_st.ok()) {
        return res_st;
      }

      // Cache in-region primary & async-commit group resolution once per distinct primary (for BOTH commit and
      // rollback), then enforce per-key protocol rules outside the cache-fill branch.
      if (lock_info.lock_ts() == start_ts && !lock_info.primary_lock().empty() &&
          lock_info.primary_lock() >= region_range.start_key() && lock_info.primary_lock() < region_range.end_key()) {
        auto [pk_it, inserted] = cached_primaries.try_emplace(lock_info.primary_lock());
        auto &pk_entry = pk_it->second;
        if (inserted) {
          auto grp_st =
              InspectInRegionPrimaryAndAsyncGroup(txn_reader, region->Id(), "ResolveLockPrimaryCheck", region_range,
                                                  start_ts, lock_info.primary_lock(),
                                                  /*verify_pending_put_data=*/(commit_ts > 0), pk_entry);
          if (!grp_st.ok()) {
            error->set_errcode(static_cast<pb::error::Errno>(grp_st.error_code()));
            error->set_errmsg(grp_st.error_str());
            return grp_st;
          }
          if (pk_entry.group_saw_committed) {
            auto grp_res_st = record_and_validate_state(pk_entry.group_committed_key,
                                                        KeyTxnWriteState::kCommittedIntact, pk_entry.group_committed_ts);
            if (!grp_res_st.ok()) {
              return grp_res_st;
            }
          }
          if (pk_entry.group_saw_rollback) {
            auto grp_rb_st =
                record_and_validate_state(pk_entry.group_rollback_key, KeyTxnWriteState::kRolledBack, 0);
            if (!grp_rb_st.ok()) {
              return grp_rb_st;
            }
          }
        }

        if (commit_ts > 0 && pk_entry.pk_state == KeyTxnWriteState::kNone) {
          if (pk_entry.pk_lock.lock_ts() != start_ts && !pk_entry.group_saw_committed) {
            std::string msg = fmt::format(
                "cannot commit-resolve secondary key {} when in-region primary {} has neither commit record nor "
                "matching lock for start_ts {}",
                Helper::StringToHex(key), Helper::StringToHex(lock_info.primary_lock()), start_ts);
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock, {}", region->Id(), msg);
            error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
            error->set_errmsg(msg);
            return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
          }
          if (pk_entry.pk_lock.lock_ts() == start_ts && pk_entry.pk_lock.lock_type() == pb::store::Op::Lock) {
            *txn_result->mutable_locked() = pk_entry.pk_lock;
            return butil::Status::OK();
          }
          if (pk_entry.has_pessimistic_secondary_lock) {
            *txn_result->mutable_locked() = pk_entry.pessimistic_secondary_lock;
            return butil::Status::OK();
          }
          if (pk_entry.has_unprewritten_or_foreign_secondary && !pk_entry.group_saw_committed) {
            std::string msg = fmt::format(
                "cannot commit-resolve async-commit transaction {} because in-region secondary {} lacks matching lock",
                start_ts, Helper::StringToHex(pk_entry.unprewritten_secondary_key));
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock, {}", region->Id(), msg);
            error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
            error->set_errmsg(msg);
            return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
          }
          auto min_st = check_explicit_min_commit_ts_raw(pk_entry.max_group_min_commit_ts_key,
                                                         pk_entry.max_group_min_commit_ts);
          if (!min_st.ok()) {
            return min_st;
          }
          if (resolve_key_set.find(lock_info.primary_lock()) == resolve_key_set.end() &&
              !pk_entry.group_saw_committed) {
            const bool is_listed_async_secondary =
                (pk_entry.listed_secondaries.find(key) != pk_entry.listed_secondaries.end());
            if (!pk_entry.pk_lock.use_async_commit() || !lock_info.use_async_commit() || !is_listed_async_secondary ||
                pk_entry.has_in_region_2pc_fallback_secondary) {
              std::string msg = fmt::format(
                  "cannot commit-resolve secondary key {} while in-region primary {} is uncommitted and omitted from "
                  "keys (pk_async={}, key_async={}, listed={}, fallback_sec={}) for start_ts {}",
                  Helper::StringToHex(key), Helper::StringToHex(lock_info.primary_lock()),
                  pk_entry.pk_lock.use_async_commit(), lock_info.use_async_commit(), is_listed_async_secondary,
                  Helper::StringToHex(pk_entry.fallback_secondary_key), start_ts);
              DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock, {}", region->Id(), msg);
              error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
              error->set_errmsg(msg);
              return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
            }
          }
        } else if (commit_ts == 0 && key_state == KeyTxnWriteState::kNone &&
                   lock_info.lock_type() != pb::store::Op::Lock && lock_info.primary_lock() != key &&
                   !pk_entry.group_saw_committed && pk_entry.pk_state == KeyTxnWriteState::kNone &&
                   resolve_key_set.find(lock_info.primary_lock()) == resolve_key_set.end()) {
          if (pk_entry.pk_lock.lock_ts() == start_ts) {
            std::string msg = fmt::format(
                "cannot rollback-resolve secondary key {} while in-region primary {} is uncommitted and omitted from "
                "keys for start_ts {}",
                Helper::StringToHex(key), Helper::StringToHex(lock_info.primary_lock()), start_ts);
            DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock, {}", region->Id(), msg);
            error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
            error->set_errmsg(msg);
            return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
          }
          extra_missing_lock_primaries.insert(lock_info.primary_lock());
        }
      }

      if (key_state == KeyTxnWriteState::kCommittedIntact) {
        if (lock_info.lock_ts() == start_ts) {
          keys_to_delete_orphan_lock.push_back(key);
        }
        continue;
      }

      if (key_state == KeyTxnWriteState::kRolledBack) {
        if (lock_info.lock_ts() == start_ts) {
          if (lock_info.lock_type() == pb::store::Op::Put && lock_info.short_value().empty()) {
            keys_to_rollback_with_data.push_back(key);
          } else {
            keys_to_delete_orphan_lock.push_back(key);
          }
        }
        continue;
      }

      // if lock is not exist, nothing to do
      if (lock_info.primary_lock().empty()) {
        DINGO_LOG(WARNING) << fmt::format("[txn][region({})] ResolveLock", region->Id())
                           << ", txn_not_found with lock_info empty, key: " << Helper::StringToHex(key)
                           << ", start_ts: " << start_ts;
        continue;
      }

      if (lock_info.lock_ts() != start_ts) {
        DINGO_LOG(WARNING) << fmt::format("[txn][region({})] ResolveLock", region->Id())
                           << ", txn_not_found with lock_info.lock_ts not equal to start_ts, key: "
                           << Helper::StringToHex(key) << ", start_ts: " << start_ts
                           << ", lock_info: " << lock_info.ShortDebugString();
        continue;
      }

      // if the lock is a pessimistic lock, can't do resolvelock
      if (lock_info.lock_type() == pb::store::Op::Lock) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock,", region->Id())
                         << ", pessimistic lock, can't do resolvelock, key: " << Helper::StringToHex(key)
                         << ", start_ts: " << start_ts << ", lock_info: " << lock_info.ShortDebugString();
        *txn_result->mutable_locked() = lock_info;
        return butil::Status::OK();
      } else if (lock_info.lock_type() != pb::store::Op::Put && lock_info.lock_type() != pb::store::Op::Delete &&
                 lock_info.lock_type() != pb::store::Op::PutIfAbsent) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock,", region->Id())
                         << ", invalid lock_type, key: " << lock_info.key() << ", start_ts: " << start_ts
                         << ", lock_info: " << lock_info.ShortDebugString();
        *txn_result->mutable_locked() = lock_info;
        return butil::Status::OK();
      }

      // prepare to do rollback or commit
      if (commit_ts > 0) {
        auto min_st = check_explicit_min_commit_ts(lock_info);
        if (!min_st.ok()) {
          return min_st;
        }
        if (lock_info.lock_type() == pb::store::Op::Put && lock_info.short_value().empty()) {
          std::string data_val;
          auto data_st = txn_reader.GetDataValue(mvcc::Codec::EncodeKey(key, start_ts), data_val);
          if (data_st.error_code() == pb::error::Errno::EKEY_NOT_FOUND) {
            error->set_errcode(pb::error::Errno::EINTERNAL);
            error->set_errmsg("data is illegally not found");
            return butil::Status(pb::error::Errno::EINTERNAL, "data is illegally not found");
          } else if (!data_st.ok()) {
            error->set_errcode(static_cast<pb::error::Errno>(data_st.error_code()));
            error->set_errmsg(data_st.error_str());
            return data_st;
          } else if (data_val.empty()) {
            error->set_errcode(pb::error::Errno::EINTERNAL);
            error->set_errmsg("data value is illegally empty");
            return butil::Status(pb::error::Errno::EINTERNAL, "data value is illegally empty");
          }
        }
        lock_infos_to_commit.push_back(lock_info);
      } else {
        // do rollback
        if (lock_info.short_value().empty()) {
          keys_to_rollback_with_data.push_back(key);
        } else {
          keys_to_rollback_without_data.push_back(key);
        }
      }
    }

    if (commit_ts == 0 && saw_committed_evidence &&
        (!keys_to_rollback_with_data.empty() || !keys_to_rollback_without_data.empty() ||
         !keys_miss_lock_to_rollback.empty())) {
      std::string msg = fmt::format(
          "cannot rollback transaction {} because commit record already exists at commit_ts {}", start_ts,
          known_committed_ts);
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock, {}", region->Id(), msg);
      error->set_errcode(pb::error::Errno::EILLEGAL_PARAMTETERS);
      error->set_errmsg(msg);
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
    }
    if (commit_ts == 0 && !saw_committed_evidence) {
      for (const auto &pk : extra_missing_lock_primaries) {
        keys_miss_lock_to_rollback.push_back(pk);
      }
    }
  }
  // scan for keys to rollback
  else {
    for (const auto &[start_ts, commit_ts] : txn_infos) {
      if (commit_ts < 0) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock", region->Id())
                         << ", commit_ts < 0, region_id: " << ctx->RegionId() << ", start_ts: " << start_ts
                         << ", commit_ts: " << commit_ts;
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "commit_ts < 0");
      }

      if (commit_ts > 0 && commit_ts <= start_ts) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock", region->Id())
                         << ", commit_ts <= start_ts, region_id: " << ctx->RegionId() << ", start_ts: " << start_ts
                         << ", commit_ts: " << commit_ts;
        return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "commit_ts <= start_ts");
      }
    }
    return BatchResolveLock(raw_engine, raft_engine, ctx, region, txn_infos, txn_result);

  }  // end scan lock

  if (!lock_infos_to_commit.empty()) {
    auto ret = DoTxnCommit(raw_engine, raft_engine, ctx, region, lock_infos_to_commit, start_ts, commit_ts);
    if (!ret.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock, ", region->Id())
                       << ", do txn commit failed, start_ts: " << start_ts << ", status: " << ret.error_str();
      return ret;
    }
  }

  if (!keys_to_rollback_with_data.empty() || !keys_to_rollback_without_data.empty() ||
      !keys_miss_lock_to_rollback.empty() || !keys_to_delete_orphan_lock.empty()) {
    for (auto const &key : keys_to_rollback_with_data) {
      DINGO_LOG(INFO) << fmt::format("[txn][region({})] ResolveLock, ", region->Id())
                      << "key:" << Helper::StringToHex(key) << ", do rollback with data, start_ts: " << start_ts;
    }
    for (auto const &key : keys_to_rollback_without_data) {
      DINGO_LOG(INFO) << fmt::format("[txn][region({})] ResolveLock, ", region->Id())
                      << "key:" << Helper::StringToHex(key) << ", do rollback without data, start_ts: " << start_ts;
    }
    auto ret = DoRollbackWithOrphanCleanup(raw_engine, raft_engine, ctx, keys_to_rollback_with_data,
                                           keys_to_rollback_without_data, keys_miss_lock_to_rollback,
                                           keys_to_delete_orphan_lock, start_ts);
    if (!ret.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] ResolveLock, ", region->Id())
                       << ", rollback failed, start_ts: " << start_ts << ", status: " << ret.error_str();
      if (error->errcode() == pb::error::Errno::OK) {
        error->set_errcode(static_cast<pb::error::Errno>(ret.error_code()));
        error->set_errmsg(ret.error_str());
      }
      return ret;
    }
  }

  return butil::Status::OK();
}

bvar::LatencyRecorder g_txn_hearbeat_latency("dingo_txn_heartbeat");

butil::Status TxnEngineHelper::HeartBeat(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                         std::shared_ptr<Context> ctx, const std::string &primary_lock,
                                         int64_t start_ts, int64_t advise_lock_ttl) {
  BvarLatencyGuard bvar_guard(&g_txn_hearbeat_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] HeartBeat, primary_lock: {}", ctx->RegionId(),
                     Helper::StringToHex(primary_lock))
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", start_ts: " << start_ts
      << ", advise_lock_ttl: " << advise_lock_ttl;

  auto region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] HeartBeat", region->Id())
                     << ", region is not found, region_id: " << ctx->RegionId();
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
  }

  auto *response = dynamic_cast<pb::store::TxnHeartBeatResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] HeartBeat, primary_lock: {}", region->Id(),
                                    Helper::StringToHex(primary_lock))
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *error = response->mutable_error();
  auto *txn_result = response->mutable_txn_result();

  TxnReader txn_reader(raw_engine);
  auto ret_init = txn_reader.Init();
  if (!ret_init.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] HeartBeat", region->Id())
                     << ", init txn_reader failed, status: " << ret_init.error_str();
    return butil::Status(pb::error::Errno::EINTERNAL, "init txn_reader failed");
  }

  pb::store::LockInfo lock_info;
  auto ret = txn_reader.GetLockInfo(primary_lock, lock_info);
  if (!ret.ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] HeartBeat, primary_lock: {}", region->Id(),
                                    Helper::StringToHex(primary_lock))
                     << ", get lock info failed, start_ts: " << start_ts << ", status: " << ret.error_str();
    return ret;
  }

  if (lock_info.primary_lock().empty()) {
    DINGO_LOG(WARNING) << fmt::format("[txn][region({})] HeartBeat, primary_lock: {}", region->Id(),
                                      Helper::StringToHex(primary_lock))
                       << ", txn_not_found with lock_info empty, primary_lock: " << Helper::StringToHex(primary_lock)
                       << ", start_ts: " << start_ts;

    auto *txn_not_found = txn_result->mutable_txn_not_found();
    txn_not_found->set_start_ts(start_ts);
    return butil::Status::OK();
  }

  if (lock_info.lock_ts() != start_ts) {
    DINGO_LOG(WARNING) << fmt::format("[txn][region({})] HeartBeat, primary_lock: {}", region->Id(),
                                      Helper::StringToHex(primary_lock))
                       << ", txn_not_found with lock_info.lock_ts not equal to start_ts, primary_lock: "
                       << Helper::StringToHex(primary_lock) << ", start_ts: " << start_ts
                       << ", lock_info: " << lock_info.ShortDebugString();

    auto *txn_not_found = txn_result->mutable_txn_not_found();
    txn_not_found->set_start_ts(start_ts);
    return butil::Status::OK();
  }

  KeyTxnWriteState key_state = KeyTxnWriteState::kNone;
  auto state_st = InspectKeyTxnWriteState(txn_reader, region->Id(), "HeartBeat", start_ts, primary_lock, key_state);
  if (!state_st.ok()) {
    error->set_errcode(static_cast<pb::error::Errno>(state_st.error_code()));
    error->set_errmsg(state_st.error_str());
    return state_st;
  }
  if (key_state == KeyTxnWriteState::kCommittedIntact || key_state == KeyTxnWriteState::kRolledBack) {
    butil::Status del_ret;
    if (key_state == KeyTxnWriteState::kRolledBack && lock_info.lock_type() == pb::store::Op::Put &&
        lock_info.short_value().empty()) {
      std::vector<std::string> keys_with_data = {primary_lock};
      std::vector<std::string> empty_keys;
      del_ret = DoRollback(raw_engine, raft_engine, ctx, keys_with_data, empty_keys, empty_keys, start_ts);
    } else {
      del_ret = DoDeleteOrphanLocks(raft_engine, ctx, {primary_lock});
    }
    if (!del_ret.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] HeartBeat, primary_lock: {}", region->Id(),
                                      Helper::StringToHex(primary_lock))
                       << ", delete orphan lock failed, start_ts: " << start_ts << ", status: " << del_ret.error_str();
      error->set_errcode(static_cast<pb::error::Errno>(del_ret.error_code()));
      error->set_errmsg(del_ret.error_str());
      return del_ret;
    }
    txn_result->mutable_txn_not_found()->set_start_ts(start_ts);
    return butil::Status::OK();
  }

  if (lock_info.lock_ttl() >= advise_lock_ttl) {
    DINGO_LOG(WARNING)
        << fmt::format("[txn][region({})] HeartBeat, primary_lock: {}", region->Id(), Helper::StringToHex(primary_lock))
        << ", lock_info.lock_ttl greater than advise_lock_ttl, no need to update lock_ttl, lock_info.lock_ttl: "
        << lock_info.lock_ttl() << ", advise_lock_ttl: " << advise_lock_ttl
        << ", lock_info: " << lock_info.ShortDebugString();
    response->set_lock_ttl(lock_info.lock_ttl());
    return butil::Status::OK();
  }

  // update lock_info
  lock_info.set_lock_ttl(advise_lock_ttl);

  // after all mutations is processed, write into raft engine
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
  auto *lock_puts = cf_put_delete->add_puts_with_cf();
  lock_puts->set_cf_name(Constant::kTxnLockCF);
  auto *kv_lock = lock_puts->add_kvs();
  kv_lock->set_key(mvcc::Codec::EncodeKey(primary_lock, Constant::kLockVer));
  kv_lock->set_value(lock_info.SerializeAsString());

  if (txn_raft_request.ByteSizeLong() == 0) {
    return butil::Status::OK();
  }

  ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] HeartBeat, primary_lock: {}", region->Id(),
                                    Helper::StringToHex(primary_lock))
                     << ", write failed, start_ts: " << start_ts << ", status: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  // return new lock_ttl
  response->set_lock_ttl(advise_lock_ttl);

  return ret;
}

bvar::LatencyRecorder g_txn_delete_range_latency("dingo_txn_delete_range");

butil::Status TxnEngineHelper::DeleteRange(RawEnginePtr /*raw_engine*/, std::shared_ptr<Engine> raft_engine,
                                           std::shared_ptr<Context> ctx, const std::string &start_key,
                                           const std::string &end_key) {
  BvarLatencyGuard bvar_guard(&g_txn_delete_range_latency);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_detail)
      << fmt::format("[txn][region({})] DeleteRange, start_key: {}", ctx->RegionId(), Helper::StringToHex(start_key))
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString() << ", end_key: " << end_key;

  auto region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] DeleteRange", region->Id())
                     << ", region is not found, region_id: " << ctx->RegionId();
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
  }

  auto *response = dynamic_cast<pb::store::TxnDeleteRangeResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] DeleteRange, start_key: {}", region->Id(),
                                    Helper::StringToHex(start_key))
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }
  auto *error = response->mutable_error();

  pb::raft::TxnRaftRequest txn_raft_request;
  auto *delete_range_request = txn_raft_request.mutable_mvcc_delete_range();
  delete_range_request->set_start_key(start_key);
  delete_range_request->set_end_key(end_key);

  if (txn_raft_request.ByteSizeLong() == 0) {
    return butil::Status::OK();
  }

  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[txn][region({})] DeleteRange, start_key: {}", region->Id(),
                                    Helper::StringToHex(start_key))
                     << ", write failed, status: " << ret.error_str();
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }

  return ret;
}

butil::Status TxnEngineHelper::Gc(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                  std::shared_ptr<Context> ctx, int64_t safe_point_ts) {
  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
      << fmt::format("[txn_gc][region({})] Gc, safe_point_ts: {}", ctx->RegionId(), safe_point_ts)
      << ", region_epoch: " << ctx->RegionEpoch().ShortDebugString();

  store::RegionPtr region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn_gc][region({})] Gc, region is not found", ctx->RegionId());
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, "region is not found");
  }

  auto *response = dynamic_cast<pb::store::TxnGcResponse *>(ctx->Response());
  if (response == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[txn_gc][region({})] Gc, safe_point_ts: {}", region->Id(), safe_point_ts)
                     << ", response is nullptr";
    return butil::Status(pb::error::Errno::EINTERNAL, "response is nullptr");
  }

  [[maybe_unused]] auto *error = response->mutable_error();

  std::shared_ptr<StoreMetaManager> store_meta_manager = Server::GetInstance().GetStoreMetaManager();
  if (store_meta_manager == nullptr) {
    return butil::Status(pb::error::Errno::EINTERNAL, "store_meta_manager is nullptr");
  }
  std::shared_ptr<GCSafePointManager> gc_safe_point_manager = store_meta_manager->GetGCSafePointManager();
  if (gc_safe_point_manager == nullptr) {
    return butil::Status(pb::error::Errno::EINTERNAL, "gc_safe_point_manager is nullptr");
  }

  auto range = region->Range(false);

  auto definition = region->Definition();
  int64_t tenant_id = definition.tenant_id();

  auto gc_safe_point = gc_safe_point_manager->FindSafePoint(tenant_id);
  if (gc_safe_point == nullptr) {
    std::string msg = fmt::format("tenant({}) gc safe point is not initialized", tenant_id);
    DINGO_LOG(WARNING) << fmt::format("[txn_gc][region({})] Gc rejected: {}", region->Id(), msg);
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
  }

  return DoGc(raw_engine, raft_engine, ctx, safe_point_ts, gc_safe_point, range.start_key(), range.end_key());
}

butil::Status TxnEngineHelper::DoGc(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                    std::shared_ptr<Context> ctx, int64_t safe_point_ts,
                                    std::shared_ptr<GCSafePoint> gc_safe_point, const std::string &region_start_key,
                                    const std::string &region_end_key) {
  if (safe_point_ts <= 0) {
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "safe_point_ts must be positive");
  }
  if (gc_safe_point == nullptr) {
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "gc_safe_point is nullptr");
  }
  auto [entry_gc_stop, authoritative_safe_point_ts] = gc_safe_point->GetGcFlagAndSafePointTs();
  if (authoritative_safe_point_ts <= 0 || safe_point_ts > authoritative_safe_point_ts) {
    std::string msg =
        fmt::format("requested safe_point_ts {} exceeds confirmed tenant({}) safe_point_ts {}", safe_point_ts,
                    gc_safe_point->GetTenantId(), authoritative_safe_point_ts);
    DINGO_LOG(WARNING) << fmt::format("[txn_gc][region({})] DoGc rejected: {}", ctx->RegionId(), msg);
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
  }
  if (entry_gc_stop) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
        << fmt::format("[txn_gc][tenant({})][region({})] DoGc skipped because gc_stop is true",
                       gc_safe_point->GetTenantId(), ctx->RegionId());
    return butil::Status::OK();
  }

  store::RegionPtr region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    std::string s = fmt::format("[txn_gc][tenant({})][region({})]  region not found.", gc_safe_point->GetTenantId(),
                                ctx->RegionId());
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, s);
  }

  pb::common::RegionType type = region->Type();

  bool is_txn = region->IsTxn();

  if (type == pb::common::RegionType::STORE_REGION && is_txn) {
    return DoGcForStoreTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                           region_end_key);
  } else if (type == pb::common::RegionType::STORE_REGION && !is_txn) {
    return DoGcForStoreNonTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                              region_end_key);
  } else if (type == pb::common::RegionType::INDEX_REGION && is_txn) {
    return DoGcForIndexTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                           region_end_key);
  } else if (type == pb::common::RegionType::INDEX_REGION && !is_txn) {
    return DoGcForIndexNonTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                              region_end_key);
  } else if (type == pb::common::RegionType::DOCUMENT_REGION && is_txn) {
    return DoGcForDocumentTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                              region_end_key);
  } else if (type == pb::common::RegionType::DOCUMENT_REGION && !is_txn) {
    return DoGcForDocumentNonTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                                 region_end_key);
  }

  std::string s = fmt::format(
      "[txn_gc][tenant({})][region({})][type({})] Gc invalid region type and txn,  safe_point_ts: {} txn : {}",
      gc_safe_point->GetTenantId(), region->Id(), pb::common::RegionType_Name(type), safe_point_ts,
      (is_txn ? "true" : "false"));
  DINGO_LOG(ERROR) << s;
  return butil::Status(pb::error::Errno::ENOT_SUPPORT, s);
}

butil::Status TxnEngineHelper::DoGcCoreTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                           std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                           int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                           const std::string &region_start_key, const std::string &region_end_key) {
  if (safe_point_ts <= 0) {
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "safe_point_ts must be positive");
  }
  if (gc_safe_point == nullptr) {
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "gc_safe_point is nullptr");
  }
  {
    auto [entry_gc_stop, authoritative_safe_point_ts] = gc_safe_point->GetGcFlagAndSafePointTs();
    if (authoritative_safe_point_ts <= 0 || safe_point_ts > authoritative_safe_point_ts) {
      std::string msg =
          fmt::format("requested safe_point_ts {} exceeds confirmed tenant({}) safe_point_ts {}", safe_point_ts,
                      gc_safe_point->GetTenantId(), authoritative_safe_point_ts);
      DINGO_LOG(WARNING) << fmt::format("[txn_gc][region({})] DoGcCoreTxn rejected: {}", ctx->RegionId(), msg);
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
    }
    if (entry_gc_stop) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
          << fmt::format("[txn_gc][tenant({})][region({})] DoGcCoreTxn skipped because gc_stop is true",
                         gc_safe_point->GetTenantId(), ctx->RegionId());
      return butil::Status::OK();
    }
  }
  if (raw_engine == nullptr) {
    return butil::Status(pb::error::Errno::EINTERNAL, "raw_engine is nullptr");
  }

  int64_t start_time_ms = Helper::TimestampMs();
  int64_t end_time_ms = 0;
  int64_t total_delete_count = 0;
  int64_t total_iter_count = 0;
  int64_t region_id = ctx->RegionId();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
      "[txn_gc][statics][tenant({})][region({})][type({})][txn] start region start_key: {} end_key: {} "
      "safe_point_ts : {}",
      gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type), Helper::StringToHex(region_start_key),
      Helper::StringToHex(region_end_key), safe_point_ts);

  std::vector<std::string> kv_deletes_lock;
  std::vector<std::string> kv_deletes_data;
  std::vector<std::string> kv_deletes_write;

  std::string lock_start_key;
  std::string lock_end_key;

  std::string last_lock_start_key;
  std::string last_lock_end_key;

  store::RegionPtr region = Server::GetInstance().GetRegion(region_id);
  RawEngine::ReaderPtr reader = raw_engine->Reader();
  if (reader == nullptr) {
    return butil::Status(pb::error::Errno::EINTERNAL, "raw_engine reader is nullptr");
  }
  std::shared_ptr<Snapshot> snapshot;
  if (region != nullptr) {
    // Atomically persist and publish the physical GC safe_point_ts floor, drain any in-flight lock-creation writes
    // with start_ts <= safe_point_ts, and acquire the RocksDB GC snapshot under the Region's GC fence.
    auto snap_st = region->PrepareGcSnapshotWithFence(raw_engine, safe_point_ts, snapshot);
    if (!snap_st.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn_gc][tenant({})][region({})] PrepareGcSnapshotWithFence failed: {}",
                                      gc_safe_point->GetTenantId(), region_id, snap_st.error_str());
      return snap_st;
    }
  } else {
    snapshot = raw_engine->GetSnapshot();
    if (snapshot == nullptr) {
      DINGO_LOG(ERROR) << fmt::format("[txn_gc][tenant({})][region({})] GetSnapshot failed",
                                      gc_safe_point->GetTenantId(), region_id);
      return butil::Status(pb::error::Errno::EINTERNAL, "get gc snapshot failed");
    }
  }

  IteratorOptions write_iter_options;
  write_iter_options.lower_bound = mvcc::Codec::EncodeKey(region_start_key, Constant::kMaxVer);
  write_iter_options.upper_bound = mvcc::Codec::EncodeKey(region_end_key, Constant::kMaxVer);

  auto write_iter = reader->NewIterator(Constant::kTxnWriteCF, snapshot, write_iter_options);
  if (nullptr == write_iter) {
    std::string s = fmt::format(
        "[txn_gc][write][tenant({})][region({})][type({})][txn] NewIterator failed.  start_key: {} end_key: {} ",
        gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
        Helper::StringToHex(region_start_key), Helper::StringToHex(region_end_key));
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EINTERNAL, s);
  }
  auto lookahead_write_iter = reader->NewIterator(Constant::kTxnWriteCF, snapshot, write_iter_options);
  if (nullptr == lookahead_write_iter) {
    std::string s = fmt::format(
        "[txn_gc][write][tenant({})][region({})][type({})][txn] lookahead NewIterator failed. start_key: {} end_key: {}",
        gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
        Helper::StringToHex(region_start_key), Helper::StringToHex(region_end_key));
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EINTERNAL, s);
  }

  IteratorOptions lock_iter_options;
  lock_iter_options.lower_bound = mvcc::Codec::EncodeKey(region_start_key, Constant::kLockVer);
  lock_iter_options.upper_bound = mvcc::Codec::EncodeKey(region_end_key, Constant::kLockVer);
  auto gc_lock_iter = reader->NewIterator(Constant::kTxnLockCF, snapshot, lock_iter_options);
  if (nullptr == gc_lock_iter) {
    std::string s = fmt::format(
        "[txn_gc][lock][tenant({})][region({})][type({})][txn] NewIterator failed. start_key: {} end_key: {}",
        gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
        Helper::StringToHex(region_start_key), Helper::StringToHex(region_end_key));
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EINTERNAL, s);
  }
  gc_lock_iter->Seek(lock_iter_options.lower_bound);
  if (!gc_lock_iter->Status().ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn_gc][lock][tenant({})][region({})] gc_lock_iter seek error: {}",
                                    gc_safe_point->GetTenantId(), region_id, gc_lock_iter->Status().error_str());
    return gc_lock_iter->Status();
  }

  // Pre-scan lock_cf across [region_start_key, region_end_key) on the GC snapshot before queueing any deletions:
  // 1. Validate every LockInfo payload up front so malformed locks abort GC before any write is issued.
  // 2. Direct per-key locks are NOT stored in a Region-wide map; instead gc_lock_iter is rewound and merge-advanced
  //    alongside write_iter in O(1) memory.
  // 3. Only stale cross-key secondary locks (lock_ts <= safe_point_ts) referencing an in-region primary_lock are
  //    tracked in referenced_primary_txns under an explicit count & byte budget, because active locks with
  //    lock_ts > safe_point_ts can never have a primary resolution record at write_ts <= safe_point_ts.
  std::unordered_map<std::string, std::unordered_set<int64_t>> referenced_primary_txns;
  int64_t cross_key_ref_count = 0;
  int64_t cross_key_ref_bytes = 0;
  while (gc_lock_iter->Valid()) {
    std::string_view raw_lock_key = gc_lock_iter->Key();
    std::string_view raw_lock_val = gc_lock_iter->Value();
    std::string lock_user_key;
    int64_t lock_ver = 0;
    if (!mvcc::Codec::DecodeKey(raw_lock_key, lock_user_key, lock_ver) || lock_ver != Constant::kLockVer ||
        raw_lock_key != mvcc::Codec::EncodeKey(lock_user_key, Constant::kLockVer)) {
      std::string s = fmt::format("[txn_gc][lock][tenant({})][region({})] invalid lock_cf key: {}",
                                  gc_safe_point->GetTenantId(), region_id, Helper::StringToHex(raw_lock_key));
      DINGO_LOG(ERROR) << s;
      return butil::Status(pb::error::Errno::EINTERNAL, s);
    }
    if (raw_lock_val.empty()) {
      std::string s = fmt::format("[txn_gc][lock][tenant({})][region({})] empty lock_cf value for key: {}",
                                  gc_safe_point->GetTenantId(), region_id, Helper::StringToHex(lock_user_key));
      DINGO_LOG(ERROR) << s;
      return butil::Status(pb::error::Errno::EINTERNAL, s);
    }
    pb::store::LockInfo parsed_lock;
    if (!parsed_lock.ParseFromArray(raw_lock_val.data(), raw_lock_val.size())) {
      std::string s = fmt::format("[txn_gc][lock][tenant({})][region({})] parse lock_cf value failed for key: {}",
                                  gc_safe_point->GetTenantId(), region_id, Helper::StringToHex(lock_user_key));
      DINGO_LOG(ERROR) << s;
      return butil::Status(pb::error::Errno::EINTERNAL, s);
    }
    auto lock_valid_st = ValidateDecodedLockPayload(lock_user_key, raw_lock_key, parsed_lock);
    if (!lock_valid_st.ok()) {
      std::string s = fmt::format("[txn_gc][lock][tenant({})][region({})] invalid lock payload for key {}: {}",
                                  gc_safe_point->GetTenantId(), region_id, Helper::StringToHex(lock_user_key),
                                  lock_valid_st.error_str());
      DINGO_LOG(ERROR) << s;
      return butil::Status(pb::error::Errno::EINTERNAL, s);
    }
    if (parsed_lock.lock_ts() <= safe_point_ts && parsed_lock.primary_lock() != lock_user_key &&
        parsed_lock.primary_lock() >= region_start_key &&
        (region_end_key.empty() || parsed_lock.primary_lock() < region_end_key)) {
      auto &ts_set = referenced_primary_txns[parsed_lock.primary_lock()];
      const bool is_new_primary_entry = ts_set.empty();
      if (ts_set.insert(parsed_lock.lock_ts()).second) {
        ++cross_key_ref_count;
        const int64_t heap_key_bytes =
            (parsed_lock.primary_lock().size() > 15)
                ? static_cast<int64_t>((parsed_lock.primary_lock().size() + 16ULL) & ~15ULL)
                : 0;
        // Account for outer unordered_map node/bucket + std::string + nested unordered_set header/initial buckets
        // (~224B + heap key buffer) plus inner unordered_set node/bucket (~48B per (primary, lock_ts) entry).
        cross_key_ref_bytes += 48 + (is_new_primary_entry ? (224 + heap_key_bytes) : 0);
        if (cross_key_ref_count > FLAGS_gc_max_cross_key_lock_ref_count ||
            cross_key_ref_bytes > FLAGS_gc_max_cross_key_lock_ref_bytes) {
          std::string s = fmt::format(
              "[txn_gc][lock][tenant({})][region({})] stale cross-key secondary lock refs exceeded budget "
              "(count={}/{}, bytes={}/{}), abort GC before deletion",
              gc_safe_point->GetTenantId(), region_id, cross_key_ref_count, FLAGS_gc_max_cross_key_lock_ref_count,
              cross_key_ref_bytes, FLAGS_gc_max_cross_key_lock_ref_bytes);
          DINGO_LOG(ERROR) << s;
          return butil::Status(pb::error::Errno::EINTERNAL, s);
        }
      }
    }
    gc_lock_iter->Next();
    if (!gc_lock_iter->Status().ok()) {
      return gc_lock_iter->Status();
    }
  }
  if (!gc_lock_iter->Status().ok()) {
    return gc_lock_iter->Status();
  }

  // Rewind gc_lock_iter for O(1)-memory ordered merge-scan alongside write_iter.
  gc_lock_iter->Seek(lock_iter_options.lower_bound);
  if (!gc_lock_iter->Status().ok()) {
    return gc_lock_iter->Status();
  }
  std::string cur_stream_lock_key;
  int64_t cur_stream_lock_ts = 0;
  bool cur_stream_lock_valid = false;
  auto step_stream_lock_iter = [&](bool do_next) -> butil::Status {
    if (do_next && gc_lock_iter->Valid()) {
      gc_lock_iter->Next();
    }
    if (!gc_lock_iter->Status().ok()) {
      return gc_lock_iter->Status();
    }
    if (!gc_lock_iter->Valid()) {
      cur_stream_lock_valid = false;
      cur_stream_lock_key.clear();
      cur_stream_lock_ts = 0;
      return butil::Status::OK();
    }
    int64_t lock_ver = 0;
    if (!mvcc::Codec::DecodeKey(gc_lock_iter->Key(), cur_stream_lock_key, lock_ver) ||
        lock_ver != Constant::kLockVer) {
      return butil::Status(pb::error::Errno::EINTERNAL, "decode lock_cf key failed during GC stream");
    }
    pb::store::LockInfo li;
    if (!li.ParseFromArray(gc_lock_iter->Value().data(), gc_lock_iter->Value().size())) {
      return butil::Status(pb::error::Errno::EINTERNAL, "parse lock_cf value failed during GC stream");
    }
    cur_stream_lock_ts = li.lock_ts();
    cur_stream_lock_valid = true;
    return butil::Status::OK();
  };
  {
    auto init_lock_stream_st = step_stream_lock_iter(false);
    if (!init_lock_stream_st.ok()) {
      return init_lock_stream_st;
    }
  }
  auto advance_direct_lock_to_key = [&](const std::string &target_key, bool &has_lock_out,
                                        int64_t &lock_ts_out) -> butil::Status {
    while (cur_stream_lock_valid && cur_stream_lock_key < target_key) {
      auto st = step_stream_lock_iter(true);
      if (!st.ok()) {
        return st;
      }
    }
    if (cur_stream_lock_valid && cur_stream_lock_key == target_key) {
      has_lock_out = true;
      lock_ts_out = cur_stream_lock_ts;
    } else {
      has_lock_out = false;
      lock_ts_out = 0;
    }
    return butil::Status::OK();
  };

  write_iter->Seek(write_iter_options.lower_bound);

  struct PendingOrphanCleanupItem {
    std::string user_key;
    int64_t expected_lock_ts = 0;
    std::vector<std::pair<std::string, std::string>> deferred_delete_units;
  };
  const bool can_clean_orphan_locks = (region != nullptr && raft_engine != nullptr);
  const size_t orphan_batch_key_limit =
      static_cast<size_t>(std::clamp<int64_t>(FLAGS_gc_delete_batch_count, 1, 256));
  constexpr size_t kMaxOrphanBatchBytes = 512 * 1024;
  std::vector<PendingOrphanCleanupItem> pending_orphan_items;
  size_t pending_orphan_bytes = 0;
  size_t current_batch_delete_bytes = 0;

  bool has_active_orphan_item_for_key = false;
  PendingOrphanCleanupItem active_orphan_item_for_key;
  size_t active_orphan_item_bytes = 0;

  bool seen_put_or_delete_le_safe_point_ts = false;
  bool skipped_older_put_on_key = false;
  std::string pending_first_delete_write_key;

  std::string write_key;
  std::string last_write_key;
  std::unordered_set<int64_t> retained_put_start_ts;
  std::unordered_map<int64_t, int64_t> remaining_older_put_refs_on_key;
  bool has_uncleaned_lock_on_key = false;
  int64_t uncleaned_lock_ts_on_key = 0;
  const std::unordered_set<int64_t> *primary_ref_txns_on_key = nullptr;

  auto flush_ready_delete_batch = [&](const std::string &flush_anchor_key, bool &stopped_out) -> butil::Status {
    stopped_out = false;
    const size_t batch_delete_count = kv_deletes_lock.size() + kv_deletes_write.size() + kv_deletes_data.size();
    if (batch_delete_count == 0) {
      return butil::Status::OK();
    }
    auto [internal_gc_stop, internal_safe_point_ts] = gc_safe_point->GetGcFlagAndSafePointTs();
    if (internal_gc_stop) {
      stopped_out = true;
      return butil::Status::OK();
    }
    if (safe_point_ts < internal_safe_point_ts) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
          "[txn_gc][tenant({})][region({})][type({})][txn] current safe_point_ts : {}. newest safe_point_ts : {}. "
          "Don't worry, we'll deal with it next time. ignore.  start_key : {} end_key : {}",
          gc_safe_point->GetTenantId(), ctx->RegionId(), pb::common::RegionType_Name(type), safe_point_ts,
          internal_safe_point_ts, Helper::StringToHex(region_start_key), Helper::StringToHex(region_end_key));
    }
    bool final_stopped = false;
    auto flush_st =
        DoFinalWorkForTxnGc(raft_engine, ctx, reader, snapshot, flush_anchor_key, gc_safe_point->GetTenantId(), type,
                            safe_point_ts, kv_deletes_lock, kv_deletes_data, kv_deletes_write, lock_start_key,
                            lock_end_key, last_lock_start_key, last_lock_end_key, gc_safe_point, &final_stopped);
    current_batch_delete_bytes = 0;
    if (!flush_st.ok()) {
      return flush_st;
    }
    if (final_stopped) {
      stopped_out = true;
      return butil::Status::OK();
    }
    total_delete_count += static_cast<int64_t>(batch_delete_count);
    return butil::Status::OK();
  };

  // Pre-check batch count and byte capacities BEFORE appending the next indivisible deletion unit (a 1-key write
  // delete or an atomic 2-key (write, data) pair). If a single indivisible unit by itself exceeds the configured
  // threshold when the batch is empty, allow that single indivisible unit so (write, data) atomicity and forward
  // progress are both preserved, and flush it immediately afterward.
  auto append_ready_delete_unit = [&](std::string &&wkey, std::string &&dkey, const std::string &flush_anchor_key,
                                      bool &stopped_out) -> butil::Status {
    stopped_out = false;
    const size_t unit_count = (wkey.empty() ? 0 : 1) + (dkey.empty() ? 0 : 1);
    if (unit_count == 0) {
      return butil::Status::OK();
    }
    const size_t unit_bytes = wkey.size() + dkey.size();
    const size_t max_count = static_cast<size_t>(std::max<int64_t>(1, FLAGS_gc_delete_batch_count));
    const size_t max_bytes = static_cast<size_t>(std::max<int64_t>(1, FLAGS_gc_delete_batch_max_bytes));
    const size_t cur_count = kv_deletes_lock.size() + kv_deletes_write.size() + kv_deletes_data.size();
    if (cur_count > 0 && (cur_count + unit_count > max_count || current_batch_delete_bytes + unit_bytes > max_bytes)) {
      auto flush_st = flush_ready_delete_batch(flush_anchor_key, stopped_out);
      if (!flush_st.ok() || stopped_out) {
        return flush_st;
      }
    }
    if (!wkey.empty()) {
      current_batch_delete_bytes += wkey.size();
      kv_deletes_write.emplace_back(std::move(wkey));
    }
    if (!dkey.empty()) {
      current_batch_delete_bytes += dkey.size();
      kv_deletes_data.emplace_back(std::move(dkey));
    }
    const size_t post_count = kv_deletes_lock.size() + kv_deletes_write.size() + kv_deletes_data.size();
    if (post_count >= max_count || current_batch_delete_bytes >= max_bytes) {
      return flush_ready_delete_batch(flush_anchor_key, stopped_out);
    }
    return butil::Status::OK();
  };

  auto move_active_orphan_item_to_pending = [&]() {
    if (has_active_orphan_item_for_key) {
      pending_orphan_bytes += active_orphan_item_bytes;
      pending_orphan_items.emplace_back(std::move(active_orphan_item_for_key));
      active_orphan_item_for_key = PendingOrphanCleanupItem{};
      active_orphan_item_bytes = 0;
      has_active_orphan_item_for_key = false;
    }
  };

  auto finalize_current_key = [&](const std::string &flush_anchor_key, bool &stopped_out) -> butil::Status {
    stopped_out = false;
    if (!pending_first_delete_write_key.empty()) {
      std::string first_del = std::move(pending_first_delete_write_key);
      pending_first_delete_write_key.clear();
      if (!skipped_older_put_on_key) {
        if (has_active_orphan_item_for_key) {
          active_orphan_item_bytes += first_del.size();
          active_orphan_item_for_key.deferred_delete_units.emplace_back(std::move(first_del), std::string());
        } else {
          auto st = append_ready_delete_unit(std::move(first_del), std::string(), flush_anchor_key, stopped_out);
          if (!st.ok() || stopped_out) {
            move_active_orphan_item_to_pending();
            return st;
          }
        }
      }
    }
    move_active_orphan_item_to_pending();
    return butil::Status::OK();
  };

  auto flush_pending_orphan_cleanups = [&](bool &stopped_out) -> butil::Status {
    stopped_out = false;
    if (pending_orphan_items.empty()) {
      return butil::Status::OK();
    }
    if (gc_safe_point->GetGcFlagAndSafePointTs().first) {
      stopped_out = true;
      pending_orphan_items.clear();
      pending_orphan_bytes = 0;
      return butil::Status::OK();
    }

    std::vector<std::string> batch_user_keys;
    batch_user_keys.reserve(pending_orphan_items.size());
    for (const auto &item : pending_orphan_items) {
      batch_user_keys.push_back(item.user_key);
    }

    std::vector<std::string> batch_orphan_lock_dels;
    std::vector<std::string> batch_orphan_data_dels;
    {
      LatchContext latch_ctx(region, batch_user_keys);
      ServiceHelper::LatchesAcquire(latch_ctx, true);
      DEFER(ServiceHelper::LatchesRelease(latch_ctx));

      if (gc_safe_point->GetGcFlagAndSafePointTs().first) {
        stopped_out = true;
        pending_orphan_items.clear();
        pending_orphan_bytes = 0;
        return butil::Status::OK();
      }

      TxnReader live_reader(raw_engine);
      auto init_st = live_reader.Init();
      if (!init_st.ok()) {
        return init_st;
      }

      for (const auto &item : pending_orphan_items) {
        pb::store::LockInfo live_lock;
        auto lock_st = live_reader.GetLockInfo(item.user_key, live_lock);
        if (!lock_st.ok()) {
          return lock_st;
        }
        if (live_lock.primary_lock().empty() || live_lock.lock_ts() != item.expected_lock_ts) {
          // Old orphan lock was already resolved (and possibly replaced by a newer transaction's lock_ts != expected).
          continue;
        }

        KeyTxnWriteState live_state = KeyTxnWriteState::kNone;
        auto state_st = InspectKeyTxnWriteState(live_reader, region_id, "DoGcCleanOrphanLock", item.expected_lock_ts,
                                                item.user_key, live_state);
        if (!state_st.ok()) {
          return state_st;
        }
        if (live_state == KeyTxnWriteState::kNone) {
          return butil::Status(pb::error::Errno::EINTERNAL, "resolved write record disappeared during GC orphan check");
        }

        batch_orphan_lock_dels.push_back(mvcc::Codec::EncodeKey(item.user_key, Constant::kLockVer));
        if (live_state == KeyTxnWriteState::kRolledBack && live_lock.lock_type() == pb::store::Op::Put &&
            live_lock.short_value().empty()) {
          batch_orphan_data_dels.push_back(mvcc::Codec::EncodeKey(item.user_key, item.expected_lock_ts));
        }
      }

      if (!batch_orphan_lock_dels.empty()) {
        if (gc_safe_point->GetGcFlagAndSafePointTs().first) {
          stopped_out = true;
          pending_orphan_items.clear();
          pending_orphan_bytes = 0;
          return butil::Status::OK();
        }
        std::vector<std::string> empty_write_dels;
        auto clean_st =
            RaftEngineWriteForTxnGc(raft_engine, ctx, batch_orphan_lock_dels, batch_orphan_data_dels, empty_write_dels,
                                    gc_safe_point->GetTenantId(), type);
        if (!clean_st.ok()) {
          return clean_st;
        }
        total_delete_count += static_cast<int64_t>(batch_orphan_lock_dels.size() + batch_orphan_data_dels.size());
        DINGO_LOG(WARNING) << fmt::format(
            "[txn_gc][lock][tenant({})][region({})] batch-cleaned {} resolved orphan locks (and {} rolled-back data "
            "entries) under latches before GC reclamation",
            gc_safe_point->GetTenantId(), region_id, batch_orphan_lock_dels.size(), batch_orphan_data_dels.size());
      }
    }

    auto items_to_drain = std::move(pending_orphan_items);
    pending_orphan_items.clear();
    pending_orphan_bytes = 0;
    for (auto &item : items_to_drain) {
      for (auto &unit : item.deferred_delete_units) {
        auto app_st =
            append_ready_delete_unit(std::move(unit.first), std::move(unit.second), item.user_key, stopped_out);
        if (!app_st.ok() || stopped_out) {
          return app_st;
        }
      }
    }

    if (gc_safe_point->GetGcFlagAndSafePointTs().first) {
      stopped_out = true;
    }
    return butil::Status::OK();
  };

  while (write_iter->Valid()) {
    total_iter_count++;
    std::string_view write_iter_key = write_iter->Key();
    std::string_view write_iter_value = write_iter->Value();

    int64_t write_ts = 0;

    auto ret = mvcc::Codec::DecodeKey(write_iter_key, write_key, write_ts);
    if (!ret || write_key.empty() || write_iter_key != mvcc::Codec::EncodeKey(write_key, write_ts)) {
      std::string s = fmt::format(
          "[txn_gc][write][tenant({})][region({})][type({})][txn] decode txn key failed, write_iter->key : {} ",
          gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
          Helper::StringToHex(write_iter_key));
      DINGO_LOG(ERROR) << s;
      return butil::Status(pb::error::Errno::EINTERNAL, s);
    }

    if (write_iter_value.empty()) {
      std::string s = fmt::format(
          "[txn_gc][write][tenant({})][region({})][type({})][txn] empty write_cf value, write_iter->key : {}",
          gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
          Helper::StringToHex(write_iter_key));
      DINGO_LOG(ERROR) << s;
      return butil::Status(pb::error::Errno::EINTERNAL, s);
    }

    pb::store::WriteInfo write_info;
    bool parse_success = write_info.ParseFromArray(write_iter_value.data(), write_iter_value.size());
    if (!parse_success) {
      std::string s = fmt::format(
          "[txn_gc][write][tenant({})][region({})][type({})][txn] ParseFromArray failed, write_iter->key : {}  "
          "write_key : {}  write_ts : {}, write_iter->value : {} ",
          gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
          Helper::StringToHex(write_iter_key), Helper::StringToHex(write_key), write_ts,
          Helper::StringToHex(write_iter_value));
      DINGO_LOG(ERROR) << s;
      return butil::Status(pb::error::Errno::EINTERNAL, s);
    }
    auto write_valid_st = ValidateDecodedWritePayload(write_ts, write_info);
    if (!write_valid_st.ok()) {
      std::string s = fmt::format(
          "[txn_gc][write][tenant({})][region({})][type({})][txn] invalid WriteInfo, write_key : {} write_ts : {} "
          "write_info : {} err : {}",
          gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type), Helper::StringToHex(write_key),
          write_ts, write_info.ShortDebugString(), write_valid_st.error_str());
      DINGO_LOG(ERROR) << s;
      return butil::Status(pb::error::Errno::EINTERNAL, s);
    }

    // reset on user key transition
    if (last_write_key != write_key) {
      {
        bool fin_stopped = false;
        auto fin_st = finalize_current_key(last_write_key.empty() ? write_key : last_write_key, fin_stopped);
        if (!fin_st.ok()) {
          return fin_st;
        }
        if (fin_stopped) {
          goto _interrupt2;
        }
      }
      if (pending_orphan_items.size() >= orphan_batch_key_limit || pending_orphan_bytes >= kMaxOrphanBatchBytes) {
        bool stopped = false;
        auto orphan_st = flush_pending_orphan_cleanups(stopped);
        if (!orphan_st.ok()) {
          return orphan_st;
        }
        if (stopped) {
          goto _interrupt2;
        }
      }

      last_write_key = write_key;
      seen_put_or_delete_le_safe_point_ts = false;
      skipped_older_put_on_key = false;
      retained_put_start_ts.clear();
      remaining_older_put_refs_on_key.clear();

      // Bounded single-key pre-validation & shared-Data reference count pass:
      // 1. Validates every WriteInfo on write_key before queueing any deletion on write_key (so malformed older/newer
      //    WriteInfo records abort before any version on write_key is deleted).
      // 2. Checks gc_stop periodically during long single-key version chains.
      // 3. Caps per-key lookahead versions at FLAGS_gc_max_single_key_lookahead_versions while pre-counting
      //    non-inline Put references at <= safe_point_ts so shared (key, start_ts) Data is deleted only with the last
      //    referencing WriteInfo.
      {
        const std::string key_upper_bound = mvcc::Codec::EncodeKey(write_key, 0);
        int64_t single_key_versions = 0;
        bool saw_first_put_or_del_le_sp_in_la = false;
        lookahead_write_iter->Seek(std::string(write_iter_key));
        while (lookahead_write_iter->Valid() && lookahead_write_iter->Key() <= key_upper_bound) {
          if ((single_key_versions & 63) == 0 && gc_safe_point->GetGcFlagAndSafePointTs().first) {
            goto _interrupt2;
          }
          std::string la_user_key;
          int64_t la_ts = 0;
          if (!mvcc::Codec::DecodeKey(lookahead_write_iter->Key(), la_user_key, la_ts) || la_user_key.empty() ||
              lookahead_write_iter->Key() != mvcc::Codec::EncodeKey(la_user_key, la_ts)) {
            return butil::Status(pb::error::Errno::EINTERNAL, "decode write_cf key failed in GC lookahead");
          }
          if (la_user_key != write_key) {
            break;
          }
          ++single_key_versions;
          if (single_key_versions > FLAGS_gc_max_single_key_lookahead_versions) {
            std::string s = fmt::format(
                "[txn_gc][write][tenant({})][region({})] single-key version count {} exceeded lookahead budget {} on "
                "key {}, abort GC preserving Data references",
                gc_safe_point->GetTenantId(), region_id, single_key_versions,
                FLAGS_gc_max_single_key_lookahead_versions, Helper::StringToHex(write_key));
            DINGO_LOG(ERROR) << s;
            return butil::Status(pb::error::Errno::EINTERNAL, s);
          }
          if (lookahead_write_iter->Value().empty()) {
            return butil::Status(pb::error::Errno::EINTERNAL, "empty write_cf value in GC lookahead");
          }
          pb::store::WriteInfo la_wi;
          if (!la_wi.ParseFromArray(lookahead_write_iter->Value().data(), lookahead_write_iter->Value().size())) {
            return butil::Status(pb::error::Errno::EINTERNAL, "parse write_cf value failed in GC lookahead");
          }
          auto la_valid_st = ValidateDecodedWritePayload(la_ts, la_wi);
          if (!la_valid_st.ok()) {
            return la_valid_st;
          }
          if (la_ts <= safe_point_ts) {
            if (la_wi.op() == pb::store::Op::Put || la_wi.op() == pb::store::Op::Delete) {
              if (!saw_first_put_or_del_le_sp_in_la) {
                saw_first_put_or_del_le_sp_in_la = true;
              } else if (la_wi.op() == pb::store::Op::Put && la_wi.short_value().empty()) {
                remaining_older_put_refs_on_key[la_wi.start_ts()]++;
              }
            }
          }
          lookahead_write_iter->Next();
        }
        if (!lookahead_write_iter->Status().ok()) {
          return lookahead_write_iter->Status();
        }
      }

      auto adv_lock_st = advance_direct_lock_to_key(write_key, has_uncleaned_lock_on_key, uncleaned_lock_ts_on_key);
      if (!adv_lock_st.ok()) {
        return adv_lock_st;
      }
      auto pk_ref_it = referenced_primary_txns.find(write_key);
      primary_ref_txns_on_key = (pk_ref_it != referenced_primary_txns.end()) ? &pk_ref_it->second : nullptr;
    }

    // update lock_start_key
    if (lock_start_key != write_key) {
      if (lock_start_key == last_lock_start_key || lock_start_key.empty()) {
        lock_start_key = write_key;
      }
    }

    pb::store::Op op = write_info.op();

    // Versions above safe_point_ts are outside this physical GC round: neither reclaim versions nor clean locks > SP.
    if (write_ts > safe_point_ts) {
      if (pb::store::Op::Put == op && write_info.short_value().empty() && write_info.start_ts() <= safe_point_ts) {
        retained_put_start_ts.insert(write_info.start_ts());
      }
      write_iter->Next();
      continue;
    }

    const bool has_overlapped_rollback = WriteInfoHasOverlappedRollback(write_info);
    const bool matches_direct_lock_on_key =
        (has_uncleaned_lock_on_key &&
         (write_info.start_ts() == uncleaned_lock_ts_on_key ||
          (has_overlapped_rollback && write_ts == uncleaned_lock_ts_on_key)));
    const bool will_batch_clean_orphan_lock =
        (can_clean_orphan_locks && matches_direct_lock_on_key && uncleaned_lock_ts_on_key <= safe_point_ts &&
         (op == pb::store::Op::Put || op == pb::store::Op::Delete || op == pb::store::Op::Rollback));
    if (will_batch_clean_orphan_lock && !has_active_orphan_item_for_key) {
      has_active_orphan_item_for_key = true;
      active_orphan_item_for_key.user_key = write_key;
      active_orphan_item_for_key.expected_lock_ts = uncleaned_lock_ts_on_key;
      // Include physical lock_cf delete key + potential rolled-back data_cf delete key + struct overhead.
      active_orphan_item_bytes = sizeof(PendingOrphanCleanupItem) + write_key.size() +
                                 mvcc::Codec::EncodeKey(write_key, Constant::kLockVer).size() +
                                 mvcc::Codec::EncodeKey(write_key, uncleaned_lock_ts_on_key).size();
    }

    const bool referenced_by_secondary_lock =
        (primary_ref_txns_on_key != nullptr &&
         (primary_ref_txns_on_key->find(write_info.start_ts()) != primary_ref_txns_on_key->end() ||
          (has_overlapped_rollback && primary_ref_txns_on_key->find(write_ts) != primary_ref_txns_on_key->end())));
    const bool blocking_uncleaned_direct_lock = (matches_direct_lock_on_key && !will_batch_clean_orphan_lock);
    const bool still_referenced_by_lock = blocking_uncleaned_direct_lock || referenced_by_secondary_lock;

    bool batch_stopped_mid_key = false;
    auto enqueue_delete_unit = [&](std::string_view raw_wkey, std::string &&raw_dkey) -> butil::Status {
      if (will_batch_clean_orphan_lock) {
        active_orphan_item_bytes += raw_wkey.size() + raw_dkey.size();
        active_orphan_item_for_key.deferred_delete_units.emplace_back(std::string(raw_wkey), std::move(raw_dkey));
        return butil::Status::OK();
      }
      return append_ready_delete_unit(std::string(raw_wkey), std::move(raw_dkey), write_key, batch_stopped_mid_key);
    };

    // handle write_ts <= safe_point_ts key value
    switch (op) {
      case pb::store::Put: {
        if (!seen_put_or_delete_le_safe_point_ts) {
          seen_put_or_delete_le_safe_point_ts = true;
          if (write_info.short_value().empty()) {
            retained_put_start_ts.insert(write_info.start_ts());
          }
          write_iter->Next();
          continue;
        }

        int64_t remaining_same_start_ts_refs = 0;
        if (write_info.short_value().empty()) {
          auto ref_it = remaining_older_put_refs_on_key.find(write_info.start_ts());
          if (ref_it != remaining_older_put_refs_on_key.end() && ref_it->second > 0) {
            --(ref_it->second);
            remaining_same_start_ts_refs = ref_it->second;
          }
        }

        if (still_referenced_by_lock) {
          skipped_older_put_on_key = true;
          if (write_info.short_value().empty()) {
            retained_put_start_ts.insert(write_info.start_ts());
          }
          break;
        }
        if (write_info.short_value().empty()) {
          if (retained_put_start_ts.find(write_info.start_ts()) != retained_put_start_ts.end() ||
              blocking_uncleaned_direct_lock || remaining_same_start_ts_refs > 0) {
            auto enq_st = enqueue_delete_unit(write_iter_key, std::string());
            if (!enq_st.ok()) {
              return enq_st;
            }
            DINGO_LOG_IF(WARNING, remaining_same_start_ts_refs == 0) << fmt::format(
                "[txn_gc][data][tenant({})][region({})][type({})][txn] skip deleting data_cf still referenced by "
                "retained Put/Lock version, raw_key: {}, start_ts: {}, gc_write_ts: {}",
                gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
                Helper::StringToHex(write_key), write_info.start_ts(), write_ts);
            break;
          }
          // try get key from data column family. if not exist , do not delete.
          std::string data_key = mvcc::Codec::EncodeKey(write_key, write_info.start_ts());
          std::string data_value;
          auto status = reader->KvGet(Constant::kTxnDataCF, snapshot, data_key, data_value);
          if (status.ok()) {
            auto enq_st = enqueue_delete_unit(write_iter_key, std::move(data_key));
            if (!enq_st.ok()) {
              return enq_st;
            }
          } else if (pb::error::Errno::EKEY_NOT_FOUND == status.error_code()) {
            auto enq_st = enqueue_delete_unit(write_iter_key, std::string());
            if (!enq_st.ok()) {
              return enq_st;
            }
            std::string s = fmt::format(
                "[txn_gc][data][tenant({})][region({})][type({})][txn] key not found.  maybe key already deleted "
                "or txn error. ignore. key: {} raw_key : {}  start_ts : {} status : {} write_info: {}",
                gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
                Helper::StringToHex(data_key), Helper::StringToHex(write_key), write_info.start_ts(),
                status.error_cstr(), write_info.ShortDebugString());
            DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << s;
          } else {
            std::string s = fmt::format(
                "[txn_gc][data][tenant({})][region({})][type({})][txn] get key failed. key: {} raw_key : {}  "
                "start_ts : {} status : {} write_info: {}",
                gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
                Helper::StringToHex(data_key), Helper::StringToHex(write_key), write_info.start_ts(),
                status.error_cstr(), write_info.ShortDebugString());
            DINGO_LOG(ERROR) << s;
            return status;
          }
        } else {
          auto enq_st = enqueue_delete_unit(write_iter_key, std::string());
          if (!enq_st.ok()) {
            return enq_st;
          }
        }
        break;
      }
      case pb::store::Delete: {
        if (!seen_put_or_delete_le_safe_point_ts) {
          seen_put_or_delete_le_safe_point_ts = true;
          if (!still_referenced_by_lock) {
            pending_first_delete_write_key = std::string(write_iter_key);
          }
        } else if (!still_referenced_by_lock) {
          auto enq_st = enqueue_delete_unit(write_iter_key, std::string());
          if (!enq_st.ok()) {
            return enq_st;
          }
        }
        break;
      }

      case pb::store::Rollback: {
        if (!still_referenced_by_lock) {
          auto enq_st = enqueue_delete_unit(write_iter_key, std::string());
          if (!enq_st.ok()) {
            return enq_st;
          }
        }
        break;
      }
      case pb::store::Lock:
        [[fallthrough]];
      case pb::store::PutIfAbsent:
        [[fallthrough]];
      case pb::store::None:
        [[fallthrough]];
      case pb::store::Op_INT_MIN_SENTINEL_DO_NOT_USE_:
        [[fallthrough]];
      case pb::store::Op_INT_MAX_SENTINEL_DO_NOT_USE_:
        [[fallthrough]];
      default: {
        std::string s = fmt::format(
            "[txn_gc][write][tenant({})][region({})][type({})][txn] invalid pb::store::Op type : {} type string : "
            "{} , write_iter->key : {}  write_key : {}  write_ts : {} write_iter->value : {}",
            gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type), static_cast<int>(op),
            pb::store::Op_Name(op), Helper::StringToHex(write_iter_key), Helper::StringToHex(write_key), write_ts,
            write_info.ShortDebugString());
        DINGO_LOG(ERROR) << s;
        return butil::Status(pb::error::Errno::EINTERNAL, s);
      }
    }

    if (batch_stopped_mid_key) {
      goto _interrupt2;
    }

    // Bound deferred orphan-lock cleanup bytes mid-key as well as across keys so a single key with many historical
    // versions cannot accumulate unbounded deferred_delete_units before flushing its orphan lock.
    if (has_active_orphan_item_for_key && (pending_orphan_bytes + active_orphan_item_bytes) >= kMaxOrphanBatchBytes) {
      move_active_orphan_item_to_pending();
      bool stopped = false;
      auto orphan_st = flush_pending_orphan_cleanups(stopped);
      if (!orphan_st.ok()) {
        return orphan_st;
      }
      if (stopped) {
        goto _interrupt2;
      }
      has_uncleaned_lock_on_key = false;
      uncleaned_lock_ts_on_key = 0;
    }
    write_iter->Next();
  }

  {
    auto iter_st = write_iter->Status();
    if (!iter_st.ok()) {
      DINGO_LOG(ERROR) << fmt::format("[txn_gc][write][tenant({})][region({})] write_iter error: {}",
                                      gc_safe_point->GetTenantId(), region_id, iter_st.error_str());
      return iter_st;
    }
    bool fin_stopped = false;
    auto fin_st = finalize_current_key(last_write_key.empty() ? write_key : last_write_key, fin_stopped);
    if (!fin_st.ok()) {
      return fin_st;
    }
    if (fin_stopped) {
      goto _interrupt2;
    }
    if (!pending_orphan_items.empty()) {
      bool stopped = false;
      auto orphan_st = flush_pending_orphan_cleanups(stopped);
      if (!orphan_st.ok()) {
        return orphan_st;
      }
      if (stopped) {
        goto _interrupt2;
      }
    }
  }

_interrupt1:
  {
    auto [internal_gc_stop, internal_safe_point_ts] = gc_safe_point->GetGcFlagAndSafePointTs();
    if (internal_gc_stop) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
          << fmt::format("[txn_gc][tenant({})][region({})][type({})][txn] set internal_gc_stop stop, return",
                         gc_safe_point->GetTenantId(), ctx->RegionId(), pb::common::RegionType_Name(type));
      goto _interrupt2;
    }

    if (safe_point_ts < internal_safe_point_ts) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
          "[txn_gc][tenant({})][region({})][type({})][txn] current safe_point_ts : {}. newest safe_point_ts : {}. "
          "Don't worry, we'll deal with it next time. ignore.",
          gc_safe_point->GetTenantId(), ctx->RegionId(), pb::common::RegionType_Name(type), safe_point_ts,
          internal_safe_point_ts);
    }

    const size_t batch_delete_count = kv_deletes_lock.size() + kv_deletes_write.size() + kv_deletes_data.size();
    bool final_stopped = false;
    auto flush_st =
        DoFinalWorkForTxnGc(raft_engine, ctx, reader, snapshot, write_key, gc_safe_point->GetTenantId(), type,
                            safe_point_ts, kv_deletes_lock, kv_deletes_data, kv_deletes_write, lock_start_key,
                            lock_end_key, last_lock_start_key, last_lock_end_key, gc_safe_point, &final_stopped);
    current_batch_delete_bytes = 0;
    if (!flush_st.ok()) {
      return flush_st;
    }
    if (!final_stopped) {
      total_delete_count += batch_delete_count;
    }
  }

_interrupt2:
  end_time_ms = Helper::TimestampMs();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
      "[txn_gc][statics][tenant({})][region({})][type({})][txn] end region start_key: {} end_key: {} safe_point_ts "
      ": {} time consuming : {} ms total_delete_count : {} total_iter_count : {} ",
      gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type), Helper::StringToHex(region_start_key),
      Helper::StringToHex(region_end_key), safe_point_ts, (end_time_ms - start_time_ms), total_delete_count,
      total_iter_count);

  return butil::Status();
}

butil::Status TxnEngineHelper::DoGcCoreNonTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                              std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                              int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                              const std::string &region_start_key, const std::string &region_end_key) {
  if (safe_point_ts <= 0) {
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "safe_point_ts must be positive");
  }
  if (gc_safe_point == nullptr) {
    return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, "gc_safe_point is nullptr");
  }
  {
    auto [entry_gc_stop, authoritative_safe_point_ts] = gc_safe_point->GetGcFlagAndSafePointTs();
    if (authoritative_safe_point_ts <= 0 || safe_point_ts > authoritative_safe_point_ts) {
      std::string msg =
          fmt::format("requested safe_point_ts {} exceeds confirmed tenant({}) safe_point_ts {}", safe_point_ts,
                      gc_safe_point->GetTenantId(), authoritative_safe_point_ts);
      DINGO_LOG(WARNING) << fmt::format("[txn_gc][region({})] DoGcCoreNonTxn rejected: {}", ctx->RegionId(), msg);
      return butil::Status(pb::error::Errno::EILLEGAL_PARAMTETERS, msg);
    }
    if (entry_gc_stop) {
      return butil::Status::OK();
    }
  }
  if (raw_engine == nullptr) {
    return butil::Status(pb::error::Errno::EINTERNAL, "raw_engine is nullptr");
  }

  store::RegionPtr region = Server::GetInstance().GetRegion(ctx->RegionId());
  if (region == nullptr) {
    std::string s = fmt::format("[txn_gc][tenant({})][region({})][nontxn]  region not found.",
                                gc_safe_point->GetTenantId(), ctx->RegionId());
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, s);
  }

  int64_t start_time_ms = Helper::TimestampMs();
  int64_t end_time_ms = 0;
  int64_t total_delete_count = 0;
  int64_t total_iter_count = 0;
  int64_t region_id = ctx->RegionId();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
      "[txn_gc][statics][tenant({})][region({})][type({})][nontxn] start region start_key: {} end_key: {} "
      "safe_point_ts : {}",
      gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type), Helper::StringToHex(region_start_key),
      Helper::StringToHex(region_end_key), safe_point_ts);

  std::vector<std::string> kv_deletes_default;
  std::vector<std::string> kv_deletes_scalar;
  std::vector<std::string> kv_deletes_table;
  std::vector<std::string> kv_deletes_scalar_speedup;
#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
  std::vector<std::string> kv_deletes_use_document;
  bool enable_scalar_speed_up_with_document_wrap = false;
  if (type == pb::common::RegionType::INDEX_REGION) {
    const pb::common::RegionDefinition &definition = region->Definition();
    bool enable_scalar_speed_up_with_document =
        definition.index_parameter().vector_index_parameter().enable_scalar_speed_up_with_document();
    if (enable_scalar_speed_up_with_document && region->DocumentIndexWrapper()) {
      enable_scalar_speed_up_with_document_wrap = true;
    }
  }
#endif

  RawEngine::ReaderPtr reader = raw_engine->Reader();
  if (reader == nullptr) {
    return butil::Status(pb::error::Errno::EINTERNAL, "raw_engine reader is nullptr");
  }
  std::shared_ptr<Snapshot> snapshot = raw_engine->GetSnapshot();
  if (snapshot == nullptr) {
    return butil::Status(pb::error::Errno::EINTERNAL, "get non-txn gc snapshot failed");
  }

  IteratorOptions default_iter_options;
  default_iter_options.lower_bound = mvcc::Codec::EncodeKey(region_start_key, Constant::kMaxVer);
  default_iter_options.upper_bound = mvcc::Codec::EncodeKey(region_end_key, Constant::kMaxVer);

  const std::string &cf_name =
      (type == pb::common::RegionType::INDEX_REGION ? Constant::kVectorDataCF : Constant::kStoreDataCF);

  auto default_iter = reader->NewIterator(cf_name, snapshot, default_iter_options);
  if (nullptr == default_iter) {
    std::string s = fmt::format(
        "[txn_gc][write][tenant({})][region({})][type({})][nontxn] NewIterator failed.  start_key: {} end_key: {} ",
        gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
        Helper::StringToHex(region_start_key), Helper::StringToHex(region_end_key));
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EINTERNAL, s);
  }

  default_iter->Seek(default_iter_options.lower_bound);

  // this var is too long. this is important var. do not cut down it.
  bool is_exist_default_key_if_ts_gt_safe_point_ts = false;
  // this var is too long. this is important var. do not cut down it.
  bool is_first_put_key_if_ts_le_safe_point_ts = true;

  std::string default_key;
  std::string last_default_key;

  char prefix = '\0';
  int64_t region_part_id = 0;
  if (type == pb::common::RegionType::INDEX_REGION) {
    prefix = region->GetKeyPrefix();
    region_part_id = region->PartitionId();
  }

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
  auto lambda_emplace_back_function =
      [&region, &prefix, &region_part_id, &kv_deletes_default, &kv_deletes_scalar, &kv_deletes_table,
       &kv_deletes_scalar_speedup, &kv_deletes_use_document, enable_scalar_speed_up_with_document_wrap](
#else
  auto lambda_emplace_back_function =
      [&region, &prefix, &region_part_id, &kv_deletes_default, &kv_deletes_scalar, &kv_deletes_table,
       &kv_deletes_scalar_speedup](
#endif
          pb::common::RegionType type, std::string_view default_iter_key, int64_t vector_id, int64_t default_ts) {
        kv_deletes_default.emplace_back(std::string(default_iter_key));
        if (type == pb::common::RegionType::INDEX_REGION) {
          kv_deletes_scalar.emplace_back(std::string(default_iter_key));
          kv_deletes_table.emplace_back(std::string(default_iter_key));
          pb::common::ScalarSchema scalar_schema = region->ScalarSchema();
          for (const auto &fields : scalar_schema.fields()) {
            if (fields.enable_speed_up()) {
              std::string encode_key_with_ts =
                  VectorCodec::EncodeVectorKey(prefix, region_part_id, vector_id, fields.key(), default_ts);
              kv_deletes_scalar_speedup.emplace_back(std::move(encode_key_with_ts));
            }
          }
#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
          if (enable_scalar_speed_up_with_document_wrap) {
            kv_deletes_use_document.emplace_back(default_iter_key);
          }
#endif
        }
      };

  while (default_iter->Valid()) {
    total_iter_count++;
    std::string_view default_iter_key = default_iter->Key();
    std::string_view default_iter_value = default_iter->Value();
    int64_t default_ts = 0;

    auto ret = mvcc::Codec::DecodeKey(default_iter_key, default_key, default_ts);
    if (!ret) {
      std::string s =
          fmt::format("[txn_gc][decode][tenant({})][region({})][type({})][nontxn] decode key failed, key : {} ",
                      gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
                      Helper::StringToHex(default_iter_key));
      DINGO_LOG(FATAL) << s;
    }

    int64_t vector_id = 0;
    int64_t partition_id = 0;

    if (type == pb::common::RegionType::INDEX_REGION) {
      VectorCodec::DecodeFromEncodeKeyWithTs(std::string(default_iter_key), partition_id, vector_id);
      if (region_part_id != partition_id) {
        std::string s = fmt::format(
            "[txn_gc][decode][tenant({})][region({})][type({})][nontxn] decode  region_part_id({}) != "
            "partition_id({}), "
            "key : {} ",
            gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type), region_part_id, partition_id,
            Helper::StringToHex(default_iter_key));
        DINGO_LOG(FATAL) << s;
      }
    }

    if (last_default_key != default_key) {
      last_default_key = default_key;
      is_exist_default_key_if_ts_gt_safe_point_ts = false;
      is_first_put_key_if_ts_le_safe_point_ts = true;

      if (default_ts > safe_point_ts) {
        is_exist_default_key_if_ts_gt_safe_point_ts = true;
        is_first_put_key_if_ts_le_safe_point_ts = false;
      }
    }

    if (default_ts > safe_point_ts) {
      default_iter->Next();
      continue;
    }

    mvcc::ValueFlag value_flag = mvcc::Codec::GetValueFlag(default_iter_value);
    switch (value_flag) {
      case mvcc::ValueFlag::kPut: {
        if (!is_exist_default_key_if_ts_gt_safe_point_ts) {
          if (is_first_put_key_if_ts_le_safe_point_ts) {
            is_first_put_key_if_ts_le_safe_point_ts = false;
            is_exist_default_key_if_ts_gt_safe_point_ts = true;
            default_iter->Next();
            continue;
          }
        }

        lambda_emplace_back_function(type, default_iter_key, vector_id, default_ts);
        break;
      }
      case mvcc::ValueFlag::kPutTTL: {
        // note: The first occurrence of the expired key has been deleted.
        if (!is_exist_default_key_if_ts_gt_safe_point_ts) {
          if (is_first_put_key_if_ts_le_safe_point_ts) {
            is_first_put_key_if_ts_le_safe_point_ts = false;
            is_exist_default_key_if_ts_gt_safe_point_ts = true;
            int64_t ttl = mvcc::Codec::GetValueTTL(default_iter_value);
            if (start_time_ms <= ttl) {
              // ttl not expired
              default_iter->Next();
              continue;
            }
          }
        }
        lambda_emplace_back_function(type, default_iter_key, vector_id, default_ts);
        break;
      }

      case mvcc::ValueFlag::kDelete: {
        if (!is_exist_default_key_if_ts_gt_safe_point_ts) {
          if (is_first_put_key_if_ts_le_safe_point_ts) {
            is_first_put_key_if_ts_le_safe_point_ts = false;
            is_exist_default_key_if_ts_gt_safe_point_ts = true;
          }
        }
        lambda_emplace_back_function(type, default_iter_key, vector_id, default_ts);
        break;
      }

      default: {
        std::string s =
            fmt::format("[txn_gc][tenant({})][region({})][type({})][nontxn] invalid mvcc value flag : {}, value : {} ",
                        gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type),
                        static_cast<int>(value_flag), Helper::StringToHex(default_iter_value));
        DINGO_LOG(FATAL) << s;
      }
    }

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
    if ((kv_deletes_default.size() + kv_deletes_scalar.size() + kv_deletes_table.size() +
         kv_deletes_scalar_speedup.size() + kv_deletes_use_document.size()) >= FLAGS_gc_delete_batch_count) {
#else
    if ((kv_deletes_default.size() + kv_deletes_scalar.size() + kv_deletes_table.size() +
         kv_deletes_scalar_speedup.size()) >= FLAGS_gc_delete_batch_count) {
#endif
      auto [internal_gc_stop, internal_safe_point_ts] = gc_safe_point->GetGcFlagAndSafePointTs();
      if (internal_gc_stop) {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
            "[txn_gc][tenant({})][region({})][type({})][nontxn] gc_stop set stop.  start_key : {} end_key : {}. "
            "return",
            gc_safe_point->GetTenantId(), ctx->RegionId(), pb::common::RegionType_Name(type),
            Helper::StringToHex(region_start_key), Helper::StringToHex(region_end_key));
        goto _interrupt1;
      }

      if (safe_point_ts < internal_safe_point_ts) {
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
            "[txn_gc][tenant({})][region({})][type({})][nontxn] current safe_point_ts : {}. newest safe_point_ts "
            ": "
            "{}. "
            "Don't worry, we'll deal with it next time. ignore.  start_key : {} end_key : {}",
            gc_safe_point->GetTenantId(), ctx->RegionId(), pb::common::RegionType_Name(type), safe_point_ts,
            internal_safe_point_ts, Helper::StringToHex(region_start_key), Helper::StringToHex(region_end_key));
      }

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
      const size_t batch_del_cnt = kv_deletes_default.size() + kv_deletes_scalar.size() + kv_deletes_table.size() +
                                   kv_deletes_scalar_speedup.size() + kv_deletes_use_document.size();
      bool final_stopped = false;
      auto flush_st = DoFinalWorkForNonTxnGc(raft_engine, ctx, gc_safe_point->GetTenantId(), type, kv_deletes_default,
                                             kv_deletes_scalar, kv_deletes_table, kv_deletes_scalar_speedup,
                                             kv_deletes_use_document, gc_safe_point, &final_stopped);
#else
      const size_t batch_del_cnt = kv_deletes_default.size() + kv_deletes_scalar.size() + kv_deletes_table.size() +
                                   kv_deletes_scalar_speedup.size();
      bool final_stopped = false;
      auto flush_st = DoFinalWorkForNonTxnGc(raft_engine, ctx, gc_safe_point->GetTenantId(), type, kv_deletes_default,
                                             kv_deletes_scalar, kv_deletes_table, kv_deletes_scalar_speedup,
                                             gc_safe_point, &final_stopped);
#endif
      if (!flush_st.ok()) {
        return flush_st;
      }
      if (final_stopped) {
        goto _interrupt2;
      }
      total_delete_count += batch_del_cnt;
    }

    default_iter->Next();
  }

_interrupt1:
  {
    auto [internal_gc_stop, internal_safe_point_ts] = gc_safe_point->GetGcFlagAndSafePointTs();
    if (internal_gc_stop) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
          << fmt::format("[txn_gc][tenant({})][region({})][type({})][nontxn] set internal_gc_stop stop, return",
                         gc_safe_point->GetTenantId(), ctx->RegionId(), pb::common::RegionType_Name(type));

      goto _interrupt2;
    }

    if (safe_point_ts < internal_safe_point_ts) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
          "[txn_gc][tenant({})][region({})][type({})][nontxn] current safe_point_ts : {}. newest safe_point_ts : "
          "{}. "
          "Don't worry, we'll deal with it next time. ignore.",
          gc_safe_point->GetTenantId(), ctx->RegionId(), pb::common::RegionType_Name(type), safe_point_ts,
          internal_safe_point_ts);
    }

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
    const size_t batch_del_cnt = kv_deletes_default.size() + kv_deletes_scalar.size() + kv_deletes_table.size() +
                                 kv_deletes_scalar_speedup.size() + kv_deletes_use_document.size();
    bool final_stopped = false;
    auto flush_st = DoFinalWorkForNonTxnGc(raft_engine, ctx, gc_safe_point->GetTenantId(), type, kv_deletes_default,
                                           kv_deletes_scalar, kv_deletes_table, kv_deletes_scalar_speedup,
                                           kv_deletes_use_document, gc_safe_point, &final_stopped);
#else
    const size_t batch_del_cnt = kv_deletes_default.size() + kv_deletes_scalar.size() + kv_deletes_table.size() +
                                 kv_deletes_scalar_speedup.size();
    bool final_stopped = false;
    auto flush_st = DoFinalWorkForNonTxnGc(raft_engine, ctx, gc_safe_point->GetTenantId(), type, kv_deletes_default,
                                           kv_deletes_scalar, kv_deletes_table, kv_deletes_scalar_speedup,
                                           gc_safe_point, &final_stopped);
#endif
    if (!flush_st.ok()) {
      return flush_st;
    }
    if (!final_stopped) {
      total_delete_count += batch_del_cnt;
    }
  }

_interrupt2:
  end_time_ms = Helper::TimestampMs();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
      "[txn_gc][statics][tenant({})][region({})][type({})][nontxn] end region start_key: {} end_key: {} "
      "safe_point_ts "
      ": {} time  consuming : {} ms total_delete_count : {} total_iter_count : {}",
      gc_safe_point->GetTenantId(), region_id, pb::common::RegionType_Name(type), Helper::StringToHex(region_start_key),
      Helper::StringToHex(region_end_key), safe_point_ts, (end_time_ms - start_time_ms), total_delete_count,
      total_iter_count);

  return butil::Status();
}

butil::Status TxnEngineHelper::DoGcForStoreTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                               std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                               int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                               const std::string &region_start_key, const std::string &region_end_key) {
  return DoGcCoreTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                     region_end_key);
}

butil::Status TxnEngineHelper::DoGcForStoreNonTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                                  std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                                  int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                                  const std::string &region_start_key,
                                                  const std::string &region_end_key) {
  return DoGcCoreNonTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                        region_end_key);
}

butil::Status TxnEngineHelper::DoGcForIndexTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                               std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                               int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                               const std::string &region_start_key, const std::string &region_end_key) {
  return DoGcCoreTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                     region_end_key);
}
butil::Status TxnEngineHelper::DoGcForIndexNonTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                                  std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                                  int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                                  const std::string &region_start_key,
                                                  const std::string &region_end_key) {
  return DoGcCoreNonTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                        region_end_key);
}

butil::Status TxnEngineHelper::DoGcForDocumentTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                                  std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                                  int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                                  const std::string &region_start_key,
                                                  const std::string &region_end_key) {
  return DoGcCoreTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                     region_end_key);
}
butil::Status TxnEngineHelper::DoGcForDocumentNonTxn(RawEnginePtr raw_engine, std::shared_ptr<Engine> raft_engine,
                                                     std::shared_ptr<Context> ctx, pb::common::RegionType type,
                                                     int64_t safe_point_ts, std::shared_ptr<GCSafePoint> gc_safe_point,
                                                     const std::string &region_start_key,
                                                     const std::string &region_end_key) {
  return DoGcCoreNonTxn(raw_engine, raft_engine, ctx, type, safe_point_ts, gc_safe_point, region_start_key,
                        region_end_key);
}

bvar::LatencyRecorder g_txn_check_lock_for_gc_latency("dingo_txn_check_lock_for_gc");

butil::Status TxnEngineHelper::CheckLockForTxnGc(RawEngine::ReaderPtr reader, std::shared_ptr<Snapshot> snapshot,
                                                 const std::string &start_key, const std::string &end_key,
                                                 int64_t safe_point_ts, int64_t region_id, int64_t tenant_id,
                                                 pb::common::RegionType type,
                                                 std::shared_ptr<GCSafePoint> gc_safe_point) {
  BvarLatencyGuard bvar_guard(&g_txn_check_lock_for_gc_latency);

  auto lambda_get_raw_key_function = [](std::string_view lock_iter_key) {
    std::string lock_key;
    int64_t ts = 0;
    mvcc::Codec::DecodeKey(lock_iter_key, lock_key, ts);
    return lock_key;
  };

  constexpr int64_t kMaxGcLockDetailErrorLogCount = 10;
  int64_t total_count = 0;
  int64_t failed_count = 0;

  auto lambda_add_error_statics_function = [&total_count, &failed_count]() {
    failed_count++;
    total_count++;
  };

  IteratorOptions lock_iter_options;
  lock_iter_options.lower_bound = mvcc::Codec::EncodeKey(start_key, Constant::kLockVer);
  lock_iter_options.upper_bound = mvcc::Codec::EncodeKey(end_key, 0);

  std::shared_ptr<dingodb::Iterator> lock_iter = reader->NewIterator(Constant::kTxnLockCF, snapshot, lock_iter_options);
  if (nullptr == lock_iter) {
    std::string s = fmt::format(
        "[txn_gc][lock][tenant({})][region({})][type({})][txn] NewIterator failed, start_key: {} end_key : {} "
        "safe_point_ts : {}",
        tenant_id, region_id, pb::common::RegionType_Name(type), Helper::StringToHex(start_key),
        Helper::StringToHex(end_key), safe_point_ts);
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EINTERNAL, s);
  }

  lock_iter->Seek(lock_iter_options.lower_bound);
  if (!lock_iter->Status().ok()) {
    return lock_iter->Status();
  }

  while (lock_iter->Valid()) {
    if ((total_count & 255) == 0 && gc_safe_point != nullptr && gc_safe_point->GetGcFlagAndSafePointTs().first) {
      return butil::Status::OK();
    }
    std::string_view lock_iter_key = lock_iter->Key();
    std::string_view lock_iter_value = lock_iter->Value();
    std::string decoded_lock_key;
    int64_t decoded_lock_ver = 0;
    if (!mvcc::Codec::DecodeKey(lock_iter_key, decoded_lock_key, decoded_lock_ver) ||
        decoded_lock_ver != Constant::kLockVer ||
        lock_iter_key != mvcc::Codec::EncodeKey(decoded_lock_key, Constant::kLockVer)) {
      std::string err = fmt::format(
          "[txn_gc][lock][tenant({})][region({})][type({})][txn] invalid lock_cf key: {} safe_point_ts : {}",
          tenant_id, region_id, pb::common::RegionType_Name(type), Helper::StringToHex(lock_iter_key), safe_point_ts);
      DINGO_LOG(ERROR) << err;
      return butil::Status(pb::error::Errno::EINTERNAL, err);
    }

    if (lock_iter_value.empty()) {
      std::string err = fmt::format(
          "[txn_gc][lock][tenant({})][region({})][type({})][txn] lock info empty. lock_iter_key: {} lock_key : {} "
          "safe_point_ts : {}",
          tenant_id, region_id, pb::common::RegionType_Name(type), Helper::StringToHex(lock_iter_key),
          Helper::StringToHex(decoded_lock_key), safe_point_ts);
      DINGO_LOG(ERROR) << err;
      return butil::Status(pb::error::Errno::EINTERNAL, err);
    }

    pb::store::LockInfo lock_info;
    bool parse_success = lock_info.ParseFromArray(lock_iter_value.data(), lock_iter_value.size());
    if (!parse_success) {
      std::string err = fmt::format(
          "[txn_gc][lock][tenant({})][region({})][type({})][txn] parse lock info failed, lock_iter_key : {} "
          "lock_key: {} , lock_value : {} safe_point_ts : {}",
          tenant_id, region_id, pb::common::RegionType_Name(type), Helper::StringToHex(lock_iter_key),
          Helper::StringToHex(decoded_lock_key), Helper::StringToHex(lock_iter_value), safe_point_ts);
      DINGO_LOG(ERROR) << err;
      return butil::Status(pb::error::Errno::EINTERNAL, err);
    }
    auto lock_valid_st = ValidateDecodedLockPayload(decoded_lock_key, lock_iter_key, lock_info);
    if (!lock_valid_st.ok()) {
      std::string err = fmt::format(
          "[txn_gc][lock][tenant({})][region({})][type({})][txn] invalid lock payload for key {}: {}", tenant_id,
          region_id, pb::common::RegionType_Name(type), Helper::StringToHex(decoded_lock_key),
          lock_valid_st.error_str());
      DINGO_LOG(ERROR) << err;
      return butil::Status(pb::error::Errno::EINTERNAL, err);
    }

    int64_t lock_ts = lock_info.lock_ts();
    if (lock_ts <= safe_point_ts) {
      if (failed_count < kMaxGcLockDetailErrorLogCount) {
        DINGO_LOG(ERROR) << fmt::format(
            "[txn_gc][lock][tenant({})][region({})][type({})][txn] find lock error. exist lock_ts : {} <= "
            "safe_point_ts : {}, lock_iter_key : {} lock_key: {} , safe_point_ts : {} lock_value : {}",
            tenant_id, region_id, pb::common::RegionType_Name(type), lock_ts, safe_point_ts,
            Helper::StringToHex(lock_iter_key), Helper::StringToHex(lambda_get_raw_key_function(lock_iter_key)),
            safe_point_ts, lock_info.ShortDebugString());
      }
      lambda_add_error_statics_function();
      lock_iter->Next();
      continue;
    }

    lock_iter->Next();
    total_count++;
  }

  if (!lock_iter->Status().ok()) {
    DINGO_LOG(ERROR) << fmt::format("[txn_gc][lock][tenant({})][region({})] lock_iter error: {}", tenant_id, region_id,
                                    lock_iter->Status().error_str());
    return lock_iter->Status();
  }

  std::string s = fmt::format(
      "[txn_gc][lock][tenant({})][region({})][type({})][txn] scan lock column family. start_key : {} end_key : {} "
      "safe_point_ts : {} total : {} success : {} failed : {}",
      tenant_id, region_id, pb::common::RegionType_Name(type), Helper::StringToHex(start_key),
      Helper::StringToHex(end_key), safe_point_ts, total_count, (total_count - failed_count), failed_count);
  DINGO_LOG_IF(ERROR, failed_count > 0) << s;
  DINGO_LOG_IF(INFO, failed_count == 0 && FLAGS_dingo_log_switch_txn_gc_detail) << s;

  return butil::Status();
}

bvar::LatencyRecorder g_txn_raft_engine_write_for_gc_latency("dingo_txn_raft_engine_write_for_gc");

butil::Status TxnEngineHelper::RaftEngineWriteForTxnGc(std::shared_ptr<Engine> raft_engine,
                                                       std::shared_ptr<Context> ctx,
                                                       const std::vector<std::string> &kv_deletes_lock,
                                                       const std::vector<std::string> &kv_deletes_data,
                                                       const std::vector<std::string> &kv_deletes_write,
                                                       int64_t tenant_id, pb::common::RegionType type) {
  BvarLatencyGuard bvar_guard(&g_txn_raft_engine_write_for_gc_latency);

  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();

  pb::raft::DeletesWithCf *write_dels = nullptr;
  if (!kv_deletes_write.empty()) {
    write_dels = cf_put_delete->add_deletes_with_cf();
    write_dels->set_cf_name(Constant::kTxnWriteCF);
    for (const auto &key_del : kv_deletes_write) {
      write_dels->add_keys(key_del);
    }
  }

  pb::raft::DeletesWithCf *lock_dels = nullptr;
  if (!kv_deletes_lock.empty()) {
    lock_dels = cf_put_delete->add_deletes_with_cf();
    lock_dels->set_cf_name(Constant::kTxnLockCF);
    for (const auto &key_del : kv_deletes_lock) {
      lock_dels->add_keys(key_del);
    }
  }

  pb::raft::DeletesWithCf *data_dels = nullptr;
  if (!kv_deletes_data.empty()) {
    data_dels = cf_put_delete->add_deletes_with_cf();
    data_dels->set_cf_name(Constant::kTxnDataCF);
    for (const auto &key_del : kv_deletes_data) {
      data_dels->add_keys(key_del);
    }
  }

  if (nullptr == write_dels && nullptr == lock_dels && nullptr == data_dels) {
    return butil::Status::OK();
  }

  // Replicate the Region's monotonic physical GC safe-point floor in the exact same Raft log entry and RocksDB
  // WriteBatch as any physical GC deletions so every Raft replica atomically persists the safe-point floor with the
  // deleted records.
  if (ctx != nullptr && ctx->RegionId() > 0) {
    auto gc_region = Server::GetInstance().GetRegion(ctx->RegionId());
    const int64_t region_gc_sp = (gc_region != nullptr) ? gc_region->TxnGcSafePointTs() : 0;
    if (region_gc_sp > 0) {
      auto *meta_puts = cf_put_delete->add_puts_with_cf();
      meta_puts->set_cf_name(Constant::kStoreMetaCF);
      auto *meta_kv = meta_puts->add_kvs();
      meta_kv->set_key(store::Region::GenTxnGcSafePointMetaKey(ctx->RegionId()));
      meta_kv->set_value(std::to_string(region_gc_sp));
    }
  }

  if (txn_raft_request.ByteSizeLong() == 0) {
    return butil::Status::OK();
  }
#if defined(ENABLE_GC_MOCK)
  if (!kv_deletes_write.empty()) ctx->Writer()->KvBatchPutAndDelete(Constant::kTxnWriteCF, {}, kv_deletes_write);
  if (!kv_deletes_lock.empty()) ctx->Writer()->KvBatchPutAndDelete(Constant::kTxnLockCF, {}, kv_deletes_lock);
  if (!kv_deletes_data.empty()) ctx->Writer()->KvBatchPutAndDelete(Constant::kTxnDataCF, {}, kv_deletes_data);
  return butil::Status::OK();
#else
  if (nullptr == raft_engine) {
    return butil::Status::OK();
  }

  return RaftEngineWrite(raft_engine, ctx, txn_raft_request, tenant_id, type, "RaftEngineWriteForTxnGc");
#endif
}

butil::Status TxnEngineHelper::RaftEngineWriteForNonTxnStoreAndDocumentGc(
    std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
    const std::vector<std::string> &kv_deletes_default, int64_t tenant_id, pb::common::RegionType type) {
  BvarLatencyGuard bvar_guard(&g_txn_raft_engine_write_for_gc_latency);

  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();

  pb::raft::DeletesWithCf *default_dels = nullptr;
  if (!kv_deletes_default.empty()) {
    default_dels = cf_put_delete->add_deletes_with_cf();
    default_dels->set_cf_name(Constant::kStoreDataCF);
    for (const auto &key_del : kv_deletes_default) {
      default_dels->add_keys(key_del);
    }
  }

  if (nullptr == default_dels) {
    return butil::Status::OK();
  }

  if (txn_raft_request.ByteSizeLong() == 0) {
    return butil::Status::OK();
  }
#if defined(ENABLE_GC_MOCK)
  if (!kv_deletes_default.empty()) ctx->Writer()->KvBatchPutAndDelete(Constant::kStoreDataCF, {}, kv_deletes_default);

  return butil::Status::OK();
#else

  if (nullptr == raft_engine) {
    return butil::Status::OK();
  }

  return RaftEngineWrite(raft_engine, ctx, txn_raft_request, tenant_id, type,
                         "RaftEngineWriteForNonTxnStoreAndDocumentGc");
#endif
}

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
butil::Status TxnEngineHelper::RaftEngineWriteForNonTxnIndexGc(
    std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
    const std::vector<std::string> &kv_deletes_default, const std::vector<std::string> &kv_deletes_scalar,
    const std::vector<std::string> &kv_deletes_table, const std::vector<std::string> &kv_deletes_scalar_speedup,
    const std::vector<std::string> &kv_deletes_use_document, int64_t tenant_id, pb::common::RegionType type) {
#else
butil::Status TxnEngineHelper::RaftEngineWriteForNonTxnIndexGc(
    std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
    const std::vector<std::string> &kv_deletes_default, const std::vector<std::string> &kv_deletes_scalar,
    const std::vector<std::string> &kv_deletes_table, const std::vector<std::string> &kv_deletes_scalar_speedup,
    int64_t tenant_id, pb::common::RegionType type) {
#endif
  BvarLatencyGuard bvar_guard(&g_txn_raft_engine_write_for_gc_latency);

  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();

  pb::raft::DeletesWithCf *default_dels = nullptr;
  if (!kv_deletes_default.empty()) {
    default_dels = cf_put_delete->add_deletes_with_cf();
    default_dels->set_cf_name(Constant::kVectorDataCF);
    for (const auto &key_del : kv_deletes_default) {
      default_dels->add_keys(key_del);
    }
  }

  pb::raft::DeletesWithCf *scalar_dels = nullptr;
  if (!kv_deletes_scalar.empty()) {
    scalar_dels = cf_put_delete->add_deletes_with_cf();
    scalar_dels->set_cf_name(Constant::kVectorScalarCF);
    for (const auto &key_del : kv_deletes_scalar) {
      scalar_dels->add_keys(key_del);
    }
  }

  pb::raft::DeletesWithCf *table_dels = nullptr;
  if (!kv_deletes_table.empty()) {
    table_dels = cf_put_delete->add_deletes_with_cf();
    table_dels->set_cf_name(Constant::kVectorTableCF);
    for (const auto &key_del : kv_deletes_table) {
      table_dels->add_keys(key_del);
    }
  }

  pb::raft::DeletesWithCf *scalar_speedup_dels = nullptr;
  if (!kv_deletes_scalar_speedup.empty()) {
    scalar_speedup_dels = cf_put_delete->add_deletes_with_cf();
    scalar_speedup_dels->set_cf_name(Constant::kVectorScalarKeySpeedUpCF);
    for (const auto &key_del : kv_deletes_scalar_speedup) {
      scalar_speedup_dels->add_keys(key_del);
    }
  }

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
  pb::raft::DeletesWithCf *use_document_dels = nullptr;
  if (!kv_deletes_use_document.empty()) {
    use_document_dels = cf_put_delete->add_deletes_with_cf();
    use_document_dels->set_cf_name(Constant::kVectorScalarUseDocumentCF);
    for (const auto &key_del : kv_deletes_use_document) {
      use_document_dels->add_keys(key_del);
    }
  }
#endif

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
  if (nullptr == default_dels && nullptr == scalar_dels && nullptr == table_dels && nullptr == scalar_speedup_dels &&
      nullptr == use_document_dels) {
    return butil::Status::OK();
  }
#else
  if (nullptr == default_dels && nullptr == scalar_dels && nullptr == table_dels && nullptr == scalar_speedup_dels) {
    return butil::Status::OK();
  }
#endif

  if (txn_raft_request.ByteSizeLong() == 0) {
    return butil::Status::OK();
  }

#if defined(ENABLE_GC_MOCK)
  if (!kv_deletes_default.empty()) ctx->Writer()->KvBatchPutAndDelete(Constant::kVectorDataCF, {}, kv_deletes_default);
  if (!kv_deletes_scalar.empty()) ctx->Writer()->KvBatchPutAndDelete(Constant::kVectorScalarCF, {}, kv_deletes_scalar);
  if (!kv_deletes_table.empty()) ctx->Writer()->KvBatchPutAndDelete(Constant::kVectorTableCF, {}, kv_deletes_table);
  if (!kv_deletes_scalar_speedup.empty())
    ctx->Writer()->KvBatchPutAndDelete(Constant::kVectorScalarKeySpeedUpCF, {}, kv_deletes_scalar_speedup);
  return butil::Status::OK();
#else
  if (nullptr == raft_engine) {
    return butil::Status::OK();
  }

  return RaftEngineWrite(raft_engine, ctx, txn_raft_request, tenant_id, type, "RaftEngineWriteForNonTxnIndexGc");
#endif
}

butil::Status TxnEngineHelper::RaftEngineWrite(std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
                                               pb::raft::TxnRaftRequest &txn_raft_request, int64_t tenant_id,
                                               pb::common::RegionType type, const std::string &name) {
  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    std::string s = fmt::format("[txn_gc][tenant({})][region({})][type({})][nontxn] {}, write failed, status: {}",
                                tenant_id, ctx->RegionId(), pb::common::RegionType_Name(type), name, ret.error_str());
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, s);
  }

  return ret;
}

bvar::LatencyRecorder g_txn_do_final_work_for_gc_latency("dingo_txn_do_final_work_for_gc");

butil::Status TxnEngineHelper::DoFinalWorkForTxnGc(
    std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx, RawEngine::ReaderPtr reader,
    std::shared_ptr<Snapshot> snapshot, const std::string &write_key, int64_t tenant_id, pb::common::RegionType type,
    int64_t safe_point_ts, std::vector<std::string> &kv_deletes_lock, std::vector<std::string> &kv_deletes_data,
    std::vector<std::string> &kv_deletes_write, std::string &lock_start_key, std::string &lock_end_key,
    std::string &last_lock_start_key, std::string &last_lock_end_key, std::shared_ptr<GCSafePoint> gc_safe_point,
    bool *stopped_out) {
  BvarLatencyGuard bvar_guard(&g_txn_do_final_work_for_gc_latency);
  if (stopped_out != nullptr) {
    *stopped_out = false;
  }

  butil::Status status;
  lock_end_key = write_key;
  if (!lock_start_key.empty() && !lock_end_key.empty() &&
      (lock_start_key != last_lock_start_key || lock_end_key != last_lock_end_key)) {
    status = CheckLockForTxnGc(reader, snapshot, lock_start_key, lock_end_key, safe_point_ts, ctx->RegionId(),
                               tenant_id, type, gc_safe_point);
    if (!status.ok()) {
      std::string s = fmt::format(
          "[txn_gc][lock][tenant({})][region({})][type({})][txn] CheckLockForTxnGc failed. lock_start_key : {} "
          "lock_end_key : {} safe_point_ts : {}. abort GC write. err: ",
          tenant_id, ctx->RegionId(), pb::common::RegionType_Name(type), Helper::StringToHex(lock_start_key),
          Helper::StringToHex(lock_end_key), safe_point_ts);
      DINGO_LOG(ERROR) << s + status.error_str();
      return status;
    }
  }

  // Re-check gc_stop immediately before issuing the deletion write so a stop signal arriving during
  // CheckLockForTxnGc never submits a new Engine::Write batch.
  if (gc_safe_point != nullptr && gc_safe_point->GetGcFlagAndSafePointTs().first) {
    if (stopped_out != nullptr) {
      *stopped_out = true;
    }
    kv_deletes_lock.resize(0);
    kv_deletes_data.resize(0);
    kv_deletes_write.resize(0);
    return butil::Status::OK();
  }

  status =
      RaftEngineWriteForTxnGc(raft_engine, ctx, kv_deletes_lock, kv_deletes_data, kv_deletes_write, tenant_id, type);
  if (!status.ok()) {
    std::string s = fmt::format(
        "[txn_gc][write][tenant({})][region({})][type({})][txn] RaftEngineWriteForTxnGc failed. kv_deletes_lock size "
        ": {} kv_deletes_data size : {} kv_deletes_write : {} safe_point_ts : {}. err: ",
        tenant_id, ctx->RegionId(), pb::common::RegionType_Name(type), kv_deletes_lock.size(), kv_deletes_data.size(),
        kv_deletes_write.size(), safe_point_ts);
    DINGO_LOG(ERROR) << s + status.error_str();
    return status;
  }

  last_lock_start_key = lock_start_key;
  last_lock_end_key = lock_end_key;
  lock_start_key = lock_end_key;
  lock_end_key = "";
  kv_deletes_lock.resize(0);
  kv_deletes_data.resize(0);
  kv_deletes_write.resize(0);

  return butil::Status();
}

#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
butil::Status TxnEngineHelper::DoFinalWorkForNonTxnGc(std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
                                                      int64_t tenant_id, pb::common::RegionType type,
                                                      std::vector<std::string> &kv_deletes_default,
                                                      std::vector<std::string> &kv_deletes_scalar,
                                                      std::vector<std::string> &kv_deletes_table,
                                                      std::vector<std::string> &kv_deletes_scalar_speedup,
                                                      std::vector<std::string> &kv_deletes_use_document,
                                                      std::shared_ptr<GCSafePoint> gc_safe_point, bool *stopped_out) {
#else
butil::Status TxnEngineHelper::DoFinalWorkForNonTxnGc(std::shared_ptr<Engine> raft_engine, std::shared_ptr<Context> ctx,
                                                      int64_t tenant_id, pb::common::RegionType type,
                                                      std::vector<std::string> &kv_deletes_default,
                                                      std::vector<std::string> &kv_deletes_scalar,
                                                      std::vector<std::string> &kv_deletes_table,
                                                      std::vector<std::string> &kv_deletes_scalar_speedup,
                                                      std::shared_ptr<GCSafePoint> gc_safe_point, bool *stopped_out) {
#endif
  BvarLatencyGuard bvar_guard(&g_txn_do_final_work_for_gc_latency);
  if (stopped_out != nullptr) {
    *stopped_out = false;
  }

  if (gc_safe_point != nullptr && gc_safe_point->GetGcFlagAndSafePointTs().first) {
    if (stopped_out != nullptr) {
      *stopped_out = true;
    }
    kv_deletes_default.resize(0);
    kv_deletes_scalar.resize(0);
    kv_deletes_table.resize(0);
    kv_deletes_scalar_speedup.resize(0);
#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
    kv_deletes_use_document.resize(0);
#endif
    return butil::Status::OK();
  }

  butil::Status status;

  if (type == pb::common::RegionType::INDEX_REGION) {
#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
    status = RaftEngineWriteForNonTxnIndexGc(raft_engine, ctx, kv_deletes_default, kv_deletes_scalar, kv_deletes_table,
                                             kv_deletes_scalar_speedup, kv_deletes_use_document, tenant_id, type);
    if (!status.ok()) {
      std::string s = fmt::format(
          "[txn_gc][write][tenant({})][region({})][type({})][nontxn] RaftEngineWriteForNonTxnIndexGc failed. "
          "kv_deletes_default size : {}  kv_deletes_scalar size : {}  kv_deletes_table size : {} "
          "kv_deletes_scalar_speedup size : {}  kv_deletes_use_document size : {}. err: ",
          tenant_id, ctx->RegionId(), pb::common::RegionType_Name(type), kv_deletes_default.size(),
          kv_deletes_scalar.size(), kv_deletes_table.size(), kv_deletes_scalar_speedup.size(),
          kv_deletes_use_document.size());
      DINGO_LOG(ERROR) << s + status.error_str();
      return status;
    }
#else
    status = RaftEngineWriteForNonTxnIndexGc(raft_engine, ctx, kv_deletes_default, kv_deletes_scalar, kv_deletes_table,
                                             kv_deletes_scalar_speedup, tenant_id, type);
    if (!status.ok()) {
      std::string s = fmt::format(
          "[txn_gc][write][tenant({})][region({})][type({})][nontxn] RaftEngineWriteForNonTxnIndexGc failed. "
          "kv_deletes_default size : {}  kv_deletes_scalar size : {}  kv_deletes_table size : {} "
          "kv_deletes_scalar_speedup size : {}. err: ",
          tenant_id, ctx->RegionId(), pb::common::RegionType_Name(type), kv_deletes_default.size(),
          kv_deletes_scalar.size(), kv_deletes_table.size(), kv_deletes_scalar_speedup.size());
      DINGO_LOG(ERROR) << s + status.error_str();
      return status;
    }
#endif

  } else {
    status = RaftEngineWriteForNonTxnStoreAndDocumentGc(raft_engine, ctx, kv_deletes_default, tenant_id, type);
    if (!status.ok()) {
      std::string s = fmt::format(
          "[txn_gc][write][tenant({})][region({})][type({})][nontxn] RaftEngineWriteForNonTxnStoreAndDocumentGc "
          "failed. kv_deletes_default size : {}. err: ",
          tenant_id, ctx->RegionId(), pb::common::RegionType_Name(type), kv_deletes_default.size());
      DINGO_LOG(ERROR) << s + status.error_str();
      return status;
    }
  }

  kv_deletes_default.resize(0);
  kv_deletes_scalar.resize(0);
  kv_deletes_table.resize(0);
  kv_deletes_scalar_speedup.resize(0);
#if WITH_VECTOR_INDEX_USE_DOCUMENT_SPEEDUP
  kv_deletes_use_document.resize(0);
#endif

  return butil::Status();
}

void TxnEngineHelper::RegularUpdateSafePointTsHandler(void * /*arg*/) {
  static std::atomic<bool> g_regular_update_safe_point_ts_handler_running(false);

  if (g_regular_update_safe_point_ts_handler_running.load(std::memory_order_relaxed)) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
        << "RegularUpdateSafePointTsHandler... g_regular_update_safe_point_ts_handler_running is true, return";
    return;
  }

  AtomicGuard guard(g_regular_update_safe_point_ts_handler_running);

  int64_t start_time = 0;

  std::shared_ptr<CoordinatorInteraction> coordinator_interaction = Server::GetInstance().GetCoordinatorInteraction();
  std::shared_ptr<StoreMetaManager> store_meta_manager = Server::GetInstance().GetStoreMetaManager();

  pb::coordinator::GetGCSafePointRequest request;

  request.mutable_request_info()->set_request_id(Server::GetInstance().Id());
  request.set_get_all_tenant(true);

  start_time = Helper::TimestampMs();
  pb::coordinator::GetGCSafePointResponse response;
  butil::Status status = coordinator_interaction->SendRequest("GetGCSafePoint", request, response);
  if (!status.ok()) {
    DINGO_LOG(WARNING) << fmt::format("[GetGCSafePoint]  failed, error: {} {}",
                                      pb::error::Errno_Name(status.error_code()), status.error_str());
    return;
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
      << fmt::format("[GetGCSafePoint] response size({}) elapsed time({} ms) response : {}", response.ByteSizeLong(),
                     Helper::TimestampMs() - start_time, response.ShortDebugString());

  std::shared_ptr<GCSafePointManager> gc_safe_point_manager = store_meta_manager->GetGCSafePointManager();

  bool gc_stop = response.gc_stop();
  int64_t safe_point_ts = response.safe_point();

  std::map<int64_t, int64_t> safe_point_ts_group;

  safe_point_ts_group.emplace(Constant::kDefaultTenantId, safe_point_ts);

  for (auto [tenant_id, internal_safe_point_ts] : response.tenant_safe_points()) {
    safe_point_ts_group.emplace(tenant_id, internal_safe_point_ts);
  }

  gc_safe_point_manager->SetGcFlagAndSafePointTs(safe_point_ts_group, gc_stop);
}

// readme .
// This macro handles the last safe_point_ts state.
// If it is started, there is no need to repeat the process.
// But the problem is that some regions may not be processed for a long time.
// This region cannot be processed due to leader switching or region state changes.
// In addition, the node's out-of-synchronization of data will also result in the inability to process it in time.
// Scenario 1: If we don’t care about the data processing of a certain region, we can enable it.
// Scenario 2: If the system is always busy and you don’t care that the data can be cleared in time. we can disable it.
// To be conservative, let's close him first. The consequence is a waste of system resources.
#ifndef ENABLE_TXN_GC_REMEMBER_LAST_ACCOMPLISHED_SAFE_POINT_TS
#define ENABLE_TXN_GC_REMEMBER_LAST_ACCOMPLISHED_SAFE_POINT_TS
#endif
#undef ENABLE_TXN_GC_REMEMBER_LAST_ACCOMPLISHED_SAFE_POINT_TS

void TxnEngineHelper::RegularDoGcHandler(void * /*arg*/) {
  static std::atomic<bool> g_regular_do_gc_handler_running(false);

  if (g_regular_do_gc_handler_running.load(std::memory_order_relaxed)) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
        << "RegularUpdateSafePointTsHandler... g_regular_do_gc_handler_running is true, return";
    return;
  }

  AtomicGuard guard(g_regular_do_gc_handler_running);

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format("[txn_gc] gc task start.");

  std::shared_ptr<StoreMetaManager> store_meta_manager = Server::GetInstance().GetStoreMetaManager();

  std::shared_ptr<GCSafePointManager> gc_safe_point_manager = store_meta_manager->GetGCSafePointManager();

  std::map<int64_t, std::pair<bool, int64_t>> safe_point_ts_group;
  safe_point_ts_group = gc_safe_point_manager->GetAllGcFlagAndSafePointTs();

  bool all_gc_stop = true;
  for (auto [tenant_id, safe_point_ts_pair] : safe_point_ts_group) {
    if (!safe_point_ts_pair.first) {
      all_gc_stop = false;
    }
  }

  if (all_gc_stop) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format("[txn_gc] set gc_flag stop, return.");
    for (auto [tenant_id, safe_point_ts_pair] : safe_point_ts_group) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
          "[txn_gc][tenant({})][safe_point_ts({})] set gc_flag stop, return.", tenant_id, safe_point_ts_pair.second);
    }
    return;
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
      << fmt::format("[txn_gc] tenant size : {}", safe_point_ts_group.size());

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
      << fmt::format("[txn_gc] =====================================");

  for (auto iter = safe_point_ts_group.begin(); iter != safe_point_ts_group.end();) {
    if (iter->second.first || iter->second.second <= 0) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
          << fmt::format("[txn_gc][tenant({})][gc_stop({})][safe_point_ts({})] skipped in this round.", iter->first,
                         iter->second.first, iter->second.second);
      iter = safe_point_ts_group.erase(iter);
    } else {
      ++iter;
    }
  }

  // Do NOT call gc_safe_point_manager->SetGcStop(tenant_id, false) or RemoveSafePoint(tenant_id) here:
  // authoritative gc_stop and tenant safe points are owned by RegularUpdateSafePointTsHandler / SetGcFlagAndSafePointTs,
  // so RegularDoGcHandler must never overwrite a newer stop signal or evict a confirmed initial safe_point_ts == 0.
  for (auto [tenant_id, safe_point_ts_pair] : safe_point_ts_group) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
        << fmt::format("[txn_gc][tenant({})][safe_point_ts({})] gc task start.", tenant_id, safe_point_ts_pair.second);
  }
  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
      << fmt::format("[txn_gc] =====================================");

#if defined(ENABLE_TXN_GC_REMEMBER_LAST_ACCOMPLISHED_SAFE_POINT_TS)
  for (auto iter = safe_point_ts_group.begin(); iter != safe_point_ts_group.end();) {
    auto gc_safe_point = gc_safe_point_manager->FindSafePoint(iter->first);
    int64_t last_accomplished_safe_point_ts =
        (gc_safe_point != nullptr) ? gc_safe_point->GetLastAccomplishedSafePointTs() : 0;
    if (last_accomplished_safe_point_ts >= iter->second.second) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
          << fmt::format("[txn_gc][tenant({})][safe_point_ts({})] already accomplished. ignore", iter->first,
                         iter->second.second);
      iter = safe_point_ts_group.erase(iter);
    } else {
      ++iter;
    }
  }
#endif

  if (safe_point_ts_group.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format("[txn_gc] tenant_ids empty, return.");
    return;
  }

  std::vector<store::RegionPtr> region_ptrs = Server::GetInstance().GetAllAliveRegion();

  std::vector<store::RegionPtr> leader_region_ptrs;
  leader_region_ptrs.reserve(region_ptrs.size());
  std::map<int64_t, bool> tenant_had_incomplete_region;

  std::shared_ptr<Storage> storage = Server::GetInstance().GetStorage();

  for (auto &region_ptr : region_ptrs) {
    auto definition = region_ptr->Definition();
    int64_t tenant_id = definition.tenant_id();
    if (safe_point_ts_group.find(tenant_id) == safe_point_ts_group.end()) {
      continue;
    }
    butil::Status status = storage->ValidateLeader(region_ptr);
    if (status.ok() && pb::common::StoreRegionState::NORMAL == region_ptr->State()) {
      leader_region_ptrs.push_back(region_ptr);
    }
  }

  sort(leader_region_ptrs.begin(), leader_region_ptrs.end(),
       [](const store::RegionPtr &lhs, const store::RegionPtr &rhs) {
         return mvcc::Codec::EncodeBytes(lhs->Range().start_key()) < mvcc::Codec::EncodeBytes(rhs->Range().start_key());
       });

  for (auto &region_ptr : leader_region_ptrs) {
    if (FLAGS_dingo_log_switch_txn_gc_detail) {
      auto definition = region_ptr->Definition();
      int64_t tenant_id = definition.tenant_id();
      DINGO_LOG(INFO) << fmt::format("[txn_gc][tenant({})][region({})]  start_key : {} end_key : {}", tenant_id,
                                     region_ptr->Id(), Helper::StringToHex(region_ptr->Range().start_key()),
                                     Helper::StringToHex(region_ptr->Range().end_key()));
    }
  }

  // Caution !!!
  // We will not use a snapshot globally because it will affect other region compaction.
  for (const auto &region_ptr : leader_region_ptrs) {
    butil::Status status;

    auto definition = region_ptr->Definition();
    int64_t tenant_id = definition.tenant_id();

    status = storage->ValidateLeader(region_ptr);
    if (!status.ok()) {
      tenant_had_incomplete_region[tenant_id] = true;
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
          << fmt::format("[txn_gc][tenant({})][region({})]  is not leader yet. start_key : {} end_key : {}. ignore.",
                         tenant_id, region_ptr->Id(), Helper::StringToHex(region_ptr->Range().start_key()),
                         Helper::StringToHex(region_ptr->Range().end_key()));
      continue;
    } else {
      if (pb::common::StoreRegionState::NORMAL != region_ptr->State()) {
        tenant_had_incomplete_region[tenant_id] = true;
        DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
            "[txn_gc][tenant({})][region({})] is leader. but state is not normal : {}.  start_key : {} end_key : {}. "
            " "
            "ignore.",
            tenant_id, region_ptr->Id(), static_cast<int>(region_ptr->State()),
            Helper::StringToHex(region_ptr->Range().start_key()), Helper::StringToHex(region_ptr->Range().end_key()));
        continue;
      }
    }

    auto [internal_gc_stop, internal_safe_point_ts] = gc_safe_point_manager->GetGcFlagAndSafePointTs(tenant_id);
    auto gc_safe_point = gc_safe_point_manager->FindSafePoint(tenant_id);

    if (internal_gc_stop || gc_safe_point == nullptr) {
      tenant_had_incomplete_region[tenant_id] = true;
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
          "[txn_gc][tenant({})][region({})] set internal_gc_stop stop,  start_key : {} end_key : {} ignore.", tenant_id,
          region_ptr->Id(), Helper::StringToHex(region_ptr->Range().start_key()),
          Helper::StringToHex(region_ptr->Range().end_key()));
      continue;
    }

    auto safe_point_ts = safe_point_ts_group[tenant_id].second;

    if (safe_point_ts < internal_safe_point_ts) {
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format(
          "[txn_gc][tenant({})][region({})] current safe_point_ts : {}. newest safe_point_ts : {}. Don't worry, "
          "we'll "
          "deal with it next time. ignore.",
          tenant_id, region_ptr->Id(), safe_point_ts, internal_safe_point_ts);
    }

    dingodb::pb::store::TxnGcRequest request;
    dingodb::pb::store::TxnGcResponse response;

    std::shared_ptr<Context> ctx = std::make_shared<Context>(nullptr, nullptr, &request, &response);
    ctx->SetRegionId(region_ptr->Id());
    ctx->SetCfName(Constant::kStoreDataCF);
    ctx->SetRegionEpoch(region_ptr->Epoch());
    ctx->SetIsolationLevel(::dingodb::pb::store::IsolationLevel::ReadCommitted);
    ctx->SetRawEngineType(region_ptr->GetRawEngineType());
    ctx->SetStoreEngineType(region_ptr->GetStoreEngineType());

    auto writer = storage->GetEngineTxnWriter(ctx->StoreEngineType(), ctx->RawEngineType());

    status = writer->TxnGc(ctx, safe_point_ts);
    if (!status.ok()) {
      tenant_had_incomplete_region[tenant_id] = true;
      DINGO_LOG(WARNING) << fmt::format(
          "[txn_gc][tenant({})][region({})] RegularDoGcHandler TxnGc failed at safe_point_ts {}: {} {}", tenant_id,
          region_ptr->Id(), safe_point_ts, pb::error::Errno_Name(status.error_code()), status.error_str());
      continue;
    }

    if (gc_safe_point->GetGcStop()) {
      tenant_had_incomplete_region[tenant_id] = true;
      DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail)
          << fmt::format("[txn_gc][tenant({})][region({})]  gc_stop stopped,  start_key : {} end_key : {}. ignore.",
                         tenant_id, ctx->RegionId(), Helper::StringToHex(region_ptr->Range().start_key()),
                         Helper::StringToHex(region_ptr->Range().end_key()));
      continue;
    }
  }

  for (const auto &[tenant_id, safe_point_ts_pair] : safe_point_ts_group) {
    if (tenant_had_incomplete_region[tenant_id]) {
      continue;
    }
    auto gc_safe_point = gc_safe_point_manager->FindSafePoint(tenant_id);
    if (gc_safe_point != nullptr && !gc_safe_point->GetGcStop()) {
      gc_safe_point->SetLastAccomplishedSafePointTs(safe_point_ts_pair.second);
    }
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_txn_gc_detail) << fmt::format("[txn_gc] gc task end.");
}

// backup & restore
butil::Status TxnEngineHelper::BackupData(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                          store::RegionPtr region, const pb::common::RegionType &region_type,
                                          std::string backup_ts, int64_t backup_tso, const std::string &storage_path,
                                          const pb::common::StorageBackend &storage_backend,
                                          const pb::common::CompressionType &compression_type,
                                          int32_t compression_level, dingodb::pb::store::BackupDataResponse *response) {
  butil::Status status;

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[backupdata][region({})][type({})] backup data. backup_ts : {}  backup_tso : {} storage_path : {} "
      "storage_backend : {} compression_type : {} compression_level : {}",
      ctx->RegionId(), pb::common::RegionType_Name(region_type), backup_ts, backup_tso, storage_path,
      storage_backend.DebugString(), pb::common::CompressionType_Name(compression_type), compression_level);

  if (region == nullptr) {
    std::string s = fmt::format("[backupdata][region({})]  region not found.", ctx->RegionId());
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, s);
  }

  bool is_txn = region->IsTxn();

  // txn
  std::map<std::string, std::string> kv_data;
  std::map<std::string, std::string> kv_write;

  // non txn
  std::map<std::string, std::string> kv_default;
  std::map<std::string, std::string> kv_scalar;
  std::map<std::string, std::string> kv_table;
  std::map<std::string, std::string> kv_scalar_speedup;

  std::string region_type_name;

  if (region_type == pb::common::RegionType::STORE_REGION && is_txn) {
    region_type_name = Constant::kStoreRegionName;
    status = DoBackupDataForStoreTxn(ctx, raw_engine, region, region_type, backup_tso, kv_data, kv_write);
  } else if (region_type == pb::common::RegionType::STORE_REGION && !is_txn) {
    region_type_name = Constant::kStoreRegionName;
    status = DoBackupDataForStoreNonTxn(ctx, raw_engine, region, region_type, backup_tso, kv_default, kv_scalar,
                                        kv_table, kv_scalar_speedup);
  } else if (region_type == pb::common::RegionType::INDEX_REGION && is_txn) {
    region_type_name = Constant::kIndexRegionName;
    status = DoBackupDataForIndexTxn(ctx, raw_engine, region, region_type, backup_tso, kv_data, kv_write);
  } else if (region_type == pb::common::RegionType::INDEX_REGION && !is_txn) {
    region_type_name = Constant::kIndexRegionName;
    status = DoBackupDataForIndexNonTxn(ctx, raw_engine, region, region_type, backup_tso, kv_default, kv_scalar,
                                        kv_table, kv_scalar_speedup);
  } else if (region_type == pb::common::RegionType::DOCUMENT_REGION && is_txn) {
    region_type_name = Constant::kDocumentRegionName;
    status = DoBackupDataForDocumentTxn(ctx, raw_engine, region, region_type, backup_tso, kv_data, kv_write);
  } else if (region_type == pb::common::RegionType::DOCUMENT_REGION && !is_txn) {
    region_type_name = Constant::kDocumentRegionName;
    status = DoBackupDataForDocumentNonTxn(ctx, raw_engine, region, region_type, backup_tso, kv_default, kv_scalar,
                                           kv_table, kv_scalar_speedup);
  } else {
    std::string s = fmt::format("[backupdata][region({})][region_type({})] BackupData invalid region type and txn",
                                region->Id(), pb::common::RegionType_Name(region_type), (is_txn ? "true" : "false"));
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::ENOT_SUPPORT, s);
  }

  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  std::string hash_code;

  Helper::CalSha1CodeWithString(region->Range().start_key(), hash_code);

  // second timestamp
  int64_t second_timestamp = Helper::Timestamp();

  std::string backup_file_prefix =
      fmt::format("{}_{}_{}_{}", region->Id(), region->EpochToString(), hash_code, second_timestamp);

  pb::common::BackupDataFileValueSstMetaGroup *sst_meta_group = response->mutable_sst_metas();

  int64_t instance_id = Server::GetInstance().Id();

  if (is_txn) {
    status = WriteSstFileForTxn(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                                kv_data, kv_write, sst_meta_group);

  } else {
    status =
        WriteSstFileForNonTxn(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                              kv_default, kv_scalar, kv_table, kv_scalar_speedup, sst_meta_group);
  }

  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  return butil::Status();
}

butil::Status TxnEngineHelper::DoBackupDataCoreTxn(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                                   store::RegionPtr region, const pb::common::RegionType &region_type,
                                                   int64_t backup_tso, std::map<std::string, std::string> &kv_data,
                                                   std::map<std::string, std::string> &kv_write) {
  int64_t start_time_ms = Helper::TimestampMs();
  int64_t end_time_ms = 0;
  int64_t total_iter_count = 0;
  int64_t region_id = ctx->RegionId();
  std::string region_start_key = region->Range().start_key();
  std::string region_end_key = region->Range().end_key();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail)
      << fmt::format("[backupdata][region({})][type({})][txn] start region start_key: {} end_key: {} backup_tso : {}",
                     region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(region_start_key),
                     Helper::StringToHex(region_end_key), backup_tso);

  RawEngine::ReaderPtr reader = raw_engine->Reader();
  std::shared_ptr<Snapshot> snapshot = raw_engine->GetSnapshot();

  IteratorOptions write_iter_options;
  write_iter_options.lower_bound = mvcc::Codec::EncodeKey(region_start_key, Constant::kMaxVer);
  write_iter_options.upper_bound = mvcc::Codec::EncodeKey(region_end_key, Constant::kMaxVer);

  auto write_iter = reader->NewIterator(Constant::kTxnWriteCF, snapshot, write_iter_options);
  if (nullptr == write_iter) {
    std::string s =
        fmt::format("[backupdata][write][region({})][type({})][txn] NewIterator failed.  start_key: {} end_key: {} ",
                    region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(region_start_key),
                    Helper::StringToHex(region_end_key));
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EINTERNAL, s);
  }

  write_iter->Seek(write_iter_options.lower_bound);

  // this var is too long. this is important var. do not cut down it.
  bool is_continue_scan_in_this_write_key = false;

  std::string write_key;
  std::string last_write_key;

  while (write_iter->Valid()) {
    total_iter_count++;
    std::string_view write_iter_key = write_iter->Key();
    std::string_view write_iter_value = write_iter->Value();

    int64_t write_ts = 0;

    auto ret = mvcc::Codec::DecodeKey(write_iter_key, write_key, write_ts);
    if (!ret) {
      std::string s =
          fmt::format("[backupdata][write][region({})][type({})][txn] decode txn key failed, write_iter->key : {} ",
                      region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(write_iter_key));
      DINGO_LOG(FATAL) << s;
    }

    // reset for first put
    if (last_write_key != write_key) {
      is_continue_scan_in_this_write_key = true;
      last_write_key = write_key;
    }

    // write_ts > backup_tso key value
    if (write_ts > backup_tso) {
      write_iter->Next();
      continue;
    }

    if (!is_continue_scan_in_this_write_key) {
      write_iter->Next();
      continue;
    }

    pb::store::WriteInfo write_info;
    bool parse_success = write_info.ParseFromArray(write_iter_value.data(), write_iter_value.size());
    if (!parse_success) {
      std::string s = fmt::format(
          "[backupdata][write][region({})][type({})][txn] ParseFromArray failed, write_iter->key : {}  "
          "write_key : {}  write_ts : {}, write_iter->value : {} ",
          region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(write_iter_key),
          Helper::StringToHex(write_key), write_ts, Helper::StringToHex(write_iter_value));
      DINGO_LOG(FATAL) << s;
    }

    int64_t start_ts = write_info.start_ts();
    pb::store::Op op = write_info.op();

    // handle write_ts <= backup_tso key value
    switch (op) {
      case pb::store::Put:
        [[fallthrough]];
      case pb::store::Delete: {
        butil::Status status =
            DoWriteDataAndCheckForTxn(reader, snapshot, region_id, region_type, write_info, write_iter_key,
                                      write_iter_value, write_key, start_ts, write_ts, kv_data, kv_write);
        if (!status.ok()) {
          DINGO_LOG(ERROR) << status.error_cstr();
          return status;
        }
        is_continue_scan_in_this_write_key = false;
        break;
      }
      case pb::store::Rollback: {
        // continue scan
        break;
      }
      case pb::store::Lock:
        [[fallthrough]];
      case pb::store::PutIfAbsent:
        [[fallthrough]];
      case pb::store::None:
        [[fallthrough]];
      case pb::store::Op_INT_MIN_SENTINEL_DO_NOT_USE_:
        [[fallthrough]];
      case pb::store::Op_INT_MAX_SENTINEL_DO_NOT_USE_:
        [[fallthrough]];
      default: {
        std::string s = fmt::format(
            "[backupdata][write][region({})][type({})][txn] invalid pb::store::Op type : {} type string : "
            "{} , write_iter->key : {}  write_key : {}  write_ts : {} write_iter->value : {} ignore. ",
            region_id, pb::common::RegionType_Name(region_type), static_cast<int>(op), pb::store::Op_Name(op),
            Helper::StringToHex(write_iter_key), Helper::StringToHex(write_key), write_ts,
            write_info.ShortDebugString());
        DINGO_LOG(ERROR) << s;
        break;
      }
    }

    write_iter->Next();
  }

  end_time_ms = Helper::TimestampMs();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[backupdata][region({})][type({})][txn] end region start_key: {} end_key: {} backup_tso "
      ": {} time consuming : {} ms total_data_count : {} total_write_count : {}  total_iter_count : {} ",
      region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(region_start_key),
      Helper::StringToHex(region_end_key), backup_tso, (end_time_ms - start_time_ms), kv_data.size(), kv_write.size(),
      total_iter_count);

  return butil::Status();
}

butil::Status TxnEngineHelper::DoBackupDataCoreNonTxn(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                                      store::RegionPtr region,
                                                      const pb::common::RegionType &region_type, int64_t backup_tso,
                                                      std::map<std::string, std::string> &kv_default,
                                                      std::map<std::string, std::string> &kv_scalar,
                                                      std::map<std::string, std::string> &kv_table,
                                                      std::map<std::string, std::string> &kv_scalar_speedup) {
  int64_t start_time_ms = Helper::TimestampMs();
  int64_t end_time_ms = 0;
  int64_t total_delete_count = 0;
  int64_t total_iter_count = 0;
  int64_t region_id = ctx->RegionId();
  std::string region_start_key = region->Range().start_key();
  std::string region_end_key = region->Range().end_key();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[backupdata][region({})][type({})][nontxn] start region start_key: {} end_key: {} "
      "backup_tso : {}",
      region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(region_start_key),
      Helper::StringToHex(region_end_key), backup_tso);

  RawEngine::ReaderPtr reader = raw_engine->Reader();
  std::shared_ptr<Snapshot> snapshot = raw_engine->GetSnapshot();

  IteratorOptions default_iter_options;
  default_iter_options.lower_bound = mvcc::Codec::EncodeKey(region_start_key, Constant::kMaxVer);
  default_iter_options.upper_bound = mvcc::Codec::EncodeKey(region_end_key, Constant::kMaxVer);

  const std::string &cf_name =
      (region_type == pb::common::RegionType::INDEX_REGION ? Constant::kVectorDataCF : Constant::kStoreDataCF);

  auto default_iter = reader->NewIterator(cf_name, snapshot, default_iter_options);
  if (nullptr == default_iter) {
    std::string s = fmt::format(
        "[backupdata][default][region({})][type({})][nontxn] NewIterator failed.  start_key: {} end_key: {} ",
        region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(region_start_key),
        Helper::StringToHex(region_end_key));
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EINTERNAL, s);
  }

  default_iter->Seek(default_iter_options.lower_bound);

  // this var is too long. this is important var. do not cut down it.
  bool is_continue_scan_in_this_default_key = false;

  std::string default_key;
  std::string last_default_key;

  char prefix = '\0';
  int64_t region_part_id = 0;
  if (region_type == pb::common::RegionType::INDEX_REGION) {
    prefix = region->GetKeyPrefix();
    region_part_id = region->PartitionId();
  }

  auto lambda_emplace_back_function = [&region, &prefix, &region_part_id, &kv_default, &kv_scalar, &kv_table,
                                       &kv_scalar_speedup, &snapshot, &reader](
                                          pb::common::RegionType type, std::string_view default_iter_key,
                                          std::string_view default_iter_value, int64_t vector_id, int64_t default_ts) {
    // push back to kv_default
    { kv_default.insert({std::string(default_iter_key), std::string(default_iter_value)}); }

    if (type == pb::common::RegionType::INDEX_REGION) {
      std::string scalar_key = std::string(default_iter_key);
      std::string scalar_value;
      auto status = reader->KvGet(Constant::kVectorScalarCF, snapshot, scalar_key, scalar_value);
      if (status.ok()) {
        kv_scalar.insert({scalar_key, scalar_value});
      }

      std::string table_key = std::string(default_iter_key);
      std::string table_value;
      status = reader->KvGet(Constant::kVectorTableCF, snapshot, table_key, table_value);
      if (status.ok()) {
        kv_table.insert({table_key, table_value});
      }

      pb::common::ScalarSchema scalar_schema = region->ScalarSchema();
      for (const auto &fields : scalar_schema.fields()) {
        if (fields.enable_speed_up()) {
          std::string scalar_speedup_key =
              VectorCodec::EncodeVectorKey(prefix, region_part_id, vector_id, fields.key(), default_ts);
          std::string scalar_speedup_value;
          status =
              reader->KvGet(Constant::kVectorScalarKeySpeedUpCF, snapshot, scalar_speedup_key, scalar_speedup_value);
          if (status.ok()) {
            kv_scalar_speedup.insert({scalar_speedup_key, scalar_speedup_value});
          }
        }
      }
    }
  };

  while (default_iter->Valid()) {
    total_iter_count++;
    std::string_view default_iter_key = default_iter->Key();
    std::string_view default_iter_value = default_iter->Value();
    int64_t default_ts = 0;

    auto ret = mvcc::Codec::DecodeKey(default_iter_key, default_key, default_ts);
    if (!ret) {
      std::string s =
          fmt::format("[backupdata][decode][region({})][type({})][nontxn] decode key failed, key : {} ", region_id,
                      pb::common::RegionType_Name(region_type), Helper::StringToHex(default_iter_key));
      DINGO_LOG(FATAL) << s;
    }

    int64_t vector_id = 0;
    int64_t partition_id = 0;

    if (region_type == pb::common::RegionType::INDEX_REGION) {
      VectorCodec::DecodeFromEncodeKeyWithTs(std::string(default_iter_key), partition_id, vector_id);
      if (region_part_id != partition_id) {
        std::string s = fmt::format(
            "[backupdata][decode][region({})][type({})][nontxn] decode  region_part_id({}) != "
            "partition_id({}), "
            "key : {} ",
            region_id, pb::common::RegionType_Name(region_type), region_part_id, partition_id,
            Helper::StringToHex(default_iter_key));
        DINGO_LOG(FATAL) << s;
      }
    }

    if (last_default_key != default_key) {
      is_continue_scan_in_this_default_key = true;
      last_default_key = default_key;
    }

    // write_ts > backup_tso key value
    if (default_ts > backup_tso) {
      default_iter->Next();
      continue;
    }

    if (!is_continue_scan_in_this_default_key) {
      default_iter->Next();
      continue;
    }

    mvcc::ValueFlag value_flag = mvcc::Codec::GetValueFlag(default_iter_value);

    switch (value_flag) {
      case mvcc::ValueFlag::kPut:
        [[fallthrough]];
      case mvcc::ValueFlag::kPutTTL:
        [[fallthrough]];
      case mvcc::ValueFlag::kDelete: {
        lambda_emplace_back_function(region_type, default_iter_key, default_iter_value, vector_id, default_ts);
        is_continue_scan_in_this_default_key = false;
        break;
      }

      default: {
        std::string s =
            fmt::format("[backupdata][region({})][type({})][nontxn] invalid mvcc value flag : {}, value : {} ",
                        region_id, pb::common::RegionType_Name(region_type), static_cast<int>(value_flag),
                        Helper::StringToHex(default_iter_value));
        DINGO_LOG(FATAL) << s;
      }
    }

    default_iter->Next();
  }

  end_time_ms = Helper::TimestampMs();

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[backupdata][region({})][type({})][nontxn] end region start_key: {} end_key: {} "
      "backup_tso "
      ": {} time  consuming : {} ms total_default_count : {} total_scalar_count : {}  total_table_count : {} "
      "total_scalar_speedup_count : {} total_iter_count : {}",
      region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(region_start_key),
      Helper::StringToHex(region_end_key), backup_tso, (end_time_ms - start_time_ms), kv_default.size(),
      kv_scalar.size(), kv_table.size(), kv_scalar_speedup.size(), total_iter_count);

  return butil::Status();
}

butil::Status TxnEngineHelper::DoBackupDataForStoreTxn(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                                       store::RegionPtr region,
                                                       const pb::common::RegionType &region_type, int64_t backup_tso,
                                                       std::map<std::string, std::string> &kv_data,
                                                       std::map<std::string, std::string> &kv_write) {
  return DoBackupDataCoreTxn(ctx, raw_engine, region, region_type, backup_tso, kv_data, kv_write);
}

butil::Status TxnEngineHelper::DoBackupDataForStoreNonTxn(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                                          store::RegionPtr region,
                                                          const pb::common::RegionType &region_type, int64_t backup_tso,
                                                          std::map<std::string, std::string> &kv_default,
                                                          std::map<std::string, std::string> &kv_scalar,
                                                          std::map<std::string, std::string> &kv_table,
                                                          std::map<std::string, std::string> &kv_scalar_speedup) {
  return DoBackupDataCoreNonTxn(ctx, raw_engine, region, region_type, backup_tso, kv_default, kv_scalar, kv_table,
                                kv_scalar_speedup);
}

butil::Status TxnEngineHelper::DoBackupDataForIndexTxn(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                                       store::RegionPtr region,
                                                       const pb::common::RegionType &region_type, int64_t backup_tso,
                                                       std::map<std::string, std::string> &kv_data,
                                                       std::map<std::string, std::string> &kv_write) {
  return DoBackupDataCoreTxn(ctx, raw_engine, region, region_type, backup_tso, kv_data, kv_write);
}

butil::Status TxnEngineHelper::DoBackupDataForIndexNonTxn(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                                          store::RegionPtr region,
                                                          const pb::common::RegionType &region_type, int64_t backup_tso,
                                                          std::map<std::string, std::string> &kv_default,
                                                          std::map<std::string, std::string> &kv_scalar,
                                                          std::map<std::string, std::string> &kv_table,
                                                          std::map<std::string, std::string> &kv_scalar_speedup) {
  return DoBackupDataCoreNonTxn(ctx, raw_engine, region, region_type, backup_tso, kv_default, kv_scalar, kv_table,
                                kv_scalar_speedup);
}

butil::Status TxnEngineHelper::DoBackupDataForDocumentTxn(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                                          store::RegionPtr region,
                                                          const pb::common::RegionType &region_type, int64_t backup_tso,
                                                          std::map<std::string, std::string> &kv_data,
                                                          std::map<std::string, std::string> &kv_write) {
  return DoBackupDataCoreTxn(ctx, raw_engine, region, region_type, backup_tso, kv_data, kv_write);
}

butil::Status TxnEngineHelper::DoBackupDataForDocumentNonTxn(
    std::shared_ptr<Context> ctx, RawEnginePtr raw_engine, store::RegionPtr region,
    const pb::common::RegionType &region_type, int64_t backup_tso, std::map<std::string, std::string> &kv_default,
    std::map<std::string, std::string> &kv_scalar, std::map<std::string, std::string> &kv_table,
    std::map<std::string, std::string> &kv_scalar_speedup) {
  return DoBackupDataCoreNonTxn(ctx, raw_engine, region, region_type, backup_tso, kv_default, kv_scalar, kv_table,
                                kv_scalar_speedup);
}

butil::Status TxnEngineHelper::DoWriteDataAndCheckForTxn(
    RawEngine::ReaderPtr reader, std::shared_ptr<Snapshot> snapshot, int64_t region_id,
    const pb::common::RegionType &region_type, const pb::store::WriteInfo &write_info, std::string_view write_iter_key,
    std::string_view write_iter_value, const std::string &write_key, int64_t start_ts, int64_t write_ts,
    std::map<std::string, std::string> &kv_data, std::map<std::string, std::string> &kv_write) {
  std::string lock_key = mvcc::Codec::EncodeKey(write_key, Constant::kLockVer);
  std::string lock_value;
  butil::Status status = reader->KvGet(Constant::kTxnLockCF, snapshot, lock_key, lock_value);
  if (status.ok()) {
    pb::store::LockInfo lock_info;

    if (!lock_value.empty()) {
      auto ret = lock_info.ParseFromString(lock_value);
      if (!ret) {
        DINGO_LOG(FATAL) << "[backupdata] GetLockInfo parse lock info failed, lock_key: "
                         << Helper::StringToHex(lock_key) << ", lock_value: " << Helper::StringToHex(lock_value);
      }

      if (lock_info.lock_ts() == start_ts) {
        // exist lock conflict
        std::string s = fmt::format(
            "[backupdata][write][region({})][type({})][txn] lock conflict, write_key : {}  "
            "write_ts : {} lock_key : {} lock_ts : {} lock_info : {}",
            region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(write_key), write_ts,
            Helper::StringToHex(lock_key), lock_info.lock_ts(), lock_info.ShortDebugString());
        DINGO_LOG(ERROR) << status.error_cstr();
        return butil::Status(pb::error::Errno::EBACKUP_TXN_FOUND_LOCK, s);
      }
    }

  } else if (status.error_code() != pb::error::Errno::EKEY_NOT_FOUND) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  { kv_write.insert({std::string(write_iter_key), std::string(write_iter_value)}); }

  // try get key from data column family. if not exist , ignore.
  std::string data_key = mvcc::Codec::EncodeKey(write_key, write_info.start_ts());
  std::string data_value;
  status = reader->KvGet(Constant::kTxnDataCF, snapshot, data_key, data_value);
  if (status.ok()) {
    kv_data.insert({data_key, data_value});
  } else {
    if (pb::error::Errno::EKEY_NOT_FOUND != status.error_code()) {
      // other error
      std::string s = fmt::format(
          "[backupdata][data][region({})][type({})][txn] get key failed. key: {} raw_key : {}  "
          "start_ts : {} status : {} write_info: {}",
          region_id, pb::common::RegionType_Name(region_type), Helper::StringToHex(data_key),
          Helper::StringToHex(write_key), write_info.start_ts(), status.error_cstr(), write_info.ShortDebugString());
      DINGO_LOG(ERROR) << s;
      return status;
    }
  }
  return butil::Status();
}

butil::Status TxnEngineHelper::WriteSstFileForTxn(
    store::RegionPtr region, int64_t instance_id, const pb::common::RegionType &region_type,
    const pb::common::StorageBackend &storage_backend, const std::string &backup_file_prefix,
    const std::string &region_type_name, const std::map<std::string, std::string> &kv_data,
    const std::map<std::string, std::string> &kv_write, pb::common::BackupDataFileValueSstMetaGroup *sst_meta_group) {
  butil::Status status;

  status = DoWriteSstFile(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                          Constant::kTxnWriteCF, kv_write, sst_meta_group);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  status = DoWriteSstFile(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                          Constant::kTxnDataCF, kv_data, sst_meta_group);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  return butil::Status();
}

butil::Status TxnEngineHelper::WriteSstFileForNonTxn(
    store::RegionPtr region, int64_t instance_id, const pb::common::RegionType &region_type,
    const pb::common::StorageBackend &storage_backend, const std::string &backup_file_prefix,
    const std::string &region_type_name, const std::map<std::string, std::string> &kv_default,
    const std::map<std::string, std::string> &kv_scalar, const std::map<std::string, std::string> &kv_table,
    const std::map<std::string, std::string> &kv_scalar_speedup,
    pb::common::BackupDataFileValueSstMetaGroup *sst_meta_group) {
  butil::Status status;

  status = DoWriteSstFile(
      region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
      (region_type == pb::common::RegionType::INDEX_REGION ? Constant::kVectorDataCF : Constant::kStoreDataCF),
      kv_default, sst_meta_group);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  status = DoWriteSstFile(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                          Constant::kVectorScalarCF, kv_scalar, sst_meta_group);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  status = DoWriteSstFile(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                          Constant::kVectorTableCF, kv_table, sst_meta_group);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  status = DoWriteSstFile(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                          Constant::kVectorScalarKeySpeedUpCF, kv_scalar_speedup, sst_meta_group);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  return butil::Status();
}

butil::Status TxnEngineHelper::DoWriteSstFile(store::RegionPtr region, int64_t instance_id,
                                              const pb::common::RegionType &region_type,
                                              const pb::common::StorageBackend &storage_backend,
                                              const std::string &backup_file_prefix,
                                              const std::string &region_type_name, const std::string &cf,
                                              const std::map<std::string, std::string> &kvs,
                                              pb::common::BackupDataFileValueSstMetaGroup *sst_meta_group) {
  butil::Status status;

  if (kvs.empty()) {
    std::string s = fmt::format("[backupdata][region({})][region_type({})] empty. ignore.", region->Id(),
                                pb::common::RegionType_Name(region_type));
    DINGO_LOG(INFO) << s;
    return butil::Status();
  }

  rocksdb::Options options;
  rocks::SstFileWriter sst(options);
  std::string base_path = storage_backend.local().path();
  std::string dir_name = fmt::format("{}-{}", region_type_name, instance_id);
  std::string dir_path = base_path + "/" + dir_name;

  if (std::filesystem::exists(dir_path)) {
    std::error_code ec;
    if (!std::filesystem::is_directory(dir_path, ec)) {
      std::string s = fmt::format("dir_path : {} is not directory, {}, {}", dir_path, ec.value(), ec.message());
      DINGO_LOG(ERROR) << s;
      return butil::Status(pb::error::Errno::EFILE_NOT_DIRECTORY, s);
    }
  } else {
    bool is_success = Helper::CreateDirectory(dir_path);
    if (!is_success) {
      std::string s = fmt::format("[backupdata][region({})][region_type({})] CreateDirectory failed. dir_path : {}",
                                  region->Id(), pb::common::RegionType_Name(region_type), dir_path);
      DINGO_LOG(ERROR) << s;
      return butil::Status(pb::error::Errno::EBACKUP_CREATE_REMOTE_DIR, s);
    }
  }

  std::string data_file_name = fmt::format("{}_{}.sst", backup_file_prefix, cf);
  std::string data_file_path = dir_path + "/" + data_file_name;
  status = sst.SaveFile(kvs, data_file_path);
  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  int64_t data_file_size = sst.GetSize();
  std::string data_file_hash_code;
  status = Helper::CalSha1CodeWithFileEx(data_file_path, data_file_hash_code);

  pb::common::BackupDataFileValueSstMeta *sst_meta = sst_meta_group->add_backup_data_file_value_sst_metas();
  sst_meta->set_cf(cf);
  sst_meta->set_region_id(region->Id());
  sst_meta->set_dir_name(dir_name);
  sst_meta->set_file_size(data_file_size);
  sst_meta->set_encryption(data_file_hash_code);
  sst_meta->set_file_name(data_file_name);

  return butil::Status();
}

butil::Status TxnEngineHelper::BackupMeta(std::shared_ptr<Context> ctx, RawEnginePtr raw_engine,
                                          store::RegionPtr region, const pb::common::RegionType &region_type,
                                          std::string backup_ts, int64_t backup_tso, const std::string &storage_path,
                                          const pb::common::StorageBackend &storage_backend,
                                          const pb::common::CompressionType &compression_type,
                                          int32_t compression_level, dingodb::pb::store::BackupMetaResponse *response) {
  butil::Status status;

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[backupmeta][region({})][type({})] backup meta. backup_ts : {}  backup_tso : {} storage_path : {} "
      "storage_backend : {} compression_type : {} compression_level : {}",
      ctx->RegionId(), pb::common::RegionType_Name(region_type), backup_ts, backup_tso, storage_path,
      storage_backend.DebugString(), pb::common::CompressionType_Name(compression_type), compression_level);

  if (region == nullptr) {
    std::string s = fmt::format("[backupmeta][region({})]  region not found.", ctx->RegionId());
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::EREGION_NOT_FOUND, s);
  }

  bool is_txn = region->IsTxn();

  // txn
  std::map<std::string, std::string> kv_data;
  std::map<std::string, std::string> kv_write;

  std::string region_type_name;

  if (region_type == pb::common::RegionType::STORE_REGION && is_txn) {
    region_type_name = Constant::kStoreRegionName;
    status = DoBackupDataForStoreTxn(ctx, raw_engine, region, region_type, backup_tso, kv_data, kv_write);
  } else {
    std::string s = fmt::format("[backupmeta][region({})][region_type({})] backupmeta invalid region type and txn",
                                region->Id(), pb::common::RegionType_Name(region_type), (is_txn ? "true" : "false"));
    DINGO_LOG(ERROR) << s;
    return butil::Status(pb::error::Errno::ENOT_SUPPORT, s);
  }

  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  std::string hash_code;

  Helper::CalSha1CodeWithString(region->Range().start_key(), hash_code);

  // second timestamp
  int64_t second_timestamp = Helper::Timestamp();

  std::string backup_file_prefix =
      fmt::format("{}_{}_{}_{}", region->Id(), region->EpochToString(), hash_code, second_timestamp);

  pb::common::BackupDataFileValueSstMetaGroup *sst_meta_group = response->mutable_sst_metas();

  int64_t instance_id = Server::GetInstance().Id();

  if (is_txn) {
    status = WriteSstFileForTxn(region, instance_id, region_type, storage_backend, backup_file_prefix, region_type_name,
                                kv_data, kv_write, sst_meta_group);
  }

  if (!status.ok()) {
    DINGO_LOG(ERROR) << status.error_cstr();
    return status;
  }

  return butil::Status();
}

butil::Status GetDataValue(const pb::store::WriteInfo &write_info,
                           const std::map<std::string, pb::common::KeyValue> &kv_puts_data_map,
                           const std::string &encode_key, std::string &data_value) {
  if (!write_info.short_value().empty()) {
    data_value = write_info.short_value();
    return butil::Status();
  }

  std::string plain_key;
  int64_t commit_ts = 0;
  dingodb::mvcc::Codec::DecodeKey(encode_key, plain_key, commit_ts);
  std::string data_key = mvcc::Codec::EncodeKey(plain_key, write_info.start_ts());
  auto iter = kv_puts_data_map.find(data_key);
  if (iter != kv_puts_data_map.end()) {
    data_value = iter->second.value();
  } else {
    return butil::Status(pb::error::Errno::EINTERNAL, "cannot find data");
  }
  return butil::Status();
}

void GetWritePlainKey(const std::string encode_key, std::string &key) {
  std::string plain_key;
  int64_t commit_ts = 0;
  int64_t klock_ver = 0;
  dingodb::mvcc::Codec::DecodeKey(encode_key, plain_key, commit_ts);
  dingodb::mvcc::Codec::DecodeKey(plain_key, key, klock_ver);
}

std::map<std::string, pb::common::KeyValue> GenKvPutsDataMap(const std::vector<pb::common::KeyValue> &kv_puts_data) {
  std::map<std::string, pb::common::KeyValue> kv_puts_data_map;
  for (const auto &kv : kv_puts_data) {
    kv_puts_data_map[std::string(kv.key())] = kv;
  }
  return kv_puts_data_map;
}

butil::Status TxnEngineHelper::RestoreTxn(std::shared_ptr<Context> ctx, store::RegionPtr region,
                                          std::shared_ptr<Engine> raft_engine,
                                          const std::vector<pb::common::KeyValue> &kv_puts_data,
                                          const std::vector<pb::common::KeyValue> &kv_puts_write) {
  pb::raft::TxnRaftRequest txn_raft_request;
  auto *cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
  // for vector index region, commit to vector index
  auto *vector_add = cf_put_delete->mutable_vector_add();
  auto *vector_del = cf_put_delete->mutable_vector_del();
  // for document index region, commit to document index
  auto *document_add = cf_put_delete->mutable_document_add();
  auto *document_del = cf_put_delete->mutable_document_del();

  int64_t total_size = 0;
  int64_t total_count = 0;

  if (kv_puts_data.empty() && kv_puts_write.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail)
        << fmt::format("[restoredata][region({})][region_type({})] kv_puts_data is empty and kv_puts_write is empty",
                       region->Id(), pb::common::RegionType_Name(region->Type()));
    return butil::Status::OK();
  }

  if (region->Type() == pb::common::INDEX_REGION || region->Type() == pb::common::DOCUMENT_REGION) {
    auto kv_puts_data_map = GenKvPutsDataMap(kv_puts_data);

    for (const auto &kv : kv_puts_write) {
      pb::store::WriteInfo tmp_write_info;
      auto ret = tmp_write_info.ParseFromArray(kv.value().data(), kv.value().size());
      if (!ret) {
        DINGO_LOG(ERROR) << fmt::format(
            "[restoredata][region({})][region_type({})] cannot parse tmp_write_info data_value:{}", region->Id(),
            pb::common::RegionType_Name(region->Type()), Helper::StringToHex(kv.value()));
        return butil::Status(pb::error::Errno::EINTERNAL, "cannot parse tmp_write_info");
      }

      std::string data_value;
      auto status = GetDataValue(tmp_write_info, kv_puts_data_map, std::string(kv.key()), data_value);
      if (!status.ok()) {
        DINGO_LOG(ERROR) << fmt::format(
            "[restoredata][region({})][region_type({})] cannot get data value, write_info:{}", region->Id(),
            pb::common::RegionType_Name(region->Type()), tmp_write_info.DebugString());
        return butil::Status(pb::error::Errno::EINTERNAL, "cannot get data value");
      }

      if (region->Type() == pb::common::INDEX_REGION &&
          region->Definition().index_parameter().has_vector_index_parameter()) {
        if (tmp_write_info.op() == pb::store::Op::Put) {
          pb::common::VectorWithId vector_with_id;
          auto ret = vector_with_id.ParseFromString(data_value);
          if (!ret) {
            DINGO_LOG(ERROR) << fmt::format(
                "[restoredata][region({})][region_type({})] parse vector_with_id failed, data_value:{}", region->Id(),
                pb::common::RegionType_Name(region->Type()), Helper::StringToHex(data_value));
            return butil::Status(pb::error::Errno::EINTERNAL, "parse vector_with_id failed");
          }

          *(vector_add->add_vectors()) = vector_with_id;

          total_size += vector_with_id.ByteSizeLong();
          total_count++;

        } else if (tmp_write_info.op() == pb::store::Op::Delete) {
          std::string origin_key;
          GetWritePlainKey(std::string(kv.key()), origin_key);
          auto vector_id = VectorCodec::UnPackageVectorId(origin_key);
          if (vector_id == 0) {
            DINGO_LOG(FATAL) << fmt::format(
                "[restoredata][region({})][region_type({})] decode vector_id failed, key:{}, write_info:{}",
                region->Id(), pb::common::RegionType_Name(region->Type()), Helper::StringToHex(origin_key),
                tmp_write_info.DebugString());
          }
          vector_del->add_ids(vector_id);
          total_count++;
        } else {
          DINGO_LOG(FATAL) << fmt::format(
              "[restoredata][region({})][region_type({})] cannot support op:{}, write_info:{}", region->Id(),
              pb::common::RegionType_Name(region->Type()), pb::store::Op_Name(tmp_write_info.op()),
              tmp_write_info.DebugString());
        }
      }

      if (region->Type() == pb::common::DOCUMENT_REGION &&
          region->Definition().index_parameter().has_document_index_parameter()) {
        if (tmp_write_info.op() == pb::store::Op::Put) {
          pb::common::DocumentWithId document_with_id;
          auto ret = document_with_id.ParseFromString(data_value);
          if (!ret) {
            DINGO_LOG(ERROR) << fmt::format(
                "[restoredata][region({})][region_type({})] parse document_with_id failed, data_value:{}", region->Id(),
                pb::common::RegionType_Name(region->Type()), Helper::StringToHex(data_value));
            return butil::Status(pb::error::Errno::EINTERNAL, "parse document_with_id failed");
          }

          *(document_add->add_documents()) = document_with_id;

          total_size += document_with_id.ByteSizeLong();
          total_count++;

        } else if (tmp_write_info.op() == pb::store::Op::Delete) {
          std::string origin_key;
          GetWritePlainKey(std::string(kv.key()), origin_key);

          auto document_id = DocumentCodec::UnPackageDocumentId(origin_key);
          if (document_id == 0) {
            DINGO_LOG(FATAL) << fmt::format(
                "[restoredata][region({})][region_type({})] decode document_id failed, key:{}, write_info:{}",
                region->Id(), pb::common::RegionType_Name(region->Type()), Helper::StringToHex(origin_key),
                tmp_write_info.DebugString());
          }
          document_del->add_ids(document_id);
          total_count++;
        } else {
          DINGO_LOG(FATAL) << fmt::format(
              "[restoredata][region({})][region_type({})] cannot support op:{}, write_info:{}", region->Id(),
              pb::common::RegionType_Name(region->Type()), pb::store::Op_Name(tmp_write_info.op()),
              tmp_write_info.DebugString());
        }
      }

      if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
        auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
        if (ret.error_code() == EPERM) {
          DINGO_LOG(ERROR) << fmt::format(
              "[backupdata][region({})][region_type({})] write raft engine failed, status:{}", region->Id(),
              pb::common::RegionType_Name(region->Type()), ret.error_str());
          return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
        }
        txn_raft_request.Clear();
        cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
        vector_add = cf_put_delete->mutable_vector_add();
        vector_del = cf_put_delete->mutable_vector_del();
        document_add = cf_put_delete->mutable_document_add();
        document_del = cf_put_delete->mutable_document_del();
        total_size = 0;
        total_count = 0;
      }
    }
  }

  if (!kv_puts_data.empty()) {
    auto *data_puts = cf_put_delete->add_puts_with_cf();
    data_puts->set_cf_name(Constant::kTxnDataCF);

    for (auto const &kv_put : kv_puts_data) {
      auto *kv = data_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
      total_count++;
      total_size += kv_put.key().size();
      total_size += kv_put.value().size();

      if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
        auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
        if (ret.error_code() == EPERM) {
          DINGO_LOG(ERROR) << fmt::format(
              "[backupdata][region({})][region_type({})] write raft engine failed, status:{}", region->Id(),
              pb::common::RegionType_Name(region->Type()), ret.error_str());
          return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
        }
        txn_raft_request.Clear();
        cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
        data_puts = cf_put_delete->add_puts_with_cf();
        data_puts->set_cf_name(Constant::kTxnDataCF);
        total_count = 0;
        total_size = 0;
      }
    }
  }

  if (!kv_puts_write.empty()) {
    auto *write_puts = cf_put_delete->add_puts_with_cf();
    write_puts->set_cf_name(Constant::kTxnWriteCF);
    for (auto const &kv_put : kv_puts_write) {
      auto *kv = write_puts->add_kvs();
      kv->set_key(kv_put.key());
      kv->set_value(kv_put.value());
      total_count++;
      total_size += kv_put.key().size();
      total_size += kv_put.value().size();

      if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
        auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
        if (ret.error_code() == EPERM) {
          DINGO_LOG(ERROR) << fmt::format(
              "[backupdata][region({})][region_type({})] write raft engine failed, status:{}", region->Id(),
              pb::common::RegionType_Name(region->Type()), ret.error_str());
          return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
        }
        txn_raft_request.Clear();
        cf_put_delete = txn_raft_request.mutable_multi_cf_put_and_delete();
        write_puts = cf_put_delete->add_puts_with_cf();
        write_puts->set_cf_name(Constant::kTxnWriteCF);
        total_count = 0;
        total_size = 0;
      }
    }
  }

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[backupdata][region({})][region_type({})] kv_puts_data_size:{}, kv_puts_write_size:{}", region->Id(),
      pb::common::RegionType_Name(region->Type()), kv_puts_data.size(), kv_puts_write.size());

  auto ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(txn_raft_request));
  if (ret.error_code() == EPERM) {
    DINGO_LOG(ERROR) << fmt::format("[backupdata][region({})][region_type({})] write raft engine failed, status:{}",
                                    region->Id(), pb::common::RegionType_Name(region->Type()), ret.error_str());
    return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
  }
  return ret;
}

butil::Status TxnEngineHelper::RestoreNonTxnStore(std::shared_ptr<Context> ctx, store::RegionPtr region,
                                                  std::shared_ptr<Engine> raft_engine,
                                                  const std::vector<pb::common::KeyValue> &kv_default) {
  if (region->Type() != pb::common::STORE_REGION) {
    DINGO_LOG(FATAL) << "invalid regon type";
  }

  if (kv_default.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail)
        << fmt::format("[backupdata][region({})][region_type({})] kv_default is empty", region->Id(),
                       pb::common::RegionType_Name(region->Type()));
    return butil::Status::OK();
  }

  int64_t ts = 0;
  int64_t total_size = 0;
  int64_t total_count = 0;
  std::vector<pb::common::KeyValue> send_kvs;
  butil::Status ret;
  for (auto const &kv_data : kv_default) {
    send_kvs.push_back(kv_data);
    total_count++;
    total_size += kv_data.key().size();
    total_size += kv_data.value().size();

    if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
      ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(
                                        ctx->CfName(), const_cast<std::vector<pb::common::KeyValue> &>(send_kvs), ts));
      if (ret.error_code() == EPERM) {
        DINGO_LOG(ERROR) << fmt::format("[backupdata][region({})][region_type({})] write raft engine failed, status:{}",
                                        region->Id(), pb::common::RegionType_Name(region->Type()), ret.error_str());
        return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
      }
      total_size = 0;
      total_count = 0;
      send_kvs.clear();
    }
  }

  if (!send_kvs.empty()) {
    ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(
                                      ctx->CfName(), const_cast<std::vector<pb::common::KeyValue> &>(send_kvs), ts));
    if (ret.error_code() == EPERM) {
      DINGO_LOG(ERROR) << fmt::format("[backupdata][region({})][region_type({})] write raft engine failed, status:{}",
                                      region->Id(), pb::common::RegionType_Name(region->Type()), ret.error_str());
      return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
    }
  }

  return ret;
}

butil::Status TxnEngineHelper::RestoreNonTxnDocument(std::shared_ptr<Context> ctx, store::RegionPtr region,
                                                     std::shared_ptr<Engine> raft_engine,
                                                     const std::vector<pb::common::KeyValue> &kv_default) {
  std::vector<pb::common::DocumentWithId> documents;
  std::vector<int64_t> delete_document_ids;
  std::vector<pb::common::KeyValue> send_kv_default;

  if (region->Type() != pb::common::DOCUMENT_REGION ||
      !region->Definition().index_parameter().has_document_index_parameter()) {
    DINGO_LOG(FATAL) << "invalid regon type";
  }

  if (kv_default.empty()) {
    DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail)
        << fmt::format("[backupdata][region({})][region_type({})] kv_default is empty", region->Id(),
                       pb::common::RegionType_Name(region->Type()));
    return butil::Status::OK();
  }

  std::vector<pb::common::KeyValue> send_kvs;
  int64_t total_size = 0;
  int64_t total_count = 0;
  butil::Status ret;
  for (auto const &kv : kv_default) {
    pb::common::DocumentWithId document_with_id;
    std::string plain_key;
    int64_t partition_id;
    int64_t document_id;
    dingodb::DocumentCodec::DecodeFromEncodeKeyWithTs(kv.key(), partition_id, document_id);
    document_with_id.set_id(document_id);
    dingodb::mvcc::ValueFlag flag;
    int64_t ttl;
    auto value = dingodb::mvcc::Codec::UnPackageValue(kv.value(), flag, ttl);
    if (flag == dingodb::mvcc::ValueFlag::kPut || flag == dingodb::mvcc::ValueFlag::kPutTTL) {
      if (!document_with_id.mutable_document()->ParseFromArray(value.data(), value.size())) {
        DINGO_LOG(FATAL) << fmt::format("Parse document proto failed, value size: {}.", value.size());
      }
      documents.push_back(document_with_id);
      total_count++;
      total_size += document_with_id.ByteSizeLong();
    } else {
      delete_document_ids.push_back(document_id);
      total_count++;
    }
    send_kv_default.push_back(kv);
    total_count++;
    total_size += kv.key().size();
    total_size += kv.value().size();

    if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
      ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(Constant::kStoreDataCF, documents, delete_document_ids,
                                                                 send_kv_default, true));
      if (ret.error_code() == EPERM) {
        DINGO_LOG(ERROR) << fmt::format("[txn][region({})] OnePCCommit", region->Id())
                         << ", write raft engine failed, status: " << ret.error_str();
        return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
      }
      documents.clear();
      delete_document_ids.clear();
      send_kv_default.clear();
      total_size = 0;
      total_count = 0;
    }
  }

  if (total_size > 0 || total_count > 0) {
    ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(Constant::kStoreDataCF, documents, delete_document_ids,
                                                               send_kv_default, true));
    if (ret.error_code() == EPERM) {
      DINGO_LOG(ERROR) << fmt::format("[txn][region({})] OnePCCommit", region->Id())
                       << ", write raft engine failed, status: " << ret.error_str();
      return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
    }
  }

  return ret;
}

std::vector<std::string> GenScalarSpeedUpKeys(char prefix,
                                              const std::vector<pb::common::KeyValue> &kv_scalar_speed_up) {
  std::vector<std::string> scalar_speed_up_keys;

  std::string prev_encode_key;
  for (const auto &kv : kv_scalar_speed_up) {
    const auto &encode_key = std::string(kv.key());
    int64_t vector_id = 0;
    int64_t partition_id = 0;
    std::string scalar_key;
    int64_t ts = dingodb::VectorCodec::TruncateKeyForTs(encode_key);
    VectorCodec::DecodeFromEncodeKeyWithTs(encode_key, partition_id, vector_id, scalar_key);
    std::string encode_key_with_ts = VectorCodec::EncodeVectorKey(prefix, partition_id, vector_id, ts);
    if (prev_encode_key != encode_key) {
      scalar_speed_up_keys.push_back(encode_key_with_ts);
    }
    prev_encode_key = encode_key;
  }
  return scalar_speed_up_keys;
}

butil::Status TxnEngineHelper::OptimizePreProcessVectorIndex(const std::vector<pb::common::KeyValue> &kv_default,
                                                             const std::vector<pb::common::KeyValue> &kv_scalar,
                                                             const std::vector<pb::common::KeyValue> &kv_table,
                                                             const std::vector<std::string> &scalar_speed_up_keys,
                                                             std::vector<pb::common::VectorWithId> &vector_with_ids,
                                                             std::vector<int64_t> &vector_delete_ids) {
  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail)
      << fmt::format("[restoredata] default_size:{}, scalar_size:{},table_size:{},scalar_speed_up:{}, ",
                     kv_default.size(), kv_scalar.size(), kv_table.size(), scalar_speed_up_keys.size());

  std::vector<pb::common::VectorWithKey> part_vectors;
  // vecotr data
  for (const auto &kv : kv_default) {
    const auto &encode_key = std::string(kv.key());
    pb::common::VectorWithKey vector_with_key;
    vector_with_key.set_key(encode_key);

    int64_t ts = dingodb::VectorCodec::TruncateKeyForTs(encode_key);
    std::string encode_key_no_ts(dingodb::VectorCodec::TruncateTsForKey(encode_key));
    vector_with_key.mutable_vector_with_id()->set_id(
        dingodb::VectorCodec::DecodeVectorIdFromEncodeKey(encode_key_no_ts));

    dingodb::mvcc::ValueFlag flag;
    int64_t ttl;
    auto value = dingodb::mvcc::Codec::UnPackageValue(kv.value(), flag, ttl);
    if (flag == dingodb::mvcc::ValueFlag::kPut || flag == dingodb::mvcc::ValueFlag::kPutTTL) {
      if (!vector_with_key.mutable_vector_with_id()->mutable_vector()->ParseFromArray(value.data(), value.size())) {
        DINGO_LOG(FATAL) << fmt::format("Parse vector proto failed, value size: {}.", value.size());
      }
    } else {
      vector_with_key.set_is_delete(true);
    }

    part_vectors.push_back(vector_with_key);
  }

  // scalar data
  {
    uint32_t count = 0;
    for (const auto &kv : kv_scalar) {
      auto &vector = part_vectors.at(count++);
      CHECK(kv.key() == vector.key()) << "Not match key.";

      dingodb::mvcc::ValueFlag flag;
      int64_t ttl;
      auto value = dingodb::mvcc::Codec::UnPackageValue(kv.value(), flag, ttl);
      if (flag == dingodb::mvcc::ValueFlag::kPut || flag == dingodb::mvcc::ValueFlag::kPutTTL) {
        if (!vector.mutable_vector_with_id()->mutable_scalar_data()->ParseFromArray(value.data(), value.size())) {
          DINGO_LOG(FATAL) << fmt::format("Parse vector scalar proto failed, value size: {}.", value.size());
        }
      }
    }
  }

  // table data
  {
    uint32_t count = 0;
    for (const auto &kv : kv_table) {
      auto &vector = part_vectors.at(count++);
      CHECK(kv.key() == vector.key()) << "Not match key.";

      dingodb::mvcc::ValueFlag flag;
      int64_t ttl;
      auto value = dingodb::mvcc::Codec::UnPackageValue(kv.value(), flag, ttl);
      if (flag == dingodb::mvcc::ValueFlag::kPut || flag == dingodb::mvcc::ValueFlag::kPutTTL) {
        if (!vector.mutable_vector_with_id()->mutable_table_data()->ParseFromArray(value.data(), value.size())) {
          DINGO_LOG(FATAL) << fmt::format("Parse vector table proto failed, value size: {}.", value.size());
        }
      }
    }
  }

  // scalar_speed_up data
  {
    // only check scalar encode key
    uint32_t count = 0;
    for (const auto &key : scalar_speed_up_keys) {
      auto &vector = part_vectors.at(count++);
      CHECK(key == vector.key()) << "Not match key.";
    }
  }

  for (auto &vector : part_vectors) {
    if (vector.is_delete()) {
      vector_delete_ids.push_back(vector.vector_with_id().id());
    } else {
      vector_with_ids.push_back(vector.vector_with_id());
    }
  }
  return butil::Status();
}

butil::Status TxnEngineHelper::PreProcessVectorIndex(const std::vector<pb::common::KeyValue> &kv_default,
                                                     const std::vector<pb::common::KeyValue> &kv_scalar,
                                                     const std::vector<pb::common::KeyValue> &kv_table,
                                                     const std::vector<std::string> &scalar_speed_up_keys,
                                                     std::vector<pb::common::VectorWithId> &vector_with_ids,
                                                     std::vector<int64_t> &vector_delete_ids) {
  // encodekey -> KeyValue
  std::unordered_map<std::string, std::string_view> scalar_map;
  std::unordered_map<std::string, std::string_view> table_map;
  std::unordered_set<std::string> scalar_speed_up_set;
  scalar_map.reserve(kv_scalar.size());
  table_map.reserve(kv_table.size());
  scalar_speed_up_set.reserve(scalar_speed_up_keys.size());
  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail)
      << fmt::format("[restoredata] default_size:{}, scalar_size:{},table_size:{},scalar_speed_up:{}, ",
                     kv_default.size(), kv_scalar.size(), kv_table.size(), scalar_speed_up_keys.size());
  // scalar data
  for (const auto &kv : kv_scalar) {
    dingodb::mvcc::ValueFlag flag;
    int64_t ttl;
    auto value = dingodb::mvcc::Codec::UnPackageValue(kv.value(), flag, ttl);
    scalar_map[kv.key()] = value;
  }

  // table data
  for (const auto &kv : kv_table) {
    dingodb::mvcc::ValueFlag flag;
    int64_t ttl;
    auto value = dingodb::mvcc::Codec::UnPackageValue(kv.value(), flag, ttl);
    table_map[kv.key()] = value;
  }

  // scalar_speed_up data
  for (const auto &key : scalar_speed_up_keys) {
    scalar_speed_up_set.insert(key);
  }

  // vecotr data
  for (auto const &kv : kv_default) {
    const auto &encode_key = std::string(kv.key());
    pb::common::VectorWithId vector_with_id;

    int64_t ts = dingodb::VectorCodec::TruncateKeyForTs(encode_key);
    std::string encode_key_no_ts(dingodb::VectorCodec::TruncateTsForKey(encode_key));
    int64_t vector_id = dingodb::VectorCodec::DecodeVectorIdFromEncodeKey(encode_key_no_ts);

    dingodb::mvcc::ValueFlag flag;
    int64_t ttl;
    auto value = dingodb::mvcc::Codec::UnPackageValue(kv.value(), flag, ttl);
    if (flag == dingodb::mvcc::ValueFlag::kPut || flag == dingodb::mvcc::ValueFlag::kPutTTL) {
      vector_with_id.set_id(vector_id);

      if (!vector_with_id.mutable_vector()->ParseFromArray(value.data(), value.size())) {
        DINGO_LOG(FATAL) << fmt::format("Parse vector proto failed, value size: {}.", value.size());
      }

      auto iter = scalar_map.find(encode_key);
      if (iter != scalar_map.end()) {
        if (!vector_with_id.mutable_scalar_data()->ParseFromArray(iter->second.data(), iter->second.size())) {
          DINGO_LOG(FATAL) << fmt::format("Parse vector scalar proto failed, value size: {}.", iter->second.size());
        }
        scalar_map.erase(encode_key);
      }

      iter = table_map.find(encode_key);
      if (iter != table_map.end()) {
        if (!vector_with_id.mutable_table_data()->ParseFromArray(iter->second.data(), iter->second.size())) {
          DINGO_LOG(FATAL) << fmt::format("Parse vector scalar proto failed, value size: {}.", iter->second.size());
        }
        table_map.erase(encode_key);
      }

      if (scalar_speed_up_set.find(encode_key) != scalar_speed_up_set.end()) {
        scalar_speed_up_set.erase(encode_key);
      }

      vector_with_ids.push_back(vector_with_id);

    } else {
      auto iter = scalar_map.find(encode_key);
      if (iter != scalar_map.end()) {
        scalar_map.erase(encode_key);
      }

      iter = table_map.find(encode_key);
      if (iter != table_map.end()) {
        table_map.erase(encode_key);
      }

      if (scalar_speed_up_set.find(encode_key) != scalar_speed_up_set.end()) {
        scalar_speed_up_set.erase(encode_key);
      }

      vector_delete_ids.push_back(vector_id);
    }
  }

  // check table_map && scalar_map && scalar_speed_up_set must be empty.
  if (!scalar_map.empty() || !table_map.empty() || !scalar_speed_up_set.empty()) {
    DINGO_LOG(FATAL) << fmt::format("scalar_map.size:{}, table_map.size:{}, scalar_speed_up_map.size:{} must be zero",
                                    scalar_map.size(), table_map.size(), scalar_speed_up_set.size());
  }

  return butil::Status();
}

butil::Status TxnEngineHelper::RestoreNonTxnIndex(std::shared_ptr<Context> ctx, store::RegionPtr region,
                                                  std::shared_ptr<Engine> raft_engine,
                                                  const std::vector<pb::common::KeyValue> &kv_default,
                                                  const std::vector<pb::common::KeyValue> &kv_scalar,
                                                  const std::vector<pb::common::KeyValue> &kv_table,
                                                  const std::vector<pb::common::KeyValue> &kv_scalar_speed_up) {
  butil::Status status;
  std::vector<pb::common::VectorWithId> vector_with_ids;
  std::vector<int64_t> vector_delete_ids;
  auto scalar_speed_up_keys = GenScalarSpeedUpKeys(region->GetKeyPrefix(), kv_scalar_speed_up);

  if (kv_default.size() == kv_scalar.size() && kv_default.size() == kv_table.size() &&
      (kv_default.size() == scalar_speed_up_keys.size() || scalar_speed_up_keys.size() == 0)) {
    status = OptimizePreProcessVectorIndex(kv_default, kv_scalar, kv_table, scalar_speed_up_keys, vector_with_ids,
                                           vector_delete_ids);
  } else {
    status = PreProcessVectorIndex(kv_default, kv_scalar, kv_table, scalar_speed_up_keys, vector_with_ids,
                                   vector_delete_ids);
  }

  if (!status.ok()) {
    return status;
  }
  std::vector<pb::common::KeyValue> send_kv_default;
  std::vector<pb::common::KeyValue> send_kv_scalar;
  std::vector<pb::common::KeyValue> send_kv_table;
  std::vector<pb::common::KeyValue> send_kv_scalar_speed_up;
  std::vector<pb::common::VectorWithId> send_vector_with_ids;

  int64_t total_size = 0;
  int64_t total_count = 0;
  butil::Status ret;

  for (auto const &vector : vector_with_ids) {
    send_vector_with_ids.push_back(vector);
    total_size += vector.ByteSizeLong();
    total_count++;
    if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
      ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(send_vector_with_ids, {}, {}, {}, {}, {}, true));
      if (ret.error_code() == EPERM) {
        DINGO_LOG(ERROR) << fmt::format(
            "[backupdata][region({})][region_type({})] write vector_with_id failed, status:{}", region->Id(),
            pb::common::RegionType_Name(region->Type()), ret.error_str());
        return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
      }
      send_vector_with_ids.clear();
      total_size = 0;
      total_count = 0;
    }
  }

  if (total_size > 0 || total_count > 0) {
    ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite(send_vector_with_ids, {}, {}, {}, {}, {}, true));
    if (ret.error_code() == EPERM) {
      DINGO_LOG(ERROR) << fmt::format(
          "[backupdata][region({})][region_type({})] write vector_with_id failed, status:{}", region->Id(),
          pb::common::RegionType_Name(region->Type()), ret.error_str());
      return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
    }
    send_vector_with_ids.clear();
    total_size = 0;
    total_count = 0;
  }

  for (auto const &kv : kv_default) {
    send_kv_default.push_back(kv);
    total_size += kv.key().size();
    total_size += kv.value().size();
    total_count++;
    if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
      ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, send_kv_default, {}, {}, {}, {}, true));
      if (ret.error_code() == EPERM) {
        DINGO_LOG(ERROR) << fmt::format(
            "[backupdata][region({})][region_type({})] write send_kv_defaultfailed, status:{}", region->Id(),
            pb::common::RegionType_Name(region->Type()), ret.error_str());
        return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
      }
      send_kv_default.clear();
      total_size = 0;
      total_count = 0;
    }
  }

  if (total_size > 0 || total_count > 0) {
    ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, send_kv_default, {}, {}, {}, {}, true));
    if (ret.error_code() == EPERM) {
      DINGO_LOG(ERROR) << fmt::format(
          "[backupdata][region({})][region_type({})] write send_kv_default failed, status:{}", region->Id(),
          pb::common::RegionType_Name(region->Type()), ret.error_str());
      return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
    }
    send_kv_default.clear();
    total_size = 0;
    total_count = 0;
  }

  for (auto const &kv : kv_scalar) {
    send_kv_scalar.push_back(kv);
    total_size += kv.key().size();
    total_size += kv.value().size();
    total_count++;
    if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
      ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, {}, send_kv_scalar, {}, {}, {}, true));
      if (ret.error_code() == EPERM) {
        DINGO_LOG(ERROR) << fmt::format(
            "[backupdata][region({})][region_type({})] write send_kv_scalar failed, status:{}", region->Id(),
            pb::common::RegionType_Name(region->Type()), ret.error_str());
        return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
      }
      send_kv_scalar.clear();
      total_size = 0;
      total_count = 0;
    }
  }

  if (total_size > 0 || total_count > 0) {
    ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, {}, send_kv_scalar, {}, {}, {}, true));
    if (ret.error_code() == EPERM) {
      DINGO_LOG(ERROR) << fmt::format(
          "[backupdata][region({})][region_type({})] write send_kv_scalar failed, status:{}", region->Id(),
          pb::common::RegionType_Name(region->Type()), ret.error_str());
      return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
    }
    send_kv_scalar.clear();
    total_size = 0;
    total_count = 0;
  }

  for (auto const &kv : kv_table) {
    send_kv_table.push_back(kv);
    total_size += kv.key().size();
    total_size += kv.value().size();
    total_count++;
    if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
      ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, {}, {}, send_kv_table, {}, {}, true));
      if (ret.error_code() == EPERM) {
        DINGO_LOG(ERROR) << fmt::format(
            "[backupdata][region({})][region_type({})] write send_kv_table failed, status:{}", region->Id(),
            pb::common::RegionType_Name(region->Type()), ret.error_str());
        return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
      }
      send_kv_table.clear();
      total_size = 0;
      total_count = 0;
    }
  }

  if (total_size > 0 || total_count > 0) {
    ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, {}, {}, send_kv_table, {}, {}, true));
    if (ret.error_code() == EPERM) {
      DINGO_LOG(ERROR) << fmt::format("[backupdata][region({})][region_type({})] write send_kv_table failed, status:{}",
                                      region->Id(), pb::common::RegionType_Name(region->Type()), ret.error_str());
      return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
    }
    send_kv_table.clear();
    total_size = 0;
    total_count = 0;
  }

  for (auto const &kv : kv_scalar_speed_up) {
    send_kv_scalar_speed_up.push_back(kv);
    total_size += kv.key().size();
    total_size += kv.value().size();
    total_count++;
    if (total_size > FLAGS_max_restore_data_memory_size || total_count > FLAGS_max_restore_count) {
      ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, {}, {}, {}, send_kv_scalar_speed_up, {}, true));
      if (ret.error_code() == EPERM) {
        DINGO_LOG(ERROR) << fmt::format(
            "[backupdata][region({})][region_type({})] write send_kv_scalar_speed_up failed, status:{}", region->Id(),
            pb::common::RegionType_Name(region->Type()), ret.error_str());
        return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
      }
      send_kv_scalar_speed_up.clear();
      total_size = 0;
      total_count = 0;
    }
  }
  if (total_size > 0 || total_count > 0) {
    ret = raft_engine->Write(ctx, WriteDataBuilder::BuildWrite({}, {}, {}, {}, send_kv_scalar_speed_up, {}, true));
    if (ret.error_code() == EPERM) {
      DINGO_LOG(ERROR) << fmt::format(
          "[backupdata][region({})][region_type({})] write send_kv_scalar_speed_up cf failed, status:{}", region->Id(),
          pb::common::RegionType_Name(region->Type()), ret.error_str());
      return butil::Status(pb::error::Errno::ERAFT_NOTLEADER, ret.error_str());
    }
    send_kv_scalar_speed_up.clear();
    total_size = 0;
    total_count = 0;
  }
  return ret;
}

butil::Status TxnEngineHelper::RestoreNonTxn(std::shared_ptr<Context> ctx, store::RegionPtr region,
                                             std::shared_ptr<Engine> raft_engine,
                                             const std::vector<pb::common::KeyValue> &kv_default,
                                             const std::vector<pb::common::KeyValue> &kv_scalar,
                                             const std::vector<pb::common::KeyValue> &kv_table,
                                             const std::vector<pb::common::KeyValue> &kv_scalar_speed_up) {
  if (region->Type() == pb::common::STORE_REGION) {
    return RestoreNonTxnStore(ctx, region, raft_engine, kv_default);
  } else if (region->Type() == pb::common::INDEX_REGION) {
    return RestoreNonTxnIndex(ctx, region, raft_engine, kv_default, kv_scalar, kv_table, kv_scalar_speed_up);
  } else if (region->Type() == pb::common::DOCUMENT_REGION) {
    return RestoreNonTxnDocument(ctx, region, raft_engine, kv_default);
  } else {
    DINGO_LOG(FATAL) << fmt::format("Region type:{} not support restore.", pb::common::RegionType_Name(region->Type()));
  }
  return butil::Status();
}

butil::Status TxnEngineHelper::DoReadSstFileForTxn(std::shared_ptr<Context> ctx, store::RegionPtr region,
                                                   std::shared_ptr<Engine> raft_engine,
                                                   const pb::common::StorageBackend &storage_backend,
                                                   const pb::common::BackupDataFileValueSstMetaGroup &sst_meta_group) {
  rocksdb::Options options;
  options.env = rocksdb::Env::Default();
  if (options.env == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[backupdata][region({})][region_type({})] rocksdb options env is nullptr",
                                    region->Id(), pb::common::RegionType_Name(region->Type()));
    return butil::Status(pb::error::EINTERNAL, "Internal restore data sst file error.");
  }

  rocksdb::SstFileReader reader(options);
  std::string dir_path;
  std::string file_path;
  rocksdb::Status status;
  butil::Status butil_status;
  std::vector<pb::common::KeyValue> kv_puts_data;
  std::vector<pb::common::KeyValue> kv_puts_write;
  for (const auto &sst_meta : sst_meta_group.backup_data_file_value_sst_metas()) {
    dir_path = fmt::format("{}/{}", storage_backend.local().path(), sst_meta.dir_name());
    file_path = fmt::format("{}/{}", dir_path, sst_meta.file_name());

    status = reader.Open(file_path);
    if (BAIDU_UNLIKELY(!status.ok())) {
      DINGO_LOG(ERROR) << fmt::format("[restoredata][region({})][region_type({})] reader open file{} failed, error: {}",
                                      region->Id(), pb::common::RegionType_Name(region->Type()), file_path,
                                      status.ToString());
      return butil::Status(pb::error::EINTERNAL, "Internal open sst file failed.");
    }

    std::unique_ptr<rocksdb::Iterator> iter(reader.NewIterator(rocksdb::ReadOptions()));
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      pb::common::KeyValue kv;
      kv.set_key(iter->key().data(), iter->key().size());
      kv.set_value(iter->value().data(), iter->value().size());
      if (sst_meta.cf() == Constant::kTxnDataCF) {
        kv_puts_data.emplace_back(kv);
      } else if (sst_meta.cf() == Constant::kTxnWriteCF) {
        kv_puts_write.emplace_back(kv);
      } else {
        DINGO_LOG(FATAL) << "Unsupport cf: " << sst_meta.cf();
      }
    }
  }
  if (!kv_puts_data.empty() || !kv_puts_write.empty()) {
    butil_status = RestoreTxn(ctx, region, raft_engine, kv_puts_data, kv_puts_write);
    if (BAIDU_UNLIKELY(!status.ok())) {
      DINGO_LOG(ERROR) << fmt::format(
          "[restoredata][region({})][region_type({})] RestoreTxn failed, status "
          "code: {}, "
          "message: {}",
          region->Id(), pb::common::RegionType_Name(region->Type()), butil_status.error_code(),
          butil_status.error_str());
      return butil::Status(pb::error::EINTERNAL, "Internal restore sst file error.");
    }

    kv_puts_data.clear();
    kv_puts_write.clear();
  }

  DINGO_LOG(INFO) << fmt::format("[restoredata][region({})][region_type({})] rebuild sst done.", region->Id(),
                                 pb::common::RegionType_Name(region->Type()));
  return butil::Status();
}

butil::Status TxnEngineHelper::DoReadSstFileForNonTxn(
    std::shared_ptr<Context> ctx, store::RegionPtr region, std::shared_ptr<Engine> raft_engine,
    const pb::common::StorageBackend &storage_backend,
    const pb::common::BackupDataFileValueSstMetaGroup &sst_meta_group) {
  rocksdb::Options options;
  options.env = rocksdb::Env::Default();
  if (options.env == nullptr) {
    DINGO_LOG(ERROR) << fmt::format("[backupdata][region({})][region_type({})] rocksdb options env is nullptr",
                                    region->Id(), pb::common::RegionType_Name(region->Type()));
    return butil::Status(pb::error::EINTERNAL, "Internal restore data sst file error.");
  }

  rocksdb::SstFileReader reader(options);
  std::string dir_path;
  std::string file_path;
  rocksdb::Status status;
  butil::Status butil_status;

  std::vector<pb::common::KeyValue> kv_default;
  std::vector<pb::common::KeyValue> kv_scalar;
  std::vector<pb::common::KeyValue> kv_table;
  std::vector<pb::common::KeyValue> kv_scalar_speed_up;

  for (const auto &sst_meta : sst_meta_group.backup_data_file_value_sst_metas()) {
    dir_path = fmt::format("{}/{}", storage_backend.local().path(), sst_meta.dir_name());
    file_path = fmt::format("{}/{}", dir_path, sst_meta.file_name());

    status = reader.Open(file_path);
    if (BAIDU_UNLIKELY(!status.ok())) {
      DINGO_LOG(ERROR) << fmt::format("[restoredata][region({})][region_type({})] reader open file{} failed, error: {}",
                                      region->Id(), pb::common::RegionType_Name(region->Type()), file_path,
                                      status.ToString());
      return butil::Status(pb::error::EINTERNAL, "Internal open sst file failed.");
    }

    std::unique_ptr<rocksdb::Iterator> iter(reader.NewIterator(rocksdb::ReadOptions()));
    for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
      pb::common::KeyValue kv;
      kv.set_key(iter->key().data(), iter->key().size());
      kv.set_value(iter->value().data(), iter->value().size());
      if (sst_meta.cf() == Constant::kVectorDataCF || sst_meta.cf() == Constant::kStoreDataCF) {
        kv_default.emplace_back(kv);
      } else if (sst_meta.cf() == Constant::kVectorScalarCF) {
        kv_scalar.emplace_back(kv);
      } else if (sst_meta.cf() == Constant::kVectorTableCF) {
        kv_table.emplace_back(kv);
      } else if (sst_meta.cf() == Constant::kVectorScalarKeySpeedUpCF) {
        kv_scalar_speed_up.emplace_back(kv);
      } else {
        DINGO_LOG(FATAL) << "Unsupport cf: " << sst_meta.cf();
      }
    }
  }

  // vector index must handle kv_default, kv_scalar, kv_table, and kv_scalar_speed_up simultaneously.
  if (!kv_default.empty() || !kv_scalar.empty() || !kv_table.empty() || !kv_scalar_speed_up.empty()) {
    butil_status = RestoreNonTxn(ctx, region, raft_engine, kv_default, kv_scalar, kv_table, kv_scalar_speed_up);
    if (BAIDU_UNLIKELY(!status.ok())) {
      DINGO_LOG(ERROR) << fmt::format(
          "[restoredata] RestoreNontxn failed,  status code: {}, "
          "message: {}",
          butil_status.error_code(), butil_status.error_str());
      return butil::Status(pb::error::EINTERNAL, "Internal restore sst file error.");
    }

    kv_default.clear();
    kv_scalar.clear();
    kv_table.clear();
    kv_scalar_speed_up.clear();
  }

  DINGO_LOG(INFO) << fmt::format("[restoredata][region({})][region_type({})] rebuild sst done.", region->Id(),
                                 pb::common::RegionType_Name(region->Type()));
  return butil::Status();
}

butil::Status TxnEngineHelper::ReadSstFile(std::shared_ptr<Context> ctx, store::RegionPtr region,
                                           std::shared_ptr<Engine> raft_engine,
                                           const pb::common::StorageBackend &storage_backend,
                                           const pb::common::BackupDataFileValueSstMetaGroup &sst_meta_group) {
  bool is_txn = region->IsTxn();
  // std::string region_type_name;
  if (is_txn) {
    return DoReadSstFileForTxn(ctx, region, raft_engine, storage_backend, sst_meta_group);
  }
  return DoReadSstFileForNonTxn(ctx, region, raft_engine, storage_backend, sst_meta_group);
}

butil::Status TxnEngineHelper::RestoreMeta(std::shared_ptr<Context> ctx, std::shared_ptr<Engine> raft_engine,
                                           store::RegionPtr region, std::string backup_ts, int64_t backup_tso,
                                           const pb::common::StorageBackend &storage_backend,
                                           const dingodb::pb::common::BackupDataFileValueSstMetaGroup &sst_metas) {
  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[restoredata][region({})] restore meta. backup_ts : {}  backup_tso : {} "
      "storage_backend : {} sst_metas_size : {}",
      ctx->RegionId(), backup_ts, backup_tso, storage_backend.DebugString(), sst_metas.DebugString());

  return ReadSstFile(ctx, region, raft_engine, storage_backend, sst_metas);
}

butil::Status TxnEngineHelper::RestoreData(std::shared_ptr<Context> ctx, std::shared_ptr<Engine> raft_engine,
                                           store::RegionPtr region, std::string backup_ts, int64_t backup_tso,
                                           const pb::common::StorageBackend &storage_backend,
                                           const dingodb::pb::common::BackupDataFileValueSstMetaGroup &sst_metas) {
  butil::Status status;

  DINGO_LOG_IF(INFO, FLAGS_dingo_log_switch_backup_detail) << fmt::format(
      "[restoredata][region({})] restore data. backup_ts : {}  backup_tso : {} "
      "storage_backend : {} sst_metas_size : {}",
      ctx->RegionId(), backup_ts, backup_tso, storage_backend.DebugString(), sst_metas.DebugString());

  return ReadSstFile(ctx, region, raft_engine, storage_backend, sst_metas);
}

}  // namespace dingodb
