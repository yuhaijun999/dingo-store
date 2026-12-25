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

#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <cstdint>
#include <fstream>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "braft/raft.pb.h"
#include "braft/snapshot.h"
#include "brpc/callback.h"
#include "brpc/controller.h"
#include "common/constant.h"
#include "common/helper.h"
#include "common/latch.h"
#include "common/role.h"
#include "common/runnable.h"
#include "common/synchronization.h"
#include "config/config.h"
#include "config/config_manager.h"
#include "config/yaml_config.h"
#include "engine/bdb_raw_engine.h"
#include "engine/gc_safe_point.h"
#include "engine/mono_store_engine.h"
#include "engine/rocks_raw_engine.h"
#include "engine/txn_engine_helper.h"
#include "event/store_state_machine_event.h"
#include "handler/raft_snapshot_handler.h"
#include "meta/store_meta_manager.h"
#include "metrics/store_metrics_manager.h"
#include "mvcc/codec.h"
#include "proto/common.pb.h"
#include "proto/error.pb.h"
#include "proto/store.pb.h"
#include "proto/store_internal.pb.h"
#include "rocksdb/options.h"
#include "rocksdb/sst_file_writer.h"
#include "server/server.h"
#include "server/service_helper.h"
#include "server/store_service.h"

namespace dingodb {

DECLARE_int64(stream_message_max_limit_size);
DECLARE_int64(gc_delete_batch_count);
DECLARE_int64(gc_max_cross_key_lock_ref_count);
DECLARE_int64(gc_max_cross_key_lock_ref_bytes);
DECLARE_int64(gc_max_single_key_lookahead_versions);
DECLARE_int64(gc_delete_batch_max_bytes);

namespace {

std::string MakeOrphanTestYamlConfig(const std::string &log_path, const std::string &store_path) {
  return "cluster:\n"
         "  name: dingodb\n"
         "  instance_id: 12345\n"
         "  coordinators: 127.0.0.1:19190,127.0.0.1:19191,127.0.0.1:19192\n"
         "  keyring: TO_BE_CONTINUED\n"
         "server:\n"
         "  host: 127.0.0.1\n"
         "  port: 23000\n"
         "log:\n"
         "  path: " +
         log_path +
         "\n"
         "store:\n"
         "  path: " +
         store_path + "\n";
}

constexpr int64_t kTestRegionId = 909499;
constexpr int64_t kUnexpiredLockTtlMs = 214104918985LL;

void SignalServiceDone(BthreadCond *cond) { cond->DecreaseSignal(); }

struct ResolveWaitCtx {
  BthreadCond *cond;
  std::atomic<bool> *finished;
};

void SignalResolveDone(ResolveWaitCtx *w) {
  w->finished->store(true);
  w->cond->DecreaseSignal();
}

template <typename Req, typename Resp, typename Fn>
void CallStoreServiceSync(Fn &&fn, Req &req, Resp &resp) {
  brpc::Controller cntl;
  BthreadCond cond(1);
  auto *done = brpc::NewCallback(&SignalServiceDone, &cond);
  fn(&cntl, &req, &resp, done);
  cond.Wait();
}

std::string MakeUserKey(const std::string &suffix) {
  // 't' prefix ('\x74' + 8-byte partition id) marks an executor txn region key.
  std::string key = Helper::HexToString("74000000000001c590");
  key.append(suffix);
  return key;
}

}  // namespace

class TxnOrphanLockBugTest : public testing::Test {
 protected:
  static void SetUpTestSuite() {
    test_root_path_ = "/tmp/dingo_unit_orphan_lock_" + std::to_string(::getpid());
    const std::string test_log_path = test_root_path_ + "/log";
    const std::string test_store_path = test_root_path_ + "/db";
    Helper::RemoveAllFileOrDirectory(test_root_path_);
    Helper::CreateDirectories(test_store_path);
    Helper::CreateDirectories(test_log_path);

    config_ = std::make_shared<YamlConfig>();
    ASSERT_EQ(0, config_->Load(MakeOrphanTestYamlConfig(test_log_path, test_store_path)));

    // Keep global ConfigManager untouched so we never inherit or delete another suite's store.path.
    SetRole("store");
    auto &server = Server::GetInstance();
    server.id_ = 1001;
    server.keyring_ = "TO_BE_CONTINUED";
    server.InitCoordinatorInteraction();
    ASSERT_TRUE(server.InitTsProvider());

    raw_engine_ = std::make_shared<RocksRawEngine>();
    ASSERT_TRUE(raw_engine_->Init(config_, Helper::GetColumnFamilyNamesByRole()));
    bdb_raw_engine_ = std::make_shared<BdbRawEngine>();

    server.rocks_raw_engine_ = raw_engine_;
    server.meta_reader_ = std::make_shared<MetaReader>(raw_engine_);
    server.meta_writer_ = std::make_shared<MetaWriter>(raw_engine_);
    ASSERT_TRUE(server.InitStoreMetaManager());
    server.store_metrics_manager_ =
        std::make_shared<StoreMetricsManager>(server.meta_reader_, server.meta_writer_);

    auto listener_factory = std::make_shared<StoreSmEventListenerFactory>();
    mono_engine_ = MonoStoreEngine::New(raw_engine_, bdb_raw_engine_, listener_factory->Build(), server.GetTsProvider(),
                                        server.store_meta_manager_, server.store_metrics_manager_);
    ASSERT_TRUE(mono_engine_->Init(config_));
    server.mono_engine_ = mono_engine_;
    server.storage_ = std::make_shared<Storage>(nullptr, mono_engine_, server.GetTsProvider());
    ASSERT_TRUE(server.InitStreamManager());

    read_worker_set_ = SimpleWorkerSet::New("orphan_test_read", 4, 128, false, false);
    ASSERT_TRUE(read_worker_set_->Init());
    write_worker_set_ = SimpleWorkerSet::New("orphan_test_write", 4, 128, false, false);
    ASSERT_TRUE(write_worker_set_->Init());

    store_service_ = std::make_unique<StoreServiceImpl>();
    store_service_->SetStorage(server.GetStorage());
    store_service_->SetReadWorkSet(read_worker_set_);
    store_service_->SetWriteWorkSet(write_worker_set_);
  }

  static void TearDownTestSuite() {
    store_service_.reset();
    if (write_worker_set_) {
      write_worker_set_->Destroy();
      write_worker_set_.reset();
    }
    if (read_worker_set_) {
      read_worker_set_->Destroy();
      read_worker_set_.reset();
    }
    auto &server = Server::GetInstance();
    server.storage_.reset();
    server.mono_engine_.reset();
    server.store_metrics_manager_.reset();
    server.store_meta_manager_.reset();
    server.meta_writer_.reset();
    server.meta_reader_.reset();
    mono_engine_.reset();
    bdb_raw_engine_.reset();
    server.rocks_raw_engine_.reset();
    if (raw_engine_) {
      raw_engine_->Close();
      raw_engine_->Destroy();
      raw_engine_.reset();
    }
    if (!test_root_path_.empty()) {
      Helper::RemoveAllFileOrDirectory(test_root_path_);
    }
  }

  void SetUp() override {
    auto gc_sp_mgr = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
    gc_sp_mgr->ClearAll();
    // Default healthy-node baseline: confirmed initial safe_point_ts == 0 for tenant 0 (tests covering uninitialized
    // cold-start safe point explicitly call ClearAll()).
    gc_sp_mgr->SetGcFlagAndSafePointTs({{0, 0}}, /*gc_stop=*/true);
    raw_engine_->Writer()->KvDelete(Constant::kStoreMetaCF, store::Region::GenTxnGcSafePointMetaKey(kTestRegionId));

    pb::common::RegionDefinition def;
    def.set_id(kTestRegionId);
    def.set_name("txn_orphan_lock_bug_test_region");
    def.mutable_epoch()->set_version(1);
    def.mutable_epoch()->set_conf_version(1);
    def.mutable_range()->set_start_key(Helper::HexToString("74000000000001c590"));
    def.mutable_range()->set_end_key(Helper::HexToString("74000000000001c591"));
    def.set_raw_engine(pb::common::RAW_ENG_ROCKSDB);
    def.set_store_engine(pb::common::STORE_ENG_MONO_STORE);

    region_ = store::Region::New(def);
    region_->SetState(pb::common::StoreRegionState::NORMAL);
    Server::GetInstance().GetStoreMetaManager()->GetStoreRegionMeta()->AddRegion(region_);
    auto region_metrics = StoreRegionMetrics::NewMetrics(kTestRegionId);
    Server::GetInstance().GetStoreMetricsManager()->GetStoreRegionMetrics()->AddMetrics(region_metrics);
  }

  void TearDown() override {
    CleanRegionCFs();
    Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager()->ClearAll();
    Server::GetInstance().GetStoreMetricsManager()->GetStoreRegionMetrics()->DeleteMetrics(kTestRegionId);
    Server::GetInstance().GetStoreMetaManager()->GetStoreRegionMeta()->DeleteRegion(kTestRegionId);
    region_.reset();
  }

  void CleanRegionCFs() {
    pb::common::Range range;
    range.set_start_key(mvcc::Codec::EncodeKey(Helper::HexToString("74000000000001c590"), Constant::kMaxVer));
    range.set_end_key(mvcc::Codec::EncodeKey(Helper::HexToString("74000000000001c591"), 0));
    auto writer = raw_engine_->Writer();
    writer->KvBatchDeleteRange({
        {Constant::kTxnWriteCF, {range}},
        {Constant::kTxnDataCF, {range}},
        {Constant::kTxnLockCF, {range}},
    });
    writer->KvDelete(Constant::kStoreMetaCF, store::Region::GenTxnGcSafePointMetaKey(kTestRegionId));
  }

  pb::store::Context MakeContext(int64_t region_id = kTestRegionId) {
    pb::store::Context ctx;
    ctx.set_region_id(region_id);
    if (region_ != nullptr) {
      *ctx.mutable_region_epoch() = region_->Epoch();
    } else {
      ctx.mutable_region_epoch()->set_version(1);
      ctx.mutable_region_epoch()->set_conf_version(1);
    }
    ctx.set_isolation_level(pb::store::SnapshotIsolation);
    return ctx;
  }

  void ServicePessimisticLock(const std::string &primary_key, const std::vector<std::string> &keys, int64_t start_ts,
                              int64_t for_update_ts, int64_t lock_ttl) {
    pb::store::TxnPessimisticLockRequest req;
    pb::store::TxnPessimisticLockResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_primary_lock(primary_key);
    req.set_start_ts(start_ts);
    req.set_for_update_ts(for_update_ts);
    req.set_lock_ttl(lock_ttl);
    for (const auto &key : keys) {
      auto *m = req.add_mutations();
      m->set_op(pb::store::Op::Lock);
      m->set_key(key);
    }
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPessimisticLock(c, rq, rp, d); }, req, resp);
    ASSERT_EQ(resp.error().errcode(), pb::error::OK) << resp.error().ShortDebugString();
    ASSERT_EQ(resp.txn_result_size(), 0);
  }

  void ServicePrewrite(const std::string &primary_key,
                       const std::vector<std::pair<std::string, std::string>> &kvs, int64_t start_ts,
                       int64_t lock_ttl, bool is_pessimistic, int64_t for_update_ts) {
    pb::store::TxnPrewriteRequest req;
    pb::store::TxnPrewriteResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_primary_lock(primary_key);
    req.set_start_ts(start_ts);
    req.set_lock_ttl(lock_ttl);
    req.set_txn_size(kvs.size());
    req.set_try_one_pc(false);
    for (size_t i = 0; i < kvs.size(); ++i) {
      auto *m = req.add_mutations();
      m->set_op(pb::store::Op::Put);
      m->set_key(kvs[i].first);
      m->set_value(kvs[i].second);
      if (is_pessimistic) {
        req.add_pessimistic_checks(pb::store::TxnPrewriteRequest::DO_PESSIMISTIC_CHECK);
        auto *chk = req.add_for_update_ts_checks();
        chk->set_index(static_cast<int64_t>(i));
        chk->set_expected_for_update_ts(for_update_ts);
      }
    }
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, req, resp);
    ASSERT_EQ(resp.error().errcode(), pb::error::OK) << resp.error().ShortDebugString();
    ASSERT_EQ(resp.txn_result_size(), 0) << resp.txn_result(0).ShortDebugString();
  }

  void ServiceCommit(const std::vector<std::string> &keys, int64_t start_ts, int64_t commit_ts) {
    pb::store::TxnCommitRequest req;
    pb::store::TxnCommitResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(start_ts);
    req.set_commit_ts(commit_ts);
    for (const auto &key : keys) {
      req.add_keys(key);
    }
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, req, resp);
    ASSERT_EQ(resp.error().errcode(), pb::error::OK) << resp.error().ShortDebugString();
    ASSERT_FALSE(resp.has_txn_result() && resp.txn_result().ByteSizeLong() > 0)
        << resp.txn_result().ShortDebugString();
  }

  pb::store::TxnDumpResponse ServiceTxnDump(const std::string &start_key, const std::string &end_key,
                                            int64_t start_ts = 0, int64_t end_ts = Constant::kMaxVer) {
    pb::store::TxnDumpRequest req;
    pb::store::TxnDumpResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_key(start_key);
    req.set_end_key(end_key);
    req.set_start_ts(start_ts);
    req.set_end_ts(end_ts);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnDump(c, rq, rp, d); }, req, resp);
    EXPECT_EQ(resp.error().errcode(), pb::error::OK) << resp.error().ShortDebugString();
    return resp;
  }

  pb::store::TxnScanResponse ServiceTxnScan(const std::string &start_key, const std::string &end_key,
                                            int64_t start_ts, const std::vector<int64_t> &resolved_locks = {}) {
    pb::store::TxnScanRequest req;
    pb::store::TxnScanResponse resp;
    *req.mutable_context() = MakeContext();
    for (int64_t ts : resolved_locks) {
      req.mutable_context()->add_resolved_locks(ts);
    }
    req.set_start_ts(start_ts);
    req.mutable_range()->mutable_range()->set_start_key(start_key);
    req.mutable_range()->mutable_range()->set_end_key(end_key);
    req.mutable_range()->set_with_start(true);
    req.set_limit(100);
    req.mutable_stream_meta()->set_limit(100);
    req.mutable_stream_meta()->set_close(true);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnScan(c, rq, rp, d); }, req, resp);
    return resp;
  }

  pb::store::TxnGcResponse ServiceTxnGc(int64_t safe_point_ts) {
    pb::store::TxnGcRequest req;
    pb::store::TxnGcResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_safe_point_ts(safe_point_ts);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnGc(c, rq, rp, d); }, req, resp);
    return resp;
  }

  pb::store::TxnBatchGetResponse ServiceTxnBatchGet(const std::vector<std::string> &keys, int64_t start_ts) {
    pb::store::TxnBatchGetRequest req;
    pb::store::TxnBatchGetResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(start_ts);
    for (const auto &key : keys) {
      req.add_keys(key);
    }
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnBatchGet(c, rq, rp, d); }, req, resp);
    return resp;
  }

  // Simulates a pre-existing historical orphan lock in lock_cf on an already-committed key
  // (e.g., left behind prior to upgrading store binary or due to historical snapshot drift).
  void InjectOrphanLock(const std::string &key, const std::string &primary_key, int64_t start_ts, int64_t lock_ttl,
                        pb::store::Op lock_type = pb::store::Op::Put, const std::string &short_value = "") {
    pb::store::LockInfo lock_info;
    lock_info.set_primary_lock(primary_key);
    lock_info.set_key(key);
    lock_info.set_lock_ts(start_ts);
    lock_info.set_for_update_ts(start_ts);
    lock_info.set_lock_ttl(lock_ttl);
    lock_info.set_txn_size(1);
    lock_info.set_lock_type(lock_type);
    if (!short_value.empty()) {
      lock_info.set_short_value(short_value);
    }
    pb::common::KeyValue kv;
    kv.set_key(mvcc::Codec::EncodeKey(key, Constant::kLockVer));
    kv.set_value(lock_info.SerializeAsString());
    auto st = raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, kv);
    ASSERT_TRUE(st.ok()) << st.error_str();
  }

  static inline std::shared_ptr<Config> config_;
  static inline std::string test_root_path_;
  static inline std::shared_ptr<RocksRawEngine> raw_engine_;
  static inline std::shared_ptr<BdbRawEngine> bdb_raw_engine_;
  static inline std::shared_ptr<MonoStoreEngine> mono_engine_;
  static inline WorkerSetPtr read_worker_set_;
  static inline WorkerSetPtr write_worker_set_;
  static inline std::unique_ptr<StoreServiceImpl> store_service_;
  store::RegionPtr region_;
};

// Verifies both parts of the fix on the CheckTxnStatus path:
// 1. Replaying pessimistic Prewrite on a committed key no longer re-inserts a lock.
// 2. Even if an expired historical orphan lock already exists in lock_cf, CheckTxnStatus deletes
//    only lock_cf, returns commit_ts + LockNotExistDoNothing, and preserves data_cf & write_cf.
TEST_F(TxnOrphanLockBugTest, PreventPessimisticPrewriteReplayAndProtectCheckTxnStatusFromOrphanLock) {
  const std::string key = MakeUserKey("key_replay_001");
  const std::string end_key = MakeUserKey("key_replay_002");
  const std::string large_value(512, 'A');  // > FLAGS_max_short_value_in_write_cf (256)
  const int64_t start_ts = 56125337939214367LL;
  const int64_t commit_ts = 56125337975914525LL;
  const int64_t expired_lock_ttl = 1000;
  const int64_t expired_current_ts = 2000LL << 18;

  // 1. Normal pessimistic commit.
  ServicePessimisticLock(key, {key}, start_ts, start_ts, expired_lock_ttl);
  ServicePrewrite(key, {{key, large_value}}, start_ts, expired_lock_ttl, true, start_ts);
  ServiceCommit({key}, start_ts, commit_ts);

  auto after_commit = ServiceTxnDump(key, end_key);
  ASSERT_EQ(after_commit.write_keys_size(), 1);
  ASSERT_EQ(after_commit.data_keys_size(), 1);
  ASSERT_EQ(after_commit.lock_keys_size(), 0);

  // 2. Replay the same pessimistic Prewrite: CheckCommittedRecord prevents re-inserting Lock.
  ServicePrewrite(key, {{key, large_value}}, start_ts, expired_lock_ttl, true, start_ts);

  auto after_replay = ServiceTxnDump(key, end_key);
  EXPECT_EQ(after_replay.write_keys_size(), 1);
  EXPECT_EQ(after_replay.data_keys_size(), 1);
  EXPECT_EQ(after_replay.lock_keys_size(), 0);

  // 3. Simulate a pre-existing historical orphan lock, then call expired CheckTxnStatus.
  InjectOrphanLock(key, key, start_ts, expired_lock_ttl);

  pb::store::TxnCheckTxnStatusRequest check_req;
  pb::store::TxnCheckTxnStatusResponse check_resp;
  *check_req.mutable_context() = MakeContext();
  check_req.set_primary_key(key);
  check_req.set_lock_ts(start_ts);
  check_req.set_caller_start_ts(commit_ts + 100);
  check_req.set_current_ts(expired_current_ts);
  CallStoreServiceSync(
      [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckTxnStatus(c, rq, rp, d); }, check_req,
      check_resp);

  ASSERT_EQ(check_resp.error().errcode(), pb::error::OK);
  EXPECT_EQ(check_resp.action(), pb::store::Action::LockNotExistDoNothing);
  EXPECT_EQ(check_resp.commit_ts(), commit_ts);
  EXPECT_EQ(check_resp.lock_ttl(), 0);

  // 4. TxnDump verifies orphan lock was removed while data_cf and write_cf Put remain intact.
  auto after_check = ServiceTxnDump(key, end_key);
  EXPECT_EQ(after_check.data_keys_size(), 1);
  EXPECT_EQ(after_check.lock_keys_size(), 0);
  ASSERT_EQ(after_check.write_keys_size(), 1);
  EXPECT_EQ(after_check.write_keys(0).commit_ts(), commit_ts);
  EXPECT_EQ(after_check.write_values(0).write_info().op(), pb::store::Op::Put);

  // 5. TxnScan returns the committed 512B value intact.
  auto scan_resp = ServiceTxnScan(key, end_key, commit_ts + 200);
  EXPECT_EQ(scan_resp.error().errcode(), pb::error::OK) << scan_resp.error().ShortDebugString();
  ASSERT_EQ(scan_resp.kvs_size(), 1);
  EXPECT_EQ(scan_resp.kvs(0).value(), large_value);
}

// Verifies StoreService::TxnResolveLock (DoTxnResolveLock -> BatchResolveLock with txn_infos & empty keys)
// preserves data_cf and removes only orphan locks across multiple committed keys.
TEST_F(TxnOrphanLockBugTest, ProtectBatchResolveLockEmptyKeysFromHistoricalOrphanLocks) {
  const std::string primary = MakeUserKey("batch_key_001");
  const std::string sec1 = MakeUserKey("batch_key_002");
  const std::string sec2 = MakeUserKey("batch_key_003");
  const std::string end_key = MakeUserKey("batch_key_999");
  const std::string large_value(512, 'B');
  const int64_t start_ts = 56125337939214367LL;
  const int64_t commit_ts = 56125337975914525LL;

  ServicePessimisticLock(primary, {primary, sec1, sec2}, start_ts, start_ts, kUnexpiredLockTtlMs);
  ServicePrewrite(primary, {{primary, large_value}, {sec1, large_value}, {sec2, large_value}}, start_ts,
                  kUnexpiredLockTtlMs, true, start_ts);
  ServiceCommit({primary, sec1, sec2}, start_ts, commit_ts);

  // Prewrite replay must leave zero locks.
  ServicePrewrite(primary, {{primary, large_value}, {sec1, large_value}, {sec2, large_value}}, start_ts,
                  kUnexpiredLockTtlMs, true, start_ts);
  ASSERT_EQ(ServiceTxnDump(primary, end_key).lock_keys_size(), 0);

  // Inject historical orphan locks on all 3 already-committed keys.
  InjectOrphanLock(primary, primary, start_ts, kUnexpiredLockTtlMs);
  InjectOrphanLock(sec1, primary, start_ts, kUnexpiredLockTtlMs);
  InjectOrphanLock(sec2, primary, start_ts, kUnexpiredLockTtlMs);

  auto pre_resolve = ServiceTxnDump(primary, end_key);
  ASSERT_EQ(pre_resolve.data_keys_size(), 3);
  ASSERT_EQ(pre_resolve.lock_keys_size(), 3);
  ASSERT_EQ(pre_resolve.write_keys_size(), 3);

  pb::store::TxnResolveLockRequest resolve_req;
  pb::store::TxnResolveLockResponse resolve_resp;
  *resolve_req.mutable_context() = MakeContext();
  auto *txn_info = resolve_req.add_txn_infos();
  txn_info->set_start_ts(start_ts);
  txn_info->set_commit_ts(0);

  // Force multi-page ScanLockInfo inside BatchResolveLock (3 locks with page limit = 2).
  int64_t saved_limit = FLAGS_stream_message_max_limit_size;
  FLAGS_stream_message_max_limit_size = 2;
  CallStoreServiceSync(
      [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); }, resolve_req,
      resolve_resp);
  FLAGS_stream_message_max_limit_size = saved_limit;
  ASSERT_EQ(resolve_resp.error().errcode(), pb::error::OK) << resolve_resp.error().ShortDebugString();

  auto post_resolve = ServiceTxnDump(primary, end_key);
  EXPECT_EQ(post_resolve.data_keys_size(), 3);
  EXPECT_EQ(post_resolve.lock_keys_size(), 0);
  EXPECT_EQ(post_resolve.write_keys_size(), 3);

  auto scan_resp = ServiceTxnScan(primary, end_key, commit_ts + 100);
  EXPECT_EQ(scan_resp.error().errcode(), pb::error::OK) << scan_resp.error().ShortDebugString();
  ASSERT_EQ(scan_resp.kvs_size(), 3);
  for (const auto &kv : scan_resp.kvs()) {
    EXPECT_EQ(kv.value(), large_value);
  }
}

// Verifies explicit-key TxnResolveLock(commit_ts=0) and TxnBatchRollback protect committed data_cf.
TEST_F(TxnOrphanLockBugTest, ProtectExplicitKeyResolveLockAndBatchRollbackFromOrphanLocks) {
  const std::string key1 = MakeUserKey("explicit_k1");
  const std::string key2 = MakeUserKey("explicit_k2");
  const std::string end_key = MakeUserKey("explicit_k9");
  const std::string large_value(512, 'C');

  // Case A: explicit-key TxnResolveLock(keys=[key1], commit_ts=0) on historical orphan lock.
  {
    const int64_t start_ts = 1000;
    const int64_t commit_ts = 1010;
    ServicePessimisticLock(key1, {key1}, start_ts, start_ts, kUnexpiredLockTtlMs);
    ServicePrewrite(key1, {{key1, large_value}}, start_ts, kUnexpiredLockTtlMs, true, start_ts);
    ServiceCommit({key1}, start_ts, commit_ts);
    InjectOrphanLock(key1, key1, start_ts, kUnexpiredLockTtlMs);

    pb::store::TxnResolveLockRequest req;
    pb::store::TxnResolveLockResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(start_ts);
    req.set_commit_ts(0);
    req.add_keys(key1);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); }, req, resp);
    ASSERT_EQ(resp.error().errcode(), pb::error::OK);

    auto dump = ServiceTxnDump(key1, key2);
    EXPECT_EQ(dump.data_keys_size(), 1);
    EXPECT_EQ(dump.lock_keys_size(), 0);
    EXPECT_EQ(dump.write_keys_size(), 1);
    auto scan = ServiceTxnScan(key1, key2, commit_ts + 10);
    EXPECT_EQ(scan.error().errcode(), pb::error::OK);
    ASSERT_EQ(scan.kvs_size(), 1);
    EXPECT_EQ(scan.kvs(0).value(), large_value);
  }

  // Case B: TxnBatchRollback(keys=[key2], start_ts) on historical orphan lock.
  {
    const int64_t start_ts = 2000;
    const int64_t commit_ts = 2010;
    ServicePessimisticLock(key2, {key2}, start_ts, start_ts, kUnexpiredLockTtlMs);
    ServicePrewrite(key2, {{key2, large_value}}, start_ts, kUnexpiredLockTtlMs, true, start_ts);
    ServiceCommit({key2}, start_ts, commit_ts);
    InjectOrphanLock(key2, key2, start_ts, kUnexpiredLockTtlMs);

    pb::store::TxnBatchRollbackRequest req;
    pb::store::TxnBatchRollbackResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(start_ts);
    req.add_keys(key2);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnBatchRollback(c, rq, rp, d); }, req, resp);
    ASSERT_EQ(resp.error().errcode(), pb::error::OK);

    auto dump = ServiceTxnDump(key2, end_key);
    EXPECT_EQ(dump.data_keys_size(), 1);
    EXPECT_EQ(dump.lock_keys_size(), 0);
    EXPECT_EQ(dump.write_keys_size(), 1);
    auto scan = ServiceTxnScan(key2, end_key, commit_ts + 10);
    EXPECT_EQ(scan.error().errcode(), pb::error::OK);
    ASSERT_EQ(scan.kvs_size(), 1);
    EXPECT_EQ(scan.kvs(0).value(), large_value);
  }
}

// Verifies DoTxnCommit rejects committing a non-inline Put with missing data_cf,
// and verifies both TxnScan and TxnBatchGet explicitly fail on corrupted write-only records.
TEST_F(TxnOrphanLockBugTest, RejectMissingDataInCommitAndAlignScanWithBatchGetError) {
  const std::string key_commit = MakeUserKey("cmp_1_commit_missing");
  const std::string key_corrupt = MakeUserKey("cmp_2_corrupt");
  const std::string key_end = MakeUserKey("cmp_9_end");

  // Case A: Non-inline Put lock exists without data_cf -> Commit must refuse to create a dangling Put.
  {
    const int64_t start_ts = 3000;
    const int64_t commit_ts = 3010;
    InjectOrphanLock(key_commit, key_commit, start_ts, kUnexpiredLockTtlMs, pb::store::Op::Put, "");

    pb::store::TxnCommitRequest req;
    pb::store::TxnCommitResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(start_ts);
    req.set_commit_ts(commit_ts);
    req.add_keys(key_commit);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, req, resp);
    EXPECT_EQ(resp.error().errcode(), pb::error::EINTERNAL);
    EXPECT_NE(resp.error().errmsg().find("data is illegally not found"), std::string::npos);
    EXPECT_EQ(ServiceTxnDump(key_commit, key_corrupt).write_keys_size(), 0);
  }

  // Case B: If corrupted write_cf Put already lacks data_cf, both TxnScan and TxnBatchGet fail explicitly.
  {
    const int64_t start_ts = 3100;
    const int64_t commit_ts = 3110;
    pb::store::WriteInfo wi;
    wi.set_start_ts(start_ts);
    wi.set_op(pb::store::Op::Put);
    pb::common::KeyValue wkv;
    wkv.set_key(mvcc::Codec::EncodeKey(key_corrupt, commit_ts));
    wkv.set_value(wi.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, wkv).ok());

    auto scan = ServiceTxnScan(key_corrupt, key_end, commit_ts + 10);
    EXPECT_EQ(scan.error().errcode(), pb::error::EINTERNAL);
    EXPECT_NE(scan.error().errmsg().find("data is illegally not found"), std::string::npos);

    auto bget = ServiceTxnBatchGet({key_corrupt}, commit_ts + 10);
    EXPECT_EQ(bget.error().errcode(), pb::error::EINTERNAL);
    EXPECT_NE(bget.error().errmsg().find("data is illegally not found"), std::string::npos);
  }
}

// Verifies BatchResolveLock (TxnResolveLock with empty keys & txn_infos) acquires per-key latches,
// waits behind an active writer latch, and cleans only the orphan lock without touching data_cf.
TEST_F(TxnOrphanLockBugTest, BatchResolveLockEmptyKeysRespectsPerKeyLatch) {
  const std::string key = MakeUserKey("latch_race_001");
  const std::string end_key = MakeUserKey("latch_race_002");
  const std::string large_value(512, 'R');
  const int64_t start_ts = 4000;
  const int64_t commit_ts = 4010;

  ServicePessimisticLock(key, {key}, start_ts, start_ts, kUnexpiredLockTtlMs);
  ServicePrewrite(key, {{key, large_value}}, start_ts, kUnexpiredLockTtlMs, true, start_ts);
  ServiceCommit({key}, start_ts, commit_ts);
  InjectOrphanLock(key, key, start_ts, kUnexpiredLockTtlMs);

  // Hold the per-key latch for `key` to simulate a concurrent active writer, and deterministically synchronize
  // on the exact latch-blocked hook instead of fixed sleeping.
  LatchContext active_writer_latch(region_, {key});
  ServiceHelper::LatchesAcquire(active_writer_latch, true);
  bool writer_latch_held = true;
  DEFER({
    ServiceHelper::SetLatchOnBlockedHookForTest(nullptr);
    if (writer_latch_held) {
      ServiceHelper::LatchesRelease(active_writer_latch);
    }
  });

  std::promise<void> blocked_on_key_promise;
  auto blocked_on_key_future = blocked_on_key_promise.get_future();
  std::atomic<bool> blocked_notified{false};
  ServiceHelper::SetLatchOnBlockedHookForTest([&](const std::vector<std::string> &blocked_keys) {
    if (std::find(blocked_keys.begin(), blocked_keys.end(), key) != blocked_keys.end() &&
        !blocked_notified.exchange(true)) {
      blocked_on_key_promise.set_value();
    }
  });

  pb::store::TxnResolveLockRequest req;
  pb::store::TxnResolveLockResponse resp;
  *req.mutable_context() = MakeContext();
  auto *ti = req.add_txn_infos();
  ti->set_start_ts(start_ts);
  ti->set_commit_ts(0);

  std::atomic<bool> finished{false};
  brpc::Controller cntl;
  BthreadCond cond(1);
  ResolveWaitCtx wait_ctx{&cond, &finished};
  auto *done = brpc::NewCallback(&SignalResolveDone, &wait_ctx);
  store_service_->TxnResolveLock(&cntl, &req, &resp, done);

  ASSERT_EQ(blocked_on_key_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  ServiceHelper::SetLatchOnBlockedHookForTest(nullptr);
  EXPECT_FALSE(finished.load());

  ServiceHelper::LatchesRelease(active_writer_latch);
  writer_latch_held = false;
  cond.Wait();

  EXPECT_TRUE(finished.load());
  EXPECT_EQ(resp.error().errcode(), pb::error::OK);
  auto dump = ServiceTxnDump(key, end_key);
  EXPECT_EQ(dump.data_keys_size(), 1);
  EXPECT_EQ(dump.lock_keys_size(), 0);
  EXPECT_EQ(dump.write_keys_size(), 1);
}

// Verifies pure optimistic transactions (no PessimisticLock) including async commit,
// replay idempotency, Commit with mismatched commit_ts, CheckSecondaryLocks, and HeartBeat.
TEST_F(TxnOrphanLockBugTest, OptimisticAsyncCommitAndCheckSecondaryLocksAndHeartBeatProtection) {
  const std::string primary = MakeUserKey("opt_async_001");
  const std::string sec = MakeUserKey("opt_async_002");
  const std::string end_key = MakeUserKey("opt_async_999");
  const std::string large_value(512, 'O');
  const int64_t start_ts = 5000;
  const int64_t commit_ts = 5020;

  // 1. Optimistic async-commit prewrite + commit.
  {
    pb::store::TxnPrewriteRequest req;
    pb::store::TxnPrewriteResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_primary_lock(primary);
    req.set_start_ts(start_ts);
    req.set_lock_ttl(kUnexpiredLockTtlMs);
    req.set_txn_size(2);
    req.set_use_async_commit(true);
    req.set_min_commit_ts(start_ts + 5);
    req.add_secondaries(sec);
    for (const auto &k : {primary, sec}) {
      auto *m = req.add_mutations();
      m->set_op(pb::store::Op::Put);
      m->set_key(k);
      m->set_value(large_value);
    }
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, req, resp);
    ASSERT_EQ(resp.error().errcode(), pb::error::OK) << resp.error().ShortDebugString();
    ASSERT_EQ(resp.txn_result_size(), 0);
  }
  ServiceCommit({primary, sec}, start_ts, commit_ts);

  // 2. Replaying optimistic Prewrite does not re-insert any lock.
  ServicePrewrite(primary, {{primary, large_value}, {sec, large_value}}, start_ts, kUnexpiredLockTtlMs, false, 0);
  EXPECT_EQ(ServiceTxnDump(primary, end_key).lock_keys_size(), 0);

  // 3. Same-commit_ts Commit retry is idempotent, while conflicting commit_ts is rejected.
  ServiceCommit({primary, sec}, start_ts, commit_ts);
  {
    pb::store::TxnCommitRequest req;
    pb::store::TxnCommitResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(start_ts);
    req.set_commit_ts(commit_ts - 5);
    req.add_keys(primary);
    req.add_keys(sec);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, req, resp);
    EXPECT_EQ(resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  }

  // Mixed-batch protection: if primary_m is committed at 5120 and third_key (prewritten together before commit) is
  // still locked, retrying Commit([primary_m, third_key], 5100, 5115) must reject without splitting commit timestamps.
  {
    const std::string primary_m = MakeUserKey("opt_async_zzz_pk");
    const std::string third = MakeUserKey("opt_async_zzz_third");
    const std::string third_end = MakeUserKey("opt_async_zzz_zzzz");
    const int64_t start_ts_m = 5100;
    const int64_t commit_ts_m = 5120;
    ServicePrewrite(primary_m, {{primary_m, large_value}, {third, large_value}}, start_ts_m, kUnexpiredLockTtlMs, false,
                    0);
    ServiceCommit({primary_m}, start_ts_m, commit_ts_m);
    pb::store::TxnCommitRequest req;
    pb::store::TxnCommitResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(start_ts_m);
    req.set_commit_ts(commit_ts_m - 5);
    req.add_keys(primary_m);
    req.add_keys(third);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, req, resp);
    EXPECT_EQ(resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    auto mixed_dump = ServiceTxnDump(third, third_end);
    EXPECT_EQ(mixed_dump.write_keys_size(), 0);
    EXPECT_EQ(mixed_dump.lock_keys_size(), 1);
    ServiceCommit({third}, start_ts_m, commit_ts_m);
  }

  // 4. Inject orphan locks on committed primary & secondary keys; verify CheckSecondaryLocks and HeartBeat.
  InjectOrphanLock(primary, primary, start_ts, kUnexpiredLockTtlMs);
  InjectOrphanLock(sec, primary, start_ts, kUnexpiredLockTtlMs);

  {
    pb::store::TxnCheckSecondaryLocksRequest req;
    pb::store::TxnCheckSecondaryLocksResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(start_ts);
    req.add_keys(sec);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckSecondaryLocks(c, rq, rp, d); }, req,
        resp);
    ASSERT_EQ(resp.error().errcode(), pb::error::OK) << resp.error().ShortDebugString();
    EXPECT_EQ(resp.locks_size(), 0);
    EXPECT_EQ(resp.commit_ts(), commit_ts);
  }

  {
    pb::store::TxnHeartBeatRequest req;
    pb::store::TxnHeartBeatResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_primary_lock(primary);
    req.set_start_ts(start_ts);
    req.set_advise_lock_ttl(kUnexpiredLockTtlMs + 10000);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnHeartBeat(c, rq, rp, d); }, req, resp);
    ASSERT_EQ(resp.error().errcode(), pb::error::OK) << resp.error().ShortDebugString();
    EXPECT_TRUE(resp.txn_result().has_txn_not_found());
  }

  // Both orphan locks are cleaned, both data_cf and write_cf rows remain intact, and TxnScan succeeds.
  auto dump = ServiceTxnDump(primary, end_key);
  EXPECT_EQ(dump.lock_keys_size(), 0);
  EXPECT_EQ(dump.data_keys_size(), 2);
  EXPECT_EQ(dump.write_keys_size(), 2);

  auto scan = ServiceTxnScan(primary, end_key, commit_ts + 10);
  EXPECT_EQ(scan.error().errcode(), pb::error::OK);
  ASSERT_EQ(scan.kvs_size(), 2);
  EXPECT_EQ(scan.kvs(0).value(), large_value);
  EXPECT_EQ(scan.kvs(1).value(), large_value);
}

// Covers P0-1: Commit on an orphan lock cannot create a duplicate WriteInfo version,
// and GC retains shared data_cf when stock duplicate WriteInfo records already exist.
TEST_F(TxnOrphanLockBugTest, CommitSameOrConflictingTsWithOrphanLockAndGcDuplicateWriteProtection) {
  const std::string k1 = MakeUserKey("p01_dup_001");
  const std::string k2 = MakeUserKey("p01_dup_002");
  const std::string end_key = MakeUserKey("p01_dup_999");
  const std::string large_value(512, 'D');

  // Case A: Commit with an existing orphan lock at same vs conflicting commit_ts.
  {
    const int64_t start_ts = 6000;
    const int64_t commit_ts = 6010;
    ServicePrewrite(k1, {{k1, large_value}}, start_ts, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k1}, start_ts, commit_ts);

    // Conflicting commit_ts with orphan lock present must fail cleanly without creating a 2nd WriteInfo.
    InjectOrphanLock(k1, k1, start_ts, kUnexpiredLockTtlMs);
    {
      pb::store::TxnCommitRequest req;
      pb::store::TxnCommitResponse resp;
      *req.mutable_context() = MakeContext();
      req.set_start_ts(start_ts);
      req.set_commit_ts(commit_ts + 10);
      req.add_keys(k1);
      CallStoreServiceSync(
          [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, req, resp);
      EXPECT_EQ(resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    }

    // Matching commit_ts cleans only the orphan lock and keeps write_keys_size == 1.
    ServiceCommit({k1}, start_ts, commit_ts);
    auto dump = ServiceTxnDump(k1, k2);
    EXPECT_EQ(dump.lock_keys_size(), 0);
    EXPECT_EQ(dump.write_keys_size(), 1);
    EXPECT_EQ(dump.data_keys_size(), 1);
  }

  // Case B: Stock duplicate WriteInfo records (6020 and 6010 both referencing start_ts=6000).
  // Advancing GC safe_point past both versions must keep data_cf(6000) referenced by 6020.
  {
    const int64_t start_ts = 6100;
    const int64_t commit_ts1 = 6110;
    const int64_t commit_ts2 = 6120;
    ServicePrewrite(k2, {{k2, large_value}}, start_ts, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k2}, start_ts, commit_ts1);

    pb::store::WriteInfo dup_wi;
    dup_wi.set_start_ts(start_ts);
    dup_wi.set_op(pb::store::Op::Put);
    pb::common::KeyValue dup_kv;
    dup_kv.set_key(mvcc::Codec::EncodeKey(k2, commit_ts2));
    dup_kv.set_value(dup_wi.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, dup_kv).ok());

    auto gc_safe_point = std::make_shared<GCSafePoint>();
    gc_safe_point->SetGcFlagAndSafePointTs(0, false, commit_ts2 + 10);
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    pb::store::TxnGcResponse gc_resp;
    ctx->SetResponse(&gc_resp);
    auto gc_st = TxnEngineHelper::DoGcCoreTxn(raw_engine_, mono_engine_, ctx, pb::common::STORE_REGION,
                                              commit_ts2 + 10, gc_safe_point, region_->Range(false).start_key(),
                                              region_->Range(false).end_key());
    ASSERT_TRUE(gc_st.ok()) << gc_st.error_str();

    auto dump = ServiceTxnDump(k2, end_key);
    EXPECT_EQ(dump.write_keys_size(), 1);
    EXPECT_EQ(dump.write_keys(0).commit_ts(), commit_ts2);
    EXPECT_EQ(dump.data_keys_size(), 1);

    auto scan = ServiceTxnScan(k2, end_key, commit_ts2 + 20);
    EXPECT_EQ(scan.error().errcode(), pb::error::OK);
    ASSERT_EQ(scan.kvs_size(), 1);
    EXPECT_EQ(scan.kvs(0).value(), large_value);
  }
}

// Covers P1-2 and P2 (GetOldValue): contradictory Put+Rollback or missing data_cf preserves
// orphan lock and returns explicit errors across repeated queries instead of flipping or returning empty.
TEST_F(TxnOrphanLockBugTest, CheckOrphanLockRejectsCorruptedOrContradictoryWriteState) {
  const std::string k_contra = MakeUserKey("corrupt_1_contra");
  const std::string k_missing = MakeUserKey("corrupt_2_missing");
  const std::string end_key = MakeUserKey("corrupt_9_end");
  const std::string large_value(512, 'X');

  // Case A: Contradictory Put + Rollback + orphan lock on k_contra -> error on repeated CheckTxnStatus, lock kept.
  {
    const int64_t start_ts = 7000;
    const int64_t commit_ts = 7010;
    ServicePrewrite(k_contra, {{k_contra, large_value}}, start_ts, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_contra}, start_ts, commit_ts);

    pb::store::WriteInfo rb;
    rb.set_start_ts(start_ts);
    rb.set_op(pb::store::Op::Rollback);
    pb::common::KeyValue rkv;
    rkv.set_key(mvcc::Codec::EncodeKey(k_contra, start_ts));
    rkv.set_value(rb.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, rkv).ok());
    InjectOrphanLock(k_contra, k_contra, start_ts, 100);

    for (int attempt = 0; attempt < 2; ++attempt) {
      pb::store::TxnCheckTxnStatusRequest req;
      pb::store::TxnCheckTxnStatusResponse resp;
      *req.mutable_context() = MakeContext();
      req.set_primary_key(k_contra);
      req.set_lock_ts(start_ts);
      req.set_caller_start_ts(commit_ts + 10);
      req.set_current_ts(2000LL << 18);
      CallStoreServiceSync(
          [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckTxnStatus(c, rq, rp, d); }, req, resp);
      EXPECT_EQ(resp.error().errcode(), pb::error::EINTERNAL);
    }
    EXPECT_EQ(ServiceTxnDump(k_contra, k_missing).lock_keys_size(), 1);
  }

  // Case B: Committed Put missing data_cf + orphan lock -> CheckTxnStatus and PessimisticLock(return_values) fail.
  {
    const int64_t start_ts = 7100;
    const int64_t commit_ts = 7110;
    pb::store::WriteInfo wi;
    wi.set_start_ts(start_ts);
    wi.set_op(pb::store::Op::Put);
    pb::common::KeyValue wkv;
    wkv.set_key(mvcc::Codec::EncodeKey(k_missing, commit_ts));
    wkv.set_value(wi.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, wkv).ok());
    InjectOrphanLock(k_missing, k_missing, start_ts, 100);

    pb::store::TxnCheckTxnStatusRequest req;
    pb::store::TxnCheckTxnStatusResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_primary_key(k_missing);
    req.set_lock_ts(start_ts);
    req.set_caller_start_ts(commit_ts + 10);
    req.set_current_ts(2000LL << 18);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckTxnStatus(c, rq, rp, d); }, req, resp);
    EXPECT_EQ(resp.error().errcode(), pb::error::EINTERNAL);
    EXPECT_NE(resp.error().errmsg().find("data is illegally not found"), std::string::npos);
    EXPECT_EQ(ServiceTxnDump(k_missing, end_key).lock_keys_size(), 1);

    // Clear the orphan lock so PessimisticLock(return_values=true) reaches GetOldValue on k_missing.
    ASSERT_TRUE(
        raw_engine_->Writer()->KvDelete(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(k_missing, Constant::kLockVer)).ok());
    pb::store::TxnPessimisticLockRequest preq;
    pb::store::TxnPessimisticLockResponse presp;
    *preq.mutable_context() = MakeContext();
    preq.set_primary_lock(k_missing);
    preq.set_start_ts(commit_ts + 50);
    preq.set_for_update_ts(commit_ts + 50);
    preq.set_lock_ttl(kUnexpiredLockTtlMs);
    preq.set_return_values(true);
    auto *m = preq.add_mutations();
    m->set_op(pb::store::Op::Lock);
    m->set_key(k_missing);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPessimisticLock(c, rq, rp, d); }, preq, presp);
    EXPECT_EQ(presp.error().errcode(), pb::error::EINTERNAL);
    EXPECT_NE(presp.error().errmsg().find("data is illegally not found"), std::string::npos);
  }
}

namespace {

struct ReadFaultConfig {
  bool fail_get_snapshot = false;
  bool fail_write_iter_seek = false;
  bool fail_write_iter_next = false;
  bool corrupt_write_iter_value = false;
  bool fail_data_kv_get = false;
  bool fail_write_kv_get = false;
  bool fail_lock_kv_get = false;
  bool corrupt_lock_kv_get = false;
  bool fail_lock_iter_seek = false;
  bool fail_lock_iter_next = false;
  int fail_lock_iter_seek_after = 0;  // if >0, fail on the Nth lock_cf Seek
  bool corrupt_lock_iter_value = false;
  std::function<void(const std::string &, int)> on_new_iterator_hook;
  std::function<void(const std::string &, int)> on_iter_next_hook;
};

class FaultInjectingIterator : public Iterator {
 public:
  FaultInjectingIterator(IteratorPtr inner, const std::string &cf_name, const ReadFaultConfig *cfg,
                         std::atomic<int> *lock_seek_counter = nullptr,
                         std::atomic<int> *iter_next_counter = nullptr)
      : inner_(std::move(inner)),
        cf_name_(cf_name),
        cfg_(cfg),
        lock_seek_counter_(lock_seek_counter),
        iter_next_counter_(iter_next_counter) {}

  std::string GetName() override { return inner_->GetName(); }
  IteratorType GetID() override { return inner_->GetID(); }

  bool Valid() const override {
    if (injected_failed_) return false;
    return inner_->Valid();
  }

  void SeekToFirst() override { inner_->SeekToFirst(); }
  void SeekToLast() override { inner_->SeekToLast(); }

  void Seek(const std::string &target) override {
    if (cf_name_ == Constant::kTxnWriteCF && cfg_->fail_write_iter_seek) {
      injected_failed_ = true;
      injected_status_ = butil::Status(pb::error::Errno::EINTERNAL, "injected write_iter seek failure");
      return;
    }
    if (cf_name_ == Constant::kTxnLockCF) {
      int nth = (lock_seek_counter_ != nullptr) ? (++(*lock_seek_counter_)) : 1;
      if (cfg_->fail_lock_iter_seek ||
          (cfg_->fail_lock_iter_seek_after > 0 && nth >= cfg_->fail_lock_iter_seek_after)) {
        injected_failed_ = true;
        injected_status_ = butil::Status(pb::error::Errno::EINTERNAL, "injected lock_iter seek failure");
        return;
      }
    }
    injected_failed_ = false;
    injected_status_ = butil::Status::OK();
    inner_->Seek(target);
  }

  void SeekForPrev(const std::string &target) override { inner_->SeekForPrev(target); }

  void Next() override {
    if (iter_next_counter_ != nullptr && cfg_ != nullptr && cfg_->on_iter_next_hook) {
      int nth = ++(*iter_next_counter_);
      cfg_->on_iter_next_hook(cf_name_, nth);
    }
    if (cf_name_ == Constant::kTxnWriteCF && cfg_->fail_write_iter_next) {
      injected_failed_ = true;
      injected_status_ = butil::Status(pb::error::Errno::EINTERNAL, "injected write_iter next failure");
      return;
    }
    if (cf_name_ == Constant::kTxnLockCF && cfg_->fail_lock_iter_next) {
      injected_failed_ = true;
      injected_status_ = butil::Status(pb::error::Errno::EINTERNAL, "injected lock_iter next failure");
      return;
    }
    inner_->Next();
  }

  void Prev() override { inner_->Prev(); }

  std::string_view Key() const override { return inner_->Key(); }

  std::string_view Value() const override {
    if (cf_name_ == Constant::kTxnWriteCF && cfg_->corrupt_write_iter_value) {
      static const std::string kBadProto("\xFF\xFF\xFF\xFF\xFF", 5);
      return kBadProto;
    }
    if (cf_name_ == Constant::kTxnLockCF && cfg_->corrupt_lock_iter_value) {
      static const std::string kBadLockProto("\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF\xFF", 10);
      return kBadLockProto;
    }
    return inner_->Value();
  }

  butil::Status Status() const override {
    if (injected_failed_) return injected_status_;
    return inner_->Status();
  }

 private:
  IteratorPtr inner_;
  std::string cf_name_;
  const ReadFaultConfig *cfg_;
  std::atomic<int> *lock_seek_counter_ = nullptr;
  std::atomic<int> *iter_next_counter_ = nullptr;
  bool injected_failed_ = false;
  butil::Status injected_status_ = butil::Status::OK();
};

class FaultInjectingReader : public RawEngine::Reader {
 public:
  FaultInjectingReader(RawEngine::ReaderPtr inner, const ReadFaultConfig *cfg)
      : inner_(std::move(inner)), cfg_(cfg) {}

  void ResetCounters() {
    lock_seek_count_.store(0);
    lock_new_iter_count_.store(0);
    write_new_iter_count_.store(0);
    iter_next_count_.store(0);
  }

  butil::Status KvGet(const std::string &cf_name, const std::string &key, std::string &value) override {
    if (cf_name == Constant::kTxnDataCF && cfg_->fail_data_kv_get) {
      return butil::Status(pb::error::Errno::EINTERNAL, "injected data_cf KvGet failure");
    }
    if (cf_name == Constant::kTxnWriteCF && cfg_->fail_write_kv_get) {
      return butil::Status(pb::error::Errno::EINTERNAL, "injected write_cf KvGet failure");
    }
    if (cf_name == Constant::kTxnLockCF && cfg_->fail_lock_kv_get) {
      return butil::Status(pb::error::Errno::EINTERNAL, "injected lock_cf KvGet failure");
    }
    if (cf_name == Constant::kTxnLockCF && cfg_->corrupt_lock_kv_get) {
      value.assign("\xFF\xFF\xFF\xFF\xFF\xFF\xFF", 7);
      return butil::Status::OK();
    }
    return inner_->KvGet(cf_name, key, value);
  }

  butil::Status KvGet(const std::string &cf_name, std::shared_ptr<Snapshot> snapshot, const std::string &key,
                      std::string &value) override {
    if (cf_name == Constant::kTxnDataCF && cfg_->fail_data_kv_get) {
      return butil::Status(pb::error::Errno::EINTERNAL, "injected data_cf KvGet failure");
    }
    if (cf_name == Constant::kTxnWriteCF && cfg_->fail_write_kv_get) {
      return butil::Status(pb::error::Errno::EINTERNAL, "injected write_cf KvGet failure");
    }
    if (cf_name == Constant::kTxnLockCF && cfg_->fail_lock_kv_get) {
      return butil::Status(pb::error::Errno::EINTERNAL, "injected lock_cf KvGet failure");
    }
    if (cf_name == Constant::kTxnLockCF && cfg_->corrupt_lock_kv_get) {
      value.assign("\xFF\xFF\xFF\xFF\xFF\xFF\xFF", 7);
      return butil::Status::OK();
    }
    return inner_->KvGet(cf_name, std::move(snapshot), key, value);
  }

  butil::Status KvScan(const std::string &cf_name, const std::string &start_key, const std::string &end_key,
                       std::vector<pb::common::KeyValue> &kvs) override {
    return inner_->KvScan(cf_name, start_key, end_key, kvs);
  }
  butil::Status KvScan(const std::string &cf_name, std::shared_ptr<Snapshot> snapshot, const std::string &start_key,
                       const std::string &end_key, std::vector<pb::common::KeyValue> &kvs) override {
    return inner_->KvScan(cf_name, std::move(snapshot), start_key, end_key, kvs);
  }

  butil::Status KvCount(const std::string &cf_name, const std::string &start_key, const std::string &end_key,
                        int64_t &count) override {
    return inner_->KvCount(cf_name, start_key, end_key, count);
  }
  butil::Status KvCount(const std::string &cf_name, std::shared_ptr<Snapshot> snapshot, const std::string &start_key,
                        const std::string &end_key, int64_t &count) override {
    return inner_->KvCount(cf_name, std::move(snapshot), start_key, end_key, count);
  }

  IteratorPtr NewIterator(const std::string &cf_name, IteratorOptions options) override {
    NotifyNewIter(cf_name);
    return std::make_shared<FaultInjectingIterator>(inner_->NewIterator(cf_name, options), cf_name, cfg_,
                                                    &lock_seek_count_, &iter_next_count_);
  }
  IteratorPtr NewIterator(const std::string &cf_name, std::shared_ptr<Snapshot> snapshot,
                          IteratorOptions options) override {
    NotifyNewIter(cf_name);
    return std::make_shared<FaultInjectingIterator>(inner_->NewIterator(cf_name, std::move(snapshot), options), cf_name,
                                                    cfg_, &lock_seek_count_, &iter_next_count_);
  }

 private:
  void NotifyNewIter(const std::string &cf_name) {
    int nth = 0;
    if (cf_name == Constant::kTxnLockCF) {
      nth = ++lock_new_iter_count_;
    } else if (cf_name == Constant::kTxnWriteCF) {
      nth = ++write_new_iter_count_;
    }
    if (cfg_ != nullptr && cfg_->on_new_iterator_hook) {
      cfg_->on_new_iterator_hook(cf_name, nth);
    }
  }

  RawEngine::ReaderPtr inner_;
  const ReadFaultConfig *cfg_;
  std::atomic<int> lock_seek_count_{0};
  std::atomic<int> lock_new_iter_count_{0};
  std::atomic<int> write_new_iter_count_{0};
  std::atomic<int> iter_next_count_{0};
};

class FaultInjectingWriteEngine : public Engine {
 public:
  explicit FaultInjectingWriteEngine(std::shared_ptr<Engine> inner) : inner_(std::move(inner)) {}

  void SetFailOnWriteCall(int call_idx) {
    write_call_count_.store(0);
    fail_on_call_.store(call_idx);
    std::lock_guard<std::mutex> lg(recorded_mutex_);
    recorded_delete_batch_bytes_.clear();
  }
  void ClearRecordedBatches() {
    write_call_count_.store(0);
    std::lock_guard<std::mutex> lg(recorded_mutex_);
    recorded_delete_batch_bytes_.clear();
  }
  std::vector<size_t> RecordedDeleteBatchBytes() const {
    std::lock_guard<std::mutex> lg(recorded_mutex_);
    return recorded_delete_batch_bytes_;
  }
  void SetBeforeWriteHook(std::function<void(int)> hook) { before_write_hook_ = std::move(hook); }
  int WriteCallCount() const { return write_call_count_.load(); }

  bool Init(std::shared_ptr<Config> config) override { return inner_->Init(std::move(config)); }
  std::string GetName() override { return inner_->GetName(); }
  pb::common::StorageEngine GetID() override { return inner_->GetID(); }
  std::shared_ptr<RawEngine> GetRawEngine(pb::common::RawEngine type) override { return inner_->GetRawEngine(type); }
  std::shared_ptr<Snapshot> GetSnapshot() override { return inner_->GetSnapshot(); }
  butil::Status SaveSnapshot(std::shared_ptr<Context> ctx, int64_t region_id, bool force) override {
    return inner_->SaveSnapshot(std::move(ctx), region_id, force);
  }
  butil::Status AyncSaveSnapshot(std::shared_ptr<Context> ctx, int64_t region_id, bool force) override {
    return inner_->AyncSaveSnapshot(std::move(ctx), region_id, force);
  }
  butil::Status Write(std::shared_ptr<Context> ctx, std::shared_ptr<WriteData> write_data) override {
    int idx = ++write_call_count_;
    if (write_data != nullptr) {
      size_t del_bytes = 0;
      for (const auto &datum : write_data->Datums()) {
        if (datum != nullptr && datum->GetType() == DatumType::kTxn) {
          auto txn_datum = std::dynamic_pointer_cast<TxnDatum>(datum);
          if (txn_datum != nullptr) {
            for (const auto &del_cf : txn_datum->txn_request_to_raft.multi_cf_put_and_delete().deletes_with_cf()) {
              for (const auto &k : del_cf.keys()) {
                del_bytes += k.size();
              }
            }
          }
        }
      }
      std::lock_guard<std::mutex> lg(recorded_mutex_);
      recorded_delete_batch_bytes_.push_back(del_bytes);
    }
    if (before_write_hook_) {
      before_write_hook_(idx);
    }
    if (fail_on_call_.load() > 0 && idx == fail_on_call_.load()) {
      return butil::Status(pb::error::Errno::EINTERNAL, "injected GC batch write failure");
    }
    return inner_->Write(std::move(ctx), std::move(write_data));
  }
  butil::Status AsyncWrite(std::shared_ptr<Context> ctx, std::shared_ptr<WriteData> write_data) override {
    return inner_->AsyncWrite(std::move(ctx), std::move(write_data));
  }
  butil::Status AsyncWrite(std::shared_ptr<Context> ctx, std::shared_ptr<WriteData> write_data,
                           WriteCbFunc cb) override {
    return inner_->AsyncWrite(std::move(ctx), std::move(write_data), std::move(cb));
  }
  std::shared_ptr<Engine::Reader> NewReader(pb::common::RawEngine type) override { return inner_->NewReader(type); }
  std::shared_ptr<Engine::Writer> NewWriter(pb::common::RawEngine type) override { return inner_->NewWriter(type); }
  std::shared_ptr<mvcc::Reader> NewMVCCReader(pb::common::RawEngine type) override {
    return inner_->NewMVCCReader(type);
  }
  std::shared_ptr<Engine::VectorReader> NewVectorReader(pb::common::RawEngine type) override {
    return inner_->NewVectorReader(type);
  }
  std::shared_ptr<Engine::DocumentReader> NewDocumentReader(pb::common::RawEngine type) override {
    return inner_->NewDocumentReader(type);
  }
  std::shared_ptr<Engine::TxnReader> NewTxnReader(pb::common::RawEngine type) override {
    return inner_->NewTxnReader(type);
  }
  std::shared_ptr<Engine::TxnWriter> NewTxnWriter(pb::common::RawEngine type) override {
    return inner_->NewTxnWriter(type);
  }

 private:
  std::shared_ptr<Engine> inner_;
  std::atomic<int> write_call_count_{0};
  std::atomic<int> fail_on_call_{0};
  std::function<void(int)> before_write_hook_;
  mutable std::mutex recorded_mutex_;
  std::vector<size_t> recorded_delete_batch_bytes_;
};

class FaultInjectingRawEngine : public RawEngine {
 public:
  FaultInjectingRawEngine(RawEnginePtr inner, const ReadFaultConfig *cfg)
      : inner_(std::move(inner)),
        cfg_(cfg),
        fault_reader_(std::make_shared<FaultInjectingReader>(inner_->Reader(), cfg)),
        reader_(fault_reader_) {}

  bool Init(std::shared_ptr<Config> config, const std::vector<std::string> &cf_names) override {
    return inner_->Init(std::move(config), cf_names);
  }
  void Close() override { inner_->Close(); }
  void Destroy() override { inner_->Destroy(); }
  std::string GetName() override { return inner_->GetName(); }
  pb::common::RawEngine GetRawEngineType() override { return inner_->GetRawEngineType(); }
  SnapshotPtr GetSnapshot() override {
    if (cfg_ != nullptr && cfg_->fail_get_snapshot) {
      return nullptr;
    }
    return inner_->GetSnapshot();
  }
  ReaderPtr Reader() override { return reader_; }
  WriterPtr Writer() override { return inner_->Writer(); }
  CheckpointPtr NewCheckpoint() override { return inner_->NewCheckpoint(); }
  butil::Status MergeCheckpointFiles(const std::string &path, const pb::common::Range &range,
                                     const std::vector<std::string> &cf_names,
                                     std::vector<std::string> &merge_sst_paths) override {
    return inner_->MergeCheckpointFiles(path, range, cf_names, merge_sst_paths);
  }
  butil::Status IngestExternalFile(const std::string &cf_name, const std::vector<std::string> &files) override {
    return inner_->IngestExternalFile(cf_name, files);
  }
  std::vector<int64_t> GetApproximateSizes(const std::string &cf_name,
                                           std::vector<pb::common::Range> &ranges) override {
    return inner_->GetApproximateSizes(cf_name, ranges);
  }
  void Flush(const std::string &cf_name) override { inner_->Flush(cf_name); }
  butil::Status Compact(const std::string &cf_name) override { return inner_->Compact(cf_name); }

  void ResetReaderCounters() { fault_reader_->ResetCounters(); }

 private:
  RawEnginePtr inner_;
  const ReadFaultConfig *cfg_ = nullptr;
  std::shared_ptr<FaultInjectingReader> fault_reader_;
  ReaderPtr reader_;
};

bool WriteTestTxnSstFile(const std::string &sst_path, const std::vector<pb::common::KeyValue> &sorted_kvs) {
  rocksdb::Options options;
  rocksdb::SstFileWriter sst_writer(rocksdb::EnvOptions(), options);
  auto st = sst_writer.Open(sst_path);
  if (!st.ok()) return false;
  for (const auto &kv : sorted_kvs) {
    st = sst_writer.Put(kv.key(), kv.value());
    if (!st.ok()) return false;
  }
  st = sst_writer.Finish();
  return st.ok();
}

}  // namespace

// Round 2 P0-1: Explicit ResolveLock must inspect write_cf even for unlocked keys (or keys re-locked by
// another transaction) so conflicting commit_ts cannot commit remaining keys onto a split timestamp.
TEST_F(TxnOrphanLockBugTest, ExplicitResolveLockChecksUnlockedKeyCommitAndRollback) {
  const std::string k_a = MakeUserKey("r2_p01_a");
  const std::string k_b = MakeUserKey("r2_p01_b");
  const std::string end_key = MakeUserKey("r2_p01_z");
  const std::string val_a(512, 'A');
  const std::string val_b(512, 'B');

  const int64_t start_ts = 11000;
  const int64_t commit_ts = 11020;

  ServicePrewrite(k_a, {{k_a, val_a}, {k_b, val_b}}, start_ts, kUnexpiredLockTtlMs, false, 0);
  // Commit only A at 11020; A's lock is removed, B remains locked at 11000.
  ServiceCommit({k_a}, start_ts, commit_ts);

  auto run_explicit_resolve = [&](const std::vector<std::string> &keys, int64_t req_commit_ts) {
    pb::store::TxnResolveLockRequest req;
    pb::store::TxnResolveLockResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(start_ts);
    req.set_commit_ts(req_commit_ts);
    for (const auto &k : keys) {
      req.add_keys(k);
    }
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         req, resp);
    return resp;
  };

  // Both [A,B] and [B,A] with C > 11020 and C < 11020 must fail without committing B.
  for (int64_t bad_c : {int64_t{11030}, int64_t{11010}}) {
    auto r1 = run_explicit_resolve({k_a, k_b}, bad_c);
    EXPECT_EQ(r1.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    auto r2 = run_explicit_resolve({k_b, k_a}, bad_c);
    EXPECT_EQ(r2.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);

    auto dump = ServiceTxnDump(k_a, end_key);
    ASSERT_EQ(dump.lock_keys_size(), 1);
    EXPECT_EQ(dump.lock_keys(0).key(), k_b);
    ASSERT_EQ(dump.write_keys_size(), 1);
    EXPECT_EQ(dump.write_keys(0).commit_ts(), commit_ts);
  }

  // Re-lock A with a newer transaction S2=11050; conflicting C still rejected and S2's lock on A is preserved.
  const int64_t start_ts2 = 11050;
  ServicePrewrite(k_a, {{k_a, std::string(512, 'N')}}, start_ts2, kUnexpiredLockTtlMs, false, 0);

  auto r_bad_relocked = run_explicit_resolve({k_a, k_b}, 11030);
  EXPECT_EQ(r_bad_relocked.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(ServiceTxnDump(k_a, end_key).lock_keys_size(), 2);

  // Resolving with the true commit_ts=11020 commits B@11020, preserves S2's lock on A, and repeat is idempotent.
  auto r_ok = run_explicit_resolve({k_a, k_b}, commit_ts);
  EXPECT_EQ(r_ok.error().errcode(), pb::error::OK) << r_ok.error().ShortDebugString();
  auto r_dup = run_explicit_resolve({k_a, k_b}, commit_ts);
  EXPECT_EQ(r_dup.error().errcode(), pb::error::OK);

  auto dump_after = ServiceTxnDump(k_a, end_key);
  ASSERT_EQ(dump_after.lock_keys_size(), 1);
  ASSERT_EQ(dump_after.lock_values_size(), 1);
  EXPECT_EQ(dump_after.lock_keys(0).key(), k_a);
  EXPECT_EQ(dump_after.lock_values(0).lock_info().lock_ts(), start_ts2);
  ASSERT_EQ(dump_after.write_keys_size(), 2);

  // Snapshot at 11025 (< start_ts2=11050) sees both A@11020 and B@11020 atomically.
  auto scan = ServiceTxnScan(k_a, end_key, 11025);
  EXPECT_EQ(scan.error().errcode(), pb::error::OK);
  ASSERT_EQ(scan.kvs_size(), 2);
  EXPECT_EQ(scan.kvs(0).value(), val_a);
  EXPECT_EQ(scan.kvs(1).value(), val_b);
}

// Round 2 P0-2: BatchResolveLock must detect cross-page and in-region primary timestamp conflicts
// before committing page 1, regardless of page size (1, 2, >N) or key ordering.
TEST_F(TxnOrphanLockBugTest, BatchResolveLockRejectsCrossPageConflictBeforeWritingPage1) {
  const std::string k_a = MakeUserKey("r2_p02_a");
  const std::string k_b = MakeUserKey("r2_p02_b");
  const std::string end_key = MakeUserKey("r2_p02_z");
  const std::string val_a(512, 'A');
  const std::string val_b(512, 'B');

  const int64_t start_ts = 12000;
  const int64_t commit_ts = 12020;

  // Let B (sorted after A) be primary. Commit B@12020 and inject orphan lock on B so B sits on page 2 when limit=1.
  ServicePrewrite(k_b, {{k_a, val_a}, {k_b, val_b}}, start_ts, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_b}, start_ts, commit_ts);
  InjectOrphanLock(k_b, k_b, start_ts, 100);

  auto run_batch_resolve = [&](int64_t page_limit, int64_t req_commit_ts) {
    pb::store::TxnResolveLockRequest req;
    pb::store::TxnResolveLockResponse resp;
    *req.mutable_context() = MakeContext();
    auto *ti = req.add_txn_infos();
    ti->set_start_ts(start_ts);
    ti->set_commit_ts(req_commit_ts);

    const int64_t saved_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = page_limit;
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         req, resp);
    FLAGS_stream_message_max_limit_size = saved_limit;
    return resp;
  };

  for (int64_t page_limit : {int64_t{1}, int64_t{2}, int64_t{10}}) {
    auto resp = run_batch_resolve(page_limit, 12030);
    EXPECT_EQ(resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS) << "page_limit=" << page_limit;

    auto dump = ServiceTxnDump(k_a, end_key);
    EXPECT_EQ(dump.lock_keys_size(), 2) << "page_limit=" << page_limit;
    ASSERT_EQ(dump.write_keys_size(), 1) << "page_limit=" << page_limit;
    EXPECT_EQ(dump.write_keys(0).key(), k_b);
    EXPECT_EQ(dump.write_keys(0).commit_ts(), commit_ts);
  }

  // Even if B has NO orphan lock (only A has a lock on page 1, B is in-region primary), conflicting C=12030 is rejected.
  ASSERT_TRUE(
      raw_engine_->Writer()->KvDelete(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(k_b, Constant::kLockVer)).ok());
  auto resp_no_pk_lock = run_batch_resolve(1, 12030);
  EXPECT_EQ(resp_no_pk_lock.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  ASSERT_EQ(ServiceTxnDump(k_a, end_key).write_keys_size(), 1);

  // Re-inject orphan lock on B and retry with true commit_ts=12020 and page_limit=1 -> succeeds across both pages.
  InjectOrphanLock(k_b, k_b, start_ts, 100);
  auto resp_ok = run_batch_resolve(1, commit_ts);
  EXPECT_EQ(resp_ok.error().errcode(), pb::error::OK) << resp_ok.error().ShortDebugString();

  auto dump_ok = ServiceTxnDump(k_a, end_key);
  EXPECT_EQ(dump_ok.lock_keys_size(), 0);
  EXPECT_EQ(dump_ok.write_keys_size(), 2);

  auto scan = ServiceTxnScan(k_a, end_key, 12025);
  EXPECT_EQ(scan.error().errcode(), pb::error::OK);
  ASSERT_EQ(scan.kvs_size(), 2);
}

// Round 2 P0-3: Underlying Seek, Next, parse, and KvGet errors propagate cleanly without writing Rollback,
// deleting orphan locks, or crashing Store.
TEST_F(TxnOrphanLockBugTest, ReaderFaultInjectionPreservesStateAcrossStatusAndResolutionPaths) {
  const std::string key = MakeUserKey("r2_p03_key");
  const std::string end_key = MakeUserKey("r2_p03_z");
  const std::string val(512, 'F');
  const int64_t start_ts = 13000;
  const int64_t commit_ts = 13020;

  ServicePrewrite(key, {{key, val}}, start_ts, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({key}, start_ts, commit_ts);
  // Add a newer version from another txn so Next() is exercised when scanning down to start_ts.
  ServicePrewrite(key, {{key, std::string(512, 'G')}}, 13040, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({key}, 13040, 13050);

  ReadFaultConfig fault_cfg;
  auto faulty_raw = std::make_shared<FaultInjectingRawEngine>(raw_engine_, &fault_cfg);

  auto call_check_status = [&](bool rollback_if_not_exist, pb::store::TxnCheckTxnStatusResponse &resp) {
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    ctx->SetRegionEpoch(region_->Epoch());
    ctx->SetResponse(&resp);
    return TxnEngineHelper::CheckTxnStatus(faulty_raw, mono_engine_, ctx, key, start_ts, 13060, 2000LL << 18, false,
                                           rollback_if_not_exist);
  };

  // 1. Unlocked committed key + rollback_if_not_exist=true: Seek / Next / Parse / write_cf KvGet errors must NOT write Rollback.
  for (int mode = 0; mode < 4; ++mode) {
    fault_cfg = ReadFaultConfig{};
    if (mode == 0) fault_cfg.fail_write_iter_seek = true;
    if (mode == 1) fault_cfg.fail_write_iter_next = true;
    if (mode == 2) fault_cfg.corrupt_write_iter_value = true;
    if (mode == 3) fault_cfg.fail_write_kv_get = true;

    pb::store::TxnCheckTxnStatusResponse resp;
    auto st = call_check_status(true, resp);
    EXPECT_FALSE(st.ok()) << "mode=" << mode;
    EXPECT_NE(resp.error().errcode(), pb::error::OK) << "mode=" << mode;
    EXPECT_EQ(ServiceTxnDump(key, end_key).write_keys_size(), 2) << "mode=" << mode;
  }

  // 2. Inject orphan lock on committed key + data_cf KvGet EINTERNAL: must NOT clear orphan lock or report success.
  InjectOrphanLock(key, key, start_ts, 100);
  fault_cfg = ReadFaultConfig{};
  fault_cfg.fail_data_kv_get = true;

  {
    pb::store::TxnCheckTxnStatusResponse resp;
    auto st = call_check_status(true, resp);
    EXPECT_FALSE(st.ok());
    EXPECT_EQ(resp.error().errcode(), pb::error::EINTERNAL);
    EXPECT_EQ(ServiceTxnDump(key, end_key).lock_keys_size(), 1);
  }
  {
    pb::store::TxnBatchRollbackResponse rb_resp;
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    ctx->SetRegionEpoch(region_->Epoch());
    ctx->SetResponse(&rb_resp);
    auto st = TxnEngineHelper::BatchRollback(faulty_raw, mono_engine_, ctx, start_ts, {key});
    EXPECT_FALSE(st.ok());
    EXPECT_EQ(ServiceTxnDump(key, end_key).lock_keys_size(), 1);
    EXPECT_EQ(ServiceTxnDump(key, end_key).data_keys_size(), 2);
  }

  // 3. Remove fault injection: orphan lock is cleaned, true commit_ts=13020 is returned, and value at 13025 is intact.
  fault_cfg = ReadFaultConfig{};
  pb::store::TxnCheckTxnStatusResponse ok_resp;
  ASSERT_TRUE(call_check_status(true, ok_resp).ok());
  EXPECT_EQ(ok_resp.commit_ts(), commit_ts);
  EXPECT_EQ(ServiceTxnDump(key, end_key).lock_keys_size(), 0);

  auto scan = ServiceTxnScan(key, end_key, 13025);
  EXPECT_EQ(scan.error().errcode(), pb::error::OK);
  ASSERT_EQ(scan.kvs_size(), 1);
  EXPECT_EQ(scan.kvs(0).value(), val);
}

// Round 2 P0-4: An already-rolled-back transaction with an orphan lock must never be forward-committed by
// Commit, explicit ResolveLock, or BatchResolveLock; unlocked Put+Rollback contradiction must return error.
TEST_F(TxnOrphanLockBugTest, RolledBackTxnWithOrphanLockRejectsCommitAndUnlockedContradictionFails) {
  const std::string k_rb = MakeUserKey("r2_p04_rb");
  const std::string k_unlocked_contra = MakeUserKey("r2_p04_ucontra");
  const std::string end_key = MakeUserKey("r2_p04_z");
  const std::string val(512, 'R');

  // Part A: Prewrite k_rb at S=14000 (keeps Lock + Data), write Rollback(14000) in write_cf.
  {
    const int64_t start_ts = 14000;
    ServicePrewrite(k_rb, {{k_rb, val}}, start_ts, kUnexpiredLockTtlMs, false, 0);

    pb::store::WriteInfo rb;
    rb.set_start_ts(start_ts);
    rb.set_op(pb::store::Op::Rollback);
    pb::common::KeyValue rkv;
    rkv.set_key(mvcc::Codec::EncodeKey(k_rb, start_ts));
    rkv.set_value(rb.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, rkv).ok());

    // 1. Commit([k_rb], 14000, 14020) -> SelfRolledBack conflict, no Put written.
    pb::store::TxnCommitRequest creq;
    pb::store::TxnCommitResponse cresp;
    *creq.mutable_context() = MakeContext();
    creq.set_start_ts(start_ts);
    creq.set_commit_ts(14020);
    creq.add_keys(k_rb);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, creq,
                         cresp);
    EXPECT_TRUE(cresp.txn_result().has_write_conflict());

    // 2. Explicit ResolveLock([k_rb], 14000, 14020) -> EILLEGAL_PARAMTETERS, no Put written.
    pb::store::TxnResolveLockRequest rreq1;
    pb::store::TxnResolveLockResponse rresp1;
    *rreq1.mutable_context() = MakeContext();
    rreq1.set_start_ts(start_ts);
    rreq1.set_commit_ts(14020);
    rreq1.add_keys(k_rb);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         rreq1, rresp1);
    EXPECT_EQ(rresp1.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);

    // 3. BatchResolveLock(txn_infos=[{14000, 14020}]) -> EILLEGAL_PARAMTETERS, no Put written.
    pb::store::TxnResolveLockRequest rreq2;
    pb::store::TxnResolveLockResponse rresp2;
    *rreq2.mutable_context() = MakeContext();
    auto *ti = rreq2.add_txn_infos();
    ti->set_start_ts(start_ts);
    ti->set_commit_ts(14020);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         rreq2, rresp2);
    EXPECT_EQ(rresp2.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);

    auto dump = ServiceTxnDump(k_rb, k_unlocked_contra);
    ASSERT_EQ(dump.write_keys_size(), 1);
    ASSERT_EQ(dump.write_values_size(), 1);
    EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Rollback);

    // Clean orphan lock via rollback ResolveLock(commit_ts=0) and verify Scan@14050 sees 0 rows.
    pb::store::TxnResolveLockRequest rreq_clean;
    pb::store::TxnResolveLockResponse rresp_clean;
    *rreq_clean.mutable_context() = MakeContext();
    rreq_clean.set_start_ts(start_ts);
    rreq_clean.set_commit_ts(0);
    rreq_clean.add_keys(k_rb);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         rreq_clean, rresp_clean);
    EXPECT_EQ(rresp_clean.error().errcode(), pb::error::OK);

    auto scan = ServiceTxnScan(k_rb, k_unlocked_contra, 14050);
    EXPECT_EQ(scan.error().errcode(), pb::error::OK);
    EXPECT_EQ(scan.kvs_size(), 0);
  }

  // Part B: Unlocked key with BOTH Put@14120 and Rollback@14100 -> CheckTxnStatus & CheckSecondaryLocks fail with EINTERNAL.
  {
    const int64_t start_ts = 14100;
    const int64_t commit_ts = 14120;
    ServicePrewrite(k_unlocked_contra, {{k_unlocked_contra, val}}, start_ts, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_unlocked_contra}, start_ts, commit_ts);

    pb::store::WriteInfo rb;
    rb.set_start_ts(start_ts);
    rb.set_op(pb::store::Op::Rollback);
    pb::common::KeyValue rkv;
    rkv.set_key(mvcc::Codec::EncodeKey(k_unlocked_contra, start_ts));
    rkv.set_value(rb.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, rkv).ok());

    pb::store::TxnCheckTxnStatusRequest sreq;
    pb::store::TxnCheckTxnStatusResponse sresp;
    *sreq.mutable_context() = MakeContext();
    sreq.set_primary_key(k_unlocked_contra);
    sreq.set_lock_ts(start_ts);
    sreq.set_caller_start_ts(14150);
    sreq.set_current_ts(2000LL << 18);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckTxnStatus(c, rq, rp, d); },
                         sreq, sresp);
    EXPECT_EQ(sresp.error().errcode(), pb::error::EINTERNAL);

    pb::store::TxnCheckSecondaryLocksRequest sec_req;
    pb::store::TxnCheckSecondaryLocksResponse sec_resp;
    *sec_req.mutable_context() = MakeContext();
    sec_req.set_start_ts(start_ts);
    sec_req.add_keys(k_unlocked_contra);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckSecondaryLocks(c, rq, rp, d); }, sec_req,
        sec_resp);
    EXPECT_EQ(sec_resp.error().errcode(), pb::error::EINTERNAL);
  }
}

// Round 2 P0-5: DoGcCoreTxn must preserve the version visible at safe_point_ts even when newer versions exist
// above safe_point_ts, maintain Delete tombstone semantics, and protect shared data_cf across consecutive GCs.
TEST_F(TxnOrphanLockBugTest, GcPreservesSnapshotsAboveSafePointAndDeleteSemantics) {
  const std::string k_a = MakeUserKey("r2_p05_a");  // Put@15010(old) -> Put@15030(new)
  const std::string k_b = MakeUserKey("r2_p05_b");  // Put(S=15000,C=15010) + duplicate Put(S=15000,C=15030)
  const std::string k_c = MakeUserKey("r2_p05_c");  // Put@15006 -> Delete@15010 -> Put@15030
  const std::string k_d = MakeUserKey("r2_p05_d");  // Put@15010 -> Delete@15030
  const std::string end_key = MakeUserKey("r2_p05_z");

  const std::string val_a_old(512, '1');
  const std::string val_a_new(512, '2');
  const std::string val_b_shared(512, 'S');
  const std::string val_c_old(512, 'C');
  const std::string val_c_new(512, 'N');
  const std::string val_d_old(512, 'D');

  // Prepare k_a: Put(15000->15010) and Put(15020->15030)
  ServicePrewrite(k_a, {{k_a, val_a_old}}, 15000, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_a}, 15000, 15010);
  ServicePrewrite(k_a, {{k_a, val_a_new}}, 15020, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_a}, 15020, 15030);

  // Prepare k_b: Put(15000->15010) + historical duplicate WriteInfo(S=15000, C=15030)
  ServicePrewrite(k_b, {{k_b, val_b_shared}}, 15000, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_b}, 15000, 15010);
  {
    pb::store::WriteInfo dup_wi;
    dup_wi.set_start_ts(15000);
    dup_wi.set_op(pb::store::Op::Put);
    pb::common::KeyValue wkv;
    wkv.set_key(mvcc::Codec::EncodeKey(k_b, 15030));
    wkv.set_value(dup_wi.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, wkv).ok());
  }

  // Prepare k_c: Put(15002->15006) -> Delete(15008->15010) -> Put(15020->15030)
  ServicePrewrite(k_c, {{k_c, val_c_old}}, 15002, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_c}, 15002, 15006);
  {
    pb::store::TxnPrewriteRequest preq;
    pb::store::TxnPrewriteResponse presp;
    *preq.mutable_context() = MakeContext();
    preq.set_primary_lock(k_c);
    preq.set_start_ts(15008);
    preq.set_lock_ttl(kUnexpiredLockTtlMs);
    preq.set_txn_size(1);
    auto *m = preq.add_mutations();
    m->set_op(pb::store::Op::Delete);
    m->set_key(k_c);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, preq,
                         presp);
    ASSERT_EQ(presp.error().errcode(), pb::error::OK);
    ServiceCommit({k_c}, 15008, 15010);
  }
  ServicePrewrite(k_c, {{k_c, val_c_new}}, 15020, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_c}, 15020, 15030);

  // Prepare k_d: Put(15000->15010) -> Delete(15020->15030)
  ServicePrewrite(k_d, {{k_d, val_d_old}}, 15000, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_d}, 15000, 15010);
  {
    pb::store::TxnPrewriteRequest preq;
    pb::store::TxnPrewriteResponse presp;
    *preq.mutable_context() = MakeContext();
    preq.set_primary_lock(k_d);
    preq.set_start_ts(15020);
    preq.set_lock_ttl(kUnexpiredLockTtlMs);
    preq.set_txn_size(1);
    auto *m = preq.add_mutations();
    m->set_op(pb::store::Op::Delete);
    m->set_key(k_d);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, preq,
                         presp);
    ASSERT_EQ(presp.error().errcode(), pb::error::OK);
    ServiceCommit({k_d}, 15020, 15030);
  }

  auto run_gc = [&](int64_t sp) {
    auto gc_safe_point = std::make_shared<GCSafePoint>();
    gc_safe_point->SetGcFlagAndSafePointTs(0, false, sp);
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    pb::store::TxnGcResponse gc_resp;
    ctx->SetResponse(&gc_resp);
    auto st = TxnEngineHelper::DoGcCoreTxn(raw_engine_, mono_engine_, ctx, pb::common::STORE_REGION, sp, gc_safe_point,
                                           region_->Range(false).start_key(), region_->Range(false).end_key());
    ASSERT_TRUE(st.ok()) << st.error_str();
  };

  auto verify_snapshot_15018 = [&]() {
    auto scan = ServiceTxnScan(k_a, end_key, 15018);
    EXPECT_EQ(scan.error().errcode(), pb::error::OK);
    // At 15018: k_a=val_a_old, k_b=val_b_shared, k_c is deleted (absent), k_d=val_d_old -> 3 keys!
    ASSERT_EQ(scan.kvs_size(), 3);
    EXPECT_EQ(scan.kvs(0).key(), k_a);
    EXPECT_EQ(scan.kvs(0).value(), val_a_old);
    EXPECT_EQ(scan.kvs(1).key(), k_b);
    EXPECT_EQ(scan.kvs(1).value(), val_b_shared);
    EXPECT_EQ(scan.kvs(2).key(), k_d);
    EXPECT_EQ(scan.kvs(2).value(), val_d_old);

    auto bg = ServiceTxnBatchGet({k_a, k_b, k_c, k_d}, 15018);
    EXPECT_EQ(bg.error().errcode(), pb::error::OK);
    ASSERT_EQ(bg.kvs_size(), 4);
    EXPECT_EQ(bg.kvs(0).value(), val_a_old);
    EXPECT_EQ(bg.kvs(1).value(), val_b_shared);
    EXPECT_TRUE(bg.kvs(2).value().empty());
    EXPECT_EQ(bg.kvs(3).value(), val_d_old);
  };

  // GC before both (14990), equal to earlier C (15010), and between the two Cs (15015): 15018 snapshot stays intact!
  for (int64_t sp : {int64_t{14990}, int64_t{15010}, int64_t{15015}}) {
    run_gc(sp);
    verify_snapshot_15018();
  }

  // Second GC after both Cs (15035): 15010 versions are collected, shared data on k_b is kept, k_d is cleaned.
  run_gc(15035);
  auto scan_after = ServiceTxnScan(k_a, end_key, 15040);
  EXPECT_EQ(scan_after.error().errcode(), pb::error::OK);
  ASSERT_EQ(scan_after.kvs_size(), 3);
  EXPECT_EQ(scan_after.kvs(0).key(), k_a);
  EXPECT_EQ(scan_after.kvs(0).value(), val_a_new);
  EXPECT_EQ(scan_after.kvs(1).key(), k_b);
  EXPECT_EQ(scan_after.kvs(1).value(), val_b_shared);
  EXPECT_EQ(scan_after.kvs(2).key(), k_c);
  EXPECT_EQ(scan_after.kvs(2).value(), val_c_new);
}

// Round 2 P1-A: Mixed Prewrite batch (already committed A + uncommitted B) must be rejected in both
// [B,A] and [A,B] orders without writing B, while full committed replay preserves 1PC / Async Commit timestamps.
TEST_F(TxnOrphanLockBugTest, MixedPrewriteBatchRejectsCommittedPlusNewMutation) {
  const std::string k_a = MakeUserKey("r2_p1_pre_a");
  const std::string k_b = MakeUserKey("r2_p1_pre_b");
  const std::string end_key = MakeUserKey("r2_p1_pre_z");
  const std::string val_a(512, 'A');
  const std::string val_b(512, 'B');

  const int64_t start_ts = 16000;
  const int64_t commit_ts = 16020;
  ServicePrewrite(k_a, {{k_a, val_a}}, start_ts, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_a}, start_ts, commit_ts);

  auto send_prewrite = [&](const std::vector<std::pair<std::string, std::string>> &muts, bool try_one_pc,
                           bool async_commit) {
    pb::store::TxnPrewriteRequest req;
    pb::store::TxnPrewriteResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_primary_lock(k_a);
    req.set_start_ts(start_ts);
    req.set_lock_ttl(kUnexpiredLockTtlMs);
    req.set_txn_size(muts.size());
    req.set_try_one_pc(try_one_pc);
    if (async_commit) {
      req.set_use_async_commit(true);
      req.add_secondaries(k_b);
    }
    for (const auto &[k, v] : muts) {
      auto *m = req.add_mutations();
      m->set_op(pb::store::Op::Put);
      m->set_key(k);
      m->set_value(v);
    }
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, req,
                         resp);
    return resp;
  };

  auto resp_ba = send_prewrite({{k_b, val_b}, {k_a, val_a}}, false, false);
  EXPECT_EQ(resp_ba.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  auto resp_ab = send_prewrite({{k_a, val_a}, {k_b, val_b}}, false, false);
  EXPECT_EQ(resp_ab.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);

  // Verify B has 0 locks, 0 data, 0 writes.
  auto dump_b = ServiceTxnDump(k_b, end_key);
  EXPECT_EQ(dump_b.lock_keys_size(), 0);
  EXPECT_EQ(dump_b.data_keys_size(), 0);
  EXPECT_EQ(dump_b.write_keys_size(), 0);

  // Full idempotent replay of [A] returns OK and populates one_pc_commit_ts / min_commit_ts.
  auto replay_1pc = send_prewrite({{k_a, val_a}}, true, false);
  EXPECT_EQ(replay_1pc.error().errcode(), pb::error::OK);
  EXPECT_EQ(replay_1pc.one_pc_commit_ts(), commit_ts);

  auto replay_async = send_prewrite({{k_a, val_a}}, false, true);
  EXPECT_EQ(replay_async.error().errcode(), pb::error::OK);
  EXPECT_EQ(replay_async.min_commit_ts(), commit_ts);
}

// Round 2 P1-B: RaftSnapshot::LoadSnapshotDingo must reject missing/empty/inverted higher-epoch ranges,
// same-epoch range mismatches, and out-of-bounds SST keys BEFORE mutating region epoch/range or deleting local data.
TEST_F(TxnOrphanLockBugTest, LoadSnapshotDingoValidatesRangeAndSstBoundsBeforeCleanup) {
  const std::string k_live = MakeUserKey("r2_snap_live");
  const std::string k_snap = MakeUserKey("r2_snap_ingested");
  const std::string end_key = MakeUserKey("r2_snap_z");
  const std::string live_val(512, 'L');
  const std::string snap_val(512, 'I');

  ServicePrewrite(k_live, {{k_live, live_val}}, 17000, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_live}, 17000, 17010);

  const auto orig_range = region_->Range(false);
  const int64_t orig_epoch = region_->Epoch().version();

  auto run_load_snapshot = [&](int case_id, const pb::store_internal::RaftSnapshotRegionMeta &biz_meta,
                               const std::vector<pb::common::KeyValue> &write_sst_kvs,
                               const std::vector<pb::common::KeyValue> &data_sst_kvs) -> bool {
    const std::string snap_dir = test_root_path_ + "/snap_case_" + std::to_string(case_id);
    Helper::RemoveAllFileOrDirectory(snap_dir);
    Helper::CreateDirectories(snap_dir);

    braft::LocalSnapshotStorage storage(snap_dir);
    if (storage.init() != 0) return false;
    auto *writer = storage.create();
    if (writer == nullptr) return false;

    {
      std::ofstream meta_ofs(writer->get_path() + "/" + Constant::kRaftSnapshotRegionMetaFileName, std::ios::binary);
      meta_ofs << biz_meta.SerializeAsString();
      meta_ofs.close();
      writer->add_file(Constant::kRaftSnapshotRegionMetaFileName);
    }

    if (!write_sst_kvs.empty()) {
      const std::string fname = std::string(Constant::kTxnWriteCF) + Constant::kRaftSnapshotRegionDateFileNameSuffix;
      if (!WriteTestTxnSstFile(writer->get_path() + "/" + fname, write_sst_kvs)) return false;
      writer->add_file(fname);
    }
    if (!data_sst_kvs.empty()) {
      const std::string fname = std::string(Constant::kTxnDataCF) + Constant::kRaftSnapshotRegionDateFileNameSuffix;
      if (!WriteTestTxnSstFile(writer->get_path() + "/" + fname, data_sst_kvs)) return false;
      writer->add_file(fname);
    }

    braft::SnapshotMeta raft_meta;
    raft_meta.set_last_included_index(10 + case_id);
    raft_meta.set_last_included_term(1);
    writer->save_meta(raft_meta);
    storage.close(writer);

    auto *reader = storage.open();
    RaftSnapshot raft_snapshot(raw_engine_);
    bool ok = raft_snapshot.LoadSnapshotDingo(reader, region_);
    storage.close(reader);
    Helper::RemoveAllFileOrDirectory(snap_dir);
    return ok;
  };

  auto assert_region_and_live_data_untouched = [&]() {
    EXPECT_EQ(region_->Epoch().version(), orig_epoch);
    EXPECT_EQ(region_->Range(false).start_key(), orig_range.start_key());
    EXPECT_EQ(region_->Range(false).end_key(), orig_range.end_key());
    auto scan = ServiceTxnScan(k_live, end_key, 17050);
    EXPECT_EQ(scan.error().errcode(), pb::error::OK);
    ASSERT_EQ(scan.kvs_size(), 1);
    EXPECT_EQ(scan.kvs(0).value(), live_val);
  };

  // 1. Higher epoch with missing range -> rejected, local data & epoch untouched.
  {
    pb::store_internal::RaftSnapshotRegionMeta meta;
    meta.mutable_epoch()->set_version(orig_epoch + 1);
    meta.mutable_epoch()->set_conf_version(1);
    EXPECT_FALSE(run_load_snapshot(1, meta, {}, {}));
    assert_region_and_live_data_untouched();
  }

  // 2. Higher epoch with empty end_key -> rejected.
  {
    pb::store_internal::RaftSnapshotRegionMeta meta;
    meta.mutable_epoch()->set_version(orig_epoch + 1);
    meta.mutable_epoch()->set_conf_version(1);
    meta.mutable_range()->set_start_key(orig_range.start_key());
    EXPECT_FALSE(run_load_snapshot(2, meta, {}, {}));
    assert_region_and_live_data_untouched();
  }

  // 3. Higher epoch with start_key >= end_key -> rejected.
  {
    pb::store_internal::RaftSnapshotRegionMeta meta;
    meta.mutable_epoch()->set_version(orig_epoch + 1);
    meta.mutable_epoch()->set_conf_version(1);
    meta.mutable_range()->set_start_key(orig_range.end_key());
    meta.mutable_range()->set_end_key(orig_range.start_key());
    EXPECT_FALSE(run_load_snapshot(3, meta, {}, {}));
    assert_region_and_live_data_untouched();
  }

  // 4. Same epoch with mismatched range -> rejected.
  {
    pb::store_internal::RaftSnapshotRegionMeta meta;
    meta.mutable_epoch()->set_version(orig_epoch);
    meta.mutable_epoch()->set_conf_version(1);
    meta.mutable_range()->set_start_key(orig_range.start_key());
    meta.mutable_range()->set_end_key(Helper::HexToString("74000000000001c592"));
    EXPECT_FALSE(run_load_snapshot(4, meta, {}, {}));
    assert_region_and_live_data_untouched();
  }

  // 5. Valid meta range, but SST contains out-of-range key (>= encode_range.end_key()) -> rejected before cleanup!
  {
    pb::store_internal::RaftSnapshotRegionMeta meta;
    meta.mutable_epoch()->set_version(orig_epoch + 1);
    meta.mutable_epoch()->set_conf_version(1);
    *meta.mutable_range() = orig_range;

    pb::store::WriteInfo wi;
    wi.set_start_ts(17100);
    wi.set_op(pb::store::Op::Put);
    wi.set_short_value("oob");
    pb::common::KeyValue oob_kv;
    oob_kv.set_key(mvcc::Codec::EncodeKey(orig_range.end_key(), 17110));
    oob_kv.set_value(wi.SerializeAsString());

    EXPECT_FALSE(run_load_snapshot(5, meta, {oob_kv}, {}));
    assert_region_and_live_data_untouched();
  }

  // 6. Valid higher-epoch snapshot (with empty lock_cf omitted, valid write_cf + data_cf) -> succeeds!
  {
    pb::store_internal::RaftSnapshotRegionMeta meta;
    meta.mutable_epoch()->set_version(orig_epoch + 1);
    meta.mutable_epoch()->set_conf_version(1);
    *meta.mutable_range() = orig_range;

    pb::store::WriteInfo wi;
    wi.set_start_ts(17200);
    wi.set_op(pb::store::Op::Put);
    pb::common::KeyValue wkv;
    wkv.set_key(mvcc::Codec::EncodeKey(k_snap, 17210));
    wkv.set_value(wi.SerializeAsString());

    pb::common::KeyValue dkv;
    dkv.set_key(mvcc::Codec::EncodeKey(k_snap, 17200));
    dkv.set_value(snap_val);

    EXPECT_TRUE(run_load_snapshot(6, meta, {wkv}, {dkv}));
    EXPECT_EQ(region_->Epoch().version(), orig_epoch + 1);

    // Old k_live was replaced by the snapshot, and ingested k_snap is intact and readable!
    auto scan = ServiceTxnScan(orig_range.start_key(), orig_range.end_key(), 17250);
    EXPECT_EQ(scan.error().errcode(), pb::error::OK);
    ASSERT_EQ(scan.kvs_size(), 1);
    EXPECT_EQ(scan.kvs(0).key(), k_snap);
    EXPECT_EQ(scan.kvs(0).value(), snap_val);
  }
}

// Round 3 P0-1: If a GC batch write fails (1st, middle, or tail batch), DoGcCoreTxn must abort immediately
// and propagate the error without sending subsequent tombstone deletions that would resurrect deleted Puts.
TEST_F(TxnOrphanLockBugTest, GcBatchWriteFailureStopsBeforeTombstoneDeleteAndRetryRecovers) {
  const std::string key = MakeUserKey("r3_p01_key");
  const std::string end_key = MakeUserKey("r3_p01_z");
  const std::string val1(512, '1');
  const std::string val2(512, '2');

  // Put@18010(val1) -> Put@18020(val2) -> Delete@18030
  ServicePrewrite(key, {{key, val1}}, 18000, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({key}, 18000, 18010);
  ServicePrewrite(key, {{key, val2}}, 18015, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({key}, 18015, 18020);
  {
    pb::store::TxnPrewriteRequest preq;
    pb::store::TxnPrewriteResponse presp;
    *preq.mutable_context() = MakeContext();
    preq.set_primary_lock(key);
    preq.set_start_ts(18025);
    preq.set_lock_ttl(kUnexpiredLockTtlMs);
    preq.set_txn_size(1);
    auto *m = preq.add_mutations();
    m->set_op(pb::store::Op::Delete);
    m->set_key(key);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, preq,
                         presp);
    ASSERT_EQ(presp.error().errcode(), pb::error::OK);
    ServiceCommit({key}, 18025, 18030);
  }
  ASSERT_EQ(ServiceTxnScan(key, end_key, 18050).kvs_size(), 0);

  auto faulty_write_engine = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);
  auto run_gc_with_fault = [&](int fail_call) {
    faulty_write_engine->SetFailOnWriteCall(fail_call);
    auto gc_safe_point = std::make_shared<GCSafePoint>();
    gc_safe_point->SetGcFlagAndSafePointTs(0, false, 18040);
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    pb::store::TxnGcResponse gc_resp;
    ctx->SetResponse(&gc_resp);
    const int64_t saved_batch = FLAGS_gc_delete_batch_count;
    FLAGS_gc_delete_batch_count = 1;
    auto st = TxnEngineHelper::DoGcCoreTxn(raw_engine_, faulty_write_engine, ctx, pb::common::STORE_REGION, 18040,
                                           gc_safe_point, region_->Range(false).start_key(),
                                           region_->Range(false).end_key());
    FLAGS_gc_delete_batch_count = saved_batch;
    return st;
  };

  // 1. Fail on 1st batch (Put@18020): stops at 1 write call, Delete@18030 remains, Scan@18050 stays 0!
  auto st1 = run_gc_with_fault(1);
  EXPECT_FALSE(st1.ok());
  EXPECT_EQ(faulty_write_engine->WriteCallCount(), 1);
  EXPECT_EQ(ServiceTxnDump(key, end_key).write_keys_size(), 3);
  EXPECT_EQ(ServiceTxnScan(key, end_key, 18050).kvs_size(), 0);

  // 2. Fail on 2nd (middle) batch (Put@18010 after Put@18020 was deleted): stops at 2 write calls, Delete@18030 still masks Put@18010!
  auto st2 = run_gc_with_fault(2);
  EXPECT_FALSE(st2.ok());
  EXPECT_EQ(faulty_write_engine->WriteCallCount(), 2);
  EXPECT_EQ(ServiceTxnDump(key, end_key).write_keys_size(), 2);
  EXPECT_EQ(ServiceTxnScan(key, end_key, 18050).kvs_size(), 0);

  // 3. Now remaining are Delete@18030 and Put@18010; fail on 2nd (tail) batch (Delete@18030 after Put@18010 deleted):
  auto st3 = run_gc_with_fault(2);
  EXPECT_FALSE(st3.ok());
  EXPECT_EQ(faulty_write_engine->WriteCallCount(), 2);
  EXPECT_EQ(ServiceTxnDump(key, end_key).write_keys_size(), 1);
  EXPECT_EQ(ServiceTxnDump(key, end_key).data_keys_size(), 0);
  EXPECT_EQ(ServiceTxnScan(key, end_key, 18050).kvs_size(), 0);

  // 4. Clear fault and retry GC: Delete@18030 is removed cleanly, 0 writes / 0 data left, Scan@18050 stays 0!
  auto st_ok = run_gc_with_fault(0);
  EXPECT_TRUE(st_ok.ok()) << st_ok.error_str();
  EXPECT_EQ(ServiceTxnDump(key, end_key).write_keys_size(), 0);
  EXPECT_EQ(ServiceTxnDump(key, end_key).data_keys_size(), 0);
  EXPECT_EQ(ServiceTxnScan(key, end_key, 18050).kvs_size(), 0);
}

// Round 3 P0-2 & P0-3: When primary is already committed, rollback requests (ResolveLock C=0, BatchResolveLock C=0,
// BatchRollback) and secondary-only conflicting commit ResolveLock (keys=[B], C=1030) must be rejected without
// rolling back or splitting B, while still permitting pure orphan-lock cleanup and recovery with the true C.
TEST_F(TxnOrphanLockBugTest, RollbackAndSecondaryOnlyResolveRejectConflictingPrimaryResolution) {
  const std::string k_a = MakeUserKey("r3_p02_a");
  const std::string k_b = MakeUserKey("r3_p02_b");
  const std::string end_key = MakeUserKey("r3_p02_z");
  const std::string val_a(512, 'A');
  const std::string val_b(512, 'B');
  const int64_t start_ts = 19000;
  const int64_t commit_ts = 19020;

  ServicePrewrite(k_a, {{k_a, val_a}, {k_b, val_b}}, start_ts, kUnexpiredLockTtlMs, false, 0);
  // Commit primary A@19020; secondary B stays locked with data_cf.
  ServiceCommit({k_a}, start_ts, commit_ts);

  auto assert_b_still_pending = [&]() {
    auto dump = ServiceTxnDump(k_a, end_key);
    ASSERT_EQ(dump.lock_keys_size(), 1);
    EXPECT_EQ(dump.lock_keys(0).key(), k_b);
    EXPECT_EQ(dump.data_keys_size(), 2);
    ASSERT_EQ(dump.write_keys_size(), 1);
    EXPECT_EQ(dump.write_keys(0).key(), k_a);
    EXPECT_EQ(dump.write_keys(0).commit_ts(), commit_ts);
  };

  // P0-2: 1) Explicit ResolveLock(C=0) with [A,B], [B,A], and [B] alone
  for (const auto &klist :
       std::vector<std::vector<std::string>>{{k_a, k_b}, {k_b, k_a}, {k_b}}) {
    pb::store::TxnResolveLockRequest req;
    pb::store::TxnResolveLockResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(start_ts);
    req.set_commit_ts(0);
    for (const auto &k : klist) req.add_keys(k);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         req, resp);
    EXPECT_EQ(resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    assert_b_still_pending();
  }

  // P0-2: 2) BatchResolveLock(C=0) with page_limit=1 and 10
  for (int64_t limit : {int64_t{1}, int64_t{10}}) {
    pb::store::TxnResolveLockRequest req;
    pb::store::TxnResolveLockResponse resp;
    *req.mutable_context() = MakeContext();
    auto *ti = req.add_txn_infos();
    ti->set_start_ts(start_ts);
    ti->set_commit_ts(0);
    const int64_t saved = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = limit;
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         req, resp);
    FLAGS_stream_message_max_limit_size = saved;
    EXPECT_EQ(resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    assert_b_still_pending();
  }

  // P0-2: 3) BatchRollback with [A,B], [B,A], and [B] alone
  for (const auto &klist :
       std::vector<std::vector<std::string>>{{k_a, k_b}, {k_b, k_a}, {k_b}}) {
    pb::store::TxnBatchRollbackRequest req;
    pb::store::TxnBatchRollbackResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(start_ts);
    for (const auto &k : klist) req.add_keys(k);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnBatchRollback(c, rq, rp, d); },
                         req, resp);
    EXPECT_EQ(resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    assert_b_still_pending();
  }

  // P0-3: Secondary-only explicit ResolveLock(keys=[B], C=19030) must be rejected via in-region primary A@19020!
  {
    pb::store::TxnResolveLockRequest req;
    pb::store::TxnResolveLockResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(start_ts);
    req.set_commit_ts(19030);
    req.add_keys(k_b);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         req, resp);
    EXPECT_EQ(resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    assert_b_still_pending();
  }

  // Even when primary A is re-locked by a newer transaction S2=19050, secondary-only ResolveLock(keys=[B], C=19030)
  // still rejects and preserves S2's lock on A; then true C=19020 resolves B@19020 cleanly!
  ServicePrewrite(k_a, {{k_a, std::string(512, '2')}}, 19050, kUnexpiredLockTtlMs, false, 0);
  {
    pb::store::TxnResolveLockRequest bad_req;
    pb::store::TxnResolveLockResponse bad_resp;
    *bad_req.mutable_context() = MakeContext();
    bad_req.set_start_ts(start_ts);
    bad_req.set_commit_ts(19030);
    bad_req.add_keys(k_b);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         bad_req, bad_resp);
    EXPECT_EQ(bad_resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);

    pb::store::TxnResolveLockRequest ok_req;
    pb::store::TxnResolveLockResponse ok_resp;
    *ok_req.mutable_context() = MakeContext();
    ok_req.set_start_ts(start_ts);
    ok_req.set_commit_ts(commit_ts);
    ok_req.add_keys(k_b);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         ok_req, ok_resp);
    EXPECT_EQ(ok_resp.error().errcode(), pb::error::OK) << ok_resp.error().ShortDebugString();
  }

  auto scan = ServiceTxnScan(k_a, end_key, 19025);
  EXPECT_EQ(scan.error().errcode(), pb::error::OK);
  ASSERT_EQ(scan.kvs_size(), 2);
  EXPECT_EQ(scan.kvs(0).value(), val_a);
  EXPECT_EQ(scan.kvs(1).value(), val_b);
}

// Round 3 P0-4: Explicit and Batch ResolveLock must enforce pushed min_commit_ts (both on the key's own lock
// and on an in-region primary lock) so snapshots < min_commit_ts never observe retroactive commits.
TEST_F(TxnOrphanLockBugTest, ResolveLockRespectsPushedMinCommitTsAcrossExplicitAndBatchPaths) {
  const std::string k_a = MakeUserKey("r3_p04_a");
  const std::string k_b = MakeUserKey("r3_p04_b");
  const std::string k_c = MakeUserKey("r3_p04_c");
  const std::string end_key = MakeUserKey("r3_p04_z");
  const std::string val(512, 'M');

  // Prewrite [A, B] at S=20000 and push A's min_commit_ts to 20050 via CheckTxnStatus.
  ServicePrewrite(k_a, {{k_a, val}, {k_b, val}}, 20000, kUnexpiredLockTtlMs, false, 0);
  {
    pb::store::TxnCheckTxnStatusRequest sreq;
    pb::store::TxnCheckTxnStatusResponse sresp;
    *sreq.mutable_context() = MakeContext();
    sreq.set_primary_key(k_a);
    sreq.set_lock_ts(20000);
    sreq.set_caller_start_ts(20050);
    sreq.set_current_ts(2000LL << 18);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckTxnStatus(c, rq, rp, d); },
                         sreq, sresp);
    ASSERT_EQ(sresp.error().errcode(), pb::error::OK);
    EXPECT_EQ(sresp.action(), pb::store::Action::MinCommitTSPushed);
  }

  // Snapshot at 20040 (< 20050) bypasses A's lock and sees 0 rows.
  ASSERT_EQ(ServiceTxnScan(k_a, k_b, 20040).kvs_size(), 0);

  // 1. Explicit ResolveLock with C=20020 < 20050 on [A] and on secondary [B] must both fail!
  for (const auto &target_k : {k_a, k_b}) {
    pb::store::TxnResolveLockRequest req;
    pb::store::TxnResolveLockResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(20000);
    req.set_commit_ts(20020);
    req.add_keys(target_k);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         req, resp);
    EXPECT_EQ(resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    EXPECT_TRUE(resp.txn_result().has_commit_ts_expired());
  }

  // 2. BatchResolveLock with C=20020 < 20050 (page_limit=1 and 10) must fail without writing any page!
  for (int64_t limit : {int64_t{1}, int64_t{10}}) {
    pb::store::TxnResolveLockRequest req;
    pb::store::TxnResolveLockResponse resp;
    *req.mutable_context() = MakeContext();
    auto *ti = req.add_txn_infos();
    ti->set_start_ts(20000);
    ti->set_commit_ts(20020);
    const int64_t saved = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = limit;
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         req, resp);
    FLAGS_stream_message_max_limit_size = saved;
    EXPECT_EQ(resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    EXPECT_EQ(ServiceTxnDump(k_a, k_c).write_keys_size(), 0);
  }
  EXPECT_EQ(ServiceTxnScan(k_a, k_b, 20040).kvs_size(), 0);

  // 3. C == min_commit_ts (20050): succeeds; Scan@20040 still sees 0 rows, Scan@20050 sees 2 rows!
  {
    pb::store::TxnResolveLockRequest req;
    pb::store::TxnResolveLockResponse resp;
    *req.mutable_context() = MakeContext();
    auto *ti = req.add_txn_infos();
    ti->set_start_ts(20000);
    ti->set_commit_ts(20050);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         req, resp);
    EXPECT_EQ(resp.error().errcode(), pb::error::OK) << resp.error().ShortDebugString();
    EXPECT_EQ(ServiceTxnScan(k_a, k_c, 20040).kvs_size(), 0);
    EXPECT_EQ(ServiceTxnScan(k_a, k_c, 20050).kvs_size(), 2);
  }

  // 4. C > min_commit_ts (S=20100, pushed to 20150, resolved at C=20160): Scan@20155 sees 0, Scan@20160 sees 1!
  ServicePrewrite(k_c, {{k_c, val}}, 20100, kUnexpiredLockTtlMs, false, 0);
  {
    pb::store::TxnCheckTxnStatusRequest sreq;
    pb::store::TxnCheckTxnStatusResponse sresp;
    *sreq.mutable_context() = MakeContext();
    sreq.set_primary_key(k_c);
    sreq.set_lock_ts(20100);
    sreq.set_caller_start_ts(20150);
    sreq.set_current_ts(2000LL << 18);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckTxnStatus(c, rq, rp, d); },
                         sreq, sresp);
    ASSERT_EQ(sresp.action(), pb::store::Action::MinCommitTSPushed);

    pb::store::TxnResolveLockRequest rreq;
    pb::store::TxnResolveLockResponse rresp;
    *rreq.mutable_context() = MakeContext();
    rreq.set_start_ts(20100);
    rreq.set_commit_ts(20160);
    rreq.add_keys(k_c);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         rreq, rresp);
    EXPECT_EQ(rresp.error().errcode(), pb::error::OK);
    EXPECT_EQ(ServiceTxnScan(k_c, end_key, 20155).kvs_size(), 0);
    EXPECT_EQ(ServiceTxnScan(k_c, end_key, 20160).kvs_size(), 1);
  }
}

// Round 3 P1-1: Replaying a committed Prewrite containing CheckNotExists (1PC and 2PC, both key orders)
// must succeed idempotently and return the original commit_ts, while pure CheckNotExists and real mixed
// batches behave according to protocol.
TEST_F(TxnOrphanLockBugTest, PrewriteReplayWithCheckNotExistsIsIdempotentIn1PCAnd2PC) {
  const std::string k_1pc_a = MakeUserKey("r3_p11_1pc_a");
  const std::string k_1pc_b = MakeUserKey("r3_p11_1pc_b");
  const std::string k_2pc_a = MakeUserKey("r3_p11_2pc_a");
  const std::string k_2pc_b = MakeUserKey("r3_p11_2pc_b");
  const std::string k_new_c = MakeUserKey("r3_p11_new_c");
  const std::string end_key = MakeUserKey("r3_p11_z");
  const std::string val(512, 'E');

  auto build_prewrite = [&](const std::string &pk, int64_t start_ts, bool one_pc,
                            const std::vector<std::pair<pb::store::Op, std::string>> &ops) {
    pb::store::TxnPrewriteRequest req;
    *req.mutable_context() = MakeContext();
    req.set_primary_lock(pk);
    req.set_start_ts(start_ts);
    req.set_lock_ttl(kUnexpiredLockTtlMs);
    req.set_txn_size(ops.size());
    req.set_try_one_pc(one_pc);
    for (const auto &[op, k] : ops) {
      auto *m = req.add_mutations();
      m->set_op(op);
      m->set_key(k);
      if (op == pb::store::Op::Put) {
        m->set_value(val);
      }
    }
    return req;
  };

  // 1. 1PC [Put(A), CheckNotExists(B)] and replay in both orders
  {
    auto req = build_prewrite(k_1pc_a, 21000, true,
                              {{pb::store::Op::Put, k_1pc_a}, {pb::store::Op::CheckNotExists, k_1pc_b}});
    pb::store::TxnPrewriteResponse resp1;
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, req,
                         resp1);
    ASSERT_EQ(resp1.error().errcode(), pb::error::OK);
    const int64_t first_1pc_ts = resp1.one_pc_commit_ts();
    ASSERT_GT(first_1pc_ts, 21000);

    pb::store::TxnPrewriteResponse replay1;
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, req,
                         replay1);
    EXPECT_EQ(replay1.error().errcode(), pb::error::OK) << replay1.error().ShortDebugString();
    EXPECT_EQ(replay1.one_pc_commit_ts(), first_1pc_ts);

    auto req_rev = build_prewrite(k_1pc_a, 21000, true,
                                  {{pb::store::Op::CheckNotExists, k_1pc_b}, {pb::store::Op::Put, k_1pc_a}});
    pb::store::TxnPrewriteResponse replay_rev;
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); },
                         req_rev, replay_rev);
    EXPECT_EQ(replay_rev.error().errcode(), pb::error::OK);
    EXPECT_EQ(replay_rev.one_pc_commit_ts(), first_1pc_ts);
  }

  // 2. 2PC [CheckNotExists(B), Put(A)] -> Commit(A@21120) -> replay in both orders + reject added Put(C)
  {
    auto req = build_prewrite(k_2pc_a, 21100, false,
                              {{pb::store::Op::CheckNotExists, k_2pc_b}, {pb::store::Op::Put, k_2pc_a}});
    pb::store::TxnPrewriteResponse resp1;
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, req,
                         resp1);
    ASSERT_EQ(resp1.error().errcode(), pb::error::OK);
    ServiceCommit({k_2pc_a}, 21100, 21120);

    pb::store::TxnPrewriteResponse replay1;
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, req,
                         replay1);
    EXPECT_EQ(replay1.error().errcode(), pb::error::OK) << replay1.error().ShortDebugString();
    EXPECT_EQ(ServiceTxnDump(k_2pc_a, end_key).write_keys_size(), 1);

    // Adding a real uncommitted Put(C) alongside committed Put(A) + CheckNotExists(B) is still rejected!
    auto mixed_req = build_prewrite(
        k_2pc_a, 21100, false,
        {{pb::store::Op::Put, k_2pc_a}, {pb::store::Op::CheckNotExists, k_2pc_b}, {pb::store::Op::Put, k_new_c}});
    pb::store::TxnPrewriteResponse mixed_resp;
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); },
                         mixed_req, mixed_resp);
    EXPECT_EQ(mixed_resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  }

  // 3. Pure CheckNotExists batch: succeeds on absent key, reports keys_already_exist on existing key!
  {
    auto pure_absent = build_prewrite(k_1pc_b, 21200, false, {{pb::store::Op::CheckNotExists, k_1pc_b}});
    pb::store::TxnPrewriteResponse absent_resp;
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); },
                         pure_absent, absent_resp);
    EXPECT_EQ(absent_resp.error().errcode(), pb::error::OK);
    EXPECT_EQ(absent_resp.keys_already_exist_size(), 0);

    auto pure_exist = build_prewrite(k_1pc_a, 21210, false, {{pb::store::Op::CheckNotExists, k_1pc_a}});
    pb::store::TxnPrewriteResponse exist_resp;
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); },
                         pure_exist, exist_resp);
    EXPECT_EQ(exist_resp.error().errcode(), pb::error::OK);
    EXPECT_EQ(exist_resp.keys_already_exist_size(), 1);
  }
}

// Round 3 P1-2A: Multi-page BatchResolveLock pre-flight must verify pending non-inline Put locks have intact
// data_cf entries before committing Page 1, so outcome never depends on page size.
TEST_F(TxnOrphanLockBugTest, BatchResolveLockPreflightCatchesMissingPendingDataBeforePage1Write) {
  const std::string k_a = MakeUserKey("r3_p12a_a");
  const std::string k_b = MakeUserKey("r3_p12a_b");
  const std::string end_key = MakeUserKey("r3_p12a_z");
  const std::string val(512, 'D');
  const int64_t start_ts = 22000;

  ServicePrewrite(k_b, {{k_a, val}, {k_b, val}}, start_ts, kUnexpiredLockTtlMs, false, 0);
  // Delete data_cf for B (which sits on page 2 when page_limit=1), leaving both locks intact.
  ASSERT_TRUE(
      raw_engine_->Writer()->KvDelete(Constant::kTxnDataCF, mvcc::Codec::EncodeKey(k_b, start_ts)).ok());

  for (int64_t page_limit : {int64_t{1}, int64_t{2}, int64_t{10}}) {
    pb::store::TxnResolveLockRequest req;
    pb::store::TxnResolveLockResponse resp;
    *req.mutable_context() = MakeContext();
    auto *ti = req.add_txn_infos();
    ti->set_start_ts(start_ts);
    ti->set_commit_ts(22020);

    const int64_t saved = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = page_limit;
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         req, resp);
    FLAGS_stream_message_max_limit_size = saved;

    EXPECT_EQ(resp.error().errcode(), pb::error::EINTERNAL) << "page_limit=" << page_limit;
    auto dump = ServiceTxnDump(k_a, end_key);
    EXPECT_EQ(dump.lock_keys_size(), 2) << "page_limit=" << page_limit;
    EXPECT_EQ(dump.data_keys_size(), 1) << "page_limit=" << page_limit;
    EXPECT_EQ(dump.write_keys_size(), 0) << "page_limit=" << page_limit;
  }
}

// Round 3 P1-2B: Lock CF iterator Seek, Next, and parse errors in ScanLockInfo must propagate out of
// BatchResolveLock (both initial scan and later-page pre-flight) without partially committing truncated results.
TEST_F(TxnOrphanLockBugTest, BatchResolveLockPropagatesLockIteratorSeekNextAndParseErrors) {
  const std::string k_a = MakeUserKey("r3_p12b_a");
  const std::string k_b = MakeUserKey("r3_p12b_b");
  const std::string end_key = MakeUserKey("r3_p12b_z");
  const std::string val(512, 'L');
  const int64_t start_ts = 22500;

  ServicePrewrite(k_a, {{k_a, val}, {k_b, val}}, start_ts, kUnexpiredLockTtlMs, false, 0);

  ReadFaultConfig fault_cfg;
  auto faulty_raw = std::make_shared<FaultInjectingRawEngine>(raw_engine_, &fault_cfg);

  auto run_engine_batch_resolve = [&](int64_t page_limit) {
    faulty_raw->ResetReaderCounters();
    pb::store::TxnResolveLockResponse resp;
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    ctx->SetRegionEpoch(region_->Epoch());
    ctx->SetResponse(&resp);
    std::map<int64_t, int64_t> txn_infos{{start_ts, 22520}};
    const int64_t saved = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = page_limit;
    auto st = TxnEngineHelper::BatchResolveLock(faulty_raw, mono_engine_, ctx, region_, txn_infos,
                                                resp.mutable_txn_result());
    FLAGS_stream_message_max_limit_size = saved;
    return st;
  };

  // Mode 0: Seek fails on 1st page; Mode 1: Next fails after reading A (page_limit=10);
  // Mode 2: Seek fails on 2nd page during pre-flight (page_limit=1); Mode 3: LockInfo parse fails.
  for (int mode = 0; mode < 4; ++mode) {
    fault_cfg = ReadFaultConfig{};
    int64_t limit = 10;
    if (mode == 0) fault_cfg.fail_lock_iter_seek = true;
    if (mode == 1) fault_cfg.fail_lock_iter_next = true;
    if (mode == 2) {
      fault_cfg.fail_lock_iter_seek_after = 2;
      limit = 1;
    }
    if (mode == 3) fault_cfg.corrupt_lock_iter_value = true;

    auto st = run_engine_batch_resolve(limit);
    EXPECT_FALSE(st.ok()) << "mode=" << mode;

    auto dump = ServiceTxnDump(k_a, end_key);
    EXPECT_EQ(dump.lock_keys_size(), 2) << "mode=" << mode;
    EXPECT_EQ(dump.data_keys_size(), 2) << "mode=" << mode;
    EXPECT_EQ(dump.write_keys_size(), 0) << "mode=" << mode;
  }

  // Clear fault -> resolves both locks cleanly.
  fault_cfg = ReadFaultConfig{};
  ASSERT_TRUE(run_engine_batch_resolve(1).ok());
  EXPECT_EQ(ServiceTxnDump(k_a, end_key).lock_keys_size(), 0);
  EXPECT_EQ(ServiceTxnDump(k_a, end_key).write_keys_size(), 2);
}

struct SnapTestRunResult {
  bool prep_ok{false};
  bool loader_called{false};
  bool load_ok{false};
  std::string prep_err;
};

SnapTestRunResult RunSnapshotLoadWithExplicitPrepStatus(
    const std::string &snap_dir, RawEnginePtr raw_engine, store::RegionPtr region, int64_t target_epoch_version,
    const pb::common::Range &target_range, int64_t last_included_index,
    const std::vector<pb::common::KeyValue> &write_kvs, const std::vector<pb::common::KeyValue> &data_kvs,
    const std::vector<pb::common::KeyValue> &lock_kvs, const std::string &txn_gc_safe_point_raw = "") {
  SnapTestRunResult out;
  Helper::RemoveAllFileOrDirectory(snap_dir);
  Helper::CreateDirectories(snap_dir);
  DEFER(Helper::RemoveAllFileOrDirectory(snap_dir));

  braft::LocalSnapshotStorage storage(snap_dir);
  if (storage.init() != 0) {
    out.prep_err = "LocalSnapshotStorage::init failed";
    return out;
  }
  auto *writer = storage.create();
  if (writer == nullptr) {
    out.prep_err = "LocalSnapshotStorage::create returned nullptr";
    return out;
  }

  pb::store_internal::RaftSnapshotRegionMeta biz_meta;
  biz_meta.mutable_epoch()->set_version(target_epoch_version);
  biz_meta.mutable_epoch()->set_conf_version(1);
  *biz_meta.mutable_range() = target_range;
  {
    const std::string meta_path = writer->get_path() + "/" + Constant::kRaftSnapshotRegionMetaFileName;
    std::ofstream ofs(meta_path, std::ios::binary);
    const std::string serialized = biz_meta.SerializeAsString();
    ofs.write(serialized.data(), static_cast<std::streamsize>(serialized.size()));
    ofs.close();
    if (!ofs || writer->add_file(Constant::kRaftSnapshotRegionMetaFileName) != 0) {
      out.prep_err = "write or register region_meta failed";
      storage.close(writer);
      return out;
    }
  }
  if (!write_kvs.empty()) {
    const std::string fn = std::string(Constant::kTxnWriteCF) + Constant::kRaftSnapshotRegionDateFileNameSuffix;
    if (!WriteTestTxnSstFile(writer->get_path() + "/" + fn, write_kvs) || writer->add_file(fn) != 0) {
      out.prep_err = "create or register write SST failed";
      storage.close(writer);
      return out;
    }
  }
  if (!data_kvs.empty()) {
    const std::string fn = std::string(Constant::kTxnDataCF) + Constant::kRaftSnapshotRegionDateFileNameSuffix;
    if (!WriteTestTxnSstFile(writer->get_path() + "/" + fn, data_kvs) || writer->add_file(fn) != 0) {
      out.prep_err = "create or register data SST failed";
      storage.close(writer);
      return out;
    }
  }
  if (!lock_kvs.empty()) {
    const std::string fn = std::string(Constant::kTxnLockCF) + Constant::kRaftSnapshotRegionDateFileNameSuffix;
    if (!WriteTestTxnSstFile(writer->get_path() + "/" + fn, lock_kvs) || writer->add_file(fn) != 0) {
      out.prep_err = "create or register lock SST failed";
      storage.close(writer);
      return out;
    }
  }
  if (!txn_gc_safe_point_raw.empty()) {
    const std::string sp_path = writer->get_path() + "/" + Constant::kRaftSnapshotTxnGcSafePointFileName;
    std::ofstream ofs(sp_path, std::ios::binary | std::ios::trunc);
    ofs.write(txn_gc_safe_point_raw.data(), static_cast<std::streamsize>(txn_gc_safe_point_raw.size()));
    ofs.close();
    if (!ofs || writer->add_file(Constant::kRaftSnapshotTxnGcSafePointFileName) != 0) {
      out.prep_err = "write or register txn_gc_safe_point failed";
      storage.close(writer);
      return out;
    }
  }

  braft::SnapshotMeta raft_meta;
  raft_meta.set_last_included_index(last_included_index);
  raft_meta.set_last_included_term(1);
  if (writer->save_meta(raft_meta) != 0) {
    out.prep_err = "writer->save_meta failed";
    storage.close(writer);
    return out;
  }
  if (storage.close(writer) != 0) {
    out.prep_err = "storage.close(writer) failed";
    return out;
  }

  auto *reader = storage.open();
  if (reader == nullptr) {
    out.prep_err = "storage.open() returned nullptr";
    return out;
  }

  out.prep_ok = true;
  out.loader_called = true;
  RaftSnapshot raft_snapshot(raw_engine);
  out.load_ok = raft_snapshot.LoadSnapshotDingo(reader, region);
  storage.close(reader);
  return out;
}

// Round 3 P1-3: LoadSnapshotDingo must reject snapshots whose in-range write_cf or lock_cf non-inline Put
// lacks its matching data_cf(key, start_ts) entry before modifying epoch or deleting local data, while
// permitting inline-only snapshots without a Data SST.
TEST_F(TxnOrphanLockBugTest, LoadSnapshotDingoRejectsMissingCrossCfNonInlineDataReferences) {
  const std::string k_live = MakeUserKey("r3_snap_live");
  const std::string k_s1 = MakeUserKey("r3_snap_k1");
  const std::string k_s2 = MakeUserKey("r3_snap_k2");
  const std::string end_key = MakeUserKey("r3_snap_z");
  const std::string live_val(512, 'L');
  const std::string snap_val(512, 'S');

  ServicePrewrite(k_live, {{k_live, live_val}}, 23000, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_live}, 23000, 23010);

  const auto orig_range = region_->Range(false);
  const int64_t orig_epoch = region_->Epoch().version();

  auto run_snap = [&](int case_id, const std::vector<pb::common::KeyValue> &write_kvs,
                      const std::vector<pb::common::KeyValue> &data_kvs,
                      const std::vector<pb::common::KeyValue> &lock_kvs) -> SnapTestRunResult {
    const std::string snap_dir = test_root_path_ + "/r3_snap_case_" + std::to_string(case_id);
    return RunSnapshotLoadWithExplicitPrepStatus(snap_dir, raw_engine_, region_, orig_epoch + 1, orig_range,
                                                 100 + case_id, write_kvs, data_kvs, lock_kvs);
  };

  auto assert_untouched = [&]() {
    EXPECT_EQ(region_->Epoch().version(), orig_epoch);
    auto scan = ServiceTxnScan(k_live, end_key, 23050);
    EXPECT_EQ(scan.error().errcode(), pb::error::OK);
    ASSERT_EQ(scan.kvs_size(), 1);
    EXPECT_EQ(scan.kvs(0).value(), live_val);
  };

  pb::store::WriteInfo wi1;
  wi1.set_start_ts(23100);
  wi1.set_op(pb::store::Op::Put);
  pb::common::KeyValue wkv1;
  wkv1.set_key(mvcc::Codec::EncodeKey(k_s1, 23110));
  wkv1.set_value(wi1.SerializeAsString());

  pb::store::WriteInfo wi2;
  wi2.set_start_ts(23100);
  wi2.set_op(pb::store::Op::Put);
  pb::common::KeyValue wkv2;
  wkv2.set_key(mvcc::Codec::EncodeKey(k_s2, 23110));
  wkv2.set_value(wi2.SerializeAsString());

  pb::common::KeyValue dkv1;
  dkv1.set_key(mvcc::Codec::EncodeKey(k_s1, 23100));
  dkv1.set_value(snap_val);

  // 1. Entire Data SST missing while Write SST has non-inline Put -> rejected by loader, local data intact!
  {
    auto r1 = run_snap(1, {wkv1}, {}, {});
    ASSERT_TRUE(r1.prep_ok && r1.loader_called) << r1.prep_err;
    EXPECT_FALSE(r1.load_ok);
    assert_untouched();
  }

  // 2. Data SST exists with k_s1, but missing k_s2 referenced by Write SST -> rejected by loader, local data intact!
  {
    auto r2 = run_snap(2, {wkv1, wkv2}, {dkv1}, {});
    ASSERT_TRUE(r2.prep_ok && r2.loader_called) << r2.prep_err;
    EXPECT_FALSE(r2.load_ok);
    assert_untouched();
  }

  // 3. Lock SST has non-inline Put lock referencing missing data_cf entry -> rejected by loader, local data intact!
  {
    pb::store::LockInfo li;
    li.set_primary_lock(k_s2);
    li.set_key(k_s2);
    li.set_lock_ts(23200);
    li.set_lock_ttl(kUnexpiredLockTtlMs);
    li.set_lock_type(pb::store::Op::Put);
    pb::common::KeyValue lkv;
    lkv.set_key(mvcc::Codec::EncodeKey(k_s2, Constant::kLockVer));
    lkv.set_value(li.SerializeAsString());
    auto r3 = run_snap(3, {}, {dkv1}, {lkv});
    ASSERT_TRUE(r3.prep_ok && r3.loader_called) << r3.prep_err;
    EXPECT_FALSE(r3.load_ok);
    assert_untouched();
  }

  // 4. Inline-only Write SST (short_value populated) with NO Data SST and NO Lock SST -> accepted!
  {
    pb::store::WriteInfo inline_wi;
    inline_wi.set_start_ts(23300);
    inline_wi.set_op(pb::store::Op::Put);
    inline_wi.set_short_value("inline_snap_ok");
    pb::common::KeyValue inline_wkv;
    inline_wkv.set_key(mvcc::Codec::EncodeKey(k_s1, 23310));
    inline_wkv.set_value(inline_wi.SerializeAsString());

    auto r4 = run_snap(4, {inline_wkv}, {}, {});
    ASSERT_TRUE(r4.prep_ok && r4.loader_called) << r4.prep_err;
    EXPECT_TRUE(r4.load_ok);
    EXPECT_EQ(region_->Epoch().version(), orig_epoch + 1);
    auto scan = ServiceTxnScan(orig_range.start_key(), orig_range.end_key(), 23350);
    EXPECT_EQ(scan.error().errcode(), pb::error::OK);
    ASSERT_EQ(scan.kvs_size(), 1);
    EXPECT_EQ(scan.kvs(0).value(), "inline_snap_ok");
  }
}

// Round 4 P0-1: GC encountering historical orphan locks must clean resolved orphan locks under latch (or retain
// their required data_cf and write_cf resolution when cleanup cannot run), so post-GC snapshots always install
// cleanly (Experiment A) and rolled-back transactions cannot be resurrected by late Commit retries (Experiment B).
TEST_F(TxnOrphanLockBugTest, GcOrphanLockPreservesSnapshotIntegrityAndPreventsRolledBackResurrection) {
  const auto reg_range = region_->Range(false);

  auto run_gc = [&](RawEnginePtr raw_eng, std::shared_ptr<Engine> raft_eng, int64_t reg_id, int64_t safe_pt,
                    int64_t batch_cnt) {
    auto gc_safe_point = std::make_shared<GCSafePoint>();
    gc_safe_point->SetGcFlagAndSafePointTs(0, false, safe_pt);
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(reg_id);
    pb::store::TxnGcResponse gc_resp;
    ctx->SetResponse(&gc_resp);
    const int64_t saved_batch = FLAGS_gc_delete_batch_count;
    FLAGS_gc_delete_batch_count = batch_cnt;
    DEFER(FLAGS_gc_delete_batch_count = saved_batch);
    return TxnEngineHelper::DoGcCoreTxn(raw_eng, raft_eng, ctx, pb::common::STORE_REGION, safe_pt, gc_safe_point,
                                        reg_range.start_key(), reg_range.end_key());
  };

  // --- Experiment A: Old version + newer version + orphan non-inline Put lock on old start_ts ---
  {
    const std::string k_a = MakeUserKey("r4_p01_exp_a");
    const std::string end_a = MakeUserKey("r4_p01_exp_a_z");
    const std::string val_old(512, 'O');
    const std::string val_new(512, 'N');

    ServicePrewrite(k_a, {{k_a, val_old}}, 24000, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_a}, 24000, 24010);
    ServicePrewrite(k_a, {{k_a, val_new}}, 24020, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_a}, 24020, 24030);
    InjectOrphanLock(k_a, k_a, 24000, 100, pb::store::Op::Put, "");

    auto before_dump = ServiceTxnDump(k_a, end_a);
    ASSERT_EQ(before_dump.write_keys_size(), 2);
    ASSERT_EQ(before_dump.data_keys_size(), 2);
    ASSERT_EQ(before_dump.lock_keys_size(), 1);

    // Fault injection during GC lock/data reads must abort GC without deleting old data or writes.
    for (int fmode = 0; fmode < 3; ++fmode) {
      ReadFaultConfig fcfg;
      if (fmode == 0) fcfg.fail_lock_iter_seek = true;
      if (fmode == 1) fcfg.corrupt_lock_iter_value = true;
      if (fmode == 2) fcfg.fail_data_kv_get = true;
      auto faulty_raw = std::make_shared<FaultInjectingRawEngine>(raw_engine_, &fcfg);
      auto fst = run_gc(faulty_raw, mono_engine_, kTestRegionId, 24040, 1);
      EXPECT_FALSE(fst.ok()) << "fmode=" << fmode;
    }

    // Run GC with batch size = 1: cleans resolved orphan lock under latch, reclaims old version safely.
    auto gc_st = run_gc(raw_engine_, mono_engine_, kTestRegionId, 24040, 1);
    ASSERT_TRUE(gc_st.ok()) << gc_st.error_str();

    auto after_dump = ServiceTxnDump(k_a, end_a);
    EXPECT_EQ(after_dump.write_keys_size(), 1);
    EXPECT_EQ(after_dump.data_keys_size(), 1);
    EXPECT_EQ(after_dump.lock_keys_size(), 0);

    // Export actual post-GC Write, Data, Lock CFs into SSTs and verify LoadSnapshotDingo succeeds!
    std::vector<pb::common::KeyValue> w_kvs, d_kvs, l_kvs;
    const auto enc_range = mvcc::Codec::EncodeRange(reg_range);
    ASSERT_TRUE(
        raw_engine_->Reader()->KvScan(Constant::kTxnWriteCF, enc_range.start_key(), enc_range.end_key(), w_kvs).ok());
    ASSERT_TRUE(
        raw_engine_->Reader()->KvScan(Constant::kTxnDataCF, enc_range.start_key(), enc_range.end_key(), d_kvs).ok());
    ASSERT_TRUE(
        raw_engine_->Reader()->KvScan(Constant::kTxnLockCF, enc_range.start_key(), enc_range.end_key(), l_kvs).ok());

    const int64_t cur_epoch = region_->Epoch().version();
    auto snap_res = RunSnapshotLoadWithExplicitPrepStatus(test_root_path_ + "/r4_p01_exp_a_snap", raw_engine_, region_,
                                                          cur_epoch + 1, reg_range, 24001, w_kvs, d_kvs, l_kvs);
    ASSERT_TRUE(snap_res.prep_ok && snap_res.loader_called) << snap_res.prep_err;
    EXPECT_TRUE(snap_res.load_ok);
    EXPECT_EQ(region_->Epoch().version(), cur_epoch + 1);

    auto scan = ServiceTxnScan(k_a, end_a, 24050);
    ASSERT_EQ(scan.error().errcode(), pb::error::OK);
    ASSERT_EQ(scan.kvs_size(), 1);
    EXPECT_EQ(scan.kvs(0).value(), val_new);

    // Repeat GC is idempotent.
    ASSERT_TRUE(run_gc(raw_engine_, mono_engine_, kTestRegionId, 24040, 1).ok());
    EXPECT_EQ(ServiceTxnScan(k_a, end_a, 24050).kvs_size(), 1);
  }

  // --- Experiment B: Rollback record coexisting with prewritten orphan lock + data ---
  {
    const std::string k_b = MakeUserKey("r4_p01_exp_b");
    const std::string end_b = MakeUserKey("r4_p01_exp_b_z");
    const std::string val_b(512, 'R');

    ServicePrewrite(k_b, {{k_b, val_b}}, 24100, kUnexpiredLockTtlMs, false, 0);
    {
      pb::store::WriteInfo rb_wi;
      rb_wi.set_start_ts(24100);
      rb_wi.set_op(pb::store::Op::Rollback);
      pb::common::KeyValue rb_kv;
      rb_kv.set_key(mvcc::Codec::EncodeKey(k_b, 24100));
      rb_kv.set_value(rb_wi.SerializeAsString());
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, rb_kv).ok());
    }

    auto try_late_commit = [&]() {
      pb::store::TxnCommitRequest creq;
      pb::store::TxnCommitResponse cresp;
      *creq.mutable_context() = MakeContext();
      creq.set_start_ts(24100);
      creq.set_commit_ts(24170);
      creq.add_keys(k_b);
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, creq,
                           cresp);
      return cresp;
    };

    // Before GC: Commit returns SelfRolledBack.
    auto c1 = try_late_commit();
    EXPECT_EQ(c1.error().errcode(), pb::error::OK);
    EXPECT_TRUE(c1.txn_result().has_write_conflict());
    EXPECT_EQ(c1.txn_result().write_conflict().reason(),
              pb::store::WriteConflict_Reason::WriteConflict_Reason_SelfRolledBack);

    // If orphan-lock cleanup write fails (1st write call), Rollback@24100 MUST NOT be deleted!
    auto faulty_write = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);
    faulty_write->SetFailOnWriteCall(1);
    auto gc_fail = run_gc(raw_engine_, faulty_write, kTestRegionId, 24140, 1);
    EXPECT_FALSE(gc_fail.ok());
    auto c_after_fail = try_late_commit();
    EXPECT_TRUE(c_after_fail.txn_result().has_write_conflict());
    EXPECT_EQ(ServiceTxnScan(k_b, end_b, 24180).kvs_size(), 0);

    // If region latch context is unavailable (unregistered region_id), GC preserves Rollback@24100 while lock exists!
    ASSERT_TRUE(run_gc(raw_engine_, mono_engine_, /*unregistered=*/999991, 24140, 1).ok());
    EXPECT_EQ(ServiceTxnDump(k_b, end_b).write_keys_size(), 1);
    auto c_unreg = try_late_commit();
    EXPECT_TRUE(c_unreg.txn_result().has_write_conflict());

    // Normal GC on kTestRegionId: cleans orphan Lock+Data under latch first, then reclaims Rollback@24100.
    ASSERT_TRUE(run_gc(raw_engine_, mono_engine_, kTestRegionId, 24140, 1).ok());
    auto dump_after = ServiceTxnDump(k_b, end_b);
    EXPECT_EQ(dump_after.write_keys_size(), 0);
    EXPECT_EQ(dump_after.data_keys_size(), 0);
    EXPECT_EQ(dump_after.lock_keys_size(), 0);

    // Late Commit retry CANNOT resurrect or write Put@24170!
    auto c_after_gc = try_late_commit();
    EXPECT_EQ(c_after_gc.error().errcode(), pb::error::OK);
    EXPECT_TRUE(c_after_gc.txn_result().has_txn_not_found());
    EXPECT_EQ(ServiceTxnDump(k_b, end_b).write_keys_size(), 0);
    EXPECT_EQ(ServiceTxnScan(k_b, end_b, 24180).kvs_size(), 0);
  }

  // --- Delete masking older lock-protected Put when lock cannot be cleaned (unregistered region fallback) ---
  {
    const std::string k_d = MakeUserKey("r4_p01_del_mask");
    const std::string end_d = MakeUserKey("r4_p01_del_mask_z");
    const std::string val_d(512, 'D');

    ServicePrewrite(k_d, {{k_d, val_d}}, 24200, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_d}, 24200, 24210);
    {
      pb::store::TxnPrewriteRequest preq;
      pb::store::TxnPrewriteResponse presp;
      *preq.mutable_context() = MakeContext();
      preq.set_primary_lock(k_d);
      preq.set_start_ts(24220);
      preq.set_lock_ttl(kUnexpiredLockTtlMs);
      preq.set_txn_size(1);
      auto *m = preq.add_mutations();
      m->set_op(pb::store::Op::Delete);
      m->set_key(k_d);
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); },
                           preq, presp);
      ASSERT_EQ(presp.error().errcode(), pb::error::OK);
      ServiceCommit({k_d}, 24220, 24230);
    }
    InjectOrphanLock(k_d, k_d, 24200, 100, pb::store::Op::Put, "");

    // Fallback without region latch: retains Put@24210 + Data@24200 AND retains shadowing Delete@24230!
    ASSERT_TRUE(run_gc(raw_engine_, mono_engine_, /*unregistered=*/999992, 24240, 1).ok());
    {
      auto fb_dump = ServiceTxnDump(k_d, end_d);
      ASSERT_EQ(fb_dump.write_keys_size(), 2);
      EXPECT_EQ(fb_dump.write_keys(0).commit_ts(), 24230);
      EXPECT_EQ(fb_dump.write_values(0).write_info().op(), pb::store::Op::Delete);
      EXPECT_EQ(fb_dump.write_keys(1).commit_ts(), 24210);
      EXPECT_EQ(fb_dump.write_values(1).write_info().op(), pb::store::Op::Put);
      ASSERT_EQ(fb_dump.data_keys_size(), 1);
      EXPECT_EQ(fb_dump.data_keys(0).start_ts(), 24200);
      ASSERT_EQ(fb_dump.lock_keys_size(), 1);
      EXPECT_EQ(fb_dump.lock_values(0).lock_info().lock_ts(), 24200);

      // Bypass orphan lock 24200 via resolved_locks so Scan genuinely tests Delete@24230 masking Put@24210
      // rather than passing 0 rows due to ETXN_LOCK_CONFLICT!
      auto masked_scan = ServiceTxnScan(k_d, end_d, 24250, /*resolved_locks=*/{24200});
      EXPECT_EQ(masked_scan.error().errcode(), pb::error::OK);
      EXPECT_FALSE(masked_scan.has_txn_result() && masked_scan.txn_result().has_locked());
      EXPECT_EQ(masked_scan.kvs_size(), 0);

      // Negative control (Round 5 P2-2): temporarily remove Delete@24230 and verify the exact same Scan with
      // resolved_locks={24200} now sees Put@24210 (1 row == val_d), proving Delete@24230 was doing the masking!
      const std::string del_wkey = mvcc::Codec::EncodeKey(k_d, 24230);
      std::string saved_del_wval;
      ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnWriteCF, del_wkey, saved_del_wval).ok());
      ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnWriteCF, del_wkey).ok());
      auto unmasked_scan = ServiceTxnScan(k_d, end_d, 24250, /*resolved_locks=*/{24200});
      EXPECT_EQ(unmasked_scan.error().errcode(), pb::error::OK);
      EXPECT_FALSE(unmasked_scan.has_txn_result() && unmasked_scan.txn_result().has_locked());
      ASSERT_EQ(unmasked_scan.kvs_size(), 1);
      EXPECT_EQ(unmasked_scan.kvs(0).value(), val_d);

      // Restore Delete@24230 before running normal registered-region GC.
      pb::common::KeyValue restore_del_kv;
      restore_del_kv.set_key(del_wkey);
      restore_del_kv.set_value(saved_del_wval);
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, restore_del_kv).ok());
    }

    // Normal GC with region latch: cleans orphan lock and reclaims both Put@24210 and Delete@24230 cleanly!
    ASSERT_TRUE(run_gc(raw_engine_, mono_engine_, kTestRegionId, 24240, 1).ok());
    auto d_dump = ServiceTxnDump(k_d, end_d);
    EXPECT_EQ(d_dump.write_keys_size(), 0);
    EXPECT_EQ(d_dump.data_keys_size(), 0);
    EXPECT_EQ(d_dump.lock_keys_size(), 0);
    EXPECT_EQ(ServiceTxnScan(k_d, end_d, 24250).kvs_size(), 0);
  }

  // --- Cross-key protection: primary A rolled back (Lock(A) gone), secondary B still locked -> GC retains A's Rollback ---
  {
    const std::string k_pa = MakeUserKey("r4_p01_pk_a");
    const std::string k_sb = MakeUserKey("r4_p01_pk_b");
    const std::string end_pk = MakeUserKey("r4_p01_pk_z");
    const std::string val_pk(512, 'K');

    ServicePrewrite(k_pa, {{k_pa, val_pk}, {k_sb, val_pk}}, 24300, /*lock_ttl=*/1, false, 0);
    {
      pb::store::TxnCheckTxnStatusRequest chk_req;
      pb::store::TxnCheckTxnStatusResponse chk_resp;
      *chk_req.mutable_context() = MakeContext();
      chk_req.set_primary_key(k_pa);
      chk_req.set_lock_ts(24300);
      chk_req.set_caller_start_ts(24310);
      chk_req.set_current_ts(24310 + (1000LL << 18));
      CallStoreServiceSync(
          [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckTxnStatus(c, rq, rp, d); }, chk_req,
          chk_resp);
      ASSERT_EQ(chk_resp.action(), pb::store::Action::TTLExpireRollback);
    }

    // GC at safe_point_ts = 24340: because secondary B still holds Lock(B, primary=A, S=24300),
    // primary A's Rollback@24300 MUST be preserved so late TxnCommit([B], S=24300, C=24370) is still rejected!
    ASSERT_TRUE(run_gc(raw_engine_, mono_engine_, kTestRegionId, 24340, 1).ok());
    EXPECT_EQ(ServiceTxnDump(k_pa, end_pk).write_keys_size(), 1);
    EXPECT_EQ(ServiceTxnDump(k_pa, end_pk).lock_keys_size(), 1);

    pb::store::TxnCommitRequest creq;
    pb::store::TxnCommitResponse cresp;
    *creq.mutable_context() = MakeContext();
    creq.set_start_ts(24300);
    creq.set_commit_ts(24370);
    creq.add_keys(k_sb);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, creq,
                         cresp);
    EXPECT_TRUE(cresp.txn_result().has_write_conflict());
    EXPECT_EQ(cresp.txn_result().write_conflict().reason(),
              pb::store::WriteConflict_Reason::WriteConflict_Reason_SelfRolledBack);

    // Once secondary B is resolved (rolled back), subsequent GC reclaims all Rollback records cleanly.
    pb::store::TxnResolveLockRequest rreq;
    pb::store::TxnResolveLockResponse rresp;
    *rreq.mutable_context() = MakeContext();
    rreq.set_start_ts(24300);
    rreq.set_commit_ts(0);
    rreq.add_keys(k_sb);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         rreq, rresp);
    ASSERT_EQ(rresp.error().errcode(), pb::error::OK);
    ASSERT_TRUE(run_gc(raw_engine_, mono_engine_, kTestRegionId, 24340, 1).ok());
    auto pk_dump = ServiceTxnDump(k_pa, end_pk);
    EXPECT_EQ(pk_dump.write_keys_size(), 0);
    EXPECT_EQ(pk_dump.data_keys_size(), 0);
    EXPECT_EQ(pk_dump.lock_keys_size(), 0);
  }
}

// Round 4 P1-1: If a secondary lock pointing to in-region primary A appears while a request on [B] is waiting
// on B's latch, post-latch re-verification must release and re-acquire {A, B} so the request waits until A's
// latch is released and observes A's latest resolution, with zero partial writes or latch leaks on read errors.
TEST_F(TxnOrphanLockBugTest, PostLatchPrimaryReverificationProtectsConcurrentPrewriteInResolveRollbackAndCommit) {
  DEFER(ServiceHelper::SetLatchBeforeFirstAcquireHookForTest(nullptr));

  auto run_race_case = [&](int mode, const std::string &tag, int64_t start_ts, int64_t true_commit_ts,
                           int64_t bad_commit_ts) {
    const std::string k_a = MakeUserKey("r4_p11_" + tag + "_a");
    const std::string k_b = MakeUserKey("r4_p11_" + tag + "_b");
    const std::string end_k = MakeUserKey("r4_p11_" + tag + "_z");
    const std::string val_a(512, 'A');
    const std::string val_b(512, 'B');

    // Prewrite ONLY primary A first; B has NO lock when the worker runs its pre-latch read.
    ServicePrewrite(k_a, {{k_a, val_a}}, start_ts, kUnexpiredLockTtlMs, false, 0);

    LatchContext latch_a(region_, {k_a});
    LatchContext latch_b(region_, {k_b});
    ServiceHelper::LatchesAcquire(latch_a, true);
    bool a_held = true;
    DEFER(if (a_held) ServiceHelper::LatchesRelease(latch_a));
    ServiceHelper::LatchesAcquire(latch_b, true);
    bool b_held = true;
    DEFER(if (b_held) ServiceHelper::LatchesRelease(latch_b));

    std::promise<void> preread_done_promise;
    auto preread_done_future = preread_done_promise.get_future();
    std::promise<void> allow_acquire_promise;
    auto allow_acquire_shared = allow_acquire_promise.get_future().share();
    std::atomic<bool> allow_acquire_set{false};
    std::atomic<bool> hook_used{false};
    std::promise<void> blocked_on_a_promise;
    auto blocked_on_a_future = blocked_on_a_promise.get_future();
    std::atomic<bool> blocked_on_a_notified{false};

    ServiceHelper::SetLatchBeforeFirstAcquireHookForTest([&]() {
      if (!hook_used.exchange(true)) {
        preread_done_promise.set_value();
        allow_acquire_shared.wait();
      }
    });
    ServiceHelper::SetLatchOnBlockedHookForTest([&](const std::vector<std::string> &blocked_keys) {
      if (std::find(blocked_keys.begin(), blocked_keys.end(), k_a) != blocked_keys.end() &&
          !blocked_on_a_notified.exchange(true)) {
        blocked_on_a_promise.set_value();
      }
    });

    std::atomic<bool> worker_done{false};
    pb::error::Errno worker_err = pb::error::OK;
    std::thread worker([&]() {
      if (mode == 0) {
        pb::store::TxnResolveLockRequest req;
        pb::store::TxnResolveLockResponse resp;
        *req.mutable_context() = MakeContext();
        req.set_start_ts(start_ts);
        req.set_commit_ts(bad_commit_ts);
        req.add_keys(k_b);
        CallStoreServiceSync(
            [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); }, req, resp);
        worker_err = resp.error().errcode();
      } else if (mode == 1) {
        pb::store::TxnBatchRollbackRequest req;
        pb::store::TxnBatchRollbackResponse resp;
        *req.mutable_context() = MakeContext();
        req.set_start_ts(start_ts);
        req.add_keys(k_b);
        CallStoreServiceSync(
            [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnBatchRollback(c, rq, rp, d); }, req, resp);
        worker_err = resp.error().errcode();
      } else {
        pb::store::TxnCommitRequest req;
        pb::store::TxnCommitResponse resp;
        *req.mutable_context() = MakeContext();
        req.set_start_ts(start_ts);
        req.set_commit_ts(bad_commit_ts);
        req.add_keys(k_b);
        CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); },
                             req, resp);
        worker_err = resp.error().errcode();
      }
      worker_done.store(true);
    });
    DEFER({
      ServiceHelper::SetLatchBeforeFirstAcquireHookForTest(nullptr);
      ServiceHelper::SetLatchOnBlockedHookForTest(nullptr);
      if (!allow_acquire_set.exchange(true)) {
        allow_acquire_promise.set_value();
      }
      if (b_held) {
        ServiceHelper::LatchesRelease(latch_b);
        b_held = false;
      }
      if (a_held) {
        ServiceHelper::LatchesRelease(latch_a);
        a_held = false;
      }
      if (worker.joinable()) {
        worker.join();
      }
    });

    // 1. Deterministic sync point: worker has completed pre-read (when B had no lock) and is about to acquire {B}.
    ASSERT_EQ(preread_done_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    ServiceHelper::SetLatchBeforeFirstAcquireHookForTest(nullptr);

    // 2. While holding B's latch, write B's secondary lock pointing to primary A + B's non-inline data.
    {
      pb::common::KeyValue dkv;
      dkv.set_key(mvcc::Codec::EncodeKey(k_b, start_ts));
      dkv.set_value(val_b);
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnDataCF, dkv).ok());

      pb::store::LockInfo li_b;
      li_b.set_primary_lock(k_a);
      li_b.set_key(k_b);
      li_b.set_lock_ts(start_ts);
      li_b.set_lock_ttl(kUnexpiredLockTtlMs);
      li_b.set_txn_size(2);
      li_b.set_lock_type(pb::store::Op::Put);
      pb::common::KeyValue lkv;
      lkv.set_key(mvcc::Codec::EncodeKey(k_b, Constant::kLockVer));
      lkv.set_value(li_b.SerializeAsString());
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, lkv).ok());
    }

    // 3. Let worker enter LatchesAcquire({B}), then release ONLY B while STILL holding A, and wait deterministically
    //    until worker expands its latch set to {A, B} and blocks on A's latch!
    if (!allow_acquire_set.exchange(true)) {
      allow_acquire_promise.set_value();
    }
    ServiceHelper::LatchesRelease(latch_b);
    b_held = false;

    ASSERT_EQ(blocked_on_a_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    ServiceHelper::SetLatchOnBlockedHookForTest(nullptr);
    EXPECT_FALSE(worker_done.load()) << "mode=" << mode;

    // 4. While STILL holding A's latch, commit A at true_commit_ts, then release A's latch!
    {
      pb::store::WriteInfo wi_a;
      wi_a.set_start_ts(start_ts);
      wi_a.set_op(pb::store::Op::Put);
      pb::common::KeyValue wkv_a;
      wkv_a.set_key(mvcc::Codec::EncodeKey(k_a, true_commit_ts));
      wkv_a.set_value(wi_a.SerializeAsString());
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, wkv_a).ok());
      ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(k_a, Constant::kLockVer)).ok());
    }
    ServiceHelper::LatchesRelease(latch_a);
    a_held = false;

    worker.join();

    // Because worker waited for A's latch and took its snapshot after A committed at true_commit_ts,
    // the conflicting timestamp / rollback MUST be rejected without altering B!
    EXPECT_EQ(worker_err, pb::error::EILLEGAL_PARAMTETERS) << "mode=" << mode;
    auto dump = ServiceTxnDump(k_a, end_k);
    EXPECT_EQ(dump.lock_keys_size(), 1) << "mode=" << mode;
    EXPECT_EQ(dump.write_keys_size(), 1) << "mode=" << mode;
    EXPECT_EQ(dump.data_keys_size(), 2) << "mode=" << mode;

    // Retrying with true_commit_ts commits B cleanly!
    ServiceCommit({k_b}, start_ts, true_commit_ts);
    auto scan = ServiceTxnScan(k_a, end_k, true_commit_ts + 5);
    ASSERT_EQ(scan.kvs_size(), 2);
  };

  run_race_case(0, "resolve", 25000, 25020, 25030);
  run_race_case(1, "rollback", 25100, 25120, 0);
  run_race_case(2, "commit", 25200, 25220, 25230);

  // Fault injection on snapshot creation, lock read, and lock parse during BOTH pre-latch and post-latch phases
  // of AcquireLatchesWithInRegionPrimaries (Round 5 P2-3): must return error and never leak held latches!
  const std::string fk_a = MakeUserKey("r4_p11_fault_a");
  const std::string fk_b = MakeUserKey("r4_p11_fault_b");
  for (bool post_latch_phase : {false, true}) {
    for (int fmode = 0; fmode < 3; ++fmode) {
      ReadFaultConfig fcfg;
      auto apply_fault = [&]() {
        if (fmode == 0) fcfg.fail_lock_kv_get = true;
        if (fmode == 1) fcfg.corrupt_lock_kv_get = true;
        if (fmode == 2) fcfg.fail_get_snapshot = true;
      };
      if (!post_latch_phase) {
        apply_fault();
        ServiceHelper::SetLatchBeforeFirstAcquireHookForTest(nullptr);
      } else {
        ServiceHelper::SetLatchBeforeFirstAcquireHookForTest([&]() { apply_fault(); });
      }

      auto faulty_raw = std::make_shared<FaultInjectingRawEngine>(raw_engine_, &fcfg);
      std::unique_ptr<LatchContext> held;
      auto st = ServiceHelper::AcquireLatchesWithInRegionPrimaries(faulty_raw, region_, {fk_a, fk_b}, held);
      ServiceHelper::SetLatchBeforeFirstAcquireHookForTest(nullptr);
      EXPECT_FALSE(st.ok()) << "post_latch=" << post_latch_phase << " fmode=" << fmode;
      EXPECT_EQ(st.error_code(), pb::error::EINTERNAL) << "post_latch=" << post_latch_phase << " fmode=" << fmode;
      EXPECT_EQ(held, nullptr) << "post_latch=" << post_latch_phase << " fmode=" << fmode;

      // Verify latches were NOT leaked by acquiring and releasing them immediately.
      LatchContext probe(region_, {fk_a, fk_b});
      ServiceHelper::LatchesAcquire(probe, true);
      ServiceHelper::LatchesRelease(probe);
    }
  }
}

// Round 4 P1-2: Ordinary TxnCommit passing secondary-only [B] (or [A, B] / [B, A]) must reject conflicting
// commit_ts, primary rollback, and pushed primary min_commit_ts without modifying B, while allowing retry at
// primary's true commit_ts so snapshots in between never see fractured transactions.
TEST_F(TxnOrphanLockBugTest, SecondaryOnlyTxnCommitEnforcesInRegionPrimaryResolutionAndTimestamp) {
  const std::string k_a = MakeUserKey("r4_p12_a");
  const std::string k_b = MakeUserKey("r4_p12_b");
  const std::string end_k = MakeUserKey("r4_p12_z");
  const std::string val_a(512, 'A');
  const std::string val_b(512, 'B');

  auto call_commit = [&](const std::vector<std::string> &keys, int64_t s_ts, int64_t c_ts) {
    pb::store::TxnCommitRequest req;
    pb::store::TxnCommitResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(s_ts);
    req.set_commit_ts(c_ts);
    for (const auto &k : keys) req.add_keys(k);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, req,
                         resp);
    return resp;
  };

  // 1. Primary A committed at 26020; conflicting commit_ts=26030 on [B], [A, B], and [B, A] all rejected!
  ServicePrewrite(k_a, {{k_a, val_a}, {k_b, val_b}}, 26000, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_a}, 26000, 26020);

  for (const auto &bad_keys :
       std::vector<std::vector<std::string>>{{k_b}, {k_a, k_b}, {k_b, k_a}}) {
    auto bad_resp = call_commit(bad_keys, 26000, 26030);
    EXPECT_EQ(bad_resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    auto dump = ServiceTxnDump(k_a, end_k);
    EXPECT_EQ(dump.lock_keys_size(), 1);
    EXPECT_EQ(dump.data_keys_size(), 2);
    EXPECT_EQ(dump.write_keys_size(), 1);
  }

  // Retry [B] with matching commit_ts=26020 succeeds, and snapshot 26025 sees BOTH A and B!
  auto ok_b = call_commit({k_b}, 26000, 26020);
  ASSERT_EQ(ok_b.error().errcode(), pb::error::OK);
  auto scan_mid = ServiceTxnScan(k_a, end_k, 26025);
  ASSERT_EQ(scan_mid.error().errcode(), pb::error::OK);
  ASSERT_EQ(scan_mid.kvs_size(), 2);
  EXPECT_EQ(scan_mid.kvs(0).key(), k_a);
  EXPECT_EQ(scan_mid.kvs(1).key(), k_b);

  // Idempotent retries at 26020 succeed.
  EXPECT_EQ(call_commit({k_a, k_b}, 26000, 26020).error().errcode(), pb::error::OK);
  EXPECT_EQ(call_commit({k_b, k_a}, 26000, 26020).error().errcode(), pb::error::OK);

  // 2. Primary A rolled back -> secondary-only TxnCommit([B]) returns SelfRolledBack without writing Put!
  const std::string r_a = MakeUserKey("r4_p12_rb_a");
  const std::string r_b = MakeUserKey("r4_p12_rb_b");
  const std::string r_end = MakeUserKey("r4_p12_rb_z");
  ServicePrewrite(r_a, {{r_a, val_a}, {r_b, val_b}}, 26100, /*lock_ttl=*/1, false, 0);
  {
    pb::store::TxnCheckTxnStatusRequest chk_req;
    pb::store::TxnCheckTxnStatusResponse chk_resp;
    *chk_req.mutable_context() = MakeContext();
    chk_req.set_primary_key(r_a);
    chk_req.set_lock_ts(26100);
    chk_req.set_caller_start_ts(26150);
    chk_req.set_current_ts(26150 + (1000LL << 18));
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckTxnStatus(c, rq, rp, d); }, chk_req,
        chk_resp);
    ASSERT_EQ(chk_resp.error().errcode(), pb::error::OK);
    ASSERT_EQ(chk_resp.action(), pb::store::Action::TTLExpireRollback);
  }
  auto rb_commit = call_commit({r_b}, 26100, 26160);
  EXPECT_EQ(rb_commit.error().errcode(), pb::error::OK);
  EXPECT_TRUE(rb_commit.txn_result().has_write_conflict());
  EXPECT_EQ(rb_commit.txn_result().write_conflict().reason(),
            pb::store::WriteConflict_Reason::WriteConflict_Reason_SelfRolledBack);
  EXPECT_EQ(ServiceTxnScan(r_a, r_end, 26200).kvs_size(), 0);
}

// Round 4 P1-3: Physical lock_cf key must match EncodeKey(LockInfo.key(), kLockVer) in snapshot SST validation
// as well as runtime GetLockInfo / ScanLockInfo / TxnScan, while permitting legitimate secondary locks
// (physical key = B, LockInfo.key = B, LockInfo.primary_lock = A).
TEST_F(TxnOrphanLockBugTest, PhysicalLockKeyMismatchRejectedInSnapshotAndRuntimePaths) {
  const std::string k_live = MakeUserKey("r4_p13_live");
  const std::string k_a = MakeUserKey("r4_p13_a");
  const std::string k_b = MakeUserKey("r4_p13_b");
  const std::string end_ab = MakeUserKey("r4_p13_c");
  const std::string end_k = MakeUserKey("r4_p13_z");
  const std::string val_live(512, 'L');
  const std::string val_512(512, 'V');

  ServicePrewrite(k_live, {{k_live, val_live}}, 27000, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_live}, 27000, 27010);

  const auto orig_range = region_->Range(false);
  const int64_t orig_epoch = region_->Epoch().version();

  // 1. Snapshot with physical lock key EncodeKey(A, kLockVer) but LockInfo{key=B, primary=B} -> rejected!
  {
    pb::store::LockInfo bad_li;
    bad_li.set_primary_lock(k_b);
    bad_li.set_key(k_b);
    bad_li.set_lock_ts(27100);
    bad_li.set_lock_ttl(kUnexpiredLockTtlMs);
    bad_li.set_lock_type(pb::store::Op::Put);
    pb::common::KeyValue bad_lkv;
    bad_lkv.set_key(mvcc::Codec::EncodeKey(k_a, Constant::kLockVer));
    bad_lkv.set_value(bad_li.SerializeAsString());

    pb::common::KeyValue dkv_b;
    dkv_b.set_key(mvcc::Codec::EncodeKey(k_b, 27100));
    dkv_b.set_value(val_512);

    auto res = RunSnapshotLoadWithExplicitPrepStatus(test_root_path_ + "/r4_p13_bad_snap", raw_engine_, region_,
                                                     orig_epoch + 1, orig_range, 27001, {}, {dkv_b}, {bad_lkv});
    ASSERT_TRUE(res.prep_ok && res.loader_called) << res.prep_err;
    EXPECT_FALSE(res.load_ok);
    EXPECT_EQ(region_->Epoch().version(), orig_epoch);
    ASSERT_EQ(ServiceTxnScan(k_live, end_k, 27050).kvs_size(), 1);
  }

  // 2. Runtime protection if an anomalous mismatched lock already exists in RocksDB:
  //    Commit(A), ResolveLock(A), BatchResolveLock, BatchRollback(A), BatchGet(A), Scan([A, end)) all return EINTERNAL
  //    and NEVER write B or clear A/B!
  {
    pb::store::LockInfo bad_li;
    bad_li.set_primary_lock(k_b);
    bad_li.set_key(k_b);
    bad_li.set_lock_ts(27200);
    bad_li.set_lock_ttl(kUnexpiredLockTtlMs);
    bad_li.set_lock_type(pb::store::Op::Put);
    pb::common::KeyValue bad_lkv;
    bad_lkv.set_key(mvcc::Codec::EncodeKey(k_a, Constant::kLockVer));
    bad_lkv.set_value(bad_li.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, bad_lkv).ok());

    pb::common::KeyValue dkv_b;
    dkv_b.set_key(mvcc::Codec::EncodeKey(k_b, 27200));
    dkv_b.set_value(val_512);
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnDataCF, dkv_b).ok());

    pb::store::TxnCommitRequest creq;
    pb::store::TxnCommitResponse cresp;
    *creq.mutable_context() = MakeContext();
    creq.set_start_ts(27200);
    creq.set_commit_ts(27220);
    creq.add_keys(k_a);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, creq,
                         cresp);
    EXPECT_EQ(cresp.error().errcode(), pb::error::EINTERNAL);

    pb::store::TxnResolveLockRequest rreq;
    pb::store::TxnResolveLockResponse rresp;
    *rreq.mutable_context() = MakeContext();
    rreq.set_start_ts(27200);
    rreq.set_commit_ts(27220);
    rreq.add_keys(k_a);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         rreq, rresp);
    EXPECT_EQ(rresp.error().errcode(), pb::error::EINTERNAL);

    pb::store::TxnResolveLockRequest breq;
    pb::store::TxnResolveLockResponse bresp;
    *breq.mutable_context() = MakeContext();
    auto *ti = breq.add_txn_infos();
    ti->set_start_ts(27200);
    ti->set_commit_ts(27220);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         breq, bresp);
    EXPECT_EQ(bresp.error().errcode(), pb::error::EINTERNAL);

    EXPECT_EQ(ServiceTxnBatchGet({k_a}, 27250).error().errcode(), pb::error::EINTERNAL);
    EXPECT_EQ(ServiceTxnScan(k_a, end_ab, 27250).error().errcode(), pb::error::EINTERNAL);

    // Verify B has 0 write records and physical lock on A is untouched!
    auto dump_ab = ServiceTxnDump(k_a, end_ab);
    EXPECT_EQ(dump_ab.write_keys_size(), 0);
    EXPECT_EQ(dump_ab.lock_keys_size(), 1);

    // Clean up injected anomalous lock before positive snapshot check.
    ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(k_a, Constant::kLockVer)).ok());
    ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnDataCF, mvcc::Codec::EncodeKey(k_b, 27200)).ok());
  }

  // 3. Positive control: valid secondary lock SST (physical key = B, LockInfo.key = B, primary_lock = A) -> accepted!
  {
    pb::store::LockInfo li_a;
    li_a.set_primary_lock(k_a);
    li_a.set_key(k_a);
    li_a.set_lock_ts(27300);
    li_a.set_lock_ttl(kUnexpiredLockTtlMs);
    li_a.set_lock_type(pb::store::Op::Put);
    pb::common::KeyValue lkv_a;
    lkv_a.set_key(mvcc::Codec::EncodeKey(k_a, Constant::kLockVer));
    lkv_a.set_value(li_a.SerializeAsString());

    pb::store::LockInfo li_b;
    li_b.set_primary_lock(k_a);
    li_b.set_key(k_b);
    li_b.set_lock_ts(27300);
    li_b.set_lock_ttl(kUnexpiredLockTtlMs);
    li_b.set_lock_type(pb::store::Op::Put);
    pb::common::KeyValue lkv_b;
    lkv_b.set_key(mvcc::Codec::EncodeKey(k_b, Constant::kLockVer));
    lkv_b.set_value(li_b.SerializeAsString());

    pb::common::KeyValue dkv_a, dkv_b;
    dkv_a.set_key(mvcc::Codec::EncodeKey(k_a, 27300));
    dkv_a.set_value(val_512);
    dkv_b.set_key(mvcc::Codec::EncodeKey(k_b, 27300));
    dkv_b.set_value(val_512);

    auto ok_res = RunSnapshotLoadWithExplicitPrepStatus(test_root_path_ + "/r4_p13_good_snap", raw_engine_, region_,
                                                        orig_epoch + 1, orig_range, 27002, {}, {dkv_a, dkv_b},
                                                        {lkv_a, lkv_b});
    ASSERT_TRUE(ok_res.prep_ok && ok_res.loader_called) << ok_res.prep_err;
    EXPECT_TRUE(ok_res.load_ok);
    EXPECT_EQ(region_->Epoch().version(), orig_epoch + 1);
    ServiceCommit({k_a, k_b}, 27300, 27320);
    EXPECT_EQ(ServiceTxnScan(k_a, end_ab, 27350).kvs_size(), 2);
  }
}

// Round 4 P1-4: BatchResolveLock across many small pages (page_size = 2, 20 locks = 10 pages) validates
// last-page errors (missing Data, min_commit_ts violation, rollback vs committed conflict) in O(1) cross-page
// pre-flight memory without writing Page 1, and resolves all pages cleanly for both commit and rollback.
TEST_F(TxnOrphanLockBugTest, BatchResolveLockMultiPageConstantPreflightMemoryAndLastPageRejection) {
  const std::string val_512(512, 'M');
  constexpr int kNumKeys = 20;

  auto make_keys = [&](const std::string &prefix) {
    std::vector<std::string> ks;
    std::vector<std::pair<std::string, std::string>> kvs;
    for (int i = 0; i < kNumKeys; ++i) {
      char buf[32];
      snprintf(buf, sizeof(buf), "%s_%02d", prefix.c_str(), i);
      ks.push_back(MakeUserKey(buf));
      kvs.emplace_back(ks.back(), val_512);
    }
    return std::make_pair(ks, kvs);
  };

  auto call_batch_resolve = [&](int64_t s_ts, int64_t c_ts) {
    const int64_t saved_page_limit = FLAGS_stream_message_max_limit_size;
    FLAGS_stream_message_max_limit_size = 2;
    DEFER(FLAGS_stream_message_max_limit_size = saved_page_limit);
    pb::store::TxnResolveLockRequest req;
    pb::store::TxnResolveLockResponse resp;
    *req.mutable_context() = MakeContext();
    auto *ti = req.add_txn_infos();
    ti->set_start_ts(s_ts);
    ti->set_commit_ts(c_ts);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         req, resp);
    return resp;
  };

  // 1. 20-key transaction across 10 pages (commit path):
  auto [ks1, kvs1] = make_keys("r4_p14_c");
  const std::string end1 = MakeUserKey("r4_p14_c_zz");
  ServicePrewrite(ks1[0], kvs1, 28000, kUnexpiredLockTtlMs, false, 0);

  // 1a. Delete Data on the LAST key (page 10) -> Page 1 must NOT commit!
  ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnDataCF, mvcc::Codec::EncodeKey(ks1.back(), 28000)).ok());
  auto miss_resp = call_batch_resolve(28000, 28020);
  EXPECT_EQ(miss_resp.error().errcode(), pb::error::EINTERNAL);
  EXPECT_EQ(ServiceTxnDump(ks1.front(), end1).write_keys_size(), 0);
  EXPECT_EQ(ServiceTxnDump(ks1.front(), end1).lock_keys_size(), kNumKeys);

  // Restore Data on last key, then push min_commit_ts=28080 on the LAST key -> Page 1 must NOT commit!
  {
    pb::common::KeyValue dkv;
    dkv.set_key(mvcc::Codec::EncodeKey(ks1.back(), 28000));
    dkv.set_value(val_512);
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnDataCF, dkv).ok());

    pb::store::LockInfo li_last;
    li_last.set_primary_lock(ks1.front());
    li_last.set_key(ks1.back());
    li_last.set_lock_ts(28000);
    li_last.set_lock_ttl(kUnexpiredLockTtlMs);
    li_last.set_txn_size(kNumKeys);
    li_last.set_lock_type(pb::store::Op::Put);
    li_last.set_min_commit_ts(28080);
    pb::common::KeyValue lkv;
    lkv.set_key(mvcc::Codec::EncodeKey(ks1.back(), Constant::kLockVer));
    lkv.set_value(li_last.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, lkv).ok());
  }
  auto min_resp = call_batch_resolve(28000, 28050);
  EXPECT_EQ(min_resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_TRUE(min_resp.txn_result().has_commit_ts_expired());
  EXPECT_EQ(ServiceTxnDump(ks1.front(), end1).write_keys_size(), 0);

  // Commit with valid commit_ts=28090 -> all 10 pages commit cleanly!
  auto ok_c = call_batch_resolve(28000, 28090);
  ASSERT_EQ(ok_c.error().errcode(), pb::error::OK);
  EXPECT_EQ(ServiceTxnDump(ks1.front(), end1).lock_keys_size(), 0);
  EXPECT_EQ(ServiceTxnScan(ks1.front(), end1, 28100).kvs_size(), kNumKeys);

  // 2. 20-key transaction across 10 pages (rollback path, primary on LAST key/page 10):
  auto [ks2, kvs2] = make_keys("r4_p14_r");
  const std::string end2 = MakeUserKey("r4_p14_r_zz");
  ServicePrewrite(ks2.back(), kvs2, 28200, kUnexpiredLockTtlMs, false, 0);

  // If primary on last key (page 10) is already committed + has orphan lock, BatchResolveLock(C=0) rejects before Page 1 rolls back!
  ServiceCommit({ks2.back()}, 28200, 28220);
  InjectOrphanLock(ks2.back(), ks2.back(), 28200, kUnexpiredLockTtlMs, pb::store::Op::Put, "");
  auto bad_rb = call_batch_resolve(28200, 0);
  EXPECT_EQ(bad_rb.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(ServiceTxnDump(ks2.front(), end2).lock_keys_size(), kNumKeys);
  EXPECT_EQ(ServiceTxnDump(ks2.front(), end2).data_keys_size(), kNumKeys);

  // Resolve forward at matching 28220 cleans orphan lock and commits remaining 19 keys; separate 20-key txn rolls back cleanly.
  ASSERT_EQ(call_batch_resolve(28200, 28220).error().errcode(), pb::error::OK);
  EXPECT_EQ(ServiceTxnScan(ks2.front(), end2, 28250).kvs_size(), kNumKeys);

  auto [ks3, kvs3] = make_keys("r4_p14_rb_ok");
  const std::string end3 = MakeUserKey("r4_p14_rb_ok_zz");
  ServicePrewrite(ks3[0], kvs3, 28300, kUnexpiredLockTtlMs, false, 0);
  ASSERT_EQ(call_batch_resolve(28300, 0).error().errcode(), pb::error::OK);
  auto dump3 = ServiceTxnDump(ks3.front(), end3);
  EXPECT_EQ(dump3.lock_keys_size(), 0);
  EXPECT_EQ(dump3.data_keys_size(), 0);
  EXPECT_EQ(dump3.write_keys_size(), kNumKeys);
}

// Round 4 P2-1: Prewrite rejects duplicate keys in the same batch on first execution (all 4 combinations of
// [Put(A), CheckNotExists(A)] order x 1PC/2PC), rejects mutated replay adding CheckNotExists(B) when B already
// existed at <= start_ts, and succeeds on legitimate exact replay even after another txn writes B after start_ts.
TEST_F(TxnOrphanLockBugTest, PrewriteDuplicateKeysAndCheckNotExistsHistoricalReplayConsistency) {
  const std::string val_512(512, 'P');

  auto call_prewrite = [&](const std::string &pk, const std::vector<pb::store::Mutation> &muts, int64_t s_ts,
                           bool one_pc) {
    pb::store::TxnPrewriteRequest req;
    pb::store::TxnPrewriteResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_primary_lock(pk);
    req.set_start_ts(s_ts);
    req.set_lock_ttl(kUnexpiredLockTtlMs);
    req.set_txn_size(muts.size());
    req.set_try_one_pc(one_pc);
    for (const auto &m : muts) *req.add_mutations() = m;
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, req,
                         resp);
    return resp;
  };

  // 1. All 4 combinations of duplicate key [Put(A), CheckNotExists(A)] / [CheckNotExists(A), Put(A)] x 1PC/2PC
  //    must be rejected with EILLEGAL_PARAMTETERS before any write!
  const std::string k_dup = MakeUserKey("r4_p21_dup_a");
  const std::string end_dup = MakeUserKey("r4_p21_dup_z");
  pb::store::Mutation m_put_dup, m_chk_dup;
  m_put_dup.set_op(pb::store::Op::Put);
  m_put_dup.set_key(k_dup);
  m_put_dup.set_value(val_512);
  m_chk_dup.set_op(pb::store::Op::CheckNotExists);
  m_chk_dup.set_key(k_dup);

  int64_t dup_ts = 29000;
  for (bool one_pc : {true, false}) {
    for (bool put_first : {true, false}) {
      std::vector<pb::store::Mutation> muts =
          put_first ? std::vector<pb::store::Mutation>{m_put_dup, m_chk_dup}
                    : std::vector<pb::store::Mutation>{m_chk_dup, m_put_dup};
      auto resp = call_prewrite(k_dup, muts, dup_ts, one_pc);
      EXPECT_EQ(resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
      dup_ts += 10;
    }
  }
  auto dup_dump = ServiceTxnDump(k_dup, end_dup);
  EXPECT_EQ(dup_dump.write_keys_size(), 0);
  EXPECT_EQ(dup_dump.data_keys_size(), 0);
  EXPECT_EQ(dup_dump.lock_keys_size(), 0);

  // 2. B committed at 29100 (< S=29200). S=29200 commits ONLY Put(A) via 1PC -> one_pc_commit_ts = 29201.
  //    Mutated retry at S=29200 adding CheckNotExists(B) MUST be rejected with EILLEGAL_PARAMTETERS!
  const std::string k_a1 = MakeUserKey("r4_p21_mut_a");
  const std::string k_b1 = MakeUserKey("r4_p21_mut_b");
  ServicePrewrite(k_b1, {{k_b1, val_512}}, 29090, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_b1}, 29090, 29100);

  pb::store::Mutation m_put_a1, m_chk_b1;
  m_put_a1.set_op(pb::store::Op::Put);
  m_put_a1.set_key(k_a1);
  m_put_a1.set_value(val_512);
  m_chk_b1.set_op(pb::store::Op::CheckNotExists);
  m_chk_b1.set_key(k_b1);

  auto first_a1 = call_prewrite(k_a1, {m_put_a1}, 29200, /*one_pc=*/true);
  ASSERT_EQ(first_a1.error().errcode(), pb::error::OK);
  ASSERT_GT(first_a1.one_pc_commit_ts(), 29200);

  // Standalone CheckNotExists(B) reports keys_already_exist, and mutated [Put(A), CheckNotExists(B)] is rejected!
  auto only_chk_b1 = call_prewrite(k_b1, {m_chk_b1}, 29200, /*one_pc=*/true);
  EXPECT_EQ(only_chk_b1.keys_already_exist_size(), 1);
  auto mutated_replay = call_prewrite(k_a1, {m_put_a1, m_chk_b1}, 29200, /*one_pc=*/true);
  EXPECT_EQ(mutated_replay.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(mutated_replay.one_pc_commit_ts(), 0);

  // 3. Legitimate exact replay AFTER another transaction writes B2 at commit_ts > start_ts:
  const std::string k_a2 = MakeUserKey("r4_p21_legit_a");
  const std::string k_b2 = MakeUserKey("r4_p21_legit_b");
  pb::store::Mutation m_put_a2, m_chk_b2;
  m_put_a2.set_op(pb::store::Op::Put);
  m_put_a2.set_key(k_a2);
  m_put_a2.set_value(val_512);
  m_chk_b2.set_op(pb::store::Op::CheckNotExists);
  m_chk_b2.set_key(k_b2);

  auto legit_first = call_prewrite(k_a2, {m_put_a2, m_chk_b2}, 29300, /*one_pc=*/true);
  ASSERT_EQ(legit_first.error().errcode(), pb::error::OK);
  const int64_t orig_1pc_ts = legit_first.one_pc_commit_ts();
  ASSERT_GT(orig_1pc_ts, 29300);

  // Another transaction writes and commits B2 at 29320 > 29300.
  ServicePrewrite(k_b2, {{k_b2, val_512}}, 29310, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_b2}, 29310, 29320);

  // Exact replay of [Put(A2), CheckNotExists(B2)] at S=29300 STILL succeeds and returns orig_1pc_ts!
  auto legit_replay = call_prewrite(k_a2, {m_put_a2, m_chk_b2}, 29300, /*one_pc=*/true);
  EXPECT_EQ(legit_replay.error().errcode(), pb::error::OK);
  EXPECT_EQ(legit_replay.keys_already_exist_size(), 0);
  EXPECT_EQ(legit_replay.one_pc_commit_ts(), orig_1pc_ts);
}

// Round 4 P2-2: Snapshot loader and runtime read paths reject empty Data("") referenced by non-inline Put
// (from both Write and Lock SSTs), valid non-empty Data gives identical Scan & BatchGet results, and SST
// preparation failures are cleanly distinguished from loader rejections.
TEST_F(TxnOrphanLockBugTest, SnapshotAndRuntimeRejectEmptyNonInlineDataAndSeparateTestPrepFailure) {
  const std::string k_live = MakeUserKey("r4_p22_live");
  const std::string k_a = MakeUserKey("r4_p22_a");
  const std::string k_b = MakeUserKey("r4_p22_b");
  const std::string end_k = MakeUserKey("r4_p22_z");
  const std::string live_val(512, 'L');
  const std::string good_val(512, 'G');

  ServicePrewrite(k_live, {{k_live, live_val}}, 30000, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_live}, 30000, 30010);

  const auto orig_range = region_->Range(false);
  const int64_t orig_epoch = region_->Epoch().version();

  // 1. Deliberately fail SST preparation (out-of-order keys [k_b, k_a] rejected by rocksdb::SstFileWriter::Put)
  //    -> must report !prep_ok && !loader_called!
  {
    pb::store::WriteInfo wi;
    wi.set_start_ts(30100);
    wi.set_op(pb::store::Op::Put);
    wi.set_short_value("v");
    pb::common::KeyValue w_b, w_a;
    w_b.set_key(mvcc::Codec::EncodeKey(k_b, 30110));
    w_b.set_value(wi.SerializeAsString());
    w_a.set_key(mvcc::Codec::EncodeKey(k_a, 30110));
    w_a.set_value(wi.SerializeAsString());

    auto prep_fail = RunSnapshotLoadWithExplicitPrepStatus(test_root_path_ + "/r4_p22_prep_fail", raw_engine_, region_,
                                                           orig_epoch + 1, orig_range, 30001, {w_b, w_a}, {}, {});
    EXPECT_FALSE(prep_fail.prep_ok);
    EXPECT_FALSE(prep_fail.loader_called);
    EXPECT_FALSE(prep_fail.prep_err.empty());
    EXPECT_EQ(region_->Epoch().version(), orig_epoch);
  }

  // 2. Snapshot Write(A, 30220)=Put(S=30200, non-inline) + Data(A, 30200)="" -> prep succeeds, loader rejects!
  pb::store::WriteInfo wi_a;
  wi_a.set_start_ts(30200);
  wi_a.set_op(pb::store::Op::Put);
  pb::common::KeyValue wkv_a;
  wkv_a.set_key(mvcc::Codec::EncodeKey(k_a, 30220));
  wkv_a.set_value(wi_a.SerializeAsString());

  pb::common::KeyValue empty_dkv_a;
  empty_dkv_a.set_key(mvcc::Codec::EncodeKey(k_a, 30200));
  empty_dkv_a.set_value("");

  {
    auto bad_w = RunSnapshotLoadWithExplicitPrepStatus(test_root_path_ + "/r4_p22_empty_w", raw_engine_, region_,
                                                       orig_epoch + 1, orig_range, 30002, {wkv_a}, {empty_dkv_a}, {});
    ASSERT_TRUE(bad_w.prep_ok && bad_w.loader_called) << bad_w.prep_err;
    EXPECT_FALSE(bad_w.load_ok);
    EXPECT_EQ(region_->Epoch().version(), orig_epoch);
    ASSERT_EQ(ServiceTxnScan(k_live, end_k, 30050).kvs_size(), 1);
  }

  // 3. Snapshot Lock(A, S=30200, non-inline Put) + Data(A, 30200)="" -> prep succeeds, loader rejects!
  {
    pb::store::LockInfo li_a;
    li_a.set_primary_lock(k_a);
    li_a.set_key(k_a);
    li_a.set_lock_ts(30200);
    li_a.set_lock_ttl(kUnexpiredLockTtlMs);
    li_a.set_lock_type(pb::store::Op::Put);
    pb::common::KeyValue lkv_a;
    lkv_a.set_key(mvcc::Codec::EncodeKey(k_a, Constant::kLockVer));
    lkv_a.set_value(li_a.SerializeAsString());

    auto bad_l = RunSnapshotLoadWithExplicitPrepStatus(test_root_path_ + "/r4_p22_empty_l", raw_engine_, region_,
                                                       orig_epoch + 1, orig_range, 30003, {}, {empty_dkv_a}, {lkv_a});
    ASSERT_TRUE(bad_l.prep_ok && bad_l.loader_called) << bad_l.prep_err;
    EXPECT_FALSE(bad_l.load_ok);
    EXPECT_EQ(region_->Epoch().version(), orig_epoch);
    ASSERT_EQ(ServiceTxnScan(k_live, end_k, 30050).kvs_size(), 1);
  }

  // 4. Same snapshot with valid 512-byte Data(A, 30200) -> accepted, and Scan & BatchGet return identical result!
  pb::common::KeyValue good_dkv_a;
  good_dkv_a.set_key(mvcc::Codec::EncodeKey(k_a, 30200));
  good_dkv_a.set_value(good_val);
  {
    auto ok_snap = RunSnapshotLoadWithExplicitPrepStatus(test_root_path_ + "/r4_p22_good", raw_engine_, region_,
                                                         orig_epoch + 1, orig_range, 30004, {wkv_a}, {good_dkv_a}, {});
    ASSERT_TRUE(ok_snap.prep_ok && ok_snap.loader_called) << ok_snap.prep_err;
    EXPECT_TRUE(ok_snap.load_ok);
    EXPECT_EQ(region_->Epoch().version(), orig_epoch + 1);

    auto scan = ServiceTxnScan(k_a, end_k, 30240);
    auto bget = ServiceTxnBatchGet({k_a}, 30240);
    ASSERT_EQ(scan.error().errcode(), pb::error::OK);
    ASSERT_EQ(bget.error().errcode(), pb::error::OK);
    ASSERT_EQ(scan.kvs_size(), 1);
    ASSERT_EQ(bget.kvs_size(), 1);
    EXPECT_EQ(scan.kvs(0).value(), good_val);
    EXPECT_EQ(bget.kvs(0).value(), good_val);
  }

  // 5. Runtime parity if Data(A, 30200) in RocksDB is corrupted to "": BOTH Scan and BatchGet report EINTERNAL!
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnDataCF, empty_dkv_a).ok());
  EXPECT_EQ(ServiceTxnScan(k_a, end_k, 30240).error().errcode(), pb::error::EINTERNAL);
  EXPECT_EQ(ServiceTxnBatchGet({k_a}, 30240).error().errcode(), pb::error::EINTERNAL);
}

// Round 5 P0-1: GC must issue zero new Engine::Write calls once gc_stop is true (at entry, while waiting on a
// key latch, or right after the 1st write enters the engine), must not clean orphan locks whose resolution lies
// above safe_point_ts, and must complete idempotently once gc_stop is cleared and safe_point_ts advances.
TEST_F(TxnOrphanLockBugTest, GcStopAndSafePointHorizonRespectedByOrphanLockCleanup) {
  const std::string val_512(512, 'S');
  auto gc_sp_mgr = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();

  // 1. StoreService::TxnGc when tenant safe point has gc_stop=true: rolled-back orphan lock + Data stay untouched!
  {
    const std::string k_rb = MakeUserKey("r5_p01_rb_a");
    const std::string end_rb = MakeUserKey("r5_p01_rb_z");
    ServicePrewrite(k_rb, {{k_rb, val_512}}, 31000, kUnexpiredLockTtlMs, false, 0);
    pb::store::WriteInfo rb_wi;
    rb_wi.set_start_ts(31000);
    rb_wi.set_op(pb::store::Op::Rollback);
    pb::common::KeyValue rb_kv;
    rb_kv.set_key(mvcc::Codec::EncodeKey(k_rb, 31000));
    rb_kv.set_value(rb_wi.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, rb_kv).ok());

    gc_sp_mgr->SetGcFlagAndSafePointTs({{0, 31040}}, /*gc_stop=*/true);
    auto gc_resp = ServiceTxnGc(31040);
    EXPECT_EQ(gc_resp.error().errcode(), pb::error::OK);
    auto dump = ServiceTxnDump(k_rb, end_rb);
    EXPECT_EQ(dump.lock_keys_size(), 1);
    EXPECT_EQ(dump.data_keys_size(), 1);
    EXPECT_EQ(dump.write_keys_size(), 1);
  }

  // 2. Two committed orphan locks (S=31100, C=31110):
  //    (a) SP=30900 (< 31110) with gc_stop=false -> 0 writes, locks > SP untouched!
  //    (b) SP=31140 with initial gc_stop=true -> 0 writes!
  //    (c) gc_stop flipped to true while waiting on k1's latch -> 0 writes!
  //    (d) gc_stop flipped to true when 1st write enters engine (batch_count=1) -> stops at 1 write (k2 lock remains)!
  //    (e) Resume gc_stop=false at SP=31140 -> idempotently cleans remaining lock, both values readable!
  const std::string k1 = MakeUserKey("r5_p01_c_1");
  const std::string k2 = MakeUserKey("r5_p01_c_2");
  const std::string end_c = MakeUserKey("r5_p01_c_z");
  ServicePrewrite(k1, {{k1, val_512}, {k2, val_512}}, 31100, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k1, k2}, 31100, 31110);
  InjectOrphanLock(k1, k1, 31100, kUnexpiredLockTtlMs, pb::store::Op::Put, "");
  InjectOrphanLock(k2, k1, 31100, kUnexpiredLockTtlMs, pb::store::Op::Put, "");

  auto counting_engine = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);
  auto run_direct_gc = [&](std::shared_ptr<GCSafePoint> sp_obj, int64_t req_sp, int64_t batch_cnt) {
    const int64_t saved_batch = FLAGS_gc_delete_batch_count;
    FLAGS_gc_delete_batch_count = batch_cnt;
    DEFER(FLAGS_gc_delete_batch_count = saved_batch);
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    pb::store::TxnGcResponse resp;
    ctx->SetResponse(&resp);
    return TxnEngineHelper::DoGcCoreTxn(raw_engine_, counting_engine, ctx, pb::common::STORE_REGION, req_sp, sp_obj,
                                        k1, end_c);
  };

  // (a) SP=30900 < S=31100, C=31110 -> 0 writes, both orphan locks untouched!
  {
    counting_engine->SetFailOnWriteCall(0);
    auto sp_900 = std::make_shared<GCSafePoint>();
    sp_900->SetGcFlagAndSafePointTs(0, false, 30900);
    ASSERT_TRUE(run_direct_gc(sp_900, 30900, 1).ok());
    EXPECT_EQ(counting_engine->WriteCallCount(), 0);
    EXPECT_EQ(ServiceTxnDump(k1, end_c).lock_keys_size(), 2);
  }

  // (b) Initial gc_stop=true at SP=31140 -> 0 writes!
  {
    counting_engine->SetFailOnWriteCall(0);
    auto sp_stopped = std::make_shared<GCSafePoint>();
    sp_stopped->SetGcFlagAndSafePointTs(0, true, 31140);
    ASSERT_TRUE(run_direct_gc(sp_stopped, 31140, 1).ok());
    EXPECT_EQ(counting_engine->WriteCallCount(), 0);
    EXPECT_EQ(ServiceTxnDump(k1, end_c).lock_keys_size(), 2);
  }

  // (c) gc_stop becomes true while DoGcCoreTxn is waiting on k1's latch -> 0 writes!
  {
    counting_engine->SetFailOnWriteCall(0);
    auto sp_latch_stop = std::make_shared<GCSafePoint>();
    sp_latch_stop->SetGcFlagAndSafePointTs(0, false, 31140);

    LatchContext hold_k1(region_, {k1});
    ServiceHelper::LatchesAcquire(hold_k1, true);
    bool held = true;

    std::promise<void> gc_blocked_promise;
    auto gc_blocked_future = gc_blocked_promise.get_future();
    std::atomic<bool> gc_blocked_notified{false};
    ServiceHelper::SetLatchOnBlockedHookForTest([&](const std::vector<std::string> &blocked_keys) {
      if (std::find(blocked_keys.begin(), blocked_keys.end(), k1) != blocked_keys.end() &&
          !gc_blocked_notified.exchange(true)) {
        gc_blocked_promise.set_value();
      }
    });

    std::atomic<bool> gc_finished{false};
    butil::Status bg_st;
    std::thread gc_worker([&]() {
      bg_st = run_direct_gc(sp_latch_stop, 31140, 1);
      gc_finished.store(true);
    });
    DEFER({
      ServiceHelper::SetLatchOnBlockedHookForTest(nullptr);
      if (held) {
        ServiceHelper::LatchesRelease(hold_k1);
        held = false;
      }
      if (gc_worker.joinable()) {
        gc_worker.join();
      }
    });

    ASSERT_EQ(gc_blocked_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    ServiceHelper::SetLatchOnBlockedHookForTest(nullptr);
    EXPECT_FALSE(gc_finished.load());
    sp_latch_stop->SetGcStop(true);
    ServiceHelper::LatchesRelease(hold_k1);
    held = false;
    gc_worker.join();

    EXPECT_TRUE(bg_st.ok());
    EXPECT_EQ(counting_engine->WriteCallCount(), 0);
    EXPECT_EQ(ServiceTxnDump(k1, end_c).lock_keys_size(), 2);
  }

  // (d) gc_stop becomes true when 1st cleanup write enters engine -> stops at 1 write, 2nd orphan lock remains!
  {
    counting_engine->SetFailOnWriteCall(0);
    auto sp_mid_stop = std::make_shared<GCSafePoint>();
    sp_mid_stop->SetGcFlagAndSafePointTs(0, false, 31140);
    counting_engine->SetBeforeWriteHook([&](int call_idx) {
      if (call_idx == 1) {
        sp_mid_stop->SetGcStop(true);
      }
    });
    ASSERT_TRUE(run_direct_gc(sp_mid_stop, 31140, 1).ok());
    counting_engine->SetBeforeWriteHook(nullptr);
    EXPECT_EQ(counting_engine->WriteCallCount(), 1);
    EXPECT_EQ(ServiceTxnDump(k1, end_c).lock_keys_size(), 1);
  }

  // (e) Clear gc_stop -> idempotently finishes cleaning remaining orphan locks, committed values intact!
  gc_sp_mgr->SetGcFlagAndSafePointTs({{0, 31140}}, /*gc_stop=*/false);
  ASSERT_EQ(ServiceTxnGc(31140).error().errcode(), pb::error::OK);
  auto final_dump = ServiceTxnDump(k1, end_c);
  EXPECT_EQ(final_dump.lock_keys_size(), 0);
  EXPECT_EQ(final_dump.write_keys_size(), 2);
  EXPECT_EQ(final_dump.data_keys_size(), 2);
  EXPECT_EQ(ServiceTxnScan(k1, end_c, 31150).kvs_size(), 2);
}

// Round 5 P0-2: TxnGc must reject missing tenant safe point and any requested safe_point_ts exceeding the
// confirmed tenant safe_point_ts without deleting versions needed by active snapshots, while permitting
// safe_point_ts <= confirmed tenant safe_point_ts.
TEST_F(TxnOrphanLockBugTest, TxnGcRejectsUnconfirmedOrMissingTenantSafePoint) {
  const std::string k_a = MakeUserKey("r5_p02_a");
  const std::string end_a = MakeUserKey("r5_p02_z");
  const std::string old_val(512, 'O');
  const std::string new_val(512, 'N');

  ServicePrewrite(k_a, {{k_a, old_val}}, 32000, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_a}, 32000, 32010);
  ServicePrewrite(k_a, {{k_a, new_val}}, 32020, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_a}, 32020, 32030);

  auto gc_sp_mgr = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  gc_sp_mgr->ClearAll();

  // 1. Missing tenant safe point -> rejected with EILLEGAL_PARAMTETERS, 0 deletions!
  EXPECT_EQ(ServiceTxnGc(32015).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(ServiceTxnDump(k_a, end_a).write_keys_size(), 2);

  // 2. Register confirmed tenant SP=32015, gc_stop=false:
  //    - TxnGc(32010) (< 32015) and TxnGc(32015) (== 32015) succeed and preserve old_val for Scan@32018.
  //    - Unconfirmed TxnGc(32040) (> 32015) MUST be rejected, and Scan@32018 MUST still read old_val!
  gc_sp_mgr->SetGcFlagAndSafePointTs({{0, 32015}}, /*gc_stop=*/false);
  EXPECT_EQ(ServiceTxnGc(32010).error().errcode(), pb::error::OK);
  EXPECT_EQ(ServiceTxnGc(32015).error().errcode(), pb::error::OK);
  EXPECT_EQ(ServiceTxnGc(32040).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);

  auto dump_mid = ServiceTxnDump(k_a, end_a);
  EXPECT_EQ(dump_mid.write_keys_size(), 2);
  EXPECT_EQ(dump_mid.data_keys_size(), 2);
  auto scan_mid = ServiceTxnScan(k_a, end_a, 32018);
  ASSERT_EQ(scan_mid.error().errcode(), pb::error::OK);
  ASSERT_EQ(scan_mid.kvs_size(), 1);
  EXPECT_EQ(scan_mid.kvs(0).value(), old_val);

  // 3. Stopped state at SP=32040 still performs 0 deletions; once confirmed SP=32040 is active, old version is reclaimed!
  gc_sp_mgr->SetGcFlagAndSafePointTs({{0, 32040}}, /*gc_stop=*/true);
  EXPECT_EQ(ServiceTxnGc(32040).error().errcode(), pb::error::OK);
  EXPECT_EQ(ServiceTxnDump(k_a, end_a).write_keys_size(), 2);

  gc_sp_mgr->SetGcFlagAndSafePointTs({{0, 32040}}, /*gc_stop=*/false);
  EXPECT_EQ(ServiceTxnGc(32040).error().errcode(), pb::error::OK);
  auto dump_after = ServiceTxnDump(k_a, end_a);
  EXPECT_EQ(dump_after.write_keys_size(), 1);
  EXPECT_EQ(dump_after.data_keys_size(), 1);
  auto scan_new = ServiceTxnScan(k_a, end_a, 32045);
  ASSERT_EQ(scan_new.error().errcode(), pb::error::OK);
  ASSERT_EQ(scan_new.kvs_size(), 1);
  EXPECT_EQ(scan_new.kvs(0).value(), new_val);
}

// Round 5 P1-1: Late secondary Prewrite/PessimisticLock arriving after primary rollback or after GC takes its
// snapshot (start_ts <= safe_point_ts) must never allow a rolled-back transaction to commit Put, while
// already-existing locks from committed transactions below safe_point_ts remain resolvable.
TEST_F(TxnOrphanLockBugTest, LateSecondaryPrewriteCannotResurrectRolledBackTxnAcrossGc) {
  const std::string val_512(512, 'L');

  auto call_prewrite_raw = [&](const std::string &pk, const std::string &k, int64_t s_ts, int64_t ttl) {
    pb::store::TxnPrewriteRequest req;
    pb::store::TxnPrewriteResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_primary_lock(pk);
    req.set_start_ts(s_ts);
    req.set_lock_ttl(ttl);
    req.set_txn_size(2);
    auto *m = req.add_mutations();
    m->set_op(pb::store::Op::Put);
    m->set_key(k);
    m->set_value(val_512);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, req,
                         resp);
    return resp;
  };

  auto expire_rollback_primary = [&](const std::string &pk, int64_t s_ts) {
    pb::store::TxnCheckTxnStatusRequest req;
    pb::store::TxnCheckTxnStatusResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_primary_key(pk);
    req.set_lock_ts(s_ts);
    req.set_caller_start_ts(s_ts + 10);
    req.set_current_ts(s_ts + (1000LL << 18));
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckTxnStatus(c, rq, rp, d); }, req, resp);
    ASSERT_EQ(resp.error().errcode(), pb::error::OK);
    ASSERT_EQ(resp.action(), pb::store::Action::TTLExpireRollback);
  };

  // 1. Before any GC runs (SP=0): primary A rolled back at S=33000 -> late secondary Prewrite([B], primary=A, 33000)
  //    is immediately rejected with SelfRolledBack without writing Lock(B) or Data(B)!
  {
    const std::string k_a = MakeUserKey("r5_p11_pre_a");
    const std::string k_b = MakeUserKey("r5_p11_pre_b");
    const std::string end_k = MakeUserKey("r5_p11_pre_z");
    ASSERT_EQ(call_prewrite_raw(k_a, k_a, 33000, /*ttl=*/1).error().errcode(), pb::error::OK);
    expire_rollback_primary(k_a, 33000);

    auto late_pre = call_prewrite_raw(k_a, k_b, 33000, kUnexpiredLockTtlMs);
    EXPECT_EQ(late_pre.error().errcode(), pb::error::OK);
    ASSERT_EQ(late_pre.txn_result_size(), 1);
    EXPECT_EQ(late_pre.txn_result(0).write_conflict().reason(),
              pb::store::WriteConflict_Reason::WriteConflict_Reason_SelfRolledBack);
    EXPECT_EQ(ServiceTxnDump(k_b, end_k).lock_keys_size(), 0);
    EXPECT_EQ(ServiceTxnDump(k_b, end_k).data_keys_size(), 0);
  }

  // 2. Exact Round 5 P1-1 race: primary A rolled back at S=33100; DoGcCoreTxn(SP=33140) takes its snapshot and
  //    before its 1st Write enters RocksDB, late Prewrite([B], primary=A, S=33100) and PessimisticLock(S=33100)
  //    arrive via StoreService -> rejected by GC safe_point fence; subsequent TxnCommit([B], 33100, 33170) cannot
  //    write Put! (Also verify GC write failure + retry.)
  {
    const std::string k_a = MakeUserKey("r5_p11_race_a");
    const std::string k_b = MakeUserKey("r5_p11_race_b");
    const std::string end_k = MakeUserKey("r5_p11_race_z");
    ASSERT_EQ(call_prewrite_raw(k_a, k_a, 33100, /*ttl=*/1).error().errcode(), pb::error::OK);
    expire_rollback_primary(k_a, 33100);

    auto hook_engine = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);
    pb::store::TxnPrewriteResponse late_pre_resp;
    pb::store::TxnPessimisticLockResponse late_pes_resp;
    hook_engine->SetBeforeWriteHook([&](int call_idx) {
      if (call_idx == 1) {
        late_pre_resp = call_prewrite_raw(k_a, k_b, 33100, kUnexpiredLockTtlMs);
        pb::store::TxnPessimisticLockRequest pes_req;
        *pes_req.mutable_context() = MakeContext();
        pes_req.set_primary_lock(k_a);
        pes_req.set_start_ts(33100);
        pes_req.set_for_update_ts(33100);
        pes_req.set_lock_ttl(kUnexpiredLockTtlMs);
        auto *m = pes_req.add_mutations();
        m->set_op(pb::store::Op::Lock);
        m->set_key(k_b);
        CallStoreServiceSync(
            [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPessimisticLock(c, rq, rp, d); }, pes_req,
            late_pes_resp);
      }
    });

    auto sp_obj = std::make_shared<GCSafePoint>();
    sp_obj->SetGcFlagAndSafePointTs(0, false, 33140);
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    pb::store::TxnGcResponse gc_resp;
    ctx->SetResponse(&gc_resp);

    // First fail GC write #1, then retry to completion.
    hook_engine->SetFailOnWriteCall(1);
    EXPECT_FALSE(TxnEngineHelper::DoGcCoreTxn(raw_engine_, hook_engine, ctx, pb::common::STORE_REGION, 33140, sp_obj,
                                              k_a, end_k)
                     .ok());
    EXPECT_EQ(late_pre_resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    EXPECT_EQ(late_pes_resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);

    hook_engine->SetBeforeWriteHook(nullptr);
    hook_engine->SetFailOnWriteCall(0);
    ASSERT_TRUE(
        TxnEngineHelper::DoGcCoreTxn(raw_engine_, hook_engine, ctx, pb::common::STORE_REGION, 33140, sp_obj, k_a, end_k)
            .ok());

    pb::store::TxnCommitRequest creq;
    pb::store::TxnCommitResponse cresp;
    *creq.mutable_context() = MakeContext();
    creq.set_start_ts(33100);
    creq.set_commit_ts(33170);
    creq.add_keys(k_b);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, creq,
                         cresp);
    EXPECT_TRUE(cresp.txn_result().has_txn_not_found());
    EXPECT_EQ(ServiceTxnDump(k_a, end_k).write_keys_size(), 0);
    EXPECT_EQ(ServiceTxnScan(k_a, end_k, 33200).kvs_size(), 0);
  }

  // 3. Positive control: secondary lock B prewritten BEFORE GC(SP=33350) whose primary A already committed at 33320
  //    CAN still be legally resolved/committed at 33320 after GC(33350)!
  {
    const std::string k_a = MakeUserKey("r5_p11_ok_a");
    const std::string k_b = MakeUserKey("r5_p11_ok_b");
    const std::string end_k = MakeUserKey("r5_p11_ok_z");
    ServicePrewrite(k_a, {{k_a, val_512}, {k_b, val_512}}, 33300, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_a}, 33300, 33320);

    auto sp_obj = std::make_shared<GCSafePoint>();
    sp_obj->SetGcFlagAndSafePointTs(0, false, 33350);
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    pb::store::TxnGcResponse gc_resp;
    ctx->SetResponse(&gc_resp);
    ASSERT_TRUE(TxnEngineHelper::DoGcCoreTxn(raw_engine_, mono_engine_, ctx, pb::common::STORE_REGION, 33350, sp_obj,
                                             k_a, end_k)
                    .ok());

    ServiceCommit({k_b}, 33300, 33320);
    EXPECT_EQ(ServiceTxnScan(k_a, end_k, 33360).kvs_size(), 2);
  }
}

// Round 5 P1-2: When multiple historical Put WriteInfos share the same (key, start_ts) Data entry and both
// become eligible for GC (under either a newer Put or a newer Delete), Data must only be deleted atomically
// with the LAST WriteInfo referencing it so mid-GC batch write failures never leave a dangling Put SST.
TEST_F(TxnOrphanLockBugTest, GcSharedDataAcrossMultipleOldPutsPreservesSnapshotIntegrityOnMidBatchFailure) {
  const std::string val_old(512, 'O');
  const std::string val_new(512, 'N');
  const auto orig_range = region_->Range(false);

  auto verify_live_cfs_installable_as_snapshot = [&](const std::string &tag, int64_t snap_idx) {
    std::vector<pb::common::KeyValue> w_kvs, d_kvs, l_kvs;
    const std::string enc_start = mvcc::Codec::EncodeKey(orig_range.start_key(), Constant::kMaxVer);
    const std::string enc_end = mvcc::Codec::EncodeKey(orig_range.end_key(), Constant::kMaxVer);
    ASSERT_TRUE(raw_engine_->Reader()->KvScan(Constant::kTxnWriteCF, enc_start, enc_end, w_kvs).ok());
    ASSERT_TRUE(raw_engine_->Reader()->KvScan(Constant::kTxnDataCF, enc_start, enc_end, d_kvs).ok());
    ASSERT_TRUE(raw_engine_->Reader()->KvScan(Constant::kTxnLockCF, enc_start, enc_end, l_kvs).ok());

    pb::common::RegionDefinition target_def = region_->Definition();
    target_def.set_id(kTestRegionId + 100 + snap_idx);
    auto target_region = store::Region::New(target_def);
    target_region->SetState(pb::common::StoreRegionState::NORMAL);
    auto res = RunSnapshotLoadWithExplicitPrepStatus(test_root_path_ + "/r5_p12_" + tag, raw_engine_, target_region,
                                                     /*snap_epoch_ver=*/10 + snap_idx, orig_range, 40000 + snap_idx,
                                                     w_kvs, d_kvs, l_kvs);
    ASSERT_TRUE(res.prep_ok && res.loader_called) << res.prep_err;
    EXPECT_TRUE(res.load_ok) << "live CFs failed snapshot cross-CF check at " << tag;
  };

  int64_t snap_seq = 1;
  for (bool mask_with_delete : {false, true}) {
    CleanRegionCFs();
    const std::string k_a = MakeUserKey(mask_with_delete ? "r5_p12_del_a" : "r5_p12_put_a");
    const std::string end_a = MakeUserKey(mask_with_delete ? "r5_p12_del_z" : "r5_p12_put_z");
    const int64_t base_ts = mask_with_delete ? 34200 : 34000;

    // Two historical Puts at base_ts+10 and base_ts+20 sharing Data(k_a, base_ts), overshadowed at base_ts+40.
    ServicePrewrite(k_a, {{k_a, val_old}}, base_ts, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_a}, base_ts, base_ts + 10);
    {
      pb::store::WriteInfo dup_wi;
      dup_wi.set_start_ts(base_ts);
      dup_wi.set_op(pb::store::Op::Put);
      pb::common::KeyValue dup_kv;
      dup_kv.set_key(mvcc::Codec::EncodeKey(k_a, base_ts + 20));
      dup_kv.set_value(dup_wi.SerializeAsString());
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, dup_kv).ok());
    }
    if (!mask_with_delete) {
      ServicePrewrite(k_a, {{k_a, val_new}}, base_ts + 30, kUnexpiredLockTtlMs, false, 0);
      ServiceCommit({k_a}, base_ts + 30, base_ts + 40);
    } else {
      pb::store::TxnPrewriteRequest preq;
      pb::store::TxnPrewriteResponse presp;
      *preq.mutable_context() = MakeContext();
      preq.set_primary_lock(k_a);
      preq.set_start_ts(base_ts + 30);
      preq.set_lock_ttl(kUnexpiredLockTtlMs);
      preq.set_txn_size(1);
      auto *m = preq.add_mutations();
      m->set_op(pb::store::Op::Delete);
      m->set_key(k_a);
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); },
                           preq, presp);
      ASSERT_EQ(presp.error().errcode(), pb::error::OK);
      ServiceCommit({k_a}, base_ts + 30, base_ts + 40);
    }

    auto faulty_engine = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);
    auto run_gc_batch1 = [&](int fail_on_call) {
      faulty_engine->SetFailOnWriteCall(fail_on_call);
      const int64_t saved_batch = FLAGS_gc_delete_batch_count;
      FLAGS_gc_delete_batch_count = 1;
      DEFER(FLAGS_gc_delete_batch_count = saved_batch);
      auto sp_obj = std::make_shared<GCSafePoint>();
      sp_obj->SetGcFlagAndSafePointTs(0, false, base_ts + 50);
      auto ctx = std::make_shared<Context>();
      ctx->SetRegionId(kTestRegionId);
      pb::store::TxnGcResponse resp;
      ctx->SetResponse(&resp);
      return TxnEngineHelper::DoGcCoreTxn(raw_engine_, faulty_engine, ctx, pb::common::STORE_REGION, base_ts + 50,
                                          sp_obj, k_a, end_a);
    };

    // Fail at batch 1, then fail at batch 2 (after batch 1 deleted Put@(base_ts+20)):
    // after BOTH failures, Put@(base_ts+10) STILL has Data(k_a, base_ts), so snapshot install MUST succeed!
    EXPECT_FALSE(run_gc_batch1(1).ok());
    verify_live_cfs_installable_as_snapshot(fmt::format("m{}_fail1", mask_with_delete ? 1 : 0), snap_seq++);

    EXPECT_FALSE(run_gc_batch1(2).ok());
    auto mid_dump = ServiceTxnDump(k_a, end_a);
    EXPECT_EQ(mid_dump.write_keys_size(), 2);
    EXPECT_EQ(mid_dump.data_keys_size(), mask_with_delete ? 1 : 2);
    verify_live_cfs_installable_as_snapshot(fmt::format("m{}_fail2", mask_with_delete ? 1 : 0), snap_seq++);

    if (mask_with_delete) {
      // Fail on tail Delete tombstone batch after Put@(base_ts+10)+Data(base_ts) were atomically deleted:
      EXPECT_FALSE(run_gc_batch1(2).ok());
      verify_live_cfs_installable_as_snapshot("m1_fail_tail", snap_seq++);
    }

    // Complete GC and repeat GC idempotently.
    ASSERT_TRUE(run_gc_batch1(0).ok());
    ASSERT_TRUE(run_gc_batch1(0).ok());
    auto final_scan = ServiceTxnScan(k_a, end_a, base_ts + 70);
    ASSERT_EQ(final_scan.error().errcode(), pb::error::OK);
    if (!mask_with_delete) {
      ASSERT_EQ(final_scan.kvs_size(), 1);
      EXPECT_EQ(final_scan.kvs(0).value(), val_new);
      EXPECT_EQ(ServiceTxnDump(k_a, end_a).data_keys_size(), 1);
    } else {
      EXPECT_EQ(final_scan.kvs_size(), 0);
      EXPECT_EQ(ServiceTxnDump(k_a, end_a).write_keys_size(), 0);
      EXPECT_EQ(ServiceTxnDump(k_a, end_a).data_keys_size(), 0);
    }
  }
}

// Round 5 P1-3 & P2-1: Malformed LockInfo (empty value, empty primary_lock, non-positive lock_ts, illegal lock_type),
// empty Data on non-inline Put (including PessimisticLock return_values=true), and unsupported WriteInfo.op/timestamps
// are rejected consistently across snapshot SST loading, GC, Scan, BatchGet, Prewrite, Commit, and PessimisticLock.
TEST_F(TxnOrphanLockBugTest, MalformedLockAndWritePayloadsRejectedConsistentlyAcrossSnapshotGcAndReads) {
  const std::string k_live = MakeUserKey("r5_p13_live");
  const std::string k_a = MakeUserKey("r5_p13_a");
  const std::string end_a = MakeUserKey("r5_p13_b");
  const std::string end_k = MakeUserKey("r5_p13_z");
  const std::string val_512(512, 'V');

  ServicePrewrite(k_live, {{k_live, val_512}}, 35000, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_live}, 35000, 35010);
  const auto orig_range = region_->Range(false);
  const int64_t orig_epoch = region_->Epoch().version();

  // 1. P1-3: Snapshot SST with Rollback@35100 + Data(A,35100) + LockInfo{key=A, lock_ts=35100, primary_lock=""}
  //    MUST be rejected before changing epoch, range, or existing data!
  {
    pb::store::WriteInfo rb_wi;
    rb_wi.set_start_ts(35100);
    rb_wi.set_op(pb::store::Op::Rollback);
    pb::common::KeyValue rb_kv;
    rb_kv.set_key(mvcc::Codec::EncodeKey(k_a, 35100));
    rb_kv.set_value(rb_wi.SerializeAsString());

    pb::common::KeyValue d_kv;
    d_kv.set_key(mvcc::Codec::EncodeKey(k_a, 35100));
    d_kv.set_value(val_512);

    pb::store::LockInfo empty_pk_li;
    empty_pk_li.set_key(k_a);
    empty_pk_li.set_lock_ts(35100);
    empty_pk_li.set_lock_ttl(kUnexpiredLockTtlMs);
    empty_pk_li.set_lock_type(pb::store::Op::Put);
    pb::common::KeyValue l_kv;
    l_kv.set_key(mvcc::Codec::EncodeKey(k_a, Constant::kLockVer));
    l_kv.set_value(empty_pk_li.SerializeAsString());

    auto bad_snap = RunSnapshotLoadWithExplicitPrepStatus(test_root_path_ + "/r5_p13_empty_pk", raw_engine_, region_,
                                                          orig_epoch + 1, orig_range, 41001, {rb_kv}, {d_kv}, {l_kv});
    ASSERT_TRUE(bad_snap.prep_ok && bad_snap.loader_called) << bad_snap.prep_err;
    EXPECT_FALSE(bad_snap.load_ok);
    EXPECT_EQ(region_->Epoch().version(), orig_epoch);

    // If injected directly into RocksDB: GC aborts with EINTERNAL (preserving Rollback@35100), and Commit fails!
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, rb_kv).ok());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnDataCF, d_kv).ok());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, l_kv).ok());

    auto sp_obj = std::make_shared<GCSafePoint>();
    sp_obj->SetGcFlagAndSafePointTs(0, false, 35140);
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    pb::store::TxnGcResponse gc_resp;
    ctx->SetResponse(&gc_resp);
    auto gc_st = TxnEngineHelper::DoGcCoreTxn(raw_engine_, mono_engine_, ctx, pb::common::STORE_REGION, 35140, sp_obj,
                                              k_a, end_a);
    EXPECT_EQ(gc_st.error_code(), pb::error::EINTERNAL);
    EXPECT_EQ(ServiceTxnDump(k_a, end_a).write_keys_size(), 1);

    pb::store::TxnCommitRequest creq;
    pb::store::TxnCommitResponse cresp;
    *creq.mutable_context() = MakeContext();
    creq.set_start_ts(35100);
    creq.set_commit_ts(35170);
    creq.add_keys(k_a);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, creq,
                         cresp);
    EXPECT_EQ(cresp.error().errcode(), pb::error::EINTERNAL);
    ASSERT_EQ(ServiceTxnDump(k_a, end_a).write_values_size(), 1);
    EXPECT_EQ(ServiceTxnDump(k_a, end_a).write_values(0).write_info().op(), pb::store::Op::Rollback);

    ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnLockCF, l_kv.key()).ok());
    ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnDataCF, d_kv.key()).ok());
    ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnWriteCF, rb_kv.key()).ok());
  }

  // 2. P2-1 Row 1: Empty physical lock_cf value "" above normal Put -> BatchGet, Scan, Prewrite, and GC all report EINTERNAL!
  {
    const std::string k_el = MakeUserKey("r5_p21_emptylock");
    const std::string end_el = MakeUserKey("r5_p21_emptylock_z");
    ServicePrewrite(k_el, {{k_el, val_512}}, 35200, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_el}, 35200, 35210);

    pb::common::KeyValue empty_lkv;
    empty_lkv.set_key(mvcc::Codec::EncodeKey(k_el, Constant::kLockVer));
    empty_lkv.set_value("");
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, empty_lkv).ok());

    EXPECT_EQ(ServiceTxnBatchGet({k_el}, 35250).error().errcode(), pb::error::EINTERNAL);
    EXPECT_EQ(ServiceTxnScan(k_el, end_el, 35250).error().errcode(), pb::error::EINTERNAL);

    pb::store::TxnPrewriteRequest preq;
    pb::store::TxnPrewriteResponse presp;
    *preq.mutable_context() = MakeContext();
    preq.set_primary_lock(k_el);
    preq.set_start_ts(35260);
    preq.set_lock_ttl(kUnexpiredLockTtlMs);
    preq.set_txn_size(1);
    auto *m = preq.add_mutations();
    m->set_op(pb::store::Op::Put);
    m->set_key(k_el);
    m->set_value(val_512);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, preq,
                         presp);
    EXPECT_EQ(presp.error().errcode(), pb::error::EINTERNAL);

    std::string raw_lval("unchanged");
    ASSERT_TRUE(raw_engine_->Reader()->KvGet(Constant::kTxnLockCF, empty_lkv.key(), raw_lval).ok());
    EXPECT_TRUE(raw_lval.empty());
    ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnLockCF, empty_lkv.key()).ok());
  }

  // 3. P2-1 Row 2: Non-inline Put referencing empty Data("") -> PessimisticLock(return_values=true) rejects with
  //    EINTERNAL BEFORE writing any pessimistic lock (both unlocked and self-locked branches)!
  {
    const std::string k_ed = MakeUserKey("r5_p21_emptydata");
    const std::string end_ed = MakeUserKey("r5_p21_emptydata_z");
    ServicePrewrite(k_ed, {{k_ed, val_512}}, 35300, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_ed}, 35300, 35310);

    pb::common::KeyValue empty_dkv;
    empty_dkv.set_key(mvcc::Codec::EncodeKey(k_ed, 35300));
    empty_dkv.set_value("");
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnDataCF, empty_dkv).ok());

    auto call_pes_ret_val = [&](int64_t s_ts, int64_t f_ts) {
      pb::store::TxnPessimisticLockRequest req;
      pb::store::TxnPessimisticLockResponse resp;
      *req.mutable_context() = MakeContext();
      req.set_primary_lock(k_ed);
      req.set_start_ts(s_ts);
      req.set_for_update_ts(f_ts);
      req.set_lock_ttl(kUnexpiredLockTtlMs);
      req.set_return_values(true);
      auto *m = req.add_mutations();
      m->set_op(pb::store::Op::Lock);
      m->set_key(k_ed);
      CallStoreServiceSync(
          [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPessimisticLock(c, rq, rp, d); }, req, resp);
      return resp;
    };

    EXPECT_EQ(call_pes_ret_val(35350, 35350).error().errcode(), pb::error::EINTERNAL);
    EXPECT_EQ(call_pes_ret_val(35350, 35350).error().errcode(), pb::error::EINTERNAL);
    EXPECT_EQ(ServiceTxnDump(k_ed, end_ed).lock_keys_size(), 0);

    // Self-locked branch (prev_write_load == false): acquire lock with return_values=false, then retry with true.
    ServicePessimisticLock(k_ed, {k_ed}, 35360, 35360, kUnexpiredLockTtlMs);
    EXPECT_EQ(call_pes_ret_val(35360, 35360).error().errcode(), pb::error::EINTERNAL);
    EXPECT_EQ(call_pes_ret_val(35360, 35370).error().errcode(), pb::error::EINTERNAL);

    ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnLockCF, mvcc::Codec::EncodeKey(k_ed, Constant::kLockVer)).ok());
    ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnDataCF, empty_dkv.key()).ok());
    ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnWriteCF, mvcc::Codec::EncodeKey(k_ed, 35310)).ok());
  }

  // 4. P2-1 Row 3: Snapshot SST and runtime Scan/BatchGet/PessimisticLock reject WriteInfo{op=Lock}@35430 above Put@35410!
  {
    const std::string k_iw = MakeUserKey("r5_p21_invwrite");
    const std::string end_iw = MakeUserKey("r5_p21_invwrite_z");

    pb::store::WriteInfo put_wi;
    put_wi.set_start_ts(35400);
    put_wi.set_op(pb::store::Op::Put);
    put_wi.set_short_value("old_short");
    pb::common::KeyValue put_wkv;
    put_wkv.set_key(mvcc::Codec::EncodeKey(k_iw, 35410));
    put_wkv.set_value(put_wi.SerializeAsString());

    pb::store::WriteInfo bad_op_wi;
    bad_op_wi.set_start_ts(35420);
    bad_op_wi.set_op(pb::store::Op::Lock);
    pb::common::KeyValue bad_wkv;
    bad_wkv.set_key(mvcc::Codec::EncodeKey(k_iw, 35430));
    bad_wkv.set_value(bad_op_wi.SerializeAsString());

    // Note: in MVCC descending write_ts order, 35430 sorts BEFORE 35410 in SST!
    auto bad_wsnap = RunSnapshotLoadWithExplicitPrepStatus(test_root_path_ + "/r5_p21_bad_wop", raw_engine_, region_,
                                                           orig_epoch + 1, orig_range, 41002, {bad_wkv, put_wkv}, {},
                                                           {});
    ASSERT_TRUE(bad_wsnap.prep_ok && bad_wsnap.loader_called) << bad_wsnap.prep_err;
    EXPECT_FALSE(bad_wsnap.load_ok);
    EXPECT_EQ(region_->Epoch().version(), orig_epoch);

    // Inject directly into RocksDB: BOTH Scan and BatchGet return EINTERNAL (Scan never returns shadowed Put@35410)!
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, put_wkv).ok());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, bad_wkv).ok());

    auto bg = ServiceTxnBatchGet({k_iw}, 35450);
    auto sc = ServiceTxnScan(k_iw, end_iw, 35450);
    EXPECT_EQ(bg.error().errcode(), pb::error::EINTERNAL);
    EXPECT_EQ(sc.error().errcode(), pb::error::EINTERNAL);
    EXPECT_EQ(sc.kvs_size(), 0);
  }
}

// Round 5 P1-4: Ordinary 2PC rejects committing secondary [B] while in-region primary [A] is still unresolved
// and omitted from the request (preventing B@1020 + A@1030 partial visibility), while preserving [A, B], [B, A],
// primary-first [A]->[B], cross-region secondaries, and paginated BatchResolveLock with primary on the last page.
TEST_F(TxnOrphanLockBugTest, Ordinary2PCRejectsSecondaryBeforeUnresolvedInRegionPrimaryWhilePreservingValidFlows) {
  const std::string val_512(512, 'C');

  auto call_commit = [&](const std::vector<std::string> &keys, int64_t s_ts, int64_t c_ts) {
    pb::store::TxnCommitRequest req;
    pb::store::TxnCommitResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(s_ts);
    req.set_commit_ts(c_ts);
    for (const auto &k : keys) req.add_keys(k);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, req,
                         resp);
    return resp;
  };

  // 1. Exact Round 5 P1-4 reproduction: secondary-first TxnCommit([B], 36000, 36020) and explicit ResolveLock([B])
  //    rejected before primary A commits; then A commits at 36030, conflicting [B]@36020 rejected, matching [B]@36030 succeeds!
  {
    const std::string k_a = MakeUserKey("r5_p14_a");
    const std::string k_b = MakeUserKey("r5_p14_b");
    const std::string end_k = MakeUserKey("r5_p14_z");
    ServicePrewrite(k_a, {{k_a, val_512}, {k_b, val_512}}, 36000, kUnexpiredLockTtlMs, false, 0);

    EXPECT_EQ(call_commit({k_b}, 36000, 36020).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);

    pb::store::TxnResolveLockRequest rreq;
    pb::store::TxnResolveLockResponse rresp;
    *rreq.mutable_context() = MakeContext();
    rreq.set_start_ts(36000);
    rreq.set_commit_ts(36020);
    rreq.add_keys(k_b);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         rreq, rresp);
    EXPECT_EQ(rresp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    EXPECT_EQ(ServiceTxnDump(k_a, end_k).write_keys_size(), 0);

    ASSERT_EQ(call_commit({k_a}, 36000, 36030).error().errcode(), pb::error::OK);
    EXPECT_EQ(call_commit({k_b}, 36000, 36020).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    ASSERT_EQ(call_commit({k_b}, 36000, 36030).error().errcode(), pb::error::OK);

    // Snapshot 36025 sees 0 rows (never fractured B-only!), snapshot 36035 sees both A and B!
    auto scan_mid = ServiceTxnScan(k_a, end_k, 36025, /*resolved_locks=*/{36000});
    EXPECT_EQ(scan_mid.error().errcode(), pb::error::OK);
    EXPECT_EQ(scan_mid.kvs_size(), 0);
    EXPECT_EQ(ServiceTxnScan(k_a, end_k, 36035).kvs_size(), 2);
  }

  // 2. Same-batch [B, A] order AND cross-region secondary commit [B_cross] both succeed!
  {
    const std::string k_a = MakeUserKey("r5_p14_ba_a");
    const std::string k_b = MakeUserKey("r5_p14_ba_b");
    const std::string end_ba = MakeUserKey("r5_p14_ba_z");
    ServicePrewrite(k_a, {{k_a, val_512}, {k_b, val_512}}, 36100, kUnexpiredLockTtlMs, false, 0);
    ASSERT_EQ(call_commit({k_b, k_a}, 36100, 36120).error().errcode(), pb::error::OK);
    EXPECT_EQ(ServiceTxnScan(k_a, end_ba, 36125).kvs_size(), 2);

    const std::string out_of_region_pk = Helper::HexToString("74000000000001c599") + "remote_pk";
    const std::string k_sec = MakeUserKey("r5_p14_xreg_b");
    const std::string end_sec = MakeUserKey("r5_p14_xreg_z");
    ServicePrewrite(out_of_region_pk, {{k_sec, val_512}}, 36200, kUnexpiredLockTtlMs, false, 0);
    ASSERT_EQ(call_commit({k_sec}, 36200, 36220).error().errcode(), pb::error::OK);
    EXPECT_EQ(ServiceTxnScan(k_sec, end_sec, 36225).kvs_size(), 1);
  }

  // 3. Paginated BatchResolveLock (page_limit=2) where secondary keys are on Page 1..5 and PRIMARY is on Page 6:
  //    - If primary on Page 6 is missing (no lock & no commit record), BatchResolveLock rejects BEFORE Page 1 commits!
  //    - Once primary lock on Page 6 exists, BatchResolveLock resolves all 6 pages atomically to C=36320!
  {
    std::vector<std::string> ks;
    std::vector<std::pair<std::string, std::string>> sec_only_kvs;
    for (int i = 0; i < 12; ++i) {
      char buf[32];
      snprintf(buf, sizeof(buf), "r5_p14_pg_%02d", i);
      ks.push_back(MakeUserKey(buf));
      if (i < 11) {
        sec_only_kvs.emplace_back(ks.back(), val_512);
      }
    }
    const std::string pk_last = ks.back();
    const std::string end_pg = MakeUserKey("r5_p14_pg_zz");

    // Prewrite ONLY secondaries ks[0..10] pointing to in-region primary pk_last (pk_last not prewritten yet!).
    ServicePrewrite(pk_last, sec_only_kvs, 36300, kUnexpiredLockTtlMs, false, 0);

    auto run_paged_resolve = [&]() {
      const int64_t saved_lim = FLAGS_stream_message_max_limit_size;
      FLAGS_stream_message_max_limit_size = 2;
      DEFER(FLAGS_stream_message_max_limit_size = saved_lim);
      pb::store::TxnResolveLockRequest req;
      pb::store::TxnResolveLockResponse resp;
      *req.mutable_context() = MakeContext();
      auto *ti = req.add_txn_infos();
      ti->set_start_ts(36300);
      ti->set_commit_ts(36320);
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                           req, resp);
      return resp;
    };

    auto missing_pk_resp = run_paged_resolve();
    EXPECT_EQ(missing_pk_resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    EXPECT_EQ(ServiceTxnDump(ks.front(), end_pg).write_keys_size(), 0);

    // Now prewrite pk_last on Page 6 and re-run paginated BatchResolveLock -> all 12 keys commit cleanly!
    ServicePrewrite(pk_last, {{pk_last, val_512}}, 36300, kUnexpiredLockTtlMs, false, 0);
    ASSERT_EQ(run_paged_resolve().error().errcode(), pb::error::OK);
    EXPECT_EQ(ServiceTxnDump(ks.front(), end_pg).lock_keys_size(), 0);
    EXPECT_EQ(ServiceTxnScan(ks.front(), end_pg, 36330).kvs_size(), 12);
  }
}

// Round 5 P1-5: DoGcCoreTxn streams direct per-key locks in O(1) memory, ignores active locks > safe_point_ts in
// cross-key tracking, enforces an explicit budget on stale cross-key lock references before any write, batches
// 128 resolved orphan-lock cleanups into 1 Engine::Write, and preserves newly replaced locks on live keys.
TEST_F(TxnOrphanLockBugTest, GcStreamingLockMergeBoundedRefBudgetAndBatchedOrphanLockCleanup) {
  const std::string val_512(512, 'G');

  // 1. 256 active secondary locks (S=38000 > SP=37040) do NOT consume the stale cross-key lock-ref budget (=4),
  //    whereas 6 stale secondary locks (S=37000 <= SP=37040) exceed budget=4 and abort before any Engine::Write!
  {
    const std::string pk_active = MakeUserKey("r5_p15_act_pk");
    std::vector<std::pair<std::string, std::string>> active_kvs = {{pk_active, "p"}};
    for (int i = 0; i < 256; ++i) {
      char buf[40];
      snprintf(buf, sizeof(buf), "r5_p15_act_s_%03d", i);
      active_kvs.emplace_back(MakeUserKey(buf), "v");
    }
    const std::string end_act = MakeUserKey("r5_p15_act_z");
    ServicePrewrite(pk_active, active_kvs, 38000, kUnexpiredLockTtlMs, false, 0);

    const int64_t saved_cnt_budget = FLAGS_gc_max_cross_key_lock_ref_count;
    FLAGS_gc_max_cross_key_lock_ref_count = 4;
    DEFER(FLAGS_gc_max_cross_key_lock_ref_count = saved_cnt_budget);

    auto sp_36990 = std::make_shared<GCSafePoint>();
    sp_36990->SetGcFlagAndSafePointTs(0, false, 36990);
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    pb::store::TxnGcResponse gc_resp;
    ctx->SetResponse(&gc_resp);
    ASSERT_TRUE(TxnEngineHelper::DoGcCoreTxn(raw_engine_, mono_engine_, ctx, pb::common::STORE_REGION, 36990, sp_36990,
                                             pk_active, end_act)
                    .ok());

    // Now add 5 distinct stale secondary transactions (S=37001..37005 <= SP=37040) referencing in-region primaries:
    // exceeds FLAGS_gc_max_cross_key_lock_ref_count=4 -> aborts cleanly with 0 writes!
    const std::string pk_stale = MakeUserKey("r5_p15_stl_pk");
    const std::string rb_victim = MakeUserKey("r5_p15_stl_rb");
    const std::string end_stl = MakeUserKey("r5_p15_stl_z");
    pb::store::WriteInfo rb_wi;
    rb_wi.set_start_ts(37000);
    rb_wi.set_op(pb::store::Op::Rollback);
    pb::common::KeyValue rb_kv;
    rb_kv.set_key(mvcc::Codec::EncodeKey(rb_victim, 37000));
    rb_kv.set_value(rb_wi.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, rb_kv).ok());

    for (int i = 1; i <= 5; ++i) {
      char buf[40];
      snprintf(buf, sizeof(buf), "r5_p15_stl_s_%02d", i);
      ServicePrewrite(pk_stale, {{MakeUserKey(buf), "s"}}, 37000 + i, kUnexpiredLockTtlMs, false, 0);
    }

    auto sp_37040 = std::make_shared<GCSafePoint>();
    sp_37040->SetGcFlagAndSafePointTs(0, false, 37040);
    auto counting_eng = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);
    auto budget_st = TxnEngineHelper::DoGcCoreTxn(raw_engine_, counting_eng, ctx, pb::common::STORE_REGION, 37040,
                                                  sp_37040, pk_stale, end_stl);
    EXPECT_EQ(budget_st.error_code(), pb::error::EINTERNAL);
    EXPECT_EQ(counting_eng->WriteCallCount(), 0);
    EXPECT_EQ(ServiceTxnDump(rb_victim, end_stl).write_keys_size(), 1);
  }

  // 2. 128 committed orphan locks with gc_delete_batch_count=1024 -> cleaned in 1 single batched Engine::Write!
  {
    const std::string k_start = MakeUserKey("r5_p15_b_000");
    const std::string end_b = MakeUserKey("r5_p15_b_zzz");
    std::vector<std::string> keys;
    std::vector<std::pair<std::string, std::string>> kvs;
    for (int i = 0; i < 128; ++i) {
      char buf[40];
      snprintf(buf, sizeof(buf), "r5_p15_b_%03d", i);
      keys.push_back(MakeUserKey(buf));
      kvs.emplace_back(keys.back(), val_512);
    }
    ServicePrewrite(keys[0], kvs, 37100, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit(keys, 37100, 37110);
    for (const auto &k : keys) {
      InjectOrphanLock(k, keys[0], 37100, kUnexpiredLockTtlMs, pb::store::Op::Put, "");
    }

    const int64_t saved_batch = FLAGS_gc_delete_batch_count;
    FLAGS_gc_delete_batch_count = 1024;
    DEFER(FLAGS_gc_delete_batch_count = saved_batch);

    auto counting_eng = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);
    auto sp_37140 = std::make_shared<GCSafePoint>();
    sp_37140->SetGcFlagAndSafePointTs(0, false, 37140);
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    pb::store::TxnGcResponse gc_resp;
    ctx->SetResponse(&gc_resp);
    ASSERT_TRUE(TxnEngineHelper::DoGcCoreTxn(raw_engine_, counting_eng, ctx, pb::common::STORE_REGION, 37140, sp_37140,
                                             k_start, end_b)
                    .ok());
    EXPECT_EQ(counting_eng->WriteCallCount(), 1);
    EXPECT_EQ(ServiceTxnDump(k_start, end_b).lock_keys_size(), 0);
    EXPECT_EQ(ServiceTxnDump(k_start, end_b).data_keys_size(), 128);
  }

  // 3. Concurrent lock replacement before batched latch acquisition: old orphan lock S=37200 replaced by new active
  //    lock S=37280 (> SP=37250) -> GC preserves new lock S=37280 & its Data, and B@37290 commits cleanly!
  {
    const std::string k_r1 = MakeUserKey("r5_p15_rep_1");
    const std::string k_r2 = MakeUserKey("r5_p15_rep_2");
    const std::string end_r = MakeUserKey("r5_p15_rep_z");
    const std::string new_val(512, 'W');

    ServicePrewrite(k_r1, {{k_r1, val_512}, {k_r2, val_512}}, 37200, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_r1, k_r2}, 37200, 37210);
    InjectOrphanLock(k_r1, k_r1, 37200, kUnexpiredLockTtlMs, pb::store::Op::Put, "");
    InjectOrphanLock(k_r2, k_r1, 37200, kUnexpiredLockTtlMs, pb::store::Op::Put, "");

    // Hold k_r2's latch until GC has taken its snapshot (which sees S=37200 on k_r2) and blocked on k_r2's latch,
    // then replace k_r2's lock with new active transaction S=37280 (> SP=37250) before releasing k_r2's latch!
    LatchContext hold_r2(region_, {k_r2});
    ServiceHelper::LatchesAcquire(hold_r2, true);
    bool held = true;

    std::promise<void> gc_blocked_r2_promise;
    auto gc_blocked_r2_future = gc_blocked_r2_promise.get_future();
    std::atomic<bool> gc_blocked_r2_notified{false};
    ServiceHelper::SetLatchOnBlockedHookForTest([&](const std::vector<std::string> &blocked_keys) {
      if (std::find(blocked_keys.begin(), blocked_keys.end(), k_r2) != blocked_keys.end() &&
          !gc_blocked_r2_notified.exchange(true)) {
        gc_blocked_r2_promise.set_value();
      }
    });

    auto sp_37250 = std::make_shared<GCSafePoint>();
    sp_37250->SetGcFlagAndSafePointTs(0, false, 37250);
    butil::Status bg_gc_st;
    std::atomic<bool> gc_done{false};
    std::thread gc_thr([&]() {
      auto ctx = std::make_shared<Context>();
      ctx->SetRegionId(kTestRegionId);
      pb::store::TxnGcResponse gc_resp;
      ctx->SetResponse(&gc_resp);
      bg_gc_st = TxnEngineHelper::DoGcCoreTxn(raw_engine_, mono_engine_, ctx, pb::common::STORE_REGION, 37250, sp_37250,
                                              k_r1, end_r);
      gc_done.store(true);
    });
    DEFER({
      ServiceHelper::SetLatchOnBlockedHookForTest(nullptr);
      if (held) {
        ServiceHelper::LatchesRelease(hold_r2);
        held = false;
      }
      if (gc_thr.joinable()) {
        gc_thr.join();
      }
    });

    ASSERT_EQ(gc_blocked_r2_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    ServiceHelper::SetLatchOnBlockedHookForTest(nullptr);
    EXPECT_FALSE(gc_done.load());
    {
      pb::common::KeyValue new_dkv;
      new_dkv.set_key(mvcc::Codec::EncodeKey(k_r2, 37280));
      new_dkv.set_value(new_val);
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnDataCF, new_dkv).ok());

      pb::store::LockInfo new_li;
      new_li.set_primary_lock(k_r2);
      new_li.set_key(k_r2);
      new_li.set_lock_ts(37280);
      new_li.set_lock_ttl(kUnexpiredLockTtlMs);
      new_li.set_txn_size(1);
      new_li.set_lock_type(pb::store::Op::Put);
      pb::common::KeyValue new_lkv;
      new_lkv.set_key(mvcc::Codec::EncodeKey(k_r2, Constant::kLockVer));
      new_lkv.set_value(new_li.SerializeAsString());
      ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnLockCF, new_lkv).ok());
    }
    ServiceHelper::LatchesRelease(hold_r2);
    held = false;
    gc_thr.join();

    ASSERT_TRUE(bg_gc_st.ok()) << bg_gc_st.error_str();
    // k_r1's orphan lock (37200) was cleaned, while k_r2's new lock (37280) and its Data were preserved!
    auto dump_mid = ServiceTxnDump(k_r1, end_r);
    ASSERT_EQ(dump_mid.lock_keys_size(), 1);
    EXPECT_EQ(dump_mid.lock_keys(0).key(), k_r2);
    EXPECT_EQ(dump_mid.lock_values(0).lock_info().lock_ts(), 37280);

    ServiceCommit({k_r2}, 37280, 37290);
    auto scan_after = ServiceTxnScan(k_r1, end_r, 37300);
    ASSERT_EQ(scan_after.error().errcode(), pb::error::OK);
    ASSERT_EQ(scan_after.kvs_size(), 2);
    EXPECT_EQ(scan_after.kvs(0).value(), val_512);
    EXPECT_EQ(scan_after.kvs(1).value(), new_val);
  }
}

// Round 6 P0-1: Persisted physical GC safe-point floor survives Region::Serialize -> New -> DeSerialize -> Recover,
// Raft apply, and Snapshot load; cold-start uninitialized tenant safe point is distinguished from confirmed initial
// safe_point_ts == 0 (holding off new lock creation with EREGION_UNAVAILABLE while preserving reads, lock cleanup,
// and committed replay) so transactions whose Rollback was reclaimed by GC can never resurrect as Put.
TEST_F(TxnOrphanLockBugTest, RegionRecoverAndColdStartSafePointFencePreventsResurrectedTxn) {
  const std::string k_a = MakeUserKey("r6_p01_a");
  const std::string k_b = MakeUserKey("r6_p01_b");
  const std::string k_replay = MakeUserKey("r6_p01_replay");
  const std::string end_k = MakeUserKey("r6_p01_z");
  const std::string val_512(512, 'R');
  auto gc_sp_mgr = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  auto store_region_meta = Server::GetInstance().GetStoreMetaManager()->GetStoreRegionMeta();

  // Prepare an already-committed transaction on k_replay so we can verify reads and committed replay during cold start.
  ServicePrewrite(k_replay, {{k_replay, val_512}}, 900, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_replay}, 900, 920);

  // 1. Exact P0-1 reproduction: Prewrite A at S=1000 with TTL=1, expire via CheckTxnStatus -> Rollback@1000,
  //    then physical GC at SP=1040 reclaims Rollback@1000 -> A's 3 CFs are 0 / 0 / 0.
  ServicePrewrite(k_a, {{k_a, val_512}}, 1000, /*lock_ttl=*/1, false, 0);
  {
    pb::store::TxnCheckTxnStatusRequest creq;
    pb::store::TxnCheckTxnStatusResponse cresp;
    *creq.mutable_context() = MakeContext();
    creq.set_primary_key(k_a);
    creq.set_lock_ts(1000);
    creq.set_caller_start_ts(1020);
    creq.set_current_ts(1020 + (1000LL << 18));
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckTxnStatus(c, rq, rp, d); }, creq, cresp);
    ASSERT_EQ(cresp.error().errcode(), pb::error::OK);
    EXPECT_EQ(cresp.action(), pb::store::Action::TTLExpireRollback);
  }

  gc_sp_mgr->SetGcFlagAndSafePointTs({{0, 1040}}, /*gc_stop=*/false);
  ASSERT_EQ(ServiceTxnGc(1040).error().errcode(), pb::error::OK);
  {
    auto dump_a = ServiceTxnDump(k_a, k_b);
    EXPECT_EQ(dump_a.data_keys_size(), 0);
    EXPECT_EQ(dump_a.lock_keys_size(), 0);
    EXPECT_EQ(dump_a.write_keys_size(), 0);
  }

  auto try_prewrite = [&](const std::string &pk, const std::string &key, int64_t s_ts) {
    pb::store::TxnPrewriteRequest req;
    pb::store::TxnPrewriteResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_primary_lock(pk);
    req.set_start_ts(s_ts);
    req.set_lock_ttl(kUnexpiredLockTtlMs);
    req.set_txn_size(1);
    auto *m = req.add_mutations();
    m->set_op(pb::store::Op::Put);
    m->set_key(key);
    m->set_value(val_512);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, req,
                         resp);
    return resp;
  };
  auto try_commit = [&](const std::string &key, int64_t s_ts, int64_t c_ts) {
    pb::store::TxnCommitRequest req;
    pb::store::TxnCommitResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(s_ts);
    req.set_commit_ts(c_ts);
    req.add_keys(key);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, req,
                         resp);
    return resp;
  };

  EXPECT_EQ(try_prewrite(k_a, k_a, 1000).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);

  // 2. Save Region::Serialize(), replace Region via New -> DeSerialize -> Recover -> AddRegion, AND clear tenant SP
  //    cache to simulate cold start / delayed or failed initial GetGCSafePoint!
  const std::string serialized_region = region_->Serialize();
  store_region_meta->DeleteRegion(kTestRegionId);
  auto recovered_region = store::Region::New(kTestRegionId);
  recovered_region->DeSerialize(serialized_region);
  ASSERT_TRUE(recovered_region->Recover());
  recovered_region->SetState(pb::common::StoreRegionState::NORMAL);
  store_region_meta->AddRegion(recovered_region);
  region_ = recovered_region;
  EXPECT_EQ(region_->TxnGcSafePointTs(), 1040);

  gc_sp_mgr->ClearAll();

  // (a) Old rolled-back & GC-reclaimed S=1000 is permanently rejected by the recovered physical GC floor (1040),
  //     and Commit(1000, 1070) cannot create a Put!
  EXPECT_EQ(try_prewrite(k_a, k_a, 1000).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  auto c_resurrect = try_commit(k_a, 1000, 1070);
  EXPECT_EQ(c_resurrect.error().errcode(), pb::error::OK);
  EXPECT_TRUE(c_resurrect.txn_result().has_txn_not_found());
  {
    auto dump_a = ServiceTxnDump(k_a, k_b);
    EXPECT_EQ(dump_a.data_keys_size(), 0);
    EXPECT_EQ(dump_a.lock_keys_size(), 0);
    EXPECT_EQ(dump_a.write_keys_size(), 0);
  }

  // (b) While tenant SP is still uninitialized (FindSafePoint == nullptr), even S=2000 (> 1040) temporarily returns
  //     retryable EREGION_UNAVAILABLE for new lock creation (both Prewrite and PessimisticLock), while reads and
  //     committed Prewrite replay on k_replay continue working!
  EXPECT_EQ(try_prewrite(k_b, k_b, 2000).error().errcode(), pb::error::EREGION_UNAVAILABLE);
  {
    pb::store::TxnPessimisticLockRequest preq;
    pb::store::TxnPessimisticLockResponse presp;
    *preq.mutable_context() = MakeContext();
    preq.set_primary_lock(k_b);
    preq.set_start_ts(2000);
    preq.set_for_update_ts(2000);
    preq.set_lock_ttl(kUnexpiredLockTtlMs);
    auto *pm = preq.add_mutations();
    pm->set_op(pb::store::Op::Lock);
    pm->set_key(k_b);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPessimisticLock(c, rq, rp, d); }, preq, presp);
    EXPECT_EQ(presp.error().errcode(), pb::error::EREGION_UNAVAILABLE);
  }
  EXPECT_EQ(try_prewrite(k_replay, k_replay, 900).error().errcode(), pb::error::OK);
  auto cold_read = ServiceTxnBatchGet({k_replay}, 1500);
  ASSERT_EQ(cold_read.error().errcode(), pb::error::OK);
  ASSERT_EQ(cold_read.kvs_size(), 1);
  EXPECT_EQ(cold_read.kvs(0).value(), val_512);

  // (c) Once authoritative tenant SP=1040 is loaded, S=1000 is STILL rejected, while S=2000 immediately succeeds!
  gc_sp_mgr->SetGcFlagAndSafePointTs({{0, 1040}}, /*gc_stop=*/true);
  EXPECT_EQ(try_prewrite(k_a, k_a, 1000).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  ASSERT_EQ(try_prewrite(k_b, k_b, 2000).error().errcode(), pb::error::OK);
  ASSERT_EQ(try_commit(k_b, 2000, 2020).error().errcode(), pb::error::OK);
  EXPECT_EQ(ServiceTxnScan(k_a, k_replay, 2050).kvs_size(), 1);

  // (d) Confirmed initial SP == 0 on a brand-new Region (persisted floor == 0) is distinguished from uninitialized SP
  //     and continues working even after RegularDoGcHandler runs!
  raw_engine_->Writer()->KvDelete(Constant::kStoreMetaCF, store::Region::GenTxnGcSafePointMetaKey(kTestRegionId));
  auto fresh_region = store::Region::New(region_->Definition());
  fresh_region->SetState(pb::common::StoreRegionState::NORMAL);
  store_region_meta->UpdateRegion(fresh_region);
  region_ = fresh_region;
  gc_sp_mgr->ClearAll();
  gc_sp_mgr->SetGcFlagAndSafePointTs({{0, 0}}, /*gc_stop=*/false);
  TxnEngineHelper::RegularDoGcHandler(nullptr);
  ASSERT_NE(gc_sp_mgr->FindSafePoint(0), nullptr);
  const std::string k_zero = MakeUserKey("r6_p01_zero");
  ASSERT_EQ(try_prewrite(k_zero, k_zero, 500).error().errcode(), pb::error::OK);
  ASSERT_EQ(try_commit(k_zero, 500, 520).error().errcode(), pb::error::OK);

  // (e) Snapshot LoadSnapshotDingo rejects corrupted txn_gc_safe_point without altering epoch/data, and restores &
  //     persists valid txn_gc_safe_point=3050 so cold-start Region recovery still blocks S=3000 <= 3050!
  const int64_t snap_orig_epoch = region_->Epoch().version();
  auto bad_snap = RunSnapshotLoadWithExplicitPrepStatus(test_root_path_ + "/r6_p01_bad_sp_snap", raw_engine_, region_,
                                                        snap_orig_epoch + 1, region_->Range(false), 3001, {}, {}, {},
                                                        "corrupt_sp");
  ASSERT_TRUE(bad_snap.prep_ok && bad_snap.loader_called) << bad_snap.prep_err;
  EXPECT_FALSE(bad_snap.load_ok);
  EXPECT_EQ(region_->Epoch().version(), snap_orig_epoch);
  EXPECT_EQ(region_->TxnGcSafePointTs(), 0);
  EXPECT_EQ(ServiceTxnBatchGet({k_zero}, 600).kvs_size(), 1);

  auto good_snap = RunSnapshotLoadWithExplicitPrepStatus(test_root_path_ + "/r6_p01_good_sp_snap", raw_engine_, region_,
                                                         snap_orig_epoch + 1, region_->Range(false), 3002, {}, {}, {},
                                                         "3050");
  ASSERT_TRUE(good_snap.prep_ok && good_snap.loader_called) << good_snap.prep_err;
  EXPECT_TRUE(good_snap.load_ok);
  EXPECT_EQ(region_->TxnGcSafePointTs(), 3050);

  const std::string snap_ser = region_->Serialize();
  store_region_meta->DeleteRegion(kTestRegionId);
  auto snap_rec = store::Region::New(kTestRegionId);
  snap_rec->DeSerialize(snap_ser);
  ASSERT_TRUE(snap_rec->Recover());
  snap_rec->SetState(pb::common::StoreRegionState::NORMAL);
  store_region_meta->AddRegion(snap_rec);
  region_ = snap_rec;
  gc_sp_mgr->ClearAll();
  EXPECT_EQ(region_->TxnGcSafePointTs(), 3050);
  EXPECT_EQ(try_prewrite(k_a, k_a, 3000).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
}

// Round 6 P0-2: Paginated BatchResolveLock(commit_ts > 0) persists in-region primary resolution before writing any
// secondary page so failures on Write #1, first secondary page, middle page, or last page can never split a single
// transaction across two commit timestamps or allow rollback after partial secondary commit.
TEST_F(TxnOrphanLockBugTest, PaginatedBatchResolveLockMidFailurePersistsPrimaryDecisionWithoutSplitCommitTs) {
  const std::string val_512(512, 'P');

  // 1. Exact P0-2 reproduction: A (secondary) < B (primary), ordinary 2PC prewrites [A, B] at S=1000,
  //    limit=1, SetFailOnWriteCall(2) fails the second Engine::Write!
  {
    const std::string k_a = MakeUserKey("r6_p02_a_sec");
    const std::string k_b = MakeUserKey("r6_p02_b_pk");
    const std::string end_ab = MakeUserKey("r6_p02_c");
    ServicePrewrite(k_b, {{k_a, val_512}, {k_b, val_512}}, 1000, kUnexpiredLockTtlMs, false, 0);

    auto faulty_eng = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);

    auto run_direct_batch_resolve = [&](int64_t s_ts, int64_t c_ts, std::shared_ptr<Engine> eng) {
      const int64_t saved_lim = FLAGS_stream_message_max_limit_size;
      FLAGS_stream_message_max_limit_size = 1;
      DEFER(FLAGS_stream_message_max_limit_size = saved_lim);
      auto ctx = std::make_shared<Context>();
      ctx->SetRegionId(kTestRegionId);
      ctx->SetRegionEpoch(region_->Epoch());
      pb::store::TxnResolveLockResponse resp;
      ctx->SetResponse(&resp);
      return TxnEngineHelper::ResolveLock(raw_engine_, eng, ctx, 0, 0, {}, {{s_ts, c_ts}});
    };

    // Fault on Write #1 (primary pre-commit): 0 keys committed (2 / 2 / 0)!
    faulty_eng->SetFailOnWriteCall(1);
    EXPECT_FALSE(run_direct_batch_resolve(1000, 1020, faulty_eng).ok());
    {
      auto d1 = ServiceTxnDump(k_a, end_ab);
      EXPECT_EQ(d1.data_keys_size(), 2);
      EXPECT_EQ(d1.lock_keys_size(), 2);
      EXPECT_EQ(d1.write_keys_size(), 0);
    }

    // Fault on Write #2 (Page 1 secondary A): primary B is ALREADY committed at 1020 (2 / 1 / 1)!
    faulty_eng->SetFailOnWriteCall(2);
    EXPECT_FALSE(run_direct_batch_resolve(1000, 1020, faulty_eng).ok());
    {
      auto d2 = ServiceTxnDump(k_a, end_ab);
      ASSERT_EQ(d2.data_keys_size(), 2);
      ASSERT_EQ(d2.lock_keys_size(), 1);
      EXPECT_EQ(d2.lock_keys(0).key(), k_a);
      ASSERT_EQ(d2.write_keys_size(), 1);
      EXPECT_EQ(d2.write_keys(0).key(), k_b);
      EXPECT_EQ(d2.write_keys(0).commit_ts(), 1020);
    }

    // Conflicting TxnCommit([B], 1000, 1030) AND TxnCommit([A], 1000, 1030) AND BatchResolveLock(1030) MUST fail!
    for (const auto &target_k : {k_b, k_a}) {
      pb::store::TxnCommitRequest creq;
      pb::store::TxnCommitResponse cresp;
      *creq.mutable_context() = MakeContext();
      creq.set_start_ts(1000);
      creq.set_commit_ts(1030);
      creq.add_keys(target_k);
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, creq,
                           cresp);
      EXPECT_EQ(cresp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    }
    EXPECT_EQ(run_direct_batch_resolve(1000, 1030, mono_engine_).error_code(), pb::error::EILLEGAL_PARAMTETERS);

    // Expired rollback attempts (BatchRollback([A]), BatchResolveLock(C=0), CheckTxnStatus(B)) cannot rollback!
    {
      pb::store::TxnBatchRollbackRequest rbreq;
      pb::store::TxnBatchRollbackResponse rbresp;
      *rbreq.mutable_context() = MakeContext();
      rbreq.set_start_ts(1000);
      rbreq.add_keys(k_a);
      CallStoreServiceSync(
          [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnBatchRollback(c, rq, rp, d); }, rbreq, rbresp);
      EXPECT_EQ(rbresp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    }
    EXPECT_EQ(run_direct_batch_resolve(1000, 0, mono_engine_).error_code(), pb::error::EILLEGAL_PARAMTETERS);

    // Before retry finishes A, TxnScan@1025 reports A's lock conflict rather than returning a fractured 1-row result!
    {
      auto mid_scan = ServiceTxnScan(k_a, end_ab, 1025);
      EXPECT_EQ(mid_scan.error().errcode(), pb::error::OK);
      EXPECT_TRUE(mid_scan.txn_result().has_locked());
      EXPECT_EQ(mid_scan.kvs_size(), 0);
    }

    // Retrying original C=1020 completes A@1020 -> 2 / 0 / 2, both committed at 1020!
    ASSERT_TRUE(run_direct_batch_resolve(1000, 1020, mono_engine_).ok());
    {
      auto df = ServiceTxnDump(k_a, end_ab);
      EXPECT_EQ(df.data_keys_size(), 2);
      EXPECT_EQ(df.lock_keys_size(), 0);
      ASSERT_EQ(df.write_keys_size(), 2);
      EXPECT_EQ(df.write_keys(0).commit_ts(), 1020);
      EXPECT_EQ(df.write_keys(1).commit_ts(), 1020);
    }
    auto scan_before = ServiceTxnScan(k_a, end_ab, 1019);
    EXPECT_EQ(scan_before.error().errcode(), pb::error::OK);
    EXPECT_FALSE(scan_before.txn_result().has_locked());
    EXPECT_EQ(scan_before.kvs_size(), 0);

    auto scan_after = ServiceTxnScan(k_a, end_ab, 1025);
    ASSERT_EQ(scan_after.error().errcode(), pb::error::OK);
    EXPECT_FALSE(scan_after.txn_result().has_locked());
    ASSERT_EQ(scan_after.kvs_size(), 2);
    EXPECT_EQ(scan_after.kvs(0).key(), k_a);
    EXPECT_EQ(scan_after.kvs(0).value(), val_512);
    EXPECT_EQ(scan_after.kvs(1).key(), k_b);
    EXPECT_EQ(scan_after.kvs(1).value(), val_512);
  }

  // 2. 4-key paginated fault injection (middle page Write #3 and last page Write #4, limit=1, primary on last key):
  for (int fail_call : {3, 4}) {
    const std::string prefix = (fail_call == 3) ? "r6_p02_mid_" : "r6_p02_last_";
    const std::string k0 = MakeUserKey(prefix + "0");
    const std::string k1 = MakeUserKey(prefix + "1");
    const std::string k2 = MakeUserKey(prefix + "2");
    const std::string pk = MakeUserKey(prefix + "3_pk");
    const std::string end_p = MakeUserKey(prefix + "z");
    const int64_t s_ts = (fail_call == 3) ? 2100 : 2200;
    const int64_t c_ts = s_ts + 20;

    ServicePrewrite(pk, {{k0, val_512}, {k1, val_512}, {k2, val_512}, {pk, val_512}}, s_ts, kUnexpiredLockTtlMs, false,
                    0);
    auto faulty_eng = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);
    faulty_eng->SetFailOnWriteCall(fail_call);
    {
      const int64_t saved_lim = FLAGS_stream_message_max_limit_size;
      FLAGS_stream_message_max_limit_size = 1;
      DEFER(FLAGS_stream_message_max_limit_size = saved_lim);
      auto ctx = std::make_shared<Context>();
      ctx->SetRegionId(kTestRegionId);
      ctx->SetRegionEpoch(region_->Epoch());
      pb::store::TxnResolveLockResponse resp;
      ctx->SetResponse(&resp);
      EXPECT_FALSE(TxnEngineHelper::ResolveLock(raw_engine_, faulty_eng, ctx, 0, 0, {}, {{s_ts, c_ts}}).ok());
      // Conflicting commit_ts and rollback both rejected; retry with c_ts finishes all 4 keys!
      EXPECT_EQ(TxnEngineHelper::ResolveLock(raw_engine_, mono_engine_, ctx, 0, 0, {}, {{s_ts, c_ts + 10}}).error_code(),
                pb::error::EILLEGAL_PARAMTETERS);
      EXPECT_EQ(TxnEngineHelper::ResolveLock(raw_engine_, mono_engine_, ctx, 0, 0, {}, {{s_ts, 0}}).error_code(),
                pb::error::EILLEGAL_PARAMTETERS);
      ASSERT_TRUE(TxnEngineHelper::ResolveLock(raw_engine_, mono_engine_, ctx, 0, 0, {}, {{s_ts, c_ts}}).ok());
    }
    EXPECT_EQ(ServiceTxnDump(k0, end_p).lock_keys_size(), 0);
    auto scan_ok = ServiceTxnScan(k0, end_p, c_ts + 5);
    ASSERT_EQ(scan_ok.error().errcode(), pb::error::OK);
    EXPECT_FALSE(scan_ok.txn_result().has_locked());
    EXPECT_EQ(scan_ok.kvs_size(), 4);
  }
}

// Round 6 P1-1: Split-batch Async Commit Prewrite preserves use_async_commit & min_commit_ts when secondaries=[] on
// secondary batches, single-batch fallback strips async flags uniformly, and Commit / explicit ResolveLock produce
// identical results and CF states regardless of key permutation ([B, C] vs [C, B]).
TEST_F(TxnOrphanLockBugTest, AsyncCommitSplitBatchPreservesModeAndResolveLockIsOrderIndependent) {
  const std::string val_512(512, 'A');

  auto call_async_prewrite = [&](const std::string &pk, const std::vector<std::string> &keys,
                                 const std::vector<std::string> &secs, bool async_flag, int64_t s_ts, int64_t min_c_ts,
                                 int64_t max_c_ts = 0) {
    pb::store::TxnPrewriteRequest req;
    pb::store::TxnPrewriteResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_primary_lock(pk);
    req.set_start_ts(s_ts);
    req.set_lock_ttl(kUnexpiredLockTtlMs);
    req.set_txn_size(3);
    req.set_use_async_commit(async_flag);
    req.set_min_commit_ts(min_c_ts);
    if (max_c_ts > 0) req.set_max_commit_ts(max_c_ts);
    for (const auto &sec : secs) req.add_secondaries(sec);
    for (const auto &k : keys) {
      auto *m = req.add_mutations();
      m->set_op(pb::store::Op::Put);
      m->set_key(k);
      m->set_value(val_512);
    }
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, req,
                         resp);
    return resp;
  };

  auto call_explicit_resolve = [&](const std::vector<std::string> &keys, int64_t s_ts, int64_t c_ts) {
    pb::store::TxnResolveLockRequest req;
    pb::store::TxnResolveLockResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_start_ts(s_ts);
    req.set_commit_ts(c_ts);
    for (const auto &k : keys) req.add_keys(k);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                         req, resp);
    return resp;
  };

  // 1. Contrast 1: split-batch Async Commit Prewrite([A], secondaries=[B]) then Prewrite([B], secondaries=[])
  //    preserves use_async_commit=true and min_commit_ts > 0 on B, rejects Commit([B]), and allows ResolveLock([B])!
  {
    const std::string k_a = MakeUserKey("r6_p11_c1_a");
    const std::string k_b = MakeUserKey("r6_p11_c1_b");
    const std::string end_c1 = MakeUserKey("r6_p11_c1_z");
    auto r_a = call_async_prewrite(k_a, {k_a}, {k_b}, /*async_flag=*/true, 3100, 3105);
    ASSERT_EQ(r_a.error().errcode(), pb::error::OK);
    EXPECT_GE(r_a.min_commit_ts(), 3105);

    auto r_b = call_async_prewrite(k_a, {k_b}, {}, /*async_flag=*/true, 3100, 3108);
    ASSERT_EQ(r_b.error().errcode(), pb::error::OK);
    EXPECT_GE(r_b.min_commit_ts(), 3108);

    auto dump = ServiceTxnDump(k_a, end_c1);
    ASSERT_EQ(dump.lock_values_size(), 2);
    EXPECT_TRUE(dump.lock_values(0).lock_info().use_async_commit());
    EXPECT_TRUE(dump.lock_values(1).lock_info().use_async_commit());

    // Ordinary Commit([B]) without uncommitted primary A is rejected, while Async Commit ResolveLock([B], 3120) succeeds!
    pb::store::TxnCommitRequest creq;
    pb::store::TxnCommitResponse cresp;
    *creq.mutable_context() = MakeContext();
    creq.set_start_ts(3100);
    creq.set_commit_ts(3120);
    creq.add_keys(k_b);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, creq,
                         cresp);
    EXPECT_EQ(cresp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);

    ASSERT_EQ(call_explicit_resolve({k_b}, 3100, 3120).error().errcode(), pb::error::OK);
    ASSERT_EQ(call_explicit_resolve({k_a}, 3100, 3120).error().errcode(), pb::error::OK);
    EXPECT_EQ(ServiceTxnScan(k_a, end_c1, 3125).kvs_size(), 2);
  }

  // 2. Contrast 2: Partial fallback where [A, C] have use_async_commit=true (secondaries=[B, C]) and [B] fell back to
  //    2PC (use_async_commit=false) — BOTH [B, C] and [C, B] (and even [C] alone!) MUST reject identically with 3/3/0!
  for (int perm = 0; perm < 2; ++perm) {
    const std::string pfx = (perm == 0) ? "r6_p11_p0_" : "r6_p11_p1_";
    const std::string k_a = MakeUserKey(pfx + "a");
    const std::string k_b = MakeUserKey(pfx + "b");
    const std::string k_c = MakeUserKey(pfx + "c");
    const std::string end_p = MakeUserKey(pfx + "z");
    const int64_t s_ts = (perm == 0) ? 3200 : 3300;

    ASSERT_EQ(call_async_prewrite(k_a, {k_a, k_c}, {k_b, k_c}, /*async_flag=*/true, s_ts, s_ts + 5).error().errcode(),
              pb::error::OK);
    // B falls back to 2PC (use_async_commit=false):
    ASSERT_EQ(call_async_prewrite(k_a, {k_b}, {}, /*async_flag=*/false, s_ts, 0).error().errcode(), pb::error::OK);

    const std::vector<std::string> order = (perm == 0) ? std::vector<std::string>{k_b, k_c}
                                                       : std::vector<std::string>{k_c, k_b};
    auto res = call_explicit_resolve(order, s_ts, s_ts + 20);
    EXPECT_EQ(res.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    EXPECT_EQ(call_explicit_resolve({k_c}, s_ts, s_ts + 20).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);

    auto dump = ServiceTxnDump(k_a, end_p);
    EXPECT_EQ(dump.data_keys_size(), 3);
    EXPECT_EQ(dump.lock_keys_size(), 3);
    EXPECT_EQ(dump.write_keys_size(), 0);

    // Committing with primary included ([C, B, A] or [A, B, C]) succeeds cleanly -> 3 / 0 / 3!
    const std::vector<std::string> full_order =
        (perm == 0) ? std::vector<std::string>{k_a, k_b, k_c} : std::vector<std::string>{k_c, k_b, k_a};
    ServiceCommit(full_order, s_ts, s_ts + 20);
    EXPECT_EQ(ServiceTxnScan(k_a, end_p, s_ts + 25).kvs_size(), 3);
  }
}

// Round 6 P1-2: Setting gc_stop=true during the final CheckLockForTxnGc lock_cf scan aborts before submitting any
// Engine::Write, and RegularDoGcHandler neither overwrites a newer gc_stop=true nor marks failed rounds accomplished.
TEST_F(TxnOrphanLockBugTest, GcStopDuringFinalLockScanAndRegularDoGcHandlerPreservesStopAndErrors) {
  const std::string k_a = MakeUserKey("r6_p12_a");
  const std::string end_a = MakeUserKey("r6_p12_z");
  const std::string v1(512, '1');
  const std::string v2(512, '2');

  ServicePrewrite(k_a, {{k_a, v1}}, 1000, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_a}, 1000, 1010);
  ServicePrewrite(k_a, {{k_a, v2}}, 1030, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_a}, 1030, 1040);

  // 1. Exact P1-2 reproduction: on the 2nd lock_cf iterator creation (inside DoFinalWorkForTxnGc -> CheckLockForTxnGc),
  //    flip gc_stop=true -> 0 Engine::Write calls, both Put@1010 and Put@1040 and both Data entries remain intact!
  auto sp = std::make_shared<GCSafePoint>();
  sp->SetGcFlagAndSafePointTs(0, false, 1050);

  ReadFaultConfig rcfg;
  rcfg.on_new_iterator_hook = [&](const std::string &cf_name, int nth) {
    if (cf_name == Constant::kTxnLockCF && nth == 2) {
      sp->SetGcStop(true);
    }
  };
  auto fault_raw = std::make_shared<FaultInjectingRawEngine>(raw_engine_, &rcfg);
  auto counting_eng = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);
  auto ctx = std::make_shared<Context>();
  ctx->SetRegionId(kTestRegionId);
  pb::store::TxnGcResponse gc_resp;
  ctx->SetResponse(&gc_resp);

  ASSERT_TRUE(
      TxnEngineHelper::DoGcCoreTxn(fault_raw, counting_eng, ctx, pb::common::STORE_REGION, 1050, sp, k_a, end_a).ok());
  EXPECT_TRUE(sp->GetGcStop());
  EXPECT_EQ(counting_eng->WriteCallCount(), 0);
  {
    auto dump = ServiceTxnDump(k_a, end_a);
    EXPECT_EQ(dump.data_keys_size(), 2);
    EXPECT_EQ(dump.lock_keys_size(), 0);
    EXPECT_EQ(dump.write_keys_size(), 2);
  }

  // 2. RegularDoGcHandler preserves stopped tenants and fails to mark LastAccomplishedSafePointTs when GC errors,
  //    then reclaims cleanly once resumed!
  auto gc_sp_mgr = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  gc_sp_mgr->SetGcFlagAndSafePointTs({{0, 1050}, {7, 1050}}, /*gc_stop=*/false);
  gc_sp_mgr->SetGcStop(7, true);

  // Inject a temporary malformed WriteInfo on a separate key so tenant 0's RegularDoGcHandler round fails.
  const std::string k_bad = MakeUserKey("r6_p12_bad");
  pb::store::WriteInfo bad_wi;
  bad_wi.set_start_ts(1020);
  bad_wi.set_op(pb::store::Op::Delete);
  bad_wi.set_short_value("bad");
  pb::common::KeyValue bad_wkv;
  bad_wkv.set_key(mvcc::Codec::EncodeKey(k_bad, 1030));
  bad_wkv.set_value(bad_wi.SerializeAsString());
  ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, bad_wkv).ok());

  TxnEngineHelper::RegularDoGcHandler(nullptr);
  EXPECT_TRUE(gc_sp_mgr->GetGcStop(7));
  EXPECT_EQ(gc_sp_mgr->GetLastAccomplishedSafePointTs(0), 0);

  // Remove malformed record, run RegularDoGcHandler again -> tenant 7 stays stopped, tenant 0 accomplishes SP=1050!
  ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnWriteCF, bad_wkv.key()).ok());
  TxnEngineHelper::RegularDoGcHandler(nullptr);
  EXPECT_TRUE(gc_sp_mgr->GetGcStop(7));
  EXPECT_EQ(gc_sp_mgr->GetLastAccomplishedSafePointTs(0), 1050);
  {
    auto dump_after = ServiceTxnDump(k_a, end_a);
    EXPECT_EQ(dump_after.data_keys_size(), 1);
    EXPECT_EQ(dump_after.write_keys_size(), 1);
  }
}

// Round 6 P1-3: In-flight Prewrite and PessimisticLock requests (both in-region and cross-region primaries) are
// strictly serialized against GC safe-point publication + snapshot acquisition without holding key latches in GC wait.
TEST_F(TxnOrphanLockBugTest, InFlightPrewriteAndPessimisticLockFencedAgainstConcurrentGcSnapshot) {
  const std::string val_512(512, 'F');

  // 1. Exact P1-3 reproduction: Prewrite(S=1000) passes initial SP check while holding A's latch, then BeforeWriteHook
  //    runs DoGcCoreTxn(SP=1040) to completion before Prewrite's Engine::Write executes -> Prewrite is rejected,
  //    0/0/0 in CFs, and Commit(1000, 1020) returns txn_not_found!
  for (bool cross_region_pk : {false, true}) {
    const std::string pfx = cross_region_pk ? "r6_p13_xpk_" : "r6_p13_inpk_";
    const std::string k_a = MakeUserKey(pfx + "a");
    const std::string end_a = MakeUserKey(pfx + "z");
    const std::string pk = cross_region_pk ? (Helper::HexToString("74000000000001c599") + "remote_pk") : k_a;
    const int64_t s_ts = cross_region_pk ? 1100 : 1000;
    const int64_t sp_ts = s_ts + 40;

    auto hook_eng = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);
    hook_eng->SetBeforeWriteHook([&](int call_idx) {
      if (call_idx == 1) {
        auto sp = std::make_shared<GCSafePoint>();
        sp->SetGcFlagAndSafePointTs(0, false, sp_ts);
        auto gc_ctx = std::make_shared<Context>();
        gc_ctx->SetRegionId(kTestRegionId);
        pb::store::TxnGcResponse gc_resp;
        gc_ctx->SetResponse(&gc_resp);
        EXPECT_TRUE(TxnEngineHelper::DoGcCoreTxn(raw_engine_, mono_engine_, gc_ctx, pb::common::STORE_REGION, sp_ts, sp,
                                                 k_a, end_a)
                        .ok());
      }
    });

    LatchContext hold_a(region_, {k_a});
    ServiceHelper::LatchesAcquire(hold_a, true);
    {
      DEFER(ServiceHelper::LatchesRelease(hold_a));
      auto ctx = std::make_shared<Context>();
      ctx->SetRegionId(kTestRegionId);
      ctx->SetRegionEpoch(region_->Epoch());
      pb::store::TxnPrewriteResponse pre_resp;
      ctx->SetResponse(&pre_resp);
      pb::store::Mutation mut;
      mut.set_op(pb::store::Op::Put);
      mut.set_key(k_a);
      mut.set_value(val_512);
      auto pre_st = TxnEngineHelper::Prewrite(raw_engine_, hook_eng, ctx, region_, {mut}, pk, s_ts, kUnexpiredLockTtlMs,
                                              1, false, 0, 0, {}, {}, {}, {}, false);
      EXPECT_EQ(pre_st.error_code(), pb::error::EILLEGAL_PARAMTETERS);
      EXPECT_EQ(pre_resp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    }

    auto dump = ServiceTxnDump(k_a, end_a);
    EXPECT_EQ(dump.data_keys_size(), 0);
    EXPECT_EQ(dump.lock_keys_size(), 0);
    EXPECT_EQ(dump.write_keys_size(), 0);

    // Same fence on PessimisticLock:
    const std::string k_pes = MakeUserKey(pfx + "pes");
    const std::string end_pes = MakeUserKey(pfx + "pez");
    const int64_t pes_s = sp_ts + 10;
    const int64_t pes_sp = sp_ts + 50;
    auto pes_hook_eng = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);
    pes_hook_eng->SetBeforeWriteHook([&](int call_idx) {
      if (call_idx == 1) {
        auto sp = std::make_shared<GCSafePoint>();
        sp->SetGcFlagAndSafePointTs(0, false, pes_sp);
        auto gc_ctx = std::make_shared<Context>();
        gc_ctx->SetRegionId(kTestRegionId);
        pb::store::TxnGcResponse gc_resp;
        gc_ctx->SetResponse(&gc_resp);
        EXPECT_TRUE(TxnEngineHelper::DoGcCoreTxn(raw_engine_, mono_engine_, gc_ctx, pb::common::STORE_REGION, pes_sp,
                                                 sp, k_pes, end_pes)
                        .ok());
      }
    });
    {
      auto ctx = std::make_shared<Context>();
      ctx->SetRegionId(kTestRegionId);
      ctx->SetRegionEpoch(region_->Epoch());
      pb::store::TxnPessimisticLockResponse presp;
      ctx->SetResponse(&presp);
      pb::store::Mutation pmut;
      pmut.set_op(pb::store::Op::Lock);
      pmut.set_key(k_pes);
      std::vector<pb::common::KeyValue> kvs;
      auto pst = TxnEngineHelper::PessimisticLock(raw_engine_, pes_hook_eng, ctx, {pmut}, pk, pes_s,
                                                  kUnexpiredLockTtlMs, pes_s, false, kvs);
      EXPECT_EQ(pst.error_code(), pb::error::EILLEGAL_PARAMTETERS);
      EXPECT_EQ(presp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    }
    EXPECT_EQ(ServiceTxnDump(k_pes, end_pes).lock_keys_size(), 0);
  }

  // 2. Reverse ordering: when an in-flight writer has ALREADY registered BeginTxnLockCreateWrite(S=2500) before
  //    PrepareGcSnapshotWithFence(SP=2540), GC waits for that writer to finish writing Lock(B, S=2500) before taking
  //    its snapshot, so GC's snapshot sees Lock(B, S=2500) and preserves Rollback(A, 2500)!
  {
    const std::string k_pk = MakeUserKey("r6_p13_rev_a");
    const std::string k_sec = MakeUserKey("r6_p13_rev_b");
    const std::string end_rev = MakeUserKey("r6_p13_rev_z");
    pb::store::WriteInfo rb_wi;
    rb_wi.set_start_ts(2500);
    rb_wi.set_op(pb::store::Op::Rollback);
    pb::common::KeyValue rb_kv;
    rb_kv.set_key(mvcc::Codec::EncodeKey(k_pk, 2500));
    rb_kv.set_value(rb_wi.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, rb_kv).ok());

    ASSERT_TRUE(region_->BeginTxnLockCreateWrite(2500).ok());
    bool inflight_registered = true;

    std::atomic<bool> gc_finished{false};
    butil::Status gc_st;
    std::thread gc_thr([&]() {
      auto sp = std::make_shared<GCSafePoint>();
      sp->SetGcFlagAndSafePointTs(0, false, 2540);
      auto gc_ctx = std::make_shared<Context>();
      gc_ctx->SetRegionId(kTestRegionId);
      pb::store::TxnGcResponse gc_resp;
      gc_ctx->SetResponse(&gc_resp);
      gc_st = TxnEngineHelper::DoGcCoreTxn(raw_engine_, mono_engine_, gc_ctx, pb::common::STORE_REGION, 2540, sp, k_pk,
                                           end_rev);
      gc_finished.store(true);
    });
    DEFER({
      if (inflight_registered) {
        region_->EndTxnLockCreateWrite(2500);
        inflight_registered = false;
      }
      if (gc_thr.joinable()) {
        gc_thr.join();
      }
    });

    // Write secondary lock S=2500 referencing k_pk before ending the registered in-flight lock write!
    InjectOrphanLock(k_sec, k_pk, 2500, kUnexpiredLockTtlMs, pb::store::Op::Put, "inline_v");
    region_->EndTxnLockCreateWrite(2500);
    inflight_registered = false;
    gc_thr.join();

    ASSERT_TRUE(gc_st.ok()) << gc_st.error_str();
    // Because GC waited to take its snapshot until Lock(k_sec, 2500) landed, Rollback(k_pk, 2500) was preserved!
    EXPECT_EQ(ServiceTxnDump(k_pk, end_rev).write_keys_size(), 1);
  }
}

// Round 6 P1-4: Once in-region primary is committed, Prewrite rejects appending any previously unprewritten secondary
// key (or mixed batch containing a new key) while preserving idempotent committed replay and existing-lock recovery.
TEST_F(TxnOrphanLockBugTest, PostCommitPrewriteRejectsAppendingNewSecondaryKeyWhilePreservingReplay) {
  const std::string k_a = MakeUserKey("r6_p14_a_pk");
  const std::string k_b_existing = MakeUserKey("r6_p14_b_exist");
  const std::string k_c_new = MakeUserKey("r6_p14_c_new");
  const std::string end_k = MakeUserKey("r6_p14_z");
  const std::string val_512(512, 'M');

  // Prewrite [A, B_existing] at S=1000 (txn_size=3), then commit ONLY primary A at C=1020.
  ServicePrewrite(k_a, {{k_a, val_512}, {k_b_existing, val_512}}, 1000, kUnexpiredLockTtlMs, false, 0);
  ServiceCommit({k_a}, 1000, 1020);

  // Snapshot 1050 (ignoring B_existing's lock via resolved_locks={1000} or scanning [k_a, k_b_existing)) sees A.
  EXPECT_EQ(ServiceTxnScan(k_a, k_b_existing, 1050).kvs_size(), 1);

  auto try_prewrite_batch = [&](const std::vector<std::string> &keys) {
    pb::store::TxnPrewriteRequest req;
    pb::store::TxnPrewriteResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_primary_lock(k_a);
    req.set_start_ts(1000);
    req.set_lock_ttl(kUnexpiredLockTtlMs);
    req.set_txn_size(3);
    for (const auto &k : keys) {
      auto *m = req.add_mutations();
      m->set_op(pb::store::Op::Put);
      m->set_key(k);
      m->set_value(val_512);
    }
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, req,
                         resp);
    return resp;
  };

  // 1. Row 3: Appending brand-new key C_new (alone or mixed with A or B_existing) MUST be rejected with 0 writes on C_new!
  EXPECT_EQ(try_prewrite_batch({k_c_new}).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(try_prewrite_batch({k_a, k_c_new}).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  EXPECT_EQ(try_prewrite_batch({k_b_existing, k_c_new}).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
  {
    auto dump_c = ServiceTxnDump(k_c_new, end_k);
    EXPECT_EQ(dump_c.data_keys_size(), 0);
    EXPECT_EQ(dump_c.lock_keys_size(), 0);
    EXPECT_EQ(dump_c.write_keys_size(), 0);
  }

  // 2. Row 2: Replaying Prewrite on B_existing (which ALREADY has a matching prewrite lock & data) succeeds with 0 new
  //    writes, and B_existing can then commit at C=1020!
  EXPECT_EQ(try_prewrite_batch({k_b_existing}).error().errcode(), pb::error::OK);
  EXPECT_EQ(try_prewrite_batch({k_a, k_b_existing}).error().errcode(), pb::error::OK);
  ServiceCommit({k_b_existing}, 1000, 1020);

  // 3. Row 1: Replaying Prewrite on committed [A, B_existing] is idempotent (0 locks created), while C_new is STILL
  //    absent at snapshot 1050!
  EXPECT_EQ(try_prewrite_batch({k_b_existing}).error().errcode(), pb::error::OK);
  EXPECT_EQ(try_prewrite_batch({k_a, k_b_existing}).error().errcode(), pb::error::OK);
  EXPECT_EQ(try_prewrite_batch({k_c_new}).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);

  auto final_scan = ServiceTxnScan(k_a, end_k, 1050);
  ASSERT_EQ(final_scan.error().errcode(), pb::error::OK);
  ASSERT_EQ(final_scan.kvs_size(), 2);
  EXPECT_EQ(final_scan.kvs(0).key(), k_a);
  EXPECT_EQ(final_scan.kvs(1).key(), k_b_existing);
}

// Round 6 P1-5: Malformed WriteInfo payloads (Delete with short_value, Put/Delete with write_ts <= start_ts,
// Rollback with write_ts != start_ts or short_value, non-positive timestamps, unknown op) are rejected consistently
// across SST load, Scan, BatchGet, and DoGcCoreTxn (at batch head, middle, and tail) without deleting shadowed Put+Data.
TEST_F(TxnOrphanLockBugTest, MalformedWritePayloadsRejectedAcrossGcLookaheadReadsAndBatchPositions) {
  const std::string val_512(512, 'V');
  auto gc_sp_mgr = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();

  // 1. Exact P1-5 reproduction + all malformed WriteInfo variants:
  struct BadCase {
    std::string name;
    int64_t write_offset;
    pb::store::Op op;
    int64_t start_offset;  // -1 means explicit start_ts == 0
    std::string short_val;
  };
  const std::vector<BadCase> bad_cases = {
      {"del_short", 30, pb::store::Op::Delete, 20, "bad"},
      {"del_ts_le", 20, pb::store::Op::Delete, 20, ""},
      {"put_ts_le", 20, pb::store::Op::Put, 20, "v"},
      {"rb_ts_ne", 30, pb::store::Op::Rollback, 20, ""},
      {"rb_short", 20, pb::store::Op::Rollback, 20, "bad"},
      {"put_zero_s", 30, pb::store::Op::Put, -1, "v"},
      {"op_lock", 30, pb::store::Op::Lock, 20, ""},
  };

  int64_t base_ts = 1000;
  for (const auto &bc : bad_cases) {
    const std::string k = MakeUserKey("r6_p15_v_" + bc.name);
    const std::string end_k = MakeUserKey("r6_p15_v_" + bc.name + "_z");
    ServicePrewrite(k, {{k, val_512}}, base_ts, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k}, base_ts, base_ts + 10);

    pb::store::WriteInfo bad_wi;
    bad_wi.set_start_ts(bc.start_offset < 0 ? 0 : (base_ts + bc.start_offset));
    bad_wi.set_op(bc.op);
    if (!bc.short_val.empty()) bad_wi.set_short_value(bc.short_val);
    pb::common::KeyValue bad_kv;
    bad_kv.set_key(mvcc::Codec::EncodeKey(k, base_ts + bc.write_offset));
    bad_kv.set_value(bad_wi.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, bad_kv).ok());

    EXPECT_EQ(ServiceTxnScan(k, end_k, base_ts + 50).error().errcode(), pb::error::EINTERNAL) << bc.name;
    EXPECT_EQ(ServiceTxnBatchGet({k}, base_ts + 50).error().errcode(), pb::error::EINTERNAL) << bc.name;
    gc_sp_mgr->SetGcFlagAndSafePointTs({{0, base_ts + 40}}, /*gc_stop=*/false);
    EXPECT_EQ(ServiceTxnGc(base_ts + 40).error().errcode(), pb::error::EINTERNAL) << bc.name;

    // Shadowed Put + Data + malformed record are ALL preserved (1 / 0 / 2)!
    auto dump = ServiceTxnDump(k, end_k);
    EXPECT_EQ(dump.data_keys_size(), 1) << bc.name;
    EXPECT_EQ(dump.lock_keys_size(), 0) << bc.name;
    EXPECT_EQ(dump.write_keys_size(), 2) << bc.name;

    // Clean up malformed record so subsequent iterations run cleanly.
    ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnWriteCF, bad_kv.key()).ok());
    base_ts += 100;
  }

  // 2. Malformed Delete(short_value="bad") at batch HEAD (pos=0), MIDDLE (pos=1), and TAIL (pos=2) with batch_count=2:
  //    already-flushed earlier batch has 0 dangling references, and malformed key's Put+Data remain intact!
  for (int bad_pos : {0, 1, 2}) {
    const int64_t pos_base_ts = base_ts;
    base_ts += 100;
    const std::string pfx = "r6_p15_pos" + std::to_string(bad_pos) + "_";
    std::vector<std::string> ks;
    for (int i = 0; i < 3; ++i) {
      ks.push_back(MakeUserKey(pfx + std::to_string(i)));
      ServicePrewrite(ks[i], {{ks[i], val_512}}, pos_base_ts, kUnexpiredLockTtlMs, false, 0);
      ServiceCommit({ks[i]}, pos_base_ts, pos_base_ts + 10);
      ServicePrewrite(ks[i], {{ks[i], val_512}}, pos_base_ts + 20, kUnexpiredLockTtlMs, false, 0);
      ServiceCommit({ks[i]}, pos_base_ts + 20, pos_base_ts + 30);
    }
    const std::string end_pos = MakeUserKey(pfx + "z");

    pb::store::WriteInfo bad_del;
    bad_del.set_start_ts(pos_base_ts + 35);
    bad_del.set_op(pb::store::Op::Delete);
    bad_del.set_short_value("bad");
    pb::common::KeyValue bad_kv;
    bad_kv.set_key(mvcc::Codec::EncodeKey(ks[bad_pos], pos_base_ts + 40));
    bad_kv.set_value(bad_del.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, bad_kv).ok());

    const int64_t saved_batch = FLAGS_gc_delete_batch_count;
    FLAGS_gc_delete_batch_count = 2;
    DEFER(FLAGS_gc_delete_batch_count = saved_batch);

    auto sp = std::make_shared<GCSafePoint>();
    sp->SetGcFlagAndSafePointTs(0, false, pos_base_ts + 50);
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    pb::store::TxnGcResponse gc_resp;
    ctx->SetResponse(&gc_resp);
    EXPECT_EQ(TxnEngineHelper::DoGcCoreTxn(raw_engine_, mono_engine_, ctx, pb::common::STORE_REGION, pos_base_ts + 50,
                                           sp, ks[0], end_pos)
                  .error_code(),
              pb::error::EINTERNAL);

    // Every non-bad key remains readable at pos_base_ts + 50 (zero missing Data!), and ks[bad_pos] preserved both Data!
    for (int i = 0; i < 3; ++i) {
      const std::string next_k = MakeUserKey(pfx + std::to_string(i) + "_end");
      if (i == bad_pos) {
        auto d_bad = ServiceTxnDump(ks[i], next_k);
        EXPECT_EQ(d_bad.data_keys_size(), 2);
        EXPECT_EQ(d_bad.write_keys_size(), 3);
      } else {
        auto bg_ok = ServiceTxnBatchGet({ks[i]}, pos_base_ts + 50);
        ASSERT_EQ(bg_ok.error().errcode(), pb::error::OK);
        ASSERT_EQ(bg_ok.kvs_size(), 1);
        EXPECT_EQ(bg_ok.kvs(0).value(), val_512);
      }
    }
    ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnWriteCF, bad_kv.key()).ok());
  }

  // 3. Valid Delete and valid Rollback still reclaim normally under GC!
  {
    const int64_t ok_base_ts = base_ts;
    const std::string k_ok = MakeUserKey("r6_p15_valid_del");
    const std::string end_ok = MakeUserKey("r6_p15_valid_dez");
    ServicePrewrite(k_ok, {{k_ok, val_512}}, ok_base_ts, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_ok}, ok_base_ts, ok_base_ts + 10);
    {
      pb::store::TxnPrewriteRequest dreq;
      pb::store::TxnPrewriteResponse dresp;
      *dreq.mutable_context() = MakeContext();
      dreq.set_primary_lock(k_ok);
      dreq.set_start_ts(ok_base_ts + 20);
      dreq.set_lock_ttl(kUnexpiredLockTtlMs);
      dreq.set_txn_size(1);
      auto *dm = dreq.add_mutations();
      dm->set_op(pb::store::Op::Delete);
      dm->set_key(k_ok);
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); },
                           dreq, dresp);
      ASSERT_EQ(dresp.error().errcode(), pb::error::OK);
    }
    ServiceCommit({k_ok}, ok_base_ts + 20, ok_base_ts + 30);
    gc_sp_mgr->SetGcFlagAndSafePointTs({{0, ok_base_ts + 40}}, /*gc_stop=*/false);
    ASSERT_EQ(ServiceTxnGc(ok_base_ts + 40).error().errcode(), pb::error::OK);
    auto d_ok = ServiceTxnDump(k_ok, end_ok);
    EXPECT_EQ(d_ok.data_keys_size(), 0);
    EXPECT_EQ(d_ok.write_keys_size(), 0);
  }
}

// Round 6 P2-1: Single-key lookahead version budget, periodic gc_stop responsiveness during lookahead, and encoded
// delete-batch byte cap preserve shared Data references and bound per-batch memory.
TEST_F(TxnOrphanLockBugTest, GcContainerOverheadSingleKeyLookaheadBudgetStopAndBatchByteCap) {
  const std::string k_many = MakeUserKey("r6_p21_many");
  const std::string end_many = MakeUserKey("r6_p21_manz");
  const std::string val_512(512, 'B');

  for (int i = 0; i < 10; ++i) {
    const int64_t s_ts = 1000 + i * 20;
    ServicePrewrite(k_many, {{k_many, val_512}}, s_ts, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_many}, s_ts, s_ts + 10);
  }

  // 1. Exceeding FLAGS_gc_max_single_key_lookahead_versions=5 aborts cleanly with 0 writes and preserves all 10 Data!
  {
    const int64_t saved_la = FLAGS_gc_max_single_key_lookahead_versions;
    FLAGS_gc_max_single_key_lookahead_versions = 5;
    DEFER(FLAGS_gc_max_single_key_lookahead_versions = saved_la);

    auto counting_eng = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);
    auto sp = std::make_shared<GCSafePoint>();
    sp->SetGcFlagAndSafePointTs(0, false, 1300);
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    pb::store::TxnGcResponse gc_resp;
    ctx->SetResponse(&gc_resp);
    EXPECT_EQ(TxnEngineHelper::DoGcCoreTxn(raw_engine_, counting_eng, ctx, pb::common::STORE_REGION, 1300, sp, k_many,
                                           end_many)
                  .error_code(),
              pb::error::EINTERNAL);
    EXPECT_EQ(counting_eng->WriteCallCount(), 0);
    EXPECT_EQ(ServiceTxnDump(k_many, end_many).data_keys_size(), 10);
  }

  // 2. Triggering gc_stop=true inside lookahead Next() exits promptly with 0 writes!
  {
    auto sp = std::make_shared<GCSafePoint>();
    sp->SetGcFlagAndSafePointTs(0, false, 1300);
    ReadFaultConfig rcfg;
    rcfg.on_iter_next_hook = [&](const std::string &cf_name, int nth) {
      if (cf_name == Constant::kTxnWriteCF && nth == 2) {
        sp->SetGcStop(true);
      }
    };
    auto fault_raw = std::make_shared<FaultInjectingRawEngine>(raw_engine_, &rcfg);
    auto counting_eng = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    pb::store::TxnGcResponse gc_resp;
    ctx->SetResponse(&gc_resp);
    ASSERT_TRUE(
        TxnEngineHelper::DoGcCoreTxn(fault_raw, counting_eng, ctx, pb::common::STORE_REGION, 1300, sp, k_many, end_many)
            .ok());
    EXPECT_EQ(counting_eng->WriteCallCount(), 0);
    EXPECT_EQ(ServiceTxnDump(k_many, end_many).data_keys_size(), 10);
  }

  // 3. Setting FLAGS_gc_delete_batch_max_bytes=120 segments the 9 historical (write, data) deletion pairs into
  //    multiple bounded Engine::Write calls while preserving the latest version intact!
  {
    const int64_t saved_bytes = FLAGS_gc_delete_batch_max_bytes;
    const int64_t saved_cnt = FLAGS_gc_delete_batch_count;
    FLAGS_gc_delete_batch_max_bytes = 120;
    FLAGS_gc_delete_batch_count = 10000;
    DEFER({
      FLAGS_gc_delete_batch_max_bytes = saved_bytes;
      FLAGS_gc_delete_batch_count = saved_cnt;
    });

    auto counting_eng = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);
    auto sp = std::make_shared<GCSafePoint>();
    sp->SetGcFlagAndSafePointTs(0, false, 1300);
    auto ctx = std::make_shared<Context>();
    ctx->SetRegionId(kTestRegionId);
    pb::store::TxnGcResponse gc_resp;
    ctx->SetResponse(&gc_resp);
    ASSERT_TRUE(TxnEngineHelper::DoGcCoreTxn(raw_engine_, counting_eng, ctx, pb::common::STORE_REGION, 1300, sp, k_many,
                                             end_many)
                    .ok());
    const auto batch_bytes = counting_eng->RecordedDeleteBatchBytes();
    ASSERT_EQ(batch_bytes.size(), 9U);
    for (size_t b : batch_bytes) {
      EXPECT_GT(b, 0U);
      EXPECT_LE(b, 120U);
    }
    auto dump = ServiceTxnDump(k_many, end_many);
    EXPECT_EQ(dump.data_keys_size(), 1);
    EXPECT_EQ(dump.write_keys_size(), 1);
    EXPECT_EQ(ServiceTxnScan(k_many, end_many, 1350).kvs_size(), 1);

    // Single-unit oversize policy: when FLAGS_gc_delete_batch_max_bytes (50) is smaller than a single indivisible
    // (write, data) deletion pair (~70B), DoGcCoreTxn still makes forward progress by emitting exactly 1 indivisible
    // pair per batch without splitting (write, data) across batches.
    ServicePrewrite(k_many, {{k_many, val_512}}, 1400, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_many}, 1400, 1410);
    FLAGS_gc_delete_batch_max_bytes = 50;
    sp->SetGcFlagAndSafePointTs(0, false, 1450);
    counting_eng->ClearRecordedBatches();
    ASSERT_TRUE(TxnEngineHelper::DoGcCoreTxn(raw_engine_, counting_eng, ctx, pb::common::STORE_REGION, 1450, sp, k_many,
                                             end_many)
                    .ok());
    EXPECT_EQ(counting_eng->RecordedDeleteBatchBytes().size(), 1U);
    EXPECT_EQ(ServiceTxnDump(k_many, end_many).data_keys_size(), 1);
    EXPECT_EQ(ServiceTxnScan(k_many, end_many, 1500).kvs_size(), 1);
  }
}

// Round 6 P2-2: STORE, INDEX, and DOCUMENT transaction entry points share ServiceHelper::BuildTxnMutationLatchKeys,
// latching the actual encoded mutation.key() (never decimal vector/document IDs) plus in-region primary_lock in sorted
// deduplicated order so concurrent Commit/CheckTxnStatus/ResolveLock/GC serialize identically on the physical key.
TEST_F(TxnOrphanLockBugTest, CrossServiceTxnLatchKeyConsistencyAcrossStoreIndexAndDocument) {
  const std::string pk_in = MakeUserKey("r6_p22_a_pk");
  const std::string sec_key = MakeUserKey("r6_p22_b_sec");
  const std::string pk_out = Helper::HexToString("74000000000001c599") + "out_pk";

  pb::store::TxnPrewriteRequest vec_req;
  vec_req.set_primary_lock(pk_in);
  {
    auto *m1 = vec_req.add_mutations();
    m1->set_op(pb::store::Op::Put);
    m1->set_key(sec_key);
    m1->mutable_vector()->set_id(888888);
    auto *m2 = vec_req.add_mutations();
    m2->set_op(pb::store::Op::Put);
    m2->set_key(sec_key);
    m2->mutable_vector()->set_id(888888);
  }
  std::vector<std::string> raw_mut_keys;
  auto latch_keys_in =
      ServiceHelper::BuildTxnMutationLatchKeys(region_, vec_req.mutations(), vec_req.primary_lock(), &raw_mut_keys);
  // Must use actual encoded mutation.key() (NOT "888888") and include in-region primary_lock in sorted unique order!
  ASSERT_EQ(latch_keys_in.size(), 2U);
  EXPECT_EQ(latch_keys_in[0], pk_in);
  EXPECT_EQ(latch_keys_in[1], sec_key);
  ASSERT_EQ(raw_mut_keys.size(), 2U);
  EXPECT_EQ(raw_mut_keys[0], sec_key);

  auto latch_keys_out = ServiceHelper::BuildTxnMutationLatchKeys(region_, vec_req.mutations(), pk_out);
  ASSERT_EQ(latch_keys_out.size(), 1U);
  EXPECT_EQ(latch_keys_out[0], sec_key);

  // Verify real mutual exclusion: holding BuildTxnMutationLatchKeys(region_, [sec_key], pk_in) blocks concurrent
  // CheckTxnStatus(pk_in) rollback until the secondary prewrite latch is released!
  ServicePrewrite(pk_in, {{pk_in, std::string(512, 'I')}}, 4000, /*lock_ttl=*/1, false, 0);
  LatchContext idx_doc_latch(region_, latch_keys_in);
  ServiceHelper::LatchesAcquire(idx_doc_latch, true);
  bool idx_held = true;

  std::promise<void> blocked_pk_promise;
  auto blocked_pk_future = blocked_pk_promise.get_future();
  std::atomic<bool> blocked_pk_notified{false};
  ServiceHelper::SetLatchOnBlockedHookForTest([&](const std::vector<std::string> &blocked_keys) {
    if (std::find(blocked_keys.begin(), blocked_keys.end(), pk_in) != blocked_keys.end() &&
        !blocked_pk_notified.exchange(true)) {
      blocked_pk_promise.set_value();
    }
  });

  std::atomic<bool> check_done{false};
  pb::store::TxnCheckTxnStatusResponse cresp;
  std::thread check_thr([&]() {
    pb::store::TxnCheckTxnStatusRequest creq;
    *creq.mutable_context() = MakeContext();
    creq.set_primary_key(pk_in);
    creq.set_lock_ts(4000);
    creq.set_caller_start_ts(4010);
    creq.set_current_ts(4010 + (1000LL << 18));
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckTxnStatus(c, rq, rp, d); }, creq, cresp);
    check_done.store(true);
  });
  DEFER({
    ServiceHelper::SetLatchOnBlockedHookForTest(nullptr);
    if (idx_held) {
      ServiceHelper::LatchesRelease(idx_doc_latch);
      idx_held = false;
    }
    if (check_thr.joinable()) {
      check_thr.join();
    }
  });

  ASSERT_EQ(blocked_pk_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  ServiceHelper::SetLatchOnBlockedHookForTest(nullptr);
  EXPECT_FALSE(check_done.load());

  ServiceHelper::LatchesRelease(idx_doc_latch);
  idx_held = false;
  check_thr.join();
  EXPECT_EQ(cresp.error().errcode(), pb::error::OK);
  EXPECT_EQ(cresp.action(), pb::store::Action::TTLExpireRollback);
}

// Round 7 P0-1 (ProbeCollision): Physical write_cf slot collision at EncodeKey(key, T) between a committed Put/Delete
// at commit_ts == T and another transaction's Rollback at start_ts == T preserves BOTH records across all rollback and
// commit paths (BatchRollback, CheckTxnStatus, CheckSecondaryLocks, ResolveLock, 1PC/2PC reverse order, and TxnGc).
TEST_F(TxnOrphanLockBugTest, WriteCfPhysicalSlotCollisionPreservesCommittedRecordAndOverlappedRollback) {
  const std::string val_512(512, 'W');
  const std::string val_512_b(512, 'X');

  // 1. Exact ProbeCollision: 1PC Prewrite at start_ts=1000 commits at one_pc_commit_ts=1001; second transaction at
  //    start_ts=1001 gets WriteConflict and executes TxnBatchRollback(A, 1001). Snapshot 1100 MUST still read 1 row,
  //    while late Prewrite/Commit for start_ts=1001 sees SelfRolledBack!
  {
    const std::string k_a = MakeUserKey("r7_p01_a_1pc");
    const std::string end_a = MakeUserKey("r7_p01_a_1pz");
    region_->SetTxnAccessMaxTs(0);

    pb::store::TxnPrewriteRequest p1_req;
    pb::store::TxnPrewriteResponse p1_resp;
    *p1_req.mutable_context() = MakeContext();
    p1_req.set_primary_lock(k_a);
    p1_req.set_start_ts(1000);
    p1_req.set_lock_ttl(kUnexpiredLockTtlMs);
    p1_req.set_txn_size(1);
    p1_req.set_try_one_pc(true);
    auto *m1 = p1_req.add_mutations();
    m1->set_op(pb::store::Op::Put);
    m1->set_key(k_a);
    m1->set_value(val_512);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); },
                         p1_req, p1_resp);
    ASSERT_EQ(p1_resp.error().errcode(), pb::error::OK);
    ASSERT_EQ(p1_resp.one_pc_commit_ts(), 1001);
    ASSERT_EQ(ServiceTxnScan(k_a, end_a, 1100).kvs_size(), 1);

    pb::store::TxnPrewriteRequest p2_req = p1_req;
    pb::store::TxnPrewriteResponse p2_resp;
    p2_req.set_start_ts(1001);
    p2_req.set_try_one_pc(false);
    p2_req.mutable_mutations(0)->set_value(val_512_b);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); },
                         p2_req, p2_resp);
    ASSERT_EQ(p2_resp.error().errcode(), pb::error::OK);
    ASSERT_EQ(p2_resp.txn_result_size(), 1);
    EXPECT_EQ(p2_resp.txn_result(0).write_conflict().reason(), pb::store::WriteConflict_Reason_Optimistic);

    pb::store::TxnBatchRollbackRequest rb_req;
    pb::store::TxnBatchRollbackResponse rb_resp;
    *rb_req.mutable_context() = MakeContext();
    rb_req.set_start_ts(1001);
    rb_req.add_keys(k_a);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnBatchRollback(c, rq, rp, d); }, rb_req, rb_resp);
    ASSERT_EQ(rb_resp.error().errcode(), pb::error::OK);

    // T1 (1000 -> 1001) MUST remain intact and readable!
    auto scan_after = ServiceTxnScan(k_a, end_a, 1100);
    ASSERT_EQ(scan_after.error().errcode(), pb::error::OK);
    ASSERT_EQ(scan_after.kvs_size(), 1);
    EXPECT_EQ(scan_after.kvs(0).value(), val_512);
    auto bg_after = ServiceTxnBatchGet({k_a}, 1100);
    ASSERT_EQ(bg_after.error().errcode(), pb::error::OK);
    ASSERT_EQ(bg_after.kvs_size(), 1);
    EXPECT_EQ(bg_after.kvs(0).value(), val_512);

    // T2 (start_ts=1001) MUST still be protected by overlapped rollback against late Prewrite / PessimisticLock / Commit!
    pb::store::TxnPrewriteResponse p2_retry_resp;
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); },
                         p2_req, p2_retry_resp);
    ASSERT_EQ(p2_retry_resp.txn_result_size(), 1);
    EXPECT_EQ(p2_retry_resp.txn_result(0).write_conflict().reason(), pb::store::WriteConflict_Reason_SelfRolledBack);

    pb::store::TxnCommitRequest c2_req;
    pb::store::TxnCommitResponse c2_resp;
    *c2_req.mutable_context() = MakeContext();
    c2_req.set_start_ts(1001);
    c2_req.set_commit_ts(1050);
    c2_req.add_keys(k_a);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, c2_req,
                         c2_resp);
    EXPECT_EQ(c2_resp.txn_result().write_conflict().reason(), pb::store::WriteConflict_Reason_SelfRolledBack);
  }

  // 2. MarkRollBackOnMissingLock paths (CheckTxnStatus rollback_if_not_exist=true & CheckSecondaryLocks missing lock)
  //    AND pessimistic prewrite + TTL rollback colliding with an existing Put@T.
  {
    const std::string k_c = MakeUserKey("r7_p01_c_mark");
    const std::string k_s = MakeUserKey("r7_p01_d_sec");
    const std::string k_p = MakeUserKey("r7_p01_e_pes");
    const std::string end_p = MakeUserKey("r7_p01_e_pez");

    ServicePrewrite(k_c, {{k_c, val_512}, {k_s, val_512}, {k_p, val_512}}, 2000, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_c, k_s, k_p}, 2000, 2050);

    // CheckTxnStatus(k_c, lock_ts=2050, rollback_if_not_exist=true)
    pb::store::TxnCheckTxnStatusRequest cs_req;
    pb::store::TxnCheckTxnStatusResponse cs_resp;
    *cs_req.mutable_context() = MakeContext();
    cs_req.set_primary_key(k_c);
    cs_req.set_lock_ts(2050);
    cs_req.set_caller_start_ts(2060);
    cs_req.set_current_ts(2060);
    cs_req.set_rollback_if_not_exist(true);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckTxnStatus(c, rq, rp, d); }, cs_req,
        cs_resp);
    ASSERT_EQ(cs_resp.error().errcode(), pb::error::OK);
    EXPECT_EQ(cs_resp.action(), pb::store::Action::LockNotExistRollback);

    // CheckSecondaryLocks([k_s], start_ts=2050)
    pb::store::TxnCheckSecondaryLocksRequest csl_req;
    pb::store::TxnCheckSecondaryLocksResponse csl_resp;
    *csl_req.mutable_context() = MakeContext();
    csl_req.set_start_ts(2050);
    csl_req.add_keys(k_s);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckSecondaryLocks(c, rq, rp, d); }, csl_req,
        csl_resp);
    ASSERT_EQ(csl_resp.error().errcode(), pb::error::OK);
    EXPECT_TRUE(csl_resp.txn_result().has_txn_not_found());

    // Pessimistic lock & prewrite on k_p at start_ts=2050, for_update_ts=2060, then TTL-expire rollback!
    ServicePessimisticLock(k_p, {k_p}, 2050, 2060, /*lock_ttl=*/1);
    ServicePrewrite(k_p, {{k_p, val_512_b}}, 2050, /*lock_ttl=*/1, /*is_pessimistic=*/true, 2060);
    pb::store::TxnCheckTxnStatusRequest ttl_req;
    pb::store::TxnCheckTxnStatusResponse ttl_resp;
    *ttl_req.mutable_context() = MakeContext();
    ttl_req.set_primary_key(k_p);
    ttl_req.set_lock_ts(2050);
    ttl_req.set_caller_start_ts(2070);
    ttl_req.set_current_ts(2070 + (1000LL << 18));
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckTxnStatus(c, rq, rp, d); }, ttl_req,
        ttl_resp);
    ASSERT_EQ(ttl_resp.error().errcode(), pb::error::OK);
    EXPECT_EQ(ttl_resp.action(), pb::store::Action::TTLExpireRollback);

    // All three keys k_c, k_s, k_p MUST still read val_512 at 2100 AND report SelfRolledBack for start_ts=2050!
    auto scan_3 = ServiceTxnScan(k_c, end_p, 2100);
    ASSERT_EQ(scan_3.error().errcode(), pb::error::OK);
    ASSERT_EQ(scan_3.kvs_size(), 3);
    for (int i = 0; i < 3; ++i) {
      EXPECT_EQ(scan_3.kvs(i).value(), val_512);
    }
    for (const auto &k : {k_c, k_s, k_p}) {
      pb::store::TxnPrewriteRequest pr;
      pb::store::TxnPrewriteResponse pp;
      *pr.mutable_context() = MakeContext();
      pr.set_primary_lock(k);
      pr.set_start_ts(2050);
      pr.set_lock_ttl(kUnexpiredLockTtlMs);
      pr.set_txn_size(1);
      auto *m = pr.add_mutations();
      m->set_op(pb::store::Op::Put);
      m->set_key(k);
      m->set_value(val_512_b);
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, pr,
                           pp);
      ASSERT_EQ(pp.txn_result_size(), 1);
      EXPECT_EQ(pp.txn_result(0).write_conflict().reason(), pb::store::WriteConflict_Reason_SelfRolledBack);
    }
  }

  // 3. Reverse write order (Rollback(T=3050) FIRST, then Commit(start_ts=3000, commit_ts=3050) SECOND) + GC cross-key
  //    secondary lock retention on overlapped rollback!
  {
    const std::string k_rev = MakeUserKey("r7_p01_f_rev_pk");
    const std::string k_sec = MakeUserKey("r7_p01_g_rev_sec");
    const std::string end_rev = MakeUserKey("r7_p01_g_rev_sez");

    // Prewrite T1 (start_ts=3000) on k_rev.
    ServicePrewrite(k_rev, {{k_rev, val_512}}, 3000, kUnexpiredLockTtlMs, false, 0);
    // T2 (start_ts=3050) prewrites secondary k_sec (primary=k_rev), fails on k_rev, and marks missing-lock rollback
    // on k_rev at 3050 BEFORE T1 commits at 3050!
    ServicePrewrite(k_rev, {{k_sec, val_512_b}}, 3050, kUnexpiredLockTtlMs, false, 0);
    {
      pb::store::TxnCheckTxnStatusRequest creq;
      pb::store::TxnCheckTxnStatusResponse cresp;
      *creq.mutable_context() = MakeContext();
      creq.set_primary_key(k_rev);
      creq.set_lock_ts(3050);
      creq.set_caller_start_ts(3055);
      creq.set_current_ts(3055);
      creq.set_rollback_if_not_exist(true);
      CallStoreServiceSync(
          [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckTxnStatus(c, rq, rp, d); }, creq,
          cresp);
      // Note: k_rev is currently locked by 3000 != 3050, so CheckTxnStatus(rollback_if_not_exist=true) marks Rollback@3050!
      ASSERT_EQ(cresp.error().errcode(), pb::error::OK);
      EXPECT_EQ(cresp.action(), pb::store::Action::LockNotExistRollback);
    }

    // Now T1 commits at commit_ts = 3050 (exact same physical write_cf slot as T2's Rollback@3050)!
    ServiceCommit({k_rev}, 3000, 3050);

    // Both T1's Put@3050 AND T2's Rollback@3050 are preserved!
    auto bg_t1 = ServiceTxnBatchGet({k_rev}, 3060);
    ASSERT_EQ(bg_t1.error().errcode(), pb::error::OK);
    ASSERT_EQ(bg_t1.kvs_size(), 1);
    EXPECT_EQ(bg_t1.kvs(0).value(), val_512);

    // Attempting to commit T2's secondary k_sec MUST fail because primary k_rev has overlapped Rollback@3050!
    {
      pb::store::TxnCommitRequest c_t2;
      pb::store::TxnCommitResponse r_t2;
      *c_t2.mutable_context() = MakeContext();
      c_t2.set_start_ts(3050);
      c_t2.set_commit_ts(3070);
      c_t2.add_keys(k_sec);
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, c_t2,
                           r_t2);
      EXPECT_EQ(r_t2.txn_result().write_conflict().reason(), pb::store::WriteConflict_Reason_SelfRolledBack);
    }

    // Overwrite k_rev with a newer version T3 (3080 -> 3090) and run GC at 3100 while k_sec still holds lock_ts=3050:
    // GC MUST retain k_rev@3050 (and its Data) because k_sec's lock references overlapped rollback 3050 on k_rev!
    ServicePrewrite(k_rev, {{k_rev, val_512_b}}, 3080, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_rev}, 3080, 3090);
    auto gc_sp_mgr = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
    gc_sp_mgr->SetGcFlagAndSafePointTs({{0, 3100}}, /*gc_stop=*/false);
    ASSERT_EQ(ServiceTxnGc(3100).error().errcode(), pb::error::OK);
    EXPECT_EQ(ServiceTxnDump(k_rev, end_rev).write_keys_size(), 2);

    // Resolve k_sec's stale lock (rollback) and re-run GC at 3100 -> k_rev@3050 is now reclaimed cleanly!
    {
      pb::store::TxnResolveLockRequest rreq;
      pb::store::TxnResolveLockResponse rresp;
      *rreq.mutable_context() = MakeContext();
      rreq.set_start_ts(3050);
      rreq.set_commit_ts(0);
      rreq.add_keys(k_sec);
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                           rreq, rresp);
      ASSERT_EQ(rresp.error().errcode(), pb::error::OK);
    }
    gc_sp_mgr->SetGcFlagAndSafePointTs({{0, 3110}}, /*gc_stop=*/false);
    ASSERT_EQ(ServiceTxnGc(3110).error().errcode(), pb::error::OK);
    auto final_dump = ServiceTxnDump(k_rev, end_rev);
    EXPECT_EQ(final_dump.lock_keys_size(), 0);
    EXPECT_EQ(final_dump.data_keys_size(), 1);
    EXPECT_EQ(final_dump.write_keys_size(), 1);
  }
}

// Round 7 P0-2 (ProbeAsyncConflictingCommit, ProbeAsyncRollback, ProbeAsyncHigherSecondary): In-region Async Commit
// transactions enforce a single consistent decision and commit_ts >= max(min_commit_ts across primary & secondaries).
TEST_F(TxnOrphanLockBugTest, InRegionAsyncCommitEnforcesSingleDecisionAndSecondaryMinCommitTs) {
  const std::string val_512(512, 'M');

  auto async_prewrite = [&](const std::string &pk, const std::string &key, int64_t start_ts, int64_t min_commit_ts,
                            const std::vector<std::string> &secs) {
    pb::store::TxnPrewriteRequest req;
    pb::store::TxnPrewriteResponse resp;
    *req.mutable_context() = MakeContext();
    req.set_primary_lock(pk);
    req.set_start_ts(start_ts);
    req.set_lock_ttl(1);
    req.set_txn_size(2);
    req.set_use_async_commit(true);
    req.set_min_commit_ts(min_commit_ts);
    for (const auto &s : secs) {
      req.add_secondaries(s);
    }
    auto *m = req.add_mutations();
    m->set_op(pb::store::Op::Put);
    m->set_key(key);
    m->set_value(val_512);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); }, req,
                         resp);
    ASSERT_EQ(resp.error().errcode(), pb::error::OK) << resp.error().ShortDebugString();
    ASSERT_EQ(resp.txn_result_size(), 0);
  };

  // 1. ProbeAsyncConflictingCommit & ProbeAsyncRollback: after ResolveLock(B, 3100, 3120), primary A CANNOT commit at
  //    3130 and CANNOT roll back via ResolveLock(A, 0), BatchRollback(A), BatchResolveLock(0), or CheckTxnStatus!
  {
    const std::string k_a = MakeUserKey("r7_p02_c1_a");
    const std::string k_b = MakeUserKey("r7_p02_c1_b");
    const std::string end_b = MakeUserKey("r7_p02_c1_z");
    region_->SetTxnAccessMaxTs(3100);

    async_prewrite(k_a, k_a, 3100, 3101, {k_b});
    async_prewrite(k_a, k_b, 3100, 3101, {});

    {
      pb::store::TxnResolveLockRequest rreq;
      pb::store::TxnResolveLockResponse rresp;
      *rreq.mutable_context() = MakeContext();
      rreq.set_start_ts(3100);
      rreq.set_commit_ts(3120);
      rreq.add_keys(k_b);
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                           rreq, rresp);
      ASSERT_EQ(rresp.error().errcode(), pb::error::OK);
    }

    // Conflicting commit_ts = 3130 on primary A -> rejected!
    {
      pb::store::TxnCommitRequest creq;
      pb::store::TxnCommitResponse cresp;
      *creq.mutable_context() = MakeContext();
      creq.set_start_ts(3100);
      creq.set_commit_ts(3130);
      creq.add_keys(k_a);
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, creq,
                           cresp);
      EXPECT_EQ(cresp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    }
    {
      pb::store::TxnResolveLockRequest rreq;
      pb::store::TxnResolveLockResponse rresp;
      *rreq.mutable_context() = MakeContext();
      rreq.set_start_ts(3100);
      rreq.set_commit_ts(3130);
      rreq.add_keys(k_a);
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                           rreq, rresp);
      EXPECT_EQ(rresp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    }

    // Rollback attempts on primary A -> ALL rejected!
    {
      pb::store::TxnResolveLockRequest rreq;
      pb::store::TxnResolveLockResponse rresp;
      *rreq.mutable_context() = MakeContext();
      rreq.set_start_ts(3100);
      rreq.set_commit_ts(0);
      rreq.add_keys(k_a);
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                           rreq, rresp);
      EXPECT_EQ(rresp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    }
    {
      pb::store::TxnResolveLockRequest breq;
      pb::store::TxnResolveLockResponse bresp;
      *breq.mutable_context() = MakeContext();
      auto *ti = breq.add_txn_infos();
      ti->set_start_ts(3100);
      ti->set_commit_ts(0);
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnResolveLock(c, rq, rp, d); },
                           breq, bresp);
      EXPECT_EQ(bresp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    }
    {
      pb::store::TxnBatchRollbackRequest rbreq;
      pb::store::TxnBatchRollbackResponse rbresp;
      *rbreq.mutable_context() = MakeContext();
      rbreq.set_start_ts(3100);
      rbreq.add_keys(k_a);
      CallStoreServiceSync(
          [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnBatchRollback(c, rq, rp, d); }, rbreq, rbresp);
      EXPECT_EQ(rbresp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    }
    {
      pb::store::TxnCheckTxnStatusRequest csreq;
      pb::store::TxnCheckTxnStatusResponse csresp;
      *csreq.mutable_context() = MakeContext();
      csreq.set_primary_key(k_a);
      csreq.set_lock_ts(3100);
      csreq.set_caller_start_ts(3150);
      csreq.set_current_ts(3150 + (1000LL << 18));
      csreq.set_force_sync_commit(true);
      CallStoreServiceSync(
          [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCheckTxnStatus(c, rq, rp, d); }, csreq,
          csresp);
      EXPECT_EQ(csresp.error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    }

    // Committing primary A at the matching commit_ts = 3120 succeeds cleanly!
    ServiceCommit({k_a}, 3100, 3120);
    EXPECT_EQ(ServiceTxnScan(k_a, end_b, 3119).kvs_size(), 0);
    EXPECT_EQ(ServiceTxnScan(k_a, end_b, 3120).kvs_size(), 2);
    EXPECT_EQ(ServiceTxnDump(k_a, end_b).lock_keys_size(), 0);
  }

  // 2. ProbeAsyncHigherSecondary: secondary B has min_commit_ts = 3240 while primary A has min_commit_ts = 3201.
  //    Commit(A, 3200, 3220) MUST return commit_ts_expired(min_commit_ts=3240) with 0 writes so both A and B commit at
  //    3240 without wedging!
  {
    const std::string k_a = MakeUserKey("r7_p02_c2_a");
    const std::string k_b = MakeUserKey("r7_p02_c2_b");
    const std::string end_b = MakeUserKey("r7_p02_c2_z");
    region_->SetTxnAccessMaxTs(3200);

    async_prewrite(k_a, k_a, 3200, 3201, {k_b});
    async_prewrite(k_a, k_b, 3200, 3240, {});

    pb::store::TxnCommitRequest c_low;
    pb::store::TxnCommitResponse r_low;
    *c_low.mutable_context() = MakeContext();
    c_low.set_start_ts(3200);
    c_low.set_commit_ts(3220);
    c_low.add_keys(k_a);
    CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, c_low,
                         r_low);
    ASSERT_EQ(r_low.error().errcode(), pb::error::OK);
    ASSERT_TRUE(r_low.txn_result().has_commit_ts_expired());
    EXPECT_EQ(r_low.txn_result().commit_ts_expired().min_commit_ts(), 3240);
    EXPECT_EQ(ServiceTxnDump(k_a, end_b).write_keys_size(), 0);
    EXPECT_EQ(ServiceTxnDump(k_a, end_b).lock_keys_size(), 2);

    // Retry Commit at 3240 on both A and B -> succeeds with 0 remaining locks and 2 readable rows!
    ServiceCommit({k_a}, 3200, 3240);
    ServiceCommit({k_b}, 3200, 3240);
    EXPECT_EQ(ServiceTxnDump(k_a, end_b).lock_keys_size(), 0);
    EXPECT_EQ(ServiceTxnScan(k_a, end_b, 3239).kvs_size(), 0);
    EXPECT_EQ(ServiceTxnScan(k_a, end_b, 3240).kvs_size(), 2);
  }
}

// Round 7 P0-3 (ProbeRollbackDuringPrecommit & ProbePartialRollback): Paginated BatchResolveLock prevents secondary-only
// rollback races and persists in-region primary rollback BEFORE rolling back Page 1 secondaries.
TEST_F(TxnOrphanLockBugTest, PaginatedBatchResolveLockBlocksMidRaceRollbackAndPersistsPrimaryRollbackFirst) {
  const std::string val_512(512, 'R');
  const int64_t saved_page_limit = FLAGS_stream_message_max_limit_size;
  DEFER({
    FLAGS_stream_message_max_limit_size = saved_page_limit;
    ServiceHelper::SetLatchBeforeFirstAcquireHookForTest(nullptr);
  });

  // 1. ProbeRollbackDuringPrecommit: A is secondary (< B), B is primary, 1 lock per page.
  //    Hook between pre-flight and first latch acquire attempts secondary-only BatchRollback([A], 4000) -> REJECTED,
  //    and BatchResolveLock({4000 -> 4020}) commits both A and B cleanly at 4020!
  {
    const std::string k_a = MakeUserKey("r7_p03_c1_a_sec");
    const std::string k_b = MakeUserKey("r7_p03_c1_b_pk");
    const std::string end_b = MakeUserKey("r7_p03_c1_z");
    ServicePrewrite(k_b, {{k_a, val_512}, {k_b, val_512}}, 4000, kUnexpiredLockTtlMs, false, 0);

    std::atomic<bool> hook_fired{false};
    pb::error::Errno hook_rb_err = pb::error::OK;
    ServiceHelper::SetLatchBeforeFirstAcquireHookForTest([&]() {
      if (hook_fired.exchange(true)) {
        return;
      }
      auto rb_ctx = std::make_shared<Context>();
      rb_ctx->SetRegionId(kTestRegionId);
      pb::store::TxnBatchRollbackResponse rb_resp;
      rb_ctx->SetResponse(&rb_resp);
      auto rb_st = TxnEngineHelper::BatchRollback(raw_engine_, mono_engine_, rb_ctx, 4000, {k_a});
      hook_rb_err = static_cast<pb::error::Errno>(rb_st.error_code());
    });

    FLAGS_stream_message_max_limit_size = 1;
    auto res_ctx = std::make_shared<Context>();
    res_ctx->SetRegionId(kTestRegionId);
    pb::store::TxnResolveLockResponse res_resp;
    res_ctx->SetResponse(&res_resp);
    auto res_st = TxnEngineHelper::ResolveLock(raw_engine_, mono_engine_, res_ctx, 0, 0, {}, {{4000, 4020}});
    FLAGS_stream_message_max_limit_size = saved_page_limit;
    ServiceHelper::SetLatchBeforeFirstAcquireHookForTest(nullptr);

    EXPECT_TRUE(hook_fired.load());
    EXPECT_EQ(hook_rb_err, pb::error::EILLEGAL_PARAMTETERS);
    ASSERT_TRUE(res_st.ok()) << res_st.error_str();
    auto dump = ServiceTxnDump(k_a, end_b);
    EXPECT_EQ(dump.lock_keys_size(), 0);
    EXPECT_EQ(dump.data_keys_size(), 2);
    EXPECT_EQ(dump.write_keys_size(), 2);
    auto scan_c1 = ServiceTxnScan(k_a, end_b, 4025);
    ASSERT_EQ(scan_c1.error().errcode(), pb::error::OK) << scan_c1.error().ShortDebugString();
    EXPECT_EQ(scan_c1.kvs_size(), 2);
  }

  // 2. If the full transaction [A, B] rolls back during the pre-flight hook, BatchResolveLock({4100 -> 4120}) detects
  //    primary B's rollback under B's latch BEFORE writing any commit record!
  {
    const std::string k_a = MakeUserKey("r7_p03_c2_a_sec");
    const std::string k_b = MakeUserKey("r7_p03_c2_b_pk");
    const std::string end_b = MakeUserKey("r7_p03_c2_z");
    ServicePrewrite(k_b, {{k_a, val_512}, {k_b, val_512}}, 4100, kUnexpiredLockTtlMs, false, 0);

    std::atomic<bool> hook_fired{false};
    ServiceHelper::SetLatchBeforeFirstAcquireHookForTest([&]() {
      if (hook_fired.exchange(true)) {
        return;
      }
      auto rb_ctx = std::make_shared<Context>();
      rb_ctx->SetRegionId(kTestRegionId);
      pb::store::TxnBatchRollbackResponse rb_resp;
      rb_ctx->SetResponse(&rb_resp);
      EXPECT_TRUE(TxnEngineHelper::BatchRollback(raw_engine_, mono_engine_, rb_ctx, 4100, {k_a, k_b}).ok());
    });

    FLAGS_stream_message_max_limit_size = 1;
    auto res_ctx = std::make_shared<Context>();
    res_ctx->SetRegionId(kTestRegionId);
    pb::store::TxnResolveLockResponse res_resp;
    res_ctx->SetResponse(&res_resp);
    auto res_st = TxnEngineHelper::ResolveLock(raw_engine_, mono_engine_, res_ctx, 0, 0, {}, {{4100, 4120}});
    FLAGS_stream_message_max_limit_size = saved_page_limit;
    ServiceHelper::SetLatchBeforeFirstAcquireHookForTest(nullptr);

    EXPECT_TRUE(hook_fired.load());
    EXPECT_EQ(res_st.error_code(), pb::error::EILLEGAL_PARAMTETERS);
    auto dump = ServiceTxnDump(k_a, end_b);
    EXPECT_EQ(dump.lock_keys_size(), 0);
    EXPECT_EQ(dump.data_keys_size(), 0);
    ASSERT_EQ(dump.write_values_size(), 2);
    EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Rollback);
    EXPECT_EQ(dump.write_values(1).write_info().op(), pb::store::Op::Rollback);
    auto scan_c2 = ServiceTxnScan(k_a, end_b, 4125);
    ASSERT_EQ(scan_c2.error().errcode(), pb::error::OK) << scan_c2.error().ShortDebugString();
    EXPECT_EQ(scan_c2.kvs_size(), 0);
  }

  // 3. ProbePartialRollback: paginated BatchResolveLock({4200 -> 0}) fails on Write #2. Write #1 ALREADY persisted
  //    primary B's rollback, so subsequent Commit(B, 4220) / ResolveLock(4220) CANNOT commit, and retrying {4200 -> 0}
  //    completes cleanly to 0 rows!
  {
    const std::string k_a = MakeUserKey("r7_p03_c3_a_sec");
    const std::string k_b = MakeUserKey("r7_p03_c3_b_pk");
    const std::string end_b = MakeUserKey("r7_p03_c3_z");
    ServicePrewrite(k_b, {{k_a, val_512}, {k_b, val_512}}, 4200, kUnexpiredLockTtlMs, false, 0);

    auto faulty_eng = std::make_shared<FaultInjectingWriteEngine>(mono_engine_);
    faulty_eng->SetFailOnWriteCall(2);
    {
      FLAGS_stream_message_max_limit_size = 1;
      auto res_ctx = std::make_shared<Context>();
      res_ctx->SetRegionId(kTestRegionId);
      pb::store::TxnResolveLockResponse res_resp;
      res_ctx->SetResponse(&res_resp);
      auto fail_st = TxnEngineHelper::ResolveLock(raw_engine_, faulty_eng, res_ctx, 0, 0, {}, {{4200, 0}});
      FLAGS_stream_message_max_limit_size = saved_page_limit;
      EXPECT_EQ(fail_st.error_code(), pb::error::EINTERNAL);
    }

    // Attempt Commit([B], 4200, 4220), Commit([A], 4200, 4220), and BatchResolveLock({4200 -> 4220}) -> ALL blocked!
    {
      pb::store::TxnCommitRequest creq;
      pb::store::TxnCommitResponse cresp;
      *creq.mutable_context() = MakeContext();
      creq.set_start_ts(4200);
      creq.set_commit_ts(4220);
      creq.add_keys(k_b);
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnCommit(c, rq, rp, d); }, creq,
                           cresp);
      EXPECT_EQ(cresp.txn_result().write_conflict().reason(), pb::store::WriteConflict_Reason_SelfRolledBack);
    }
    {
      FLAGS_stream_message_max_limit_size = 1;
      auto res_ctx = std::make_shared<Context>();
      res_ctx->SetRegionId(kTestRegionId);
      pb::store::TxnResolveLockResponse res_resp;
      res_ctx->SetResponse(&res_resp);
      EXPECT_EQ(TxnEngineHelper::ResolveLock(raw_engine_, mono_engine_, res_ctx, 0, 0, {}, {{4200, 4220}}).error_code(),
                pb::error::EILLEGAL_PARAMTETERS);
      FLAGS_stream_message_max_limit_size = saved_page_limit;
    }

    // Retry {4200 -> 0} -> finishes rolling back A!
    {
      FLAGS_stream_message_max_limit_size = 1;
      auto res_ctx = std::make_shared<Context>();
      res_ctx->SetRegionId(kTestRegionId);
      pb::store::TxnResolveLockResponse res_resp;
      res_ctx->SetResponse(&res_resp);
      ASSERT_TRUE(TxnEngineHelper::ResolveLock(raw_engine_, mono_engine_, res_ctx, 0, 0, {}, {{4200, 0}}).ok());
      FLAGS_stream_message_max_limit_size = saved_page_limit;
    }
    auto dump = ServiceTxnDump(k_a, end_b);
    EXPECT_EQ(dump.lock_keys_size(), 0);
    EXPECT_EQ(dump.data_keys_size(), 0);
    ASSERT_EQ(dump.write_values_size(), 2);
    EXPECT_EQ(dump.write_values(0).write_info().op(), pb::store::Op::Rollback);
    EXPECT_EQ(dump.write_values(1).write_info().op(), pb::store::Op::Rollback);
    auto scan_c3 = ServiceTxnScan(k_a, end_b, 4225);
    ASSERT_EQ(scan_c3.error().errcode(), pb::error::OK) << scan_c3.error().ShortDebugString();
    EXPECT_EQ(scan_c3.kvs_size(), 0);
  }
}

// Round 7 P1-1 (ProbeCorruptInit + Split/Merge + Dingo Snapshot): Corrupted or empty META_TXN_GC_SP_* fails
// StoreRegionMeta::Init(), quarantines the Region in STANDBY, and blocks lock creation; UpdateEpochVersionRangeAndTxnGcSafePoint
// persists atomically before publishing; and SaveSnapshotByDingo always registers txn_gc_safe_point (even when 0).
TEST_F(TxnOrphanLockBugTest, CorruptedGcSafePointQuarantinesRegionAndAtomicSplitMergeAndDingoSnapshot) {
  const std::string k_a = MakeUserKey("r7_p11_a");
  const std::string end_a = MakeUserKey("r7_p11_z");
  const std::string val_512(512, 'G');
  auto gc_sp_mgr = Server::GetInstance().GetStoreMetaManager()->GetGCSafePointManager();
  auto store_region_meta = Server::GetInstance().GetStoreMetaManager()->GetStoreRegionMeta();
  const std::string sp_meta_key = store::Region::GenTxnGcSafePointMetaKey(kTestRegionId);

  // 1. Exact ProbeCorruptInit: rollback 1000, GC at 1040 (floor=1040), corrupt META_TXN_GC_SP_* (both "corrupt" and
  //    empty "") with tenant cache lowered to 900 -> StoreRegionMeta::Init() fails, Region is quarantined in STANDBY,
  //    and late Prewrite(1000) CANNOT resurrect transaction 1000!
  {
    pb::store::TxnBatchRollbackRequest rbreq;
    pb::store::TxnBatchRollbackResponse rbresp;
    *rbreq.mutable_context() = MakeContext();
    rbreq.set_start_ts(1000);
    rbreq.add_keys(k_a);
    CallStoreServiceSync(
        [&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnBatchRollback(c, rq, rp, d); }, rbreq, rbresp);
    ASSERT_EQ(rbresp.error().errcode(), pb::error::OK);

    gc_sp_mgr->SetGcFlagAndSafePointTs({{0, 1040}}, /*gc_stop=*/false);
    ASSERT_EQ(ServiceTxnGc(1040).error().errcode(), pb::error::OK);
    EXPECT_EQ(region_->TxnGcSafePointTs(), 1040);
    EXPECT_EQ(ServiceTxnDump(k_a, end_a).write_keys_size(), 0);
  }

  for (const std::string &bad_raw : {std::string("corrupt_sp"), std::string("")}) {
    pb::common::KeyValue bad_kv;
    bad_kv.set_key(sp_meta_key);
    bad_kv.set_value(bad_raw);
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kStoreMetaCF, bad_kv).ok());
    gc_sp_mgr->SetGcFlagAndSafePointTs({{0, 900}}, /*gc_stop=*/true);

    auto isolated_region_meta =
        std::make_shared<StoreRegionMeta>(Server::GetInstance().TryGetMetaReader(), Server::GetInstance().TryGetMetaWriter());
    EXPECT_FALSE(isolated_region_meta->Init());
    auto loaded_region = isolated_region_meta->GetRegion(kTestRegionId);
    ASSERT_NE(loaded_region, nullptr);
    EXPECT_EQ(loaded_region->State(), pb::common::StoreRegionState::STANDBY);
    EXPECT_TRUE(loaded_region->HasTxnGcSafePointRecoveryFailed());
    EXPECT_FALSE(loaded_region->Recover());

    // Refuse transition to NORMAL while recovery is failed, and block direct Prewrite even if called directly!
    isolated_region_meta->UpdateState(loaded_region, pb::common::StoreRegionState::NORMAL);
    EXPECT_EQ(loaded_region->State(), pb::common::StoreRegionState::STANDBY);
    EXPECT_EQ(loaded_region->ValidateNewLockGcSafePoint(1000).error_code(), pb::error::EINTERNAL);

    auto pctx = std::make_shared<Context>();
    pctx->SetRegionId(kTestRegionId);
    pb::store::TxnPrewriteResponse presp;
    pctx->SetResponse(&presp);
    pb::store::Mutation mut;
    mut.set_op(pb::store::Op::Put);
    mut.set_key(k_a);
    mut.set_value(val_512);
    auto pst = TxnEngineHelper::Prewrite(raw_engine_, mono_engine_, pctx, loaded_region, {mut}, k_a, 1000,
                                         kUnexpiredLockTtlMs, 1, false, 0, 0, {}, {}, {}, {}, false);
    EXPECT_EQ(pst.error_code(), pb::error::EINTERNAL);
    EXPECT_EQ(ServiceTxnDump(k_a, end_a).data_keys_size(), 0);
    EXPECT_EQ(ServiceTxnDump(k_a, end_a).lock_keys_size(), 0);
  }

  // Confirmed "0" and legacy absent record both recover cleanly as floor=0 in NORMAL state!
  {
    pb::common::KeyValue zero_kv;
    zero_kv.set_key(sp_meta_key);
    zero_kv.set_value("0");
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kStoreMetaCF, zero_kv).ok());
    auto zero_meta =
        std::make_shared<StoreRegionMeta>(Server::GetInstance().TryGetMetaReader(), Server::GetInstance().TryGetMetaWriter());
    EXPECT_TRUE(zero_meta->Init());
    auto zero_reg = zero_meta->GetRegion(kTestRegionId);
    ASSERT_NE(zero_reg, nullptr);
    EXPECT_EQ(zero_reg->State(), pb::common::StoreRegionState::NORMAL);
    EXPECT_FALSE(zero_reg->HasTxnGcSafePointRecoveryFailed());
    EXPECT_EQ(zero_reg->TxnGcSafePointTs(), 0);

    ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kStoreMetaCF, sp_meta_key).ok());
    auto absent_meta =
        std::make_shared<StoreRegionMeta>(Server::GetInstance().TryGetMetaReader(), Server::GetInstance().TryGetMetaWriter());
    EXPECT_TRUE(absent_meta->Init());
    ASSERT_NE(absent_meta->GetRegion(kTestRegionId), nullptr);
    EXPECT_EQ(absent_meta->GetRegion(kTestRegionId)->State(), pb::common::StoreRegionState::NORMAL);
  }

  // Restore valid floor 1040 on region_ and verify UpdateEpochVersionRangeAndTxnGcSafePoint refuses to publish range on
  // corrupted metadata / null writer, and atomically persists + publishes on healthy writer!
  ASSERT_TRUE(region_->PersistTxnGcSafePointTs(raw_engine_, 1040).ok());
  {
    const auto orig_range = region_->Range(false);
    const int64_t orig_ver = region_->Epoch().version();
    pb::common::Range expanded_range = orig_range;
    expanded_range.set_end_key(Helper::HexToString("74000000000001c592"));

    // Corrupt META_TXN_GC_SP_* -> UpdateEpochVersionRangeAndTxnGcSafePoint fails WITHOUT publishing expanded_range!
    pb::common::KeyValue bad_kv;
    bad_kv.set_key(sp_meta_key);
    bad_kv.set_value("bad");
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kStoreMetaCF, bad_kv).ok());
    EXPECT_FALSE(store_region_meta->UpdateEpochVersionRangeAndTxnGcSafePoint(region_, orig_ver + 1, expanded_range,
                                                                             2080, "test corrupt merge"));
    EXPECT_EQ(region_->Epoch().version(), orig_ver);
    EXPECT_EQ(region_->Range(false).end_key(), orig_range.end_key());

    // Repair META_TXN_GC_SP_* and run atomic update -> both floor=2080 and expanded_range publish together!
    ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kStoreMetaCF, sp_meta_key).ok());
    region_->MarkTxnGcSafePointRecoveryFailed(false);
    ASSERT_TRUE(store_region_meta->UpdateEpochVersionRangeAndTxnGcSafePoint(region_, orig_ver + 1, orig_range, 2080,
                                                                            "test atomic merge"));
    EXPECT_EQ(region_->Epoch().version(), orig_ver + 1);
    EXPECT_EQ(region_->TxnGcSafePointTs(), 2080);
    std::string persisted_raw;
    ASSERT_TRUE(Server::GetInstance().TryGetMetaReader()->GetRaw(sp_meta_key, persisted_raw).ok());
    EXPECT_EQ(persisted_raw, "2080");
  }

  // Verify SaveSnapshotByDingo always registers txn_gc_safe_point (even when region floor is 0) and LoadSnapshotDingo
  // accepts "0" cleanly!
  {
    auto fresh_def = region_->Definition();
    fresh_def.set_id(kTestRegionId + 77);
    auto fresh_reg = store::Region::New(fresh_def);
    EXPECT_EQ(fresh_reg->TxnGcSafePointTs(), 0);

    const std::string dingo_snap_dir = test_root_path_ + "/r7_dingo_save_zero";
    Helper::RemoveAllFileOrDirectory(dingo_snap_dir);
    Helper::CreateDirectories(dingo_snap_dir);
    braft::LocalSnapshotStorage storage(dingo_snap_dir);
    ASSERT_EQ(storage.init(), 0);
    auto *writer = storage.create();
    ASSERT_NE(writer, nullptr);
    RaftSaveSnapshotHandler save_handler;
    save_handler.Handle(fresh_reg, raw_engine_, 1, 10, writer, nullptr);
    std::vector<std::string> listed_files;
    writer->list_files(&listed_files);
    EXPECT_NE(std::find(listed_files.begin(), listed_files.end(), Constant::kRaftSnapshotTxnGcSafePointFileName),
              listed_files.end());
    storage.close(writer);
    Helper::RemoveAllFileOrDirectory(dingo_snap_dir);

    auto zero_snap = RunSnapshotLoadWithExplicitPrepStatus(
        test_root_path_ + "/r7_dingo_load_zero", raw_engine_, region_, region_->Epoch().version() + 1,
        region_->Range(false), 3999, {}, {}, {}, "0");
    ASSERT_TRUE(zero_snap.prep_ok && zero_snap.loader_called) << zero_snap.prep_err;
    EXPECT_TRUE(zero_snap.load_ok);
  }
}

// Round 7 P1-2 (ProbeReplayCheck) & P2-1 (ProbeScanVisibility): Post-commit Prewrite replay handles CheckNotExists
// consistently across partial-commit and full-commit states, and TxnIterator checks SI visibility before WriteInfo
// payload validation while still failing closed on visible malformed records.
TEST_F(TxnOrphanLockBugTest, PostCommitPrewriteReplayCheckNotExistsAndSiScanVisibility) {
  const std::string val_512(512, 'V');

  // 1. ProbeReplayCheck: batch [Put(B), CheckNotExists(C)] with primary A replays identically before commit, after A
  //    commits (B still locked), and after B commits, while still rejecting mutated CheckNotExists(existing) or Put(D)!
  {
    const std::string k_a = MakeUserKey("r7_p12_a_pk");
    const std::string k_b = MakeUserKey("r7_p12_b_sec");
    const std::string k_c = MakeUserKey("r7_p12_c_cne");
    const std::string k_exist = MakeUserKey("r7_p12_d_exist");
    const std::string k_new = MakeUserKey("r7_p12_e_new");

    ServicePrewrite(k_exist, {{k_exist, val_512}}, 900, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_exist}, 900, 910);

    ServicePrewrite(k_a, {{k_a, val_512}}, 1000, kUnexpiredLockTtlMs, false, 0);

    auto send_batch2 = [&](const std::string &cne_key, pb::store::Op second_op) {
      pb::store::TxnPrewriteRequest req;
      pb::store::TxnPrewriteResponse resp;
      *req.mutable_context() = MakeContext();
      req.set_primary_lock(k_a);
      req.set_start_ts(1000);
      req.set_lock_ttl(kUnexpiredLockTtlMs);
      req.set_txn_size(2);
      auto *m1 = req.add_mutations();
      m1->set_op(pb::store::Op::Put);
      m1->set_key(k_b);
      m1->set_value(val_512);
      auto *m2 = req.add_mutations();
      m2->set_op(second_op);
      m2->set_key(cne_key);
      if (second_op == pb::store::Op::Put) {
        m2->set_value(val_512);
      }
      CallStoreServiceSync([&](auto *c, auto *rq, auto *rp, auto *d) { store_service_->TxnPrewrite(c, rq, rp, d); },
                           req, resp);
      return resp;
    };

    ASSERT_EQ(send_batch2(k_c, pb::store::Op::CheckNotExists).error().errcode(), pb::error::OK);
    ASSERT_EQ(send_batch2(k_c, pb::store::Op::CheckNotExists).error().errcode(), pb::error::OK);

    // Commit primary A at 1020 (secondary B still locked), and even write k_c at 1015 > 1000 from another transaction!
    ServicePrewrite(k_c, {{k_c, val_512}}, 1010, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_c}, 1010, 1015);
    ServiceCommit({k_a}, 1000, 1020);

    // Exact replay after primary A committed -> MUST succeed!
    auto partial_replay = send_batch2(k_c, pb::store::Op::CheckNotExists);
    EXPECT_EQ(partial_replay.error().errcode(), pb::error::OK) << partial_replay.error().ShortDebugString();

    // Mutated replay with k_exist (committed at 910 <= 1000) or appending actual write Put(k_new) -> MUST fail!
    EXPECT_EQ(send_batch2(k_exist, pb::store::Op::CheckNotExists).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);
    EXPECT_EQ(send_batch2(k_new, pb::store::Op::Put).error().errcode(), pb::error::EILLEGAL_PARAMTETERS);

    // Commit secondary B at 1020 -> replay still succeeds!
    ServiceCommit({k_b}, 1000, 1020);
    EXPECT_EQ(send_batch2(k_c, pb::store::Op::CheckNotExists).error().errcode(), pb::error::OK);
  }

  // 2. ProbeScanVisibility: A has valid Put@1010, B has valid Put@1010 and malformed future Delete@1030 (with
  //    short_value). At SI start_ts=1020, Scan([A, Z)), Scan([B, Z)), and BatchGet([B]) behave identically and return
  //    valid data; at SI start_ts=1035 (where B@1030 is visible) and RC, Scan fails closed with EINTERNAL!
  {
    const std::string k_a = MakeUserKey("r7_p21_a");
    const std::string k_b = MakeUserKey("r7_p21_b");
    const std::string end_z = MakeUserKey("r7_p21_z");
    ServicePrewrite(k_a, {{k_a, val_512}, {k_b, val_512}}, 1000, kUnexpiredLockTtlMs, false, 0);
    ServiceCommit({k_a, k_b}, 1000, 1010);

    pb::store::WriteInfo bad_del;
    bad_del.set_start_ts(1025);
    bad_del.set_op(pb::store::Op::Delete);
    bad_del.set_short_value("corrupt_short_val");
    pb::common::KeyValue bad_kv;
    bad_kv.set_key(mvcc::Codec::EncodeKey(k_b, 1030));
    bad_kv.set_value(bad_del.SerializeAsString());
    ASSERT_TRUE(raw_engine_->Writer()->KvPut(Constant::kTxnWriteCF, bad_kv).ok());

    auto scan_from_a = ServiceTxnScan(k_a, end_z, 1020);
    ASSERT_EQ(scan_from_a.error().errcode(), pb::error::OK) << scan_from_a.error().ShortDebugString();
    ASSERT_EQ(scan_from_a.kvs_size(), 2);
    EXPECT_EQ(scan_from_a.kvs(1).value(), val_512);

    auto scan_from_b = ServiceTxnScan(k_b, end_z, 1020);
    ASSERT_EQ(scan_from_b.error().errcode(), pb::error::OK);
    ASSERT_EQ(scan_from_b.kvs_size(), 1);
    EXPECT_EQ(scan_from_b.kvs(0).value(), val_512);

    auto bg_b = ServiceTxnBatchGet({k_b}, 1020);
    ASSERT_EQ(bg_b.error().errcode(), pb::error::OK);
    ASSERT_EQ(bg_b.kvs_size(), 1);
    EXPECT_EQ(bg_b.kvs(0).value(), val_512);

    // Visible malformed record at SI start_ts=1035 still fails closed with EINTERNAL!
    auto scan_visible_bad = ServiceTxnScan(k_a, end_z, 1035);
    EXPECT_EQ(scan_visible_bad.error().errcode(), pb::error::EINTERNAL);

    ASSERT_TRUE(raw_engine_->Writer()->KvDelete(Constant::kTxnWriteCF, bad_kv.key()).ok());
  }
}

}  // namespace dingodb
