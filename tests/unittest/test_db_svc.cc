/** Copyright 2020 Alibaba Group Holding Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * 	http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <gtest/gtest.h>
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include <brpc/channel.h>
#include <brpc/controller.h>
#include <brpc/errno.pb.h>
#include <brpc/server.h>
#include <rapidjson/document.h>
#include "../../src/server/brpc_transport.h"
#include "bthread/bthread.h"
#include "neug/common/types/value.h"
#include "neug/compiler/planner/gopt_planner.h"
#include "neug/generated/proto/response/response.pb.h"
#include "neug/main/connection_manager.h"
#include "neug/main/neug_db.h"
#include "neug/main/query_request.h"
#include "neug/server/neug_db_service.h"
#include "neug/server/service_transport.h"
#include "neug/server/tp_execution_slot_pool.h"
#include "neug/server/tp_operations.h"
#include "neug/storages/checkpoint_manifest.h"
#include "neug/storages/graph/graph_interface.h"
#include "neug/utils/exception/exception.h"
#include "neug/version.h"
#include "utils.h"

namespace neug {

class NeugDBServiceTestPeer {
 public:
  static std::unique_ptr<NeugDBService> Create(
      NeugDB& db, const ServiceConfig& config,
      const std::function<std::unique_ptr<IServiceTransport>(ITpOperations&)>&
          factory) {
    return std::unique_ptr<NeugDBService>(
        new NeugDBService(db, config, factory));
  }

  static void RunWithHook(NeugDBService& service,
                          const std::function<void()>& before_wait) {
    service.runAndWaitForExitWithHook(before_wait);
  }
};

namespace test {

namespace {

struct TransportProbe {
  ITpOperations* service = nullptr;
  std::atomic<bool> exit_requested{false};
  int starts = 0;
  int stops = 0;
  bool fail_start = false;
  bool null_slot_synchronizer = false;
  RuntimeWaitFn runtime_wait = &NativeRuntimeWait;
  std::function<void()> on_start;
  std::function<void()> on_stop_accepting;
  std::function<void()> on_stop;
};

// Deliberately has no server, signal handling, or waiting API. The facade must
// implement the same lifecycle contract for this transport as for BRPC.
class ProbeTransport final : public IServiceTransport {
 public:
  explicit ProbeTransport(TransportProbe& probe) : probe_(probe) {}
  std::string Start() override {
    ++probe_.starts;
    if (probe_.fail_start) {
      throw std::runtime_error("Injected transport start failure");
    }
    active_ = true;
    accepting_ = true;
    if (probe_.on_start) {
      probe_.on_start();
    }
    return "probe://service";
  }
  void StopAccepting() noexcept override {
    if (active_ && accepting_) {
      accepting_ = false;
      if (probe_.on_stop_accepting) {
        probe_.on_stop_accepting();
      }
    }
  }
  void Join() noexcept override {
    if (active_) {
      StopAccepting();
      ++probe_.stops;
      if (probe_.on_stop) {
        probe_.on_stop();
      }
      active_ = false;
    }
  }
  RuntimeWaitFn RuntimeWait() const noexcept override {
    return probe_.runtime_wait;
  }
  std::unique_ptr<IExecutionSlotSynchronizer> CreateSlotSynchronizer()
      const override {
    return probe_.null_slot_synchronizer
               ? nullptr
               : IServiceTransport::CreateSlotSynchronizer();
  }
  bool IsExitRequested() const noexcept override {
    return probe_.exit_requested.load(std::memory_order_relaxed);
  }

 private:
  TransportProbe& probe_;
  bool active_ = false;
  bool accepting_ = false;
};

constexpr auto kBthreadTestTimeout = std::chrono::seconds(10);

static_assert(std::is_constructible_v<
              TpExecutionSlotPool, GraphSnapshotStore&,
              std::shared_ptr<IGraphPlanner>,
              std::shared_ptr<execution::GlobalQueryCache>, IVersionManager&,
              CheckpointCoordinator&, ExtensionManager&,
              const std::vector<std::shared_ptr<Allocator>>&, WalWriterSet&,
              const NeugDBConfig&>);

uint64_t ReadPlanningGeneration(GraphSnapshotStore& store) {
  SnapshotGuard current(store);
  return current.get().planning_generation();
}

bool WaitForFlag(const std::atomic<bool>& flag) {
  const auto deadline = std::chrono::steady_clock::now() + kBthreadTestTimeout;
  while (!flag.load(std::memory_order_acquire) &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  return flag.load(std::memory_order_acquire);
}

using BthreadTask = std::function<void()>;

void* RunBthreadTask(void* arg) {
  (*static_cast<BthreadTask*>(arg))();
  return nullptr;
}

int StartBthread(bthread_t& tid, BthreadTask& task) {
  return bthread_start_background(&tid, &BTHREAD_ATTR_NORMAL, RunBthreadTask,
                                  &task);
}

void PostHttp(brpc::Channel& channel, const std::string& uri,
              const std::string& path, const std::string& body,
              brpc::Controller& controller) {
  controller.http_request().uri() = (uri + path).c_str();
  controller.http_request().set_method(brpc::HTTP_METHOD_POST);
  controller.request_attachment().append(body);
  channel.CallMethod(nullptr, &controller, nullptr, nullptr, nullptr);
}

void GetHttp(brpc::Channel& channel, const std::string& uri,
             const std::string& path, brpc::Controller& controller) {
  controller.http_request().uri() = (uri + path).c_str();
  controller.http_request().set_method(brpc::HTTP_METHOD_GET);
  channel.CallMethod(nullptr, &controller, nullptr, nullptr, nullptr);
}

std::string TransactionPath(std::string_view transaction_id,
                            std::string_view operation) {
  return "/transactions/" + std::string(transaction_id) + "/" +
         std::string(operation);
}

std::string ReadTransactionId(const brpc::Controller& controller) {
  const auto body = controller.response_attachment().to_string();
  rapidjson::Document document;
  document.Parse(body.data(), body.size());
  EXPECT_FALSE(document.HasParseError());
  EXPECT_TRUE(document.IsObject());
  if (!document.IsObject() || !document.HasMember("transaction_id") ||
      !document["transaction_id"].IsString()) {
    return {};
  }
  return document["transaction_id"].GetString();
}

QueryResponse ReadHttpQueryResponse(const brpc::Controller& controller) {
  QueryResponse response;
  EXPECT_TRUE(
      response.ParseFromString(controller.response_attachment().to_string()));
  return response;
}

}  // namespace

timestamp_t InsertModernPersonAndReturnTimestamp(NeugDBService& service,
                                                 int64_t id) {
  auto slot = service.AcquireExecutionSlot();
  auto transaction = slot->BeginMvccInsertTransaction();
  const auto timestamp = transaction.timestamp();
  StorageTPInsertInterface graph(transaction);
  const auto person_label = transaction.schema().get_vertex_label_id("person");
  vid_t vid = 0;
  EXPECT_TRUE(graph.AddVertex(
      person_label, Value::INT64(id),
      {Value::STRING("session-" + std::to_string(id)), Value::INT64(30)}, vid));
  EXPECT_TRUE(transaction.Commit());
  return timestamp;
}

using WalPrefixSnapshot = std::vector<std::pair<std::string, std::string>>;

WalPrefixSnapshot readWalPrefixes(const std::filesystem::path& wal_dir) {
  std::vector<std::filesystem::path> paths;
  for (const auto& entry : std::filesystem::directory_iterator(wal_dir)) {
    if (entry.is_regular_file() && entry.path().extension() == ".wal") {
      paths.emplace_back(entry.path());
    }
  }
  std::sort(paths.begin(), paths.end());

  constexpr std::streamsize kPrefixSize = 4096;
  WalPrefixSnapshot snapshot;
  for (const auto& path : paths) {
    std::ifstream input(path, std::ios::binary);
    if (!input) {
      throw std::runtime_error("Failed to read WAL: " + path.string());
    }
    std::string prefix(kPrefixSize, '\0');
    input.read(prefix.data(), kPrefixSize);
    prefix.resize(static_cast<size_t>(input.gcount()));
    snapshot.emplace_back(path.filename().string(), std::move(prefix));
  }
  return snapshot;
}

class NeugDBServiceTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Create temporary directory for test database
    test_dir_ = std::filesystem::temp_directory_path() / "neug_test_db";
    if (std::filesystem::exists(test_dir_)) {
      std::filesystem::remove_all(test_dir_);
    }
    std::filesystem::create_directories(test_dir_);

    // Create and open database
    std::string db_path = (test_dir_ / "graph").string();
    db_ = std::make_unique<neug::NeugDB>();
    db_->Open(db_path, 4);  // 4 threads

    // Load modern graph
    auto conn = db_->Connect();
    load_modern_graph(conn);
    conn->Close();

    // Configure service
    config_.query_port = 19999;  // Use non-standard port to avoid conflicts
    config_.host_str = "127.0.0.1";
  }

  void TearDown() override {
    if (db_ && !db_->IsClosed()) {
      db_->Close();
    }
    if (std::filesystem::exists(test_dir_)) {
      std::filesystem::remove_all(test_dir_);
    }
  }

  std::unique_ptr<neug::NeugDB> db_;
  neug::ServiceConfig config_;
  std::filesystem::path test_dir_;
};

TEST(NeugDBServiceVersionTest, ReportsDbVersionOverHttp) {
  NeugDB db;
  ASSERT_TRUE(db.Open(NeugDBConfig(":memory:", 1)));
  ServiceConfig config;
  config.host_str = "127.0.0.1";
  config.query_port = 0;
  config.auto_compaction = false;
  NeugDBService service(db, config);
  const auto uri = service.Start();

  brpc::ChannelOptions options;
  options.protocol = "http";
  options.timeout_ms = 5000;
  options.max_retry = 0;
  brpc::Channel channel;
  ASSERT_EQ(channel.Init(uri.c_str(), "", &options), 0);

  brpc::Controller controller;
  PostHttp(channel, uri, "/cypher",
           RequestSerializer::SerializeRequest("CALL DB_VERSION() RETURN *;",
                                               "read", {}),
           controller);
  ASSERT_FALSE(controller.Failed()) << controller.ErrorText();
  const auto response = ReadHttpQueryResponse(controller);
  ASSERT_EQ(response.row_count(), 1);
  ASSERT_EQ(response.schema().name_size(), 2);
  EXPECT_EQ(response.schema().name(0), "engine_version");
  EXPECT_EQ(response.schema().name(1), "max_data_version");
  ASSERT_EQ(response.arrays_size(), 2);
  EXPECT_EQ(response.arrays(0).string_array().values(0), NEUG_VERSION_STRING);
  EXPECT_EQ(response.arrays(1).int64_array().values(0),
            CheckpointManifest::kFormatVersion);
  service.Stop();
}

TEST_F(NeugDBServiceTest, TransportStopsAcceptingBeforeTransactionDrain) {
  TransportProbe probe;
  auto service =
      NeugDBServiceTestPeer::Create(*db_, config_, [&](ITpOperations& runtime) {
        probe.service = &runtime;
        return std::make_unique<ProbeTransport>(probe);
      });
  std::string transaction_id;
  probe.on_start = [&]() {
    auto transaction =
        probe.service->BeginTransaction(TransactionMode::kReadOnly);
    ASSERT_TRUE(transaction);
    transaction_id = transaction->transaction_id;
  };
  probe.on_stop_accepting = [&]() {
    // Existing callbacks can still use the session until Drain() runs.
    EXPECT_FALSE(probe.service->BeginTransaction(TransactionMode::kReadOnly));
    QueryRequest request;
    request.query = "RETURN 1;";
    request.access_mode = AccessMode::kRead;
    EXPECT_TRUE(probe.service->ExecuteInTransaction(transaction_id, request));
  };
  probe.on_stop = [&]() {
    // The transport joins only after the explicit session has been drained.
    EXPECT_FALSE(service->IsRunning());
    EXPECT_EQ(service->service_status().value(),
              "NeugDB service has not been started!");
    EXPECT_FALSE(probe.service->BeginTransaction(TransactionMode::kReadOnly));
    QueryRequest request;
    request.query = "RETURN 1;";
    request.access_mode = AccessMode::kRead;
    // Queued callbacks can no longer enter a drained transaction.
    EXPECT_FALSE(probe.service->ExecuteInTransaction(transaction_id, request));
  };
  for (int round = 0; round < 2; ++round) {
    EXPECT_EQ(service->Start(), "probe://service");
    service->Stop();
    EXPECT_FALSE(service->IsRunning());
    EXPECT_FALSE(probe.service->CommitTransaction(transaction_id).ok());
    service->Stop();
    EXPECT_EQ(probe.stops, round + 1);
  }
  EXPECT_EQ(probe.starts, 2);
}

TEST(NeugDBServiceDeathTest, NativeTransportWaitsForExecutionSlot) {
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_EXIT(
      {
        alarm(20);
        const auto path = std::filesystem::temp_directory_path() /
                          ("neug_native_slot_wait_" + std::to_string(getpid()));
        NeugDB db;
        db.Open(path.string(), 1);
        ServiceConfig config;
        config.thread_num = 1;
        config.auto_compaction = false;
        TransportProbe probe;
        auto service =
            NeugDBServiceTestPeer::Create(db, config, [&](ITpOperations&) {
              return std::make_unique<ProbeTransport>(probe);
            });
        service->Start();

        std::promise<void> waiting;
        std::promise<void> acquired;
        auto waiting_future = waiting.get_future();
        auto acquired_future = acquired.get_future();
        std::thread waiter;
        {
          auto first = service->AcquireExecutionSlot();
          waiter = std::thread([&]() {
            waiting.set_value();
            auto second = service->AcquireExecutionSlot();
            acquired.set_value();
          });
          waiting_future.wait();
          EXPECT_EQ(acquired_future.wait_for(std::chrono::milliseconds(100)),
                    std::future_status::timeout);
        }

        EXPECT_EQ(acquired_future.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        waiter.join();
        service->Stop();
        service.reset();
        db.Close();
        std::filesystem::remove_all(path);
        _exit(::testing::Test::HasFailure() ? 1 : 0);
      },
      ::testing::ExitedWithCode(0), "");
}

TEST_F(NeugDBServiceTest,
       InvalidSchedulerConfigurationReleasesServiceRegistration) {
  TransportProbe probe;
  const NeugDBService::TransportFactory factory = [&](ITpOperations&) {
    return std::make_unique<ProbeTransport>(probe);
  };
  probe.runtime_wait = nullptr;
  EXPECT_THROW(NeugDBService(*db_, config_, factory), exception::RuntimeError);
  probe.runtime_wait = &NativeRuntimeWait;
  probe.null_slot_synchronizer = true;
  EXPECT_THROW(NeugDBService(*db_, config_, factory), exception::RuntimeError);
  probe.null_slot_synchronizer = false;
  NeugDBService service(*db_, config_, factory);
  EXPECT_EQ(service.Start(), "probe://service");
  auto slot = service.AcquireExecutionSlot();
  EXPECT_TRUE(static_cast<bool>(slot));
  service.Stop();
}

TEST_F(NeugDBServiceTest, TransportStartFailureClosesAdmissionAndAllowsRetry) {
  TransportProbe probe;
  auto service =
      NeugDBServiceTestPeer::Create(*db_, config_, [&](ITpOperations& runtime) {
        probe.service = &runtime;
        return std::make_unique<ProbeTransport>(probe);
      });
  probe.fail_start = true;
  EXPECT_THROW(service->run_and_wait_for_exit(), std::runtime_error);
  EXPECT_FALSE(service->IsRunning());
  EXPECT_FALSE(probe.service->BeginTransaction(TransactionMode::kReadOnly));
  probe.fail_start = false;
  EXPECT_EQ(service->Start(), "probe://service");
  EXPECT_TRUE(service->IsRunning());
  service->Stop();
  EXPECT_EQ(probe.starts, 2);
  EXPECT_EQ(probe.stops, 1);
}

TEST_F(NeugDBServiceTest, FailedStartDrainsTransactionsCreatedDuringStartup) {
  TransportProbe probe;
  auto service =
      NeugDBServiceTestPeer::Create(*db_, config_, [&](ITpOperations& runtime) {
        probe.service = &runtime;
        return std::make_unique<ProbeTransport>(probe);
      });
  std::string transaction_id;
  probe.on_start = [&]() {
    auto transaction =
        probe.service->BeginTransaction(TransactionMode::kReadWrite);
    if (!transaction) {
      throw std::runtime_error("Could not create startup transaction");
    }
    transaction_id = transaction->transaction_id;
    throw std::runtime_error("Failure after creating startup resources");
  };
  probe.on_stop = [&]() {
    EXPECT_FALSE(probe.service->BeginTransaction(TransactionMode::kReadOnly));
  };
  EXPECT_THROW(service->Start(), std::runtime_error);
  EXPECT_FALSE(transaction_id.empty());
  EXPECT_FALSE(service->IsRunning());
  EXPECT_EQ(probe.stops, 1);
  EXPECT_FALSE(probe.service->CommitTransaction(transaction_id).ok());
  probe.on_start = {};
  EXPECT_NO_THROW(service->Start());
  // Drain must have released the old write transaction's exclusive resources.
  auto next = probe.service->BeginTransaction(TransactionMode::kReadWrite);
  EXPECT_TRUE(next);
  if (next) {
    EXPECT_TRUE(probe.service->RollbackTransaction(next->transaction_id).ok());
  }
  service->Stop();
}

TEST_F(NeugDBServiceTest, HttpSchemaAndStatusReturnJson) {
  auto config = config_;
  config.query_port = 0;
  NeugDBService service(*db_, config);
  const auto endpoint = service.Start();
  brpc::Channel channel;
  brpc::ChannelOptions options;
  options.protocol = "http";
  options.timeout_ms = 5000;
  ASSERT_EQ(channel.Init(endpoint.c_str(), &options), 0);
  for (const auto* path : {"/schema", "/service_status"}) {
    brpc::Controller response;
    GetHttp(channel, endpoint, path, response);
    ASSERT_FALSE(response.Failed()) << response.ErrorText();
    EXPECT_EQ(response.http_response().status_code(), 200);
    rapidjson::Document document;
    document.Parse(response.response_attachment().to_string().c_str());
    ASSERT_FALSE(document.HasParseError());
    ASSERT_TRUE(document.IsObject());
    if (std::string_view(path) == "/service_status") {
      ASSERT_TRUE(document.HasMember("status"));
      ASSERT_TRUE(document["status"].IsString());
      EXPECT_STREQ(document["status"].GetString(), "OK");
    }
  }
  brpc::Controller empty_query;
  PostHttp(channel, endpoint, "/cypher", "", empty_query);
  EXPECT_EQ(empty_query.http_response().status_code(), 400);
  service.Stop();
}

TEST_F(NeugDBServiceTest, ConcurrentExecutionSlots) {
  neug::NeugDBService service(*db_, config_);
  const int num_threads = 4;
  std::vector<std::thread> threads;
  std::atomic<int> success_count(0);

  for (int i = 0; i < num_threads; ++i) {
    threads.emplace_back([&]() {
      try {
        auto lease = service.AcquireExecutionSlot();
        if (lease) {
          success_count++;
        }
      } catch (const std::exception& e) {
        GTEST_LOG_(ERROR) << "Thread exception: " << e.what();
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  EXPECT_EQ(success_count, num_threads);
}

TEST_F(NeugDBServiceTest, ExecutionSlotLeaseMoveTransfersSingleLease) {
  neug::NeugDBService service(*db_, config_);

  auto original = service.AcquireExecutionSlot();
  ASSERT_TRUE(original);
  auto* slot = original.get();

  ExecutionSlotLease moved(std::move(original));
  EXPECT_FALSE(original);
  EXPECT_EQ(moved.get(), slot);

  ExecutionSlotLease assigned;
  assigned = std::move(moved);
  EXPECT_FALSE(moved);
  EXPECT_EQ(assigned.get(), slot);
}

TEST_F(NeugDBServiceTest,
       SingleExecutionSlotLeaseSurvivesBthreadWaitsExclusively) {
  const auto single_slot_path = (test_dir_ / "single_slot_graph").string();
  NeugDB single_slot_db;
  single_slot_db.Open(single_slot_path, 1);
  auto connection = single_slot_db.Connect();
  load_modern_graph(connection);
  connection->Close();

  ServiceConfig config;
  config.query_port = 0;
  config.host_str = "127.0.0.1";
  {
    NeugDBService service(single_slot_db, config);
    ASSERT_EQ(service.ExecutionSlotNum(), 1U);

    std::atomic<bool> first_acquired{false};
    std::atomic<bool> second_acquired{false};
    std::atomic<bool> release_first{false};
    bool identity_stable = true;
    bool stack_stable = true;
    bool guard_stable = true;
    bool transaction_stable = true;
    bool pthread_migrated = false;
    int first_slot_id = -1;
    int second_slot_id = -1;

    BthreadTask first_task = [&]() {
      auto guard = service.AcquireExecutionSlot();
      auto transaction = guard->BeginSnapshotReadTransaction();
      const auto logical_thread = bthread_self();
      const auto physical_thread = std::this_thread::get_id();
      int stack_marker = 0;
      const void* stack_address = &stack_marker;
      const void* guard_address = &guard;
      const void* transaction_address = &transaction;
      first_slot_id = guard->SlotId();
      first_acquired.store(true, std::memory_order_release);

      while (!release_first.load(std::memory_order_acquire)) {
        (void) bthread_yield();
        (void) bthread_usleep(50);
        identity_stable &= bthread_equal(logical_thread, bthread_self()) != 0;
        stack_stable &= stack_address == &stack_marker;
        guard_stable &= guard_address == &guard;
        transaction_stable &= transaction_address == &transaction;
        pthread_migrated |= physical_thread != std::this_thread::get_id();
      }
      transaction.Commit();
    };
    bthread_t first;
    ASSERT_EQ(StartBthread(first, first_task), 0);
    if (!WaitForFlag(first_acquired)) {
      release_first.store(true, std::memory_order_release);
      EXPECT_EQ(bthread_join(first, nullptr), 0);
      FAIL() << "First bthread did not acquire the only execution slot";
    }

    BthreadTask second_task = [&]() {
      auto guard = service.AcquireExecutionSlot();
      second_slot_id = guard->SlotId();
      second_acquired.store(true, std::memory_order_release);
    };
    bthread_t second;
    const int second_start_result = StartBthread(second, second_task);
    if (second_start_result != 0) {
      release_first.store(true, std::memory_order_release);
      EXPECT_EQ(bthread_join(first, nullptr), 0);
      FAIL() << "Failed to start second bthread";
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(25));
    const bool acquired_while_held = second_acquired.load();

    release_first.store(true, std::memory_order_release);
    ASSERT_EQ(bthread_join(first, nullptr), 0);
    ASSERT_EQ(bthread_join(second, nullptr), 0);

    EXPECT_FALSE(acquired_while_held);
    EXPECT_TRUE(second_acquired.load());
    EXPECT_EQ(first_slot_id, 0);
    EXPECT_EQ(second_slot_id, 0);
    EXPECT_TRUE(identity_stable);
    EXPECT_TRUE(stack_stable);
    EXPECT_TRUE(guard_stable);
    EXPECT_TRUE(transaction_stable);
    SUCCEED() << "pthread migration observed: " << pthread_migrated;
  }

  single_slot_db.Close();
}

TEST_F(NeugDBServiceTest, ExecutionSlotsRemainExclusiveUnderBthreadStress) {
  NeugDBService service(*db_, config_);
  constexpr int kTaskCount = 32;
  constexpr int kIterations = 64;
  std::vector<std::atomic<int>> owners(service.ExecutionSlotNum());
  for (auto& owner : owners) {
    owner.store(0, std::memory_order_relaxed);
  }
  std::atomic<int> violations{0};
  std::vector<BthreadTask> tasks;
  std::vector<bthread_t> tids(kTaskCount);
  tasks.reserve(kTaskCount);
  int started_tasks = 0;
  for (; started_tasks < kTaskCount; ++started_tasks) {
    const int task_id = started_tasks + 1;
    tasks.emplace_back([&, task_id]() {
      for (int i = 0; i < kIterations; ++i) {
        auto guard = service.AcquireExecutionSlot();
        auto& owner = owners.at(guard->SlotId());
        int expected = 0;
        if (!owner.compare_exchange_strong(expected, task_id)) {
          violations.fetch_add(1);
        }

        auto transaction = guard->BeginSnapshotReadTransaction();
        const auto logical_thread = bthread_self();
        (void) bthread_yield();
        (void) bthread_usleep(50);
        if (owner.load() != task_id ||
            bthread_equal(logical_thread, bthread_self()) == 0) {
          violations.fetch_add(1);
        }
        transaction.Commit();

        expected = task_id;
        if (!owner.compare_exchange_strong(expected, 0)) {
          violations.fetch_add(1);
        }
      }
    });
    if (StartBthread(tids[started_tasks], tasks.back()) != 0) {
      tasks.pop_back();
      break;
    }
  }
  for (int i = 0; i < started_tasks; ++i) {
    EXPECT_EQ(bthread_join(tids[i], nullptr), 0);
  }

  EXPECT_EQ(started_tasks, kTaskCount);
  EXPECT_EQ(violations.load(std::memory_order_relaxed), 0);
  for (const auto& owner : owners) {
    EXPECT_EQ(owner.load(std::memory_order_relaxed), 0);
  }
}

TEST_F(NeugDBServiceTest, GetServiceConfig) {
  neug::NeugDBService service(*db_, config_);
  EXPECT_FALSE(service.IsRunning());

  auto status = service.service_status();
  EXPECT_TRUE(status);
  EXPECT_EQ(status.value(), "NeugDB service has not been started!");

  auto retrieved_config = service.GetServiceConfig();
  EXPECT_EQ(retrieved_config.query_port, config_.query_port);
  EXPECT_EQ(retrieved_config.host_str, config_.host_str);
  EXPECT_EQ(retrieved_config.thread_num, config_.thread_num);
  EXPECT_EQ(retrieved_config.auto_compaction, config_.auto_compaction);
}

TEST_F(NeugDBServiceTest, DefaultServiceThreadsFollowDatabaseMaxThreadNum) {
  neug::ServiceConfig cfg;
  cfg.query_port = 0;
  cfg.host_str = "127.0.0.1";
  ASSERT_EQ(cfg.thread_num, 0U);

  neug::NeugDBService service(*db_, cfg);

  EXPECT_EQ(service.GetServiceConfig().thread_num, 0U);
  EXPECT_EQ(service.ExecutionSlotNum(),
            static_cast<size_t>(db_->config().max_thread_num));
}

TEST_F(NeugDBServiceTest, ExplicitServiceConcurrencyLimitsExecutionSlots) {
  neug::ServiceConfig cfg;
  cfg.query_port = 0;
  cfg.host_str = "127.0.0.1";
  cfg.thread_num = 2;

  neug::NeugDBService service(*db_, cfg);

  EXPECT_EQ(service.GetServiceConfig().thread_num, 2U);
  EXPECT_EQ(service.ExecutionSlotNum(), 2U);
  EXPECT_NO_THROW(service.Start());
  EXPECT_TRUE(service.IsRunning());
  service.Stop();
}

TEST_F(NeugDBServiceTest, AutoDatabaseMaxThreadNumFeedsServiceDefaults) {
  const auto db_path = (test_dir_ / "auto_thread_graph").string();
  neug::NeugDB db;
  neug::NeugDBConfig db_cfg(db_path, 0);
  db.Open(db_cfg);

  auto expected_thread_num = std::thread::hardware_concurrency();
  if (expected_thread_num == 0) {
    expected_thread_num = 1;
  }
  EXPECT_EQ(db.config().max_thread_num, static_cast<int>(expected_thread_num));

  neug::ServiceConfig service_cfg;
  service_cfg.query_port = 0;
  service_cfg.host_str = "127.0.0.1";

  {
    neug::NeugDBService service(db, service_cfg);
    EXPECT_EQ(service.GetServiceConfig().thread_num, 0U);
    EXPECT_EQ(service.ExecutionSlotNum(),
              static_cast<size_t>(db.config().max_thread_num));
  }
  db.Close();
}

TEST(DatabaseMaxThreadNum, HonoredAboveHardwareConcurrency) {
  const auto temp_dir =
      std::filesystem::temp_directory_path() / "neug_test_clamp_thread";
  if (std::filesystem::exists(temp_dir)) {
    std::filesystem::remove_all(temp_dir);
  }
  std::filesystem::create_directories(temp_dir);

  // RAII guard ensures cleanup even if an assertion or Open() throws.
  struct TempDirGuard {
    std::filesystem::path path;
    ~TempDirGuard() {
      std::error_code ec;
      std::filesystem::remove_all(path, ec);
    }
  } guard{temp_dir};

  const auto db_path = (temp_dir / "graph").string();
  neug::NeugDB db;

  auto hardware_concurrency =
      static_cast<int>(std::thread::hardware_concurrency());
  if (hardware_concurrency == 0) {
    hardware_concurrency = 1;
  }

  // The C++ core honors an explicit max_thread_num even when it exceeds
  // hardware concurrency; guardrails live at the Python/service API boundary.
  const int requested = hardware_concurrency + 1;
  neug::NeugDBConfig db_cfg(db_path, requested);
  db.Open(db_cfg);

  EXPECT_EQ(db.config().max_thread_num, requested);

  db.Close();
}

TEST_F(NeugDBServiceTest, ServiceThreadNumClampedToDatabaseMaxThreadNum) {
  neug::ServiceConfig cfg;
  cfg.query_port = 0;
  cfg.host_str = "127.0.0.1";
  cfg.thread_num = static_cast<uint32_t>(db_->config().max_thread_num + 1);

  neug::NeugDBService service(*db_, cfg);
  EXPECT_EQ(service.GetServiceConfig().thread_num,
            static_cast<uint32_t>(db_->config().max_thread_num));
}

TEST_F(NeugDBServiceTest, ConcurrentExecutionSlotOperations) {
  neug::NeugDBService service(*db_, config_);
  const int num_threads = 4;
  const int slot_count = 25;
  std::vector<std::thread> threads;
  std::atomic<int> total_slots(0);

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&]() {
      for (int s = 0; s < slot_count; ++s) {
        auto lease = service.AcquireExecutionSlot();
        if (lease) {
          total_slots++;
          // Simulate some work
          std::this_thread::yield();
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(total_slots, num_threads * slot_count);
}

TEST_F(NeugDBServiceTest, NotRunningBeforeStart) {
  neug::ServiceConfig cfg;
  cfg.query_port = 0;
  cfg.host_str = "127.0.0.1";
  neug::NeugDBService service(*db_, cfg);

  EXPECT_FALSE(service.IsRunning());
  auto status = service.service_status();
  ASSERT_TRUE(status);
  EXPECT_EQ(status.value(), "NeugDB service has not been started!");
}

TEST_F(NeugDBServiceTest, StartSetsRunningTrue) {
  neug::ServiceConfig cfg;
  cfg.query_port = 0;
  cfg.host_str = "127.0.0.1";
  neug::NeugDBService service(*db_, cfg);

  service.Start();

  EXPECT_TRUE(service.IsRunning());
  auto status = service.service_status();
  ASSERT_TRUE(status);
  EXPECT_EQ(status.value(), "NeugDB service is running ...");

  service.Stop();
}

TEST_F(NeugDBServiceTest, StopClearsRunningFlag) {
  neug::ServiceConfig cfg;
  cfg.query_port = 0;
  cfg.host_str = "127.0.0.1";
  neug::NeugDBService service(*db_, cfg);

  service.Start();
  ASSERT_TRUE(service.IsRunning());

  service.Stop();

  EXPECT_FALSE(service.IsRunning());
  auto status = service.service_status();
  ASSERT_TRUE(status);
  EXPECT_EQ(status.value(), "NeugDB service has not been started!");
}

TEST_F(NeugDBServiceTest, StartThrowsWhenAlreadyRunning) {
  neug::ServiceConfig cfg;
  cfg.query_port = 0;
  cfg.host_str = "127.0.0.1";
  neug::NeugDBService service(*db_, cfg);

  service.Start();
  ASSERT_TRUE(service.IsRunning());

  // Second Start() must throw; running_ must remain true.
  EXPECT_THROW(service.Start(), neug::exception::RuntimeError);
  EXPECT_TRUE(service.IsRunning());
  EXPECT_EQ(service.service_status().value(), "NeugDB service is running ...");

  service.Stop();
}

// Run quit requests and timeout recovery in a fresh process: BRPC's quit flag
// cannot be reset. The alarm also bounds Stop()/join() if shutdown deadlocks.
void CheckBlockingServiceLifecycle(bool request_quit, bool pause_waiter = false,
                                   bool use_probe_transport = false) {
  alarm(30);
  const auto path = std::filesystem::temp_directory_path() /
                    ("neug_service_lifecycle_" + std::to_string(getpid()));
  {
    neug::NeugDB db;
    db.Open(path.string(), 4);
    neug::ServiceConfig cfg;
    cfg.query_port = 0;
    cfg.host_str = "127.0.0.1";
    TransportProbe probe;
    auto owned_service =
        use_probe_transport
            ? NeugDBServiceTestPeer::Create(
                  db, cfg,
                  [&](ITpOperations& runtime) {
                    probe.service = &runtime;
                    return std::make_unique<ProbeTransport>(probe);
                  })
            : std::make_unique<NeugDBService>(db, cfg);
    auto& service = *owned_service;
    // Register BRPC's signal handler before any timeout recovery can use it.
    EXPECT_FALSE(brpc::IsAskedToQuit());
    for (int round = 0; round < (request_quit ? 1 : 2); ++round) {
      std::promise<void> waiter_paused;
      auto paused = waiter_paused.get_future();
      std::promise<void> resume_waiter;
      auto resume = resume_waiter.get_future();
      std::promise<void> completion;
      auto completed = completion.get_future();
      std::thread runner([&]() {
        try {
          if (pause_waiter) {
            NeugDBServiceTestPeer::RunWithHook(service, [&]() {
              waiter_paused.set_value();
              resume.wait();
            });
          } else {
            service.run_and_wait_for_exit();
          }
          completion.set_value();
        } catch (...) { completion.set_exception(std::current_exception()); }
      });
      const auto deadline =
          std::chrono::steady_clock::now() + std::chrono::seconds(5);
      while (!service.IsRunning() &&
             completed.wait_for(std::chrono::milliseconds(0)) !=
                 std::future_status::ready &&
             std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
      }
      // Nonfatal checks ensure the thread is joined even on startup failure.
      const bool started = service.IsRunning();
      EXPECT_TRUE(started);
      if (started) {
        EXPECT_THROW(service.Start(), neug::exception::RuntimeError);
        EXPECT_THROW(service.run_and_wait_for_exit(),
                     neug::exception::RuntimeError);
      }
      if (pause_waiter && started) {
        EXPECT_EQ(paused.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
      }
      if (request_quit || !started) {
        if (use_probe_transport) {
          probe.exit_requested.store(true, std::memory_order_relaxed);
        } else {
          brpc::AskToQuit();
        }
      } else {
        service.Stop();
      }
      if (pause_waiter) {
        // Stop has completed, but the original caller is held before
        // WaitForExit. running_ alone cannot reject a new start in this window.
        EXPECT_FALSE(service.IsRunning());
        EXPECT_THROW(service.Start(), neug::exception::RuntimeError);
        EXPECT_THROW(service.run_and_wait_for_exit(),
                     neug::exception::RuntimeError);
        resume_waiter.set_value();
      }
      const bool returned_on_time =
          completed.wait_for(std::chrono::seconds(5)) ==
          std::future_status::ready;
      EXPECT_TRUE(returned_on_time);
      if (!returned_on_time) {
        if (use_probe_transport) {
          probe.exit_requested.store(true, std::memory_order_relaxed);
        } else {
          brpc::AskToQuit();
        }
      }
      runner.join();
      EXPECT_NO_THROW(completed.get());
      EXPECT_FALSE(service.IsRunning());
      EXPECT_EQ(service.service_status().value(),
                "NeugDB service has not been started!");
      if (!started || !returned_on_time) {
        break;
      }
      if (!request_quit) {
        // Both start APIs must be reusable once the waiting caller has
        // returned.
        EXPECT_NO_THROW(service.Start());
        EXPECT_TRUE(service.IsRunning());
        service.Stop();
      }
    }
  }
  std::filesystem::remove_all(path);
  alarm(0);
}

TEST(NeugDBServiceDeathTest, BlockingWaitCanBeStoppedAndRestarted) {
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_EXIT(
      {
        CheckBlockingServiceLifecycle(false);
        _exit(::testing::Test::HasFailure() ? 1 : 0);
      },
      ::testing::ExitedWithCode(0), "");
}

TEST(NeugDBServiceDeathTest, RestartRejectedUntilBlockingCallerReturns) {
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_EXIT(
      {
        CheckBlockingServiceLifecycle(false, true);
        _exit(::testing::Test::HasFailure() ? 1 : 0);
      },
      ::testing::ExitedWithCode(0), "");
}

TEST(NeugDBServiceDeathTest, BlockingLifecycleDoesNotDependOnTransportWait) {
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_EXIT(
      {
        CheckBlockingServiceLifecycle(false, true, true);
        _exit(::testing::Test::HasFailure() ? 1 : 0);
      },
      ::testing::ExitedWithCode(0), "");
}

TEST(NeugDBServiceDeathTest, BlockingWaitHonorsTransportExitRequest) {
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_EXIT(
      {
        CheckBlockingServiceLifecycle(true, false, true);
        _exit(::testing::Test::HasFailure() ? 1 : 0);
      },
      ::testing::ExitedWithCode(0), "");
}

// A real HTTP callback remains blocked until the test explicitly releases it.
class BlockingSchemaService final : public ITpOperations {
 public:
  std::promise<void> entered;
  std::promise<void> release;
  result<std::string> GetSchema() override {
    auto ready = release.get_future();
    entered.set_value();
    ready.wait();
    return std::string("{}");
  }
  result<QueryResult> ExecuteQuery(const QueryRequest&) override {
    return tl::unexpected(Status::RuntimeError("Unused operation"));
  }
  result<std::string> GetServiceStatus() override { return std::string("{}"); }
  result<ServiceTransactionInfo> BeginTransaction(TransactionMode) override {
    return tl::unexpected(Status::RuntimeError("Unused operation"));
  }
  result<QueryResult> ExecuteInTransaction(std::string_view,
                                           const QueryRequest&) override {
    return tl::unexpected(Status::RuntimeError("Unused operation"));
  }
  Status CommitTransaction(std::string_view) override { return Status::OK(); }
  Status RollbackTransaction(std::string_view) override { return Status::OK(); }
};

void CheckRealHttpRequestDrain() {
  alarm(20);
  BlockingSchemaService business;
  BrpcTransport transport(business, "127.0.0.1", 0);
  const auto endpoint = transport.Start();
  brpc::Channel channel;
  brpc::ChannelOptions options;
  options.protocol = "http";
  options.timeout_ms = 10000;
  options.max_retry = 0;
  ASSERT_EQ(channel.Init(endpoint.c_str(), &options), 0);
  auto entered = business.entered.get_future();
  brpc::Controller response;
  std::thread request(
      [&]() { GetHttp(channel, endpoint, "/schema", response); });
  const bool callback_entered =
      entered.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
  EXPECT_TRUE(callback_entered);
  std::promise<void> stopping;
  auto stop_started = stopping.get_future();
  std::promise<void> stopped;
  auto stop_finished = stopped.get_future();
  std::thread stopper([&]() {
    transport.StopAccepting();
    stopping.set_value();
    transport.Join();
    stopped.set_value();
  });
  stop_started.wait();
  brpc::Channel rejected_channel;
  options.timeout_ms = 1000;
  const int init_status = rejected_channel.Init(endpoint.c_str(), &options);
  EXPECT_EQ(init_status, 0);
  if (init_status == 0) {
    brpc::Controller rejected;
    GetHttp(rejected_channel, endpoint, "/service_status", rejected);
    EXPECT_TRUE(rejected.Failed());
  }
  EXPECT_EQ(stop_finished.wait_for(std::chrono::milliseconds(200)),
            std::future_status::timeout);
  business.release.set_value();
  request.join();
  EXPECT_EQ(stop_finished.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  stopper.join();
  EXPECT_FALSE(response.Failed()) << response.ErrorText();
  EXPECT_EQ(response.response_attachment().to_string(), "{}");
  transport.StopAndJoin();
  alarm(0);
}

TEST(NeugDBServiceDeathTest, TransportStopJoinsRealHttpCallbacks) {
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_EXIT(
      {
        CheckRealHttpRequestDrain();
        _exit(::testing::Test::HasFailure() ? 1 : 0);
      },
      ::testing::ExitedWithCode(0), "");
}

TEST(NeugDBServiceDeathTest, QuitRequestStopsBlockingService) {
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_EXIT(
      {
        CheckBlockingServiceLifecycle(true);
        _exit(::testing::Test::HasFailure() ? 1 : 0);
      },
      ::testing::ExitedWithCode(0), "");
}

TEST_F(NeugDBServiceTest, BlockingStartFailureAllowsRetry) {
  brpc::Server blocker;
  brpc::ServerOptions options;
  options.num_threads = 0;
  ASSERT_EQ(blocker.Start("127.0.0.1:0", &options), 0);

  neug::ServiceConfig cfg;
  cfg.query_port = blocker.listen_address().port;
  cfg.host_str = "127.0.0.1";
  neug::NeugDBService service(*db_, cfg);
  EXPECT_THROW(service.run_and_wait_for_exit(), neug::exception::RuntimeError);
  EXPECT_FALSE(service.IsRunning());

  blocker.Stop(0);
  blocker.Join();
  EXPECT_NO_THROW(service.Start());
  EXPECT_TRUE(service.IsRunning());
  service.Stop();
}

TEST_F(NeugDBServiceTest, SecondServiceOnSameDbThrows) {
  neug::ServiceConfig cfg;
  cfg.query_port = 0;
  cfg.host_str = "127.0.0.1";

  {
    neug::NeugDBService service(*db_, cfg);
    EXPECT_TRUE(db_->HasActiveService());

    // A second service on the same database must be rejected.
    EXPECT_THROW(neug::NeugDBService service2(*db_, cfg),
                 neug::exception::RuntimeError);
  }

  // After the first service is destructed, a new service can be created.
  EXPECT_FALSE(db_->HasActiveService());
  EXPECT_NO_THROW(neug::NeugDBService service(*db_, cfg));
  EXPECT_FALSE(db_->HasActiveService());
}

TEST_F(NeugDBServiceTest, VersionTimelineSurvivesServiceRecreation) {
  timestamp_t first_timestamp = INVALID_TIMESTAMP;
  {
    neug::NeugDBService service(*db_, config_);
    first_timestamp = InsertModernPersonAndReturnTimestamp(service, 1001);
  }

  {
    neug::NeugDBService service(*db_, config_);
    const auto second_timestamp =
        InsertModernPersonAndReturnTimestamp(service, 1002);
    EXPECT_GT(second_timestamp, first_timestamp);
  }
}

TEST_F(NeugDBServiceTest, TpDmlKeepsPlanningGenerationAndDdlAdvancesIt) {
  neug::NeugDBService service(*db_, config_);
  auto slot = service.AcquireExecutionSlot();
  ASSERT_TRUE(slot);

  const auto initial_generation =
      ReadPlanningGeneration(db_->graph_snapshot_store());

  auto insert =
      slot->ExecuteTransactionalRequest(RequestSerializer::SerializeRequest(
          "CREATE (:person {id: 10001, name: 'cache-test', age: 1});", "insert",
          {}));
  ASSERT_TRUE(insert) << insert.error().ToString();
  EXPECT_EQ(ReadPlanningGeneration(db_->graph_snapshot_store()),
            initial_generation);

  auto update =
      slot->ExecuteTransactionalRequest(RequestSerializer::SerializeRequest(
          "MATCH (n:person {id: 10001}) SET n.age = 2;", "update", {}));
  ASSERT_TRUE(update) << update.error().ToString();
  EXPECT_EQ(ReadPlanningGeneration(db_->graph_snapshot_store()),
            initial_generation);

  auto ddl =
      slot->ExecuteTransactionalRequest(RequestSerializer::SerializeRequest(
          "CREATE NODE TABLE cache_probe(id INT64, PRIMARY KEY(id));", "schema",
          {}));
  ASSERT_TRUE(ddl) << ddl.error().ToString();
  EXPECT_EQ(ReadPlanningGeneration(db_->graph_snapshot_store()),
            initial_generation + 1);

  auto read =
      slot->ExecuteTransactionalRequest(RequestSerializer::SerializeRequest(
          "MATCH (n:person) RETURN count(n);", "read", {}));
  ASSERT_TRUE(read) << read.error().ToString();
}

TEST_F(NeugDBServiceTest, DirectPlanningGenerationTracksActualDdlMutations) {
  const auto initial_generation =
      ReadPlanningGeneration(db_->graph_snapshot_store());

  auto connection = db_->Connect();
  auto explain = connection->Query(
      "EXPLAIN CREATE NODE TABLE direct_schema_probe("
      "id INT64, PRIMARY KEY(id));",
      "schema");
  ASSERT_TRUE(explain) << explain.error().ToString();
  EXPECT_EQ(ReadPlanningGeneration(db_->graph_snapshot_store()),
            initial_generation);

  auto create = connection->Query(
      "CREATE NODE TABLE direct_schema_probe(id INT64, PRIMARY KEY(id));",
      "schema");
  ASSERT_TRUE(create) << create.error().ToString();
  EXPECT_EQ(ReadPlanningGeneration(db_->graph_snapshot_store()),
            initial_generation + 1);

  auto read = connection->Query("MATCH (n:person) RETURN count(n);", "read");
  ASSERT_TRUE(read) << read.error().ToString();

  auto no_op = connection->Query(
      "CREATE NODE TABLE IF NOT EXISTS direct_schema_probe("
      "id INT64, PRIMARY KEY(id));",
      "schema");
  ASSERT_TRUE(no_op) << no_op.error().ToString();
  EXPECT_EQ(ReadPlanningGeneration(db_->graph_snapshot_store()),
            initial_generation + 1);
  connection->Close();
}

TEST_F(NeugDBServiceTest,
       DirectPropertyUpdateKeepsCacheAndBulkLoadInvalidatesIt) {
  const auto initial_generation =
      ReadPlanningGeneration(db_->graph_snapshot_store());

  auto connection = db_->Connect();
  auto insert = connection->Query(
      "CREATE (:person {id: 20001, name: 'direct-cache-test', age: 1});",
      "insert");
  ASSERT_TRUE(insert) << insert.error().ToString();
  EXPECT_EQ(ReadPlanningGeneration(db_->graph_snapshot_store()),
            initial_generation);

  auto update = connection->Query("MATCH (n:person {id: 20001}) SET n.age = 2;",
                                  "update");
  ASSERT_TRUE(update) << update.error().ToString();
  EXPECT_EQ(ReadPlanningGeneration(db_->graph_snapshot_store()),
            initial_generation);

  const auto copy_path = test_dir_ / "direct-cache-copy.csv";
  {
    std::ofstream copy_file(copy_path);
    copy_file << "id|name|age\n"
              << "20002|direct-copy-cache-test|3\n";
  }
  auto copy = connection->Query(
      "COPY person FROM \"" + copy_path.string() + "\";", "update");
  ASSERT_TRUE(copy) << copy.error().ToString();
  EXPECT_EQ(ReadPlanningGeneration(db_->graph_snapshot_store()),
            initial_generation + 1);
  connection->Close();
}

TEST_F(NeugDBServiceTest, QueryCacheSeparatesPlanningGenerations) {
  neug::NeugDBService service(*db_, config_);
  auto slot = service.AcquireExecutionSlot();
  ASSERT_TRUE(slot);

  const auto cache = db_->GetQueryCache();
  const std::string query = "MATCH (n:person) RETURN count(n);";
  const auto request = RequestSerializer::SerializeRequest(query, "read", {});
  const auto old_generation =
      ReadPlanningGeneration(db_->graph_snapshot_store());
  ASSERT_TRUE(slot->ExecuteTransactionalRequest(request));
  auto old_plan = cache->Lookup(old_generation, query);
  ASSERT_NE(old_plan, nullptr);

  // Keep the old snapshot pinned while a DDL publishes a new schema.
  auto old_txn = slot->BeginSnapshotReadTransaction();
  ASSERT_FALSE(old_txn.schema().is_vertex_label_valid("cache_gen_probe"));
  auto ddl_slot = service.AcquireExecutionSlot();
  ASSERT_TRUE(ddl_slot);
  auto ddl =
      ddl_slot->ExecuteTransactionalRequest(RequestSerializer::SerializeRequest(
          "CREATE NODE TABLE cache_gen_probe(id INT64, PRIMARY KEY(id));",
          "schema", {}));
  ASSERT_TRUE(ddl) << ddl.error().ToString();

  auto new_txn = slot->BeginSnapshotReadTransaction();
  ASSERT_TRUE(new_txn.schema().is_vertex_label_valid("cache_gen_probe"));
  const auto new_generation =
      ReadPlanningGeneration(db_->graph_snapshot_store());
  ASSERT_EQ(new_generation, old_generation + 1);

  // A failed compile on the new snapshot must not advance L2.
  const std::string invalid = "MATCH (n:cache_missing_label) RETURN count(n);";
  EXPECT_FALSE(ddl_slot->ExecuteTransactionalRequest(
      RequestSerializer::SerializeRequest(invalid, "read", {})));
  EXPECT_EQ(cache->Lookup(new_generation, invalid), nullptr);
  EXPECT_EQ(cache->Lookup(old_generation, query), old_plan);
  EXPECT_EQ(cache->Lookup(new_generation, query), nullptr);

  // The same slot must discard its warm L1 and write a new plan through L2.
  ASSERT_TRUE(slot->ExecuteTransactionalRequest(request));
  auto new_plan = cache->Lookup(new_generation, query);
  ASSERT_NE(new_plan, nullptr);
  EXPECT_NE(new_plan, old_plan);
  EXPECT_EQ(cache->Lookup(old_generation, query), nullptr);
  SetQueryCacheMissHookForTest([](uint64_t) {
    ADD_FAILURE() << "warm L1 and shared L2 hits must skip compilation";
  });
  EXPECT_TRUE(slot->ExecuteTransactionalRequest(request));
  EXPECT_TRUE(ddl_slot->ExecuteTransactionalRequest(request));
  SetQueryCacheMissHookForTest({});
  EXPECT_EQ(cache->Lookup(new_generation, query), new_plan);
  EXPECT_FALSE(old_txn.schema().is_vertex_label_valid("cache_gen_probe"));
}

TEST_F(NeugDBServiceTest, ConcurrentCompilationsUseTheirOwnPinnedSchemas) {
  auto conn = db_->Connect();
  auto project = conn->Query(
      "CALL project_graph('named_people', {'person':\"n.name = 'marko'\"}, "
      "{'[person, knows, person]':''});");
  ASSERT_TRUE(project) << project.error().ToString();
  conn->Close();

  NeugDBService service(*db_, config_);
  auto reader = service.AcquireExecutionSlot();
  auto writer = service.AcquireExecutionSlot();
  ASSERT_TRUE(reader);
  ASSERT_TRUE(writer);
  auto before = reader->BeginSnapshotReadTransaction();
  auto ddl =
      writer->ExecuteTransactionalRequest(RequestSerializer::SerializeRequest(
          "ALTER TABLE person RENAME name TO username;", "schema", {}));
  ASSERT_TRUE(ddl) << ddl.error().ToString();
  auto after = writer->BeginSnapshotReadTransaction();
  auto planner = std::dynamic_pointer_cast<GOptPlanner>(db_->GetPlanner());
  ASSERT_NE(planner, nullptr);

  std::promise<void> start;
  auto go = start.get_future().share();
  auto compile = [&](GraphStats stats, const std::string& column) {
    go.wait();
    for (int i = 0; i < 8; ++i) {
      auto plan = planner->compilePlan(
          "MATCH (n:person) RETURN n." + column + " AS display_name;", stats);
      ASSERT_TRUE(plan) << plan.error().ToString();
      // The stored predicate still names the old column after the rename.
      if (column == "name") {
        auto graph =
            planner->compileProjectedGraph("named_people", stats, nullptr);
        ASSERT_TRUE(graph) << graph.error().ToString();
      } else {
        EXPECT_THROW(
            planner->compileProjectedGraph("named_people", stats, nullptr),
            exception::SchemaMismatchException);
      }
    }
  };
  auto old_read =
      std::async(std::launch::async, compile, before.statistic(), "name");
  auto new_read =
      std::async(std::launch::async, compile, after.statistic(), "username");
  start.set_value();
  old_read.get();
  new_read.get();
}

TEST_F(NeugDBServiceTest, LateReaderUsesPinnedColumnAndPreservesNewSharedPlan) {
  NeugDBService service(*db_, config_);
  auto reader = service.AcquireExecutionSlot();
  auto writer = service.AcquireExecutionSlot();
  ASSERT_TRUE(reader);
  ASSERT_TRUE(writer);

  const auto cache = db_->GetQueryCache();
  const auto old_generation =
      ReadPlanningGeneration(db_->graph_snapshot_store());
  const auto new_generation = old_generation + 1;
  const std::string old_query = "MATCH (n:person {id: 1}) RETURN n.name;";
  const std::string new_query = "MATCH (n:person {id: 1}) RETURN n.username;";
  const auto request =
      RequestSerializer::SerializeRequest(old_query, "read", {});

  // Pause the real read after it pins its snapshot and misses L1 and L2.
  std::promise<uint64_t> missed;
  auto generation = missed.get_future();
  std::promise<void> resume;
  auto published = resume.get_future();
  auto pending = std::async(std::launch::async, [&] {
    SetQueryCacheMissHookForTest([&](uint64_t pinned) {
      missed.set_value(pinned);
      EXPECT_EQ(published.wait_for(kBthreadTestTimeout),
                std::future_status::ready);
    });
    return reader->ExecuteTransactionalRequest(request);
  });

  // Always release the reader, even if an assertion in the writer fails.
  std::shared_ptr<execution::PreparedQuery> new_plan;
  auto publish = [&] {
    ASSERT_EQ(generation.wait_for(kBthreadTestTimeout),
              std::future_status::ready);
    ASSERT_EQ(generation.get(), old_generation);
    auto ddl =
        writer->ExecuteTransactionalRequest(RequestSerializer::SerializeRequest(
            "ALTER TABLE person RENAME name TO username;", "schema", {}));
    ASSERT_TRUE(ddl) << ddl.error().ToString();
    ASSERT_EQ(ReadPlanningGeneration(db_->graph_snapshot_store()),
              new_generation);
    auto read = writer->ExecuteTransactionalRequest(
        RequestSerializer::SerializeRequest(new_query, "read", {}));
    ASSERT_TRUE(read) << read.error().ToString();
    new_plan = cache->Lookup(new_generation, new_query);
    ASSERT_NE(new_plan, nullptr);
  };
  publish();
  resume.set_value();
  auto read = pending.get();
  ASSERT_TRUE(read) << read.error().ToString();
  QueryResponse response;
  ASSERT_TRUE(response.ParseFromString(*read));
  ASSERT_EQ(response.row_count(), 1u);
  ASSERT_EQ(response.arrays_size(), 1);
  ASSERT_EQ(response.arrays(0).string_array().values_size(), 1);
  EXPECT_EQ(response.arrays(0).string_array().values(0), "marko");

  EXPECT_EQ(cache->Lookup(new_generation, new_query), new_plan);
  EXPECT_EQ(cache->Lookup(old_generation, old_query), nullptr);
  EXPECT_EQ(cache->Lookup(new_generation, old_query), nullptr);
  // The same slot must discard its old L1 entry on the next request.
  auto retry = reader->ExecuteTransactionalRequest(request);
  ASSERT_FALSE(retry);
  EXPECT_EQ(retry.error().error_code(), StatusCode::ERR_SCHEMA_MISMATCH);
}

TEST_F(NeugDBServiceTest, TransactionalRequestBindsBooleanParameters) {
  auto connection = db_->Connect();
  ASSERT_TRUE(
      connection->Query("CREATE NODE TABLE tp_param_bool("
                        "id INT64, enabled BOOL, PRIMARY KEY(id));",
                        "schema"));
  ASSERT_TRUE(connection->Query(
      "CREATE (:tp_param_bool {id: 1, enabled: true});", "insert"));
  connection->Close();

  neug::NeugDBService service(*db_, config_);
  auto slot = service.AcquireExecutionSlot();
  ASSERT_TRUE(slot);

  auto read = slot->ExecuteTransactionalRequest(R"json(
      {"query":"MATCH (n:tp_param_bool) WHERE n.enabled = $value RETURN n.enabled;",
       "access_mode":"read","parameters":{"value":true}})json");
  ASSERT_TRUE(read) << read.error().ToString();

  QueryResponse response;
  ASSERT_TRUE(response.ParseFromString(read.value()));
  EXPECT_EQ(response.row_count(), 1u);
}

TEST_F(NeugDBServiceTest, TransactionalBundledEdgeUpdateReturnsDetachedValue) {
  neug::NeugDBService service(*db_, config_);
  auto slot = service.AcquireExecutionSlot();
  ASSERT_TRUE(slot);

  // knows.weight is bundled in the CSR record. The SET detaches its adjacency
  // list, so RETURN must read through the refreshed execution-context pointer.
  auto result =
      slot->ExecuteTransactionalRequest(RequestSerializer::SerializeRequest(
          "MATCH (a:person {id: 1})-[e:knows]->(b:person {id: 2}) "
          "SET e.weight = 4.25 RETURN e.weight;",
          "update", {}));
  ASSERT_TRUE(result) << result.error().ToString();

  QueryResponse response;
  ASSERT_TRUE(response.ParseFromString(result.value()));
  ASSERT_EQ(response.row_count(), 1u);
  ASSERT_EQ(response.arrays_size(), 1);
  const auto& values = response.arrays(0).double_array().values();
  ASSERT_EQ(values.size(), 1);
  EXPECT_DOUBLE_EQ(values.Get(0), 4.25);
}

TEST_F(NeugDBServiceTest, TransactionalRequestIgnoresUnexpectedParameters) {
  neug::NeugDBService service(*db_, config_);
  auto slot = service.AcquireExecutionSlot();
  ASSERT_TRUE(slot);

  auto result = slot->ExecuteTransactionalRequest(R"json(
      {"query":"MATCH (n:person) RETURN n.id;",
       "access_mode":"read","parameters":{"unused":1}})json");

  ASSERT_TRUE(result) << result.error().ToString();

  QueryResponse response;
  ASSERT_TRUE(response.ParseFromString(result.value()));
  EXPECT_GT(response.row_count(), 0u);
}

TEST_F(NeugDBServiceTest, TransactionalRequestRejectsNonObjectParameters) {
  neug::NeugDBService service(*db_, config_);
  auto slot = service.AcquireExecutionSlot();
  ASSERT_TRUE(slot);

  auto result = slot->ExecuteTransactionalRequest(R"json(
      {"query":"MATCH (n:person) RETURN n.id;",
       "access_mode":"read","parameters":[]})json");

  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().error_code(), StatusCode::ERR_INVALID_ARGUMENT);
  EXPECT_NE(result.error().error_message().find(
                "Query parameters must be a JSON object."),
            std::string::npos);
}

TEST_F(NeugDBServiceTest, TransactionalSlotRejectsEmbeddedEntryPoint) {
  neug::NeugDBService service(*db_, config_);
  auto slot = service.AcquireExecutionSlot();
  ASSERT_TRUE(slot);

  const auto query_num_before = slot->query_num();
  auto result = slot->ExecuteQuery("MATCH (n:person) RETURN n.id;", "read");

  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().error_code(), StatusCode::ERR_NOT_SUPPORTED);
  EXPECT_EQ(slot->query_num(), query_num_before);
}

TEST_F(NeugDBServiceTest,
       TransactionalSlotGetsSchemaThroughSnapshotReadTransaction) {
  neug::NeugDBService service(*db_, config_);
  auto slot = service.AcquireExecutionSlot();
  ASSERT_TRUE(slot);

  const auto schema = slot->GetSchema();

  EXPECT_NE(schema.find("person"), std::string::npos);
  auto read =
      slot->ExecuteTransactionalRequest(RequestSerializer::SerializeRequest(
          "MATCH (n:person) RETURN count(n);", "read", {}));
  ASSERT_TRUE(read) << read.error().ToString();
}

TEST_F(NeugDBServiceTest, ApUpdateAfterTpUsesCurrentReadTimestamp) {
  timestamp_t tp_timestamp = INVALID_TIMESTAMP;
  {
    neug::NeugDBService service(*db_, config_);
    tp_timestamp = InsertModernPersonAndReturnTimestamp(service, 1001);
  }
  ASSERT_GT(tp_timestamp, 0);

  auto connection = db_->Connect();
  auto update_result = connection->Query(
      "MATCH (n:person {id: 1001}) "
      "SET n.age = 31 "
      "RETURN n.age;",
      "update");
  ASSERT_TRUE(update_result) << update_result.error().ToString();
  EXPECT_EQ(update_result.value().response().row_count(), 1);

  auto read_result =
      connection->Query("MATCH (n:person {id: 1001}) RETURN n.age;", "read");
  ASSERT_TRUE(read_result) << read_result.error().ToString();
  const auto& response = read_result.value().response();
  ASSERT_EQ(response.row_count(), 1);
  ASSERT_EQ(response.arrays_size(), 1);
  ASSERT_EQ(response.arrays(0).int64_array().values_size(), 1);
  EXPECT_EQ(response.arrays(0).int64_array().values(0), 31);
}

TEST_F(NeugDBServiceTest, PrepareForServingPreservesSharedApTpTimeline) {
  timestamp_t timestamp_before_checkpoint = INVALID_TIMESTAMP;
  {
    neug::NeugDBService service(*db_, config_);
    timestamp_before_checkpoint =
        InsertModernPersonAndReturnTimestamp(service, 1001);
    EXPECT_GT(timestamp_before_checkpoint, 1)
        << "TP must continue the VersionManager timeline used by AP loading";
  }

  db_->PrepareForServing();

  {
    neug::NeugDBService service(*db_, config_);
    EXPECT_EQ(InsertModernPersonAndReturnTimestamp(service, 1002),
              timestamp_before_checkpoint + 1);
  }
}

TEST_F(NeugDBServiceTest,
       TransactionalCapabilityMatrixRejectsWithoutStorageOrWalSideEffects) {
  const char* csv_dir = std::getenv("MODERN_GRAPH_DATA_DIR");
  ASSERT_NE(csv_dir, nullptr);

  const std::string person_csv =
      (std::filesystem::path(csv_dir) / "person.csv").string();
  const std::string copy_from = "COPY person FROM \"" + person_csv + "\";";
  const std::string copy_temp =
      "COPY TEMP TempPerson FROM \"" + person_csv + "\" (header=true);";
  const std::string load_from = "LOAD FROM \"" + person_csv + "\" RETURN *;";
  const auto export_path = test_dir_ / "rejected-copy-to.csv";
  const std::string copy_to = "COPY (MATCH (n:person) RETURN n.*) TO '" +
                              export_path.string() + "' (header=true);";

  struct CapabilityCase {
    const char* name;
    std::string query;
    const char* access_mode;
    int repetitions;
  };
  const std::vector<CapabilityCase> cases{
      // This exact COPY FROM was executed during fixture loading, so the first
      // rejection is a global-cache hit and the second a local-cache hit.
      {"COPY FROM global/local cache", copy_from, "update", 2},
      {"COPY FROM spoofed read mode", copy_from, "read", 1},
      {"COPY TEMP", copy_temp, "update", 1},
      {"LOAD FROM", load_from, "update", 1},
      {"COPY TO", copy_to, "read", 1},
      {"EXPLAIN COPY FROM", "EXPLAIN " + copy_from, "update", 1},
      {"PROFILE COPY FROM", "PROFILE " + copy_from, "update", 1},
  };

  neug::NeugDBService service(*db_, config_);
  auto slot = service.AcquireExecutionSlot();
  ASSERT_TRUE(slot);
  EXPECT_LT(static_cast<size_t>(slot->SlotId()), service.ExecutionSlotNum());

  const auto person_label = db_->schema().get_vertex_label_id("person");
  const auto person_count_before =
      db_->graph().VertexNum(person_label, MAX_TIMESTAMP);
  const auto storage_modified_before = db_->graph().IsModified();
  const auto wal_dir = db_->graph().checkpoint().wal_dir();
  const auto wal_before = readWalPrefixes(wal_dir);
  ASSERT_TRUE(wal_before.empty());
  ASSERT_FALSE(std::filesystem::exists(export_path));
  ASSERT_FALSE(db_->schema().is_vertex_label_valid("TempPerson"));

  for (const auto& capability_case : cases) {
    SCOPED_TRACE(capability_case.name);
    const auto request = RequestSerializer::SerializeRequest(
        capability_case.query, capability_case.access_mode, {});
    for (int i = 0; i < capability_case.repetitions; ++i) {
      auto result = slot->ExecuteTransactionalRequest(request);
      ASSERT_FALSE(result);
      EXPECT_EQ(result.error().error_code(), StatusCode::ERR_NOT_SUPPORTED)
          << result.error().ToString();
    }
  }

  EXPECT_EQ(readWalPrefixes(wal_dir), wal_before)
      << "Rejected plans must not append WAL";
  EXPECT_EQ(db_->graph().VertexNum(person_label, MAX_TIMESTAMP),
            person_count_before);
  EXPECT_EQ(db_->graph().IsModified(), storage_modified_before);
  EXPECT_FALSE(db_->schema().is_vertex_label_valid("TempPerson"));
  EXPECT_FALSE(std::filesystem::exists(export_path));
}

// TP counterpart of the embedded insert-mode compatibility (P2 review
// Major-1, see ConnectionTest.ExplicitInsertAccessModeAllowsMixedPlan): TP
// selects MvccInsertTransaction for access_mode="insert", so a plan that reads
// or updates must be rejected before execution, without WAL or storage side
// effects; a pure CREATE plan must still be accepted.
TEST_F(NeugDBServiceTest, InsertModeRejectsMixedPlanWithoutSideEffects) {
  neug::NeugDBService service(*db_, config_);
  auto slot = service.AcquireExecutionSlot();
  ASSERT_TRUE(slot);

  const auto person_label = db_->schema().get_vertex_label_id("person");
  const auto person_count_before =
      db_->graph().VertexNum(person_label, MAX_TIMESTAMP);
  const auto wal_dir = db_->graph().checkpoint().wal_dir();
  const auto wal_before = readWalPrefixes(wal_dir);
  ASSERT_TRUE(wal_before.empty());

  // A non-primary-key MATCH needs a graph scan, so the plan is genuinely
  // mixed read + CREATE rather than the atomic key lookup supported by
  // MvccInsertTransaction for relationship insertion.
  auto rejected =
      slot->ExecuteTransactionalRequest(RequestSerializer::SerializeRequest(
          "MATCH (a:person {name: 'vadas'}), (b:person {name: 'josh'}) "
          "CREATE (a)-[:knows {weight: 7.5}]->(b);",
          "insert", {}));
  ASSERT_FALSE(rejected);
  EXPECT_EQ(rejected.error().error_code(), StatusCode::ERR_INVALID_ARGUMENT)
      << rejected.error().ToString();
  EXPECT_NE(rejected.error().ToString().find("Insert-only mode"),
            std::string::npos)
      << rejected.error().ToString();

  EXPECT_EQ(readWalPrefixes(wal_dir), wal_before)
      << "Rejected plans must not append WAL";
  EXPECT_EQ(db_->graph().VertexNum(person_label, MAX_TIMESTAMP),
            person_count_before);

  // Pure CREATE is insert-only and stays accepted.
  auto accepted =
      slot->ExecuteTransactionalRequest(RequestSerializer::SerializeRequest(
          "CREATE (:person {id: 90001, name: 'tp-insert', age: 1});", "insert",
          {}));
  ASSERT_TRUE(accepted) << accepted.error().ToString();
  EXPECT_FALSE(readWalPrefixes(wal_dir).empty())
      << "An accepted insert must create and append WAL";
}

TEST_F(NeugDBServiceTest, UnsupportedCapabilityMapsToHttp501) {
  const char* csv_dir = std::getenv("MODERN_GRAPH_DATA_DIR");
  ASSERT_NE(csv_dir, nullptr);

  neug::NeugDBService service(*db_, config_);
  const auto uri = service.Start();

  brpc::ChannelOptions options;
  options.protocol = "http";
  options.timeout_ms = 5000;
  options.max_retry = 0;
  brpc::Channel channel;
  ASSERT_EQ(channel.Init(uri.c_str(), "", &options), 0);

  const std::string query =
      "COPY person FROM \"" +
      (std::filesystem::path(csv_dir) / "person.csv").string() + "\";";
  const auto request = RequestSerializer::SerializeRequest(query, "update", {});
  brpc::Controller controller;
  controller.http_request().uri() = (uri + "/cypher").c_str();
  controller.http_request().set_method(brpc::HTTP_METHOD_POST);
  controller.request_attachment().append(request);
  channel.CallMethod(nullptr, &controller, nullptr, nullptr, nullptr);

  EXPECT_TRUE(controller.Failed());
  EXPECT_EQ(controller.http_response().status_code(),
            brpc::HTTP_STATUS_NOT_IMPLEMENTED);
  service.Stop();
}

TEST(RequestParserTest, RejectsMalformedRequestShapes) {
  for (const std::string input :
       {"[]", "[1]", "null", "42", R"("text")", "{}", R"({"query":null})",
        R"({"query":1})", R"({"query":""})",
        R"({"query":"RETURN 1","access_mode":false})",
        R"({"query":"RETURN 1","access_mode":"read\u0000bogus"})"}) {
    SCOPED_TRACE(input);
    auto parsed = RequestParser::ParseFromString(input);
    ASSERT_FALSE(parsed);
    EXPECT_EQ(parsed.error().error_code(), StatusCode::ERR_INVALID_ARGUMENT);
  }
}

TEST(NeugDBServiceDeathTest,
     StopReleasesExplicitTransactionBlockingAutoCommit) {
  // Re-exec instead of inheriting BRPC's worker threads and sockets via fork.
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  ASSERT_EXIT(
      {
        alarm(10);
        const auto path =
            std::filesystem::temp_directory_path() /
            ("neug_stop_blocked_writer_" + std::to_string(getpid()));
        NeugDB db;
        db.Open(path.string(), 4);
        auto connection = db.Connect();
        load_modern_graph(connection);
        connection->Close();
        ServiceConfig config;
        config.query_port = 0;
        config.auto_compaction = false;
        config.explicit_transaction_timeout_ms = 0;
        {
          NeugDBService service(db, config);
          auto uri = service.Start();
          brpc::ChannelOptions options;
          options.protocol = "http";
          options.timeout_ms = 300;
          options.max_retry = 0;
          brpc::Channel channel;
          if (channel.Init(uri.c_str(), "", &options) != 0) {
            _exit(10);
          }
          brpc::Controller begin;
          PostHttp(channel, uri, "/transactions", R"({"mode":"read_write"})",
                   begin);
          if (begin.Failed()) {
            _exit(11);
          }
          brpc::Controller blocked;
          PostHttp(
              channel, uri, "/cypher",
              R"({"query":"CREATE (:person {id: 99999, name: 'blocked', age: 1});","access_mode":"update"})",
              blocked);
          // The HTTP client times out, but the server callback still waits for
          // the explicit transaction's write lease. Stop must release that
          // lease.
          if (blocked.ErrorCode() != brpc::ERPCTIMEDOUT) {
            _exit(12);
          }
          service.Stop();
        }
        db.Close();
        std::filesystem::remove_all(path);
        _exit(::testing::Test::HasFailure() ? 1 : 0);
      },
      ::testing::ExitedWithCode(0), "");
}

TEST(RequestParserTest, InvalidAccessModeReturnsError) {
  const std::string input = R"({"query":"RETURN 1","access_mode":"bogus"})";
  ASSERT_NO_THROW({
    auto parsed = RequestParser::ParseFromString(input);
    ASSERT_FALSE(parsed);
    EXPECT_EQ(parsed.error().error_code(), StatusCode::ERR_INVALID_ARGUMENT);
  });
  std::string query;
  AccessMode mode = AccessMode::kUnKnown;
  rapidjson::Document parameters;
  ASSERT_NO_THROW({
    auto status =
        RequestParser::ParseFromString(input, query, mode, parameters);
    EXPECT_EQ(status.error_code(), StatusCode::ERR_INVALID_ARGUMENT);
  });
}

TEST_F(NeugDBServiceTest, InvalidRequestsPreserveExplicitTransaction) {
  neug::NeugDBService service(*db_, config_);
  const auto uri = service.Start();
  brpc::ChannelOptions options;
  options.protocol = "http";
  options.timeout_ms = 5000;
  options.max_retry = 0;
  brpc::Channel channel;
  ASSERT_EQ(channel.Init(uri.c_str(), "", &options), 0);

  brpc::Controller begin;
  PostHttp(channel, uri, "/transactions", R"({"mode":"read_write"})", begin);
  ASSERT_FALSE(begin.Failed()) << begin.ErrorText();
  const auto id = ReadTransactionId(begin);
  ASSERT_FALSE(id.empty());
  const auto query_path = TransactionPath(id, "query");
  const auto create = RequestSerializer::SerializeRequest(
      "CREATE (:person {id: 90003, name: 'invalid-mode-test', age: 1});",
      "update", {});
  brpc::Controller write;
  PostHttp(channel, uri, query_path, create, write);
  ASSERT_FALSE(write.Failed()) << write.ErrorText();

  for (const auto& endpoint : {std::string("/cypher"), query_path}) {
    for (const std::string input :
         {R"({"query":"RETURN 1","access_mode":"bogus"})", "[1]", "null", "{}",
          R"({"query":42})", R"({"query":"RETURN 1","access_mode":false})"}) {
      SCOPED_TRACE(input);
      brpc::Controller invalid;
      PostHttp(channel, uri, endpoint, input, invalid);
      EXPECT_EQ(invalid.http_response().status_code(),
                brpc::HTTP_STATUS_BAD_REQUEST);
    }
  }

  const auto read = RequestSerializer::SerializeRequest(
      "MATCH (n:person {id: 90003}) RETURN n;", "read", {});
  brpc::Controller private_read;
  PostHttp(channel, uri, query_path, read, private_read);
  ASSERT_FALSE(private_read.Failed()) << private_read.ErrorText();
  EXPECT_EQ(ReadHttpQueryResponse(private_read).row_count(), 1);

  brpc::Controller commit;
  PostHttp(channel, uri, TransactionPath(id, "commit"), "", commit);
  ASSERT_FALSE(commit.Failed()) << commit.ErrorText();
  brpc::Controller committed_read;
  PostHttp(channel, uri, "/cypher", read, committed_read);
  ASSERT_FALSE(committed_read.Failed()) << committed_read.ErrorText();
  EXPECT_EQ(ReadHttpQueryResponse(committed_read).row_count(), 1);
}

TEST_F(NeugDBServiceTest, ExplicitTransactionUsesDedicatedHttpSession) {
  config_.query_port = 19998;
  neug::NeugDBService service(*db_, config_);
  const auto uri = service.Start();

  brpc::ChannelOptions options;
  options.protocol = "http";
  options.timeout_ms = 5000;
  options.max_retry = 0;
  brpc::Channel channel;
  ASSERT_EQ(channel.Init(uri.c_str(), "", &options), 0);

  brpc::Controller begin;
  PostHttp(channel, uri, "/transactions", R"({"mode":"read_write"})", begin);
  ASSERT_FALSE(begin.Failed()) << begin.ErrorText();
  ASSERT_EQ(begin.http_response().status_code(), brpc::HTTP_STATUS_CREATED);
  EXPECT_EQ(begin.http_response().content_type(), "application/json");
  const auto begin_body = begin.response_attachment().to_string();
  rapidjson::Document begin_document;
  begin_document.Parse(begin_body.data(), begin_body.size());
  ASSERT_FALSE(begin_document.HasParseError());
  ASSERT_TRUE(begin_document.HasMember("transaction_id"));
  ASSERT_TRUE(begin_document["transaction_id"].IsString());
  const std::string transaction_id =
      begin_document["transaction_id"].GetString();
  ASSERT_FALSE(transaction_id.empty());
  ASSERT_TRUE(begin_document.HasMember("mode"));
  ASSERT_TRUE(begin_document["mode"].IsString());
  EXPECT_STREQ(begin_document["mode"].GetString(), "read_write");
  ASSERT_TRUE(begin_document.HasMember("expires_at"));
  EXPECT_TRUE(begin_document["expires_at"].IsString());
  const auto* location = begin.http_response().GetHeader("Location");
  ASSERT_NE(location, nullptr);
  EXPECT_EQ(*location, "/transactions/" + transaction_id);
  const auto* cache_control = begin.http_response().GetHeader("Cache-Control");
  ASSERT_NE(cache_control, nullptr);
  EXPECT_EQ(*cache_control, "no-store");

  brpc::Controller get_commit;
  GetHttp(channel, uri, TransactionPath(transaction_id, "commit"), get_commit);
  EXPECT_TRUE(get_commit.Failed());
  EXPECT_EQ(get_commit.http_response().status_code(),
            brpc::HTTP_STATUS_METHOD_NOT_ALLOWED);
  const auto* allow = get_commit.http_response().GetHeader("Allow");
  ASSERT_NE(allow, nullptr);
  EXPECT_EQ(*allow, "POST");

  brpc::Controller competing_begin;
  PostHttp(channel, uri, "/transactions", R"({"mode":"read_write"})",
           competing_begin);
  EXPECT_TRUE(competing_begin.Failed());
  EXPECT_EQ(competing_begin.http_response().status_code(),
            brpc::HTTP_STATUS_SERVICE_UNAVAILABLE);

  const auto create = RequestSerializer::SerializeRequest(
      "CREATE (:person {id: 90002, name: 'explicit-tx', age: 1});", "update",
      {});
  brpc::Controller write;
  PostHttp(channel, uri, TransactionPath(transaction_id, "query"), create,
           write);
  ASSERT_FALSE(write.Failed()) << write.ErrorText();

  const auto read = RequestSerializer::SerializeRequest(
      "MATCH (n:person {id: 90002}) RETURN n;", "read", {});
  brpc::Controller read_your_writes;
  PostHttp(channel, uri, TransactionPath(transaction_id, "query"), read,
           read_your_writes);
  ASSERT_FALSE(read_your_writes.Failed()) << read_your_writes.ErrorText();
  EXPECT_EQ(ReadHttpQueryResponse(read_your_writes).row_count(), 1);

  const auto create_table = RequestSerializer::SerializeRequest(
      "CREATE NODE TABLE transaction_schema(id INT64, PRIMARY KEY(id));",
      "schema", {});
  brpc::Controller ddl;
  PostHttp(channel, uri, TransactionPath(transaction_id, "query"), create_table,
           ddl);
  ASSERT_FALSE(ddl.Failed()) << ddl.ErrorText();

  const auto read_private_schema = RequestSerializer::SerializeRequest(
      "MATCH (n:transaction_schema) RETURN n;", "read", {});
  brpc::Controller private_schema_query;
  PostHttp(channel, uri, TransactionPath(transaction_id, "query"),
           read_private_schema, private_schema_query);
  ASSERT_FALSE(private_schema_query.Failed())
      << private_schema_query.ErrorText();
  EXPECT_EQ(ReadHttpQueryResponse(private_schema_query).row_count(), 0);

  brpc::Controller before_commit;
  PostHttp(channel, uri, "/cypher", read, before_commit);
  ASSERT_FALSE(before_commit.Failed()) << before_commit.ErrorText();
  EXPECT_EQ(ReadHttpQueryResponse(before_commit).row_count(), 0);

  brpc::Controller commit;
  PostHttp(channel, uri, TransactionPath(transaction_id, "commit"), "", commit);
  ASSERT_FALSE(commit.Failed()) << commit.ErrorText();

  brpc::Controller after_commit;
  PostHttp(channel, uri, "/cypher", read, after_commit);
  ASSERT_FALSE(after_commit.Failed()) << after_commit.ErrorText();
  EXPECT_EQ(ReadHttpQueryResponse(after_commit).row_count(), 1);

  brpc::Controller read_only_begin;
  PostHttp(channel, uri, "/transactions", R"({"mode":"read_only"})",
           read_only_begin);
  ASSERT_FALSE(read_only_begin.Failed()) << read_only_begin.ErrorText();
  const auto read_only_id = ReadTransactionId(read_only_begin);
  ASSERT_FALSE(read_only_id.empty());

  brpc::Controller read_only_query;
  PostHttp(channel, uri, TransactionPath(read_only_id, "query"), read,
           read_only_query);
  ASSERT_FALSE(read_only_query.Failed()) << read_only_query.ErrorText();
  EXPECT_EQ(ReadHttpQueryResponse(read_only_query).row_count(), 1);

  brpc::Controller rejected_write;
  PostHttp(channel, uri, TransactionPath(read_only_id, "query"), create,
           rejected_write);
  EXPECT_TRUE(rejected_write.Failed());
  EXPECT_EQ(rejected_write.http_response().status_code(),
            brpc::HTTP_STATUS_CONFLICT);

  brpc::Controller rejected_commit;
  PostHttp(channel, uri, TransactionPath(read_only_id, "commit"), "",
           rejected_commit);
  EXPECT_TRUE(rejected_commit.Failed());
  EXPECT_EQ(rejected_commit.http_response().status_code(),
            brpc::HTTP_STATUS_CONFLICT);

  brpc::Controller rollback;
  PostHttp(channel, uri, TransactionPath(read_only_id, "rollback"), "",
           rollback);
  EXPECT_FALSE(rollback.Failed()) << rollback.ErrorText();

  brpc::Controller rollback_begin;
  PostHttp(channel, uri, "/transactions", R"({"mode":"read_write"})",
           rollback_begin);
  ASSERT_FALSE(rollback_begin.Failed()) << rollback_begin.ErrorText();
  const auto rollback_id = ReadTransactionId(rollback_begin);
  ASSERT_FALSE(rollback_id.empty());
  const auto rollback_write = RequestSerializer::SerializeRequest(
      "CREATE (:person {id: 90003, name: 'rollback-tx', age: 1});", "update",
      {});
  brpc::Controller rollback_write_response;
  PostHttp(channel, uri, TransactionPath(rollback_id, "query"), rollback_write,
           rollback_write_response);
  ASSERT_FALSE(rollback_write_response.Failed())
      << rollback_write_response.ErrorText();
  brpc::Controller rollback_write_transaction;
  PostHttp(channel, uri, TransactionPath(rollback_id, "rollback"), "",
           rollback_write_transaction);
  ASSERT_FALSE(rollback_write_transaction.Failed())
      << rollback_write_transaction.ErrorText();

  const auto rollback_read = RequestSerializer::SerializeRequest(
      "MATCH (n:person {id: 90003}) RETURN n;", "read", {});
  brpc::Controller after_rollback;
  PostHttp(channel, uri, "/cypher", rollback_read, after_rollback);
  ASSERT_FALSE(after_rollback.Failed()) << after_rollback.ErrorText();
  EXPECT_EQ(ReadHttpQueryResponse(after_rollback).row_count(), 0);
  service.Stop();
}

TEST_F(NeugDBServiceTest,
       ExplicitTransactionFailureRequiresRollbackAndInvalidatesSession) {
  config_.query_port = 19995;
  neug::NeugDBService service(*db_, config_);
  const auto uri = service.Start();

  brpc::ChannelOptions options;
  options.protocol = "http";
  options.timeout_ms = 5000;
  options.max_retry = 0;
  brpc::Channel channel;
  ASSERT_EQ(channel.Init(uri.c_str(), "", &options), 0);

  brpc::Controller begin;
  PostHttp(channel, uri, "/transactions", R"({"mode":"read_write"})", begin);
  ASSERT_FALSE(begin.Failed()) << begin.ErrorText();
  const auto transaction_id = ReadTransactionId(begin);
  ASSERT_FALSE(transaction_id.empty());

  const auto invalid_query = RequestSerializer::SerializeRequest(
      "MATCH (n:missing) RETURN n;", "read", {});
  brpc::Controller failed_query;
  PostHttp(channel, uri, TransactionPath(transaction_id, "query"),
           invalid_query, failed_query);
  EXPECT_TRUE(failed_query.Failed());

  const auto read = RequestSerializer::SerializeRequest(
      "MATCH (n:person) RETURN n LIMIT 1;", "read", {});
  brpc::Controller rejected_reuse;
  PostHttp(channel, uri, TransactionPath(transaction_id, "query"), read,
           rejected_reuse);
  EXPECT_TRUE(rejected_reuse.Failed());
  EXPECT_EQ(rejected_reuse.http_response().status_code(),
            brpc::HTTP_STATUS_CONFLICT);

  brpc::Controller rollback;
  PostHttp(channel, uri, TransactionPath(transaction_id, "rollback"), "",
           rollback);
  ASSERT_FALSE(rollback.Failed()) << rollback.ErrorText();

  brpc::Controller invalidated_id;
  PostHttp(channel, uri, TransactionPath(transaction_id, "query"), read,
           invalidated_id);
  EXPECT_TRUE(invalidated_id.Failed());
  EXPECT_EQ(invalidated_id.http_response().status_code(),
            brpc::HTTP_STATUS_GONE);
  service.Stop();
}

TEST_F(NeugDBServiceTest, ReadOnlyServiceRejectsReadWriteTransactionBegin) {
  db_->Close();
  neug::NeugDBConfig read_only_config((test_dir_ / "graph").string(), 4);
  read_only_config.mode = DBMode::READ_ONLY;
  db_ = std::make_unique<neug::NeugDB>();
  db_->Open(read_only_config);

  config_.query_port = 19997;
  neug::NeugDBService service(*db_, config_);
  const auto uri = service.Start();

  brpc::ChannelOptions options;
  options.protocol = "http";
  options.timeout_ms = 5000;
  options.max_retry = 0;
  brpc::Channel channel;
  ASSERT_EQ(channel.Init(uri.c_str(), "", &options), 0);

  brpc::Controller begin;
  PostHttp(channel, uri, "/transactions", R"({"mode":"read_write"})", begin);
  EXPECT_TRUE(begin.Failed());
  EXPECT_EQ(begin.http_response().status_code(), brpc::HTTP_STATUS_BAD_REQUEST);
  service.Stop();
}

TEST_F(NeugDBServiceTest, ExplicitTransactionCapacityAndExpiryAreHandled) {
  config_.query_port = 19996;
  config_.max_explicit_transactions = 1;
  config_.explicit_transaction_timeout_ms = 20;
  neug::NeugDBService service(*db_, config_);
  const auto uri = service.Start();

  brpc::ChannelOptions options;
  options.protocol = "http";
  options.timeout_ms = 5000;
  options.max_retry = 0;
  brpc::Channel channel;
  ASSERT_EQ(channel.Init(uri.c_str(), "", &options), 0);

  brpc::Controller first_begin;
  PostHttp(channel, uri, "/transactions", R"({"mode":"read_only"})",
           first_begin);
  ASSERT_FALSE(first_begin.Failed()) << first_begin.ErrorText();
  const auto first_transaction_id = ReadTransactionId(first_begin);
  ASSERT_FALSE(first_transaction_id.empty());

  brpc::Controller capacity_rejected;
  PostHttp(channel, uri, "/transactions", R"({"mode":"read_only"})",
           capacity_rejected);
  EXPECT_TRUE(capacity_rejected.Failed());
  EXPECT_EQ(capacity_rejected.http_response().status_code(),
            brpc::HTTP_STATUS_SERVICE_UNAVAILABLE);

  // The reaper removes the first expired session, freeing the only slot.
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  const auto read = RequestSerializer::SerializeRequest(
      "MATCH (n) RETURN n LIMIT 1;", "read", {});
  brpc::Controller expired_transaction;
  PostHttp(channel, uri, TransactionPath(first_transaction_id, "query"), read,
           expired_transaction);
  EXPECT_TRUE(expired_transaction.Failed());
  EXPECT_EQ(expired_transaction.http_response().status_code(),
            brpc::HTTP_STATUS_GONE);

  brpc::Controller second_begin;
  PostHttp(channel, uri, "/transactions", R"({"mode":"read_only"})",
           second_begin);
  ASSERT_FALSE(second_begin.Failed()) << second_begin.ErrorText();
  const auto second_transaction_id = ReadTransactionId(second_begin);
  ASSERT_FALSE(second_transaction_id.empty());

  brpc::Controller rollback;
  PostHttp(channel, uri, TransactionPath(second_transaction_id, "rollback"), "",
           rollback);
  EXPECT_FALSE(rollback.Failed()) << rollback.ErrorText();
  service.Stop();
}

TEST_F(NeugDBServiceTest, PrepareForServingWhileServiceExistsThrows) {
  neug::NeugDBService service(*db_, config_);
  EXPECT_THROW(db_->PrepareForServing(), neug::exception::RuntimeError);
}

TEST_F(NeugDBServiceTest, ServiceConstructionRejectsOpenConnection) {
  auto conn = db_->Connect();

  EXPECT_THROW({ neug::NeugDBService service(*db_, config_); },
               neug::exception::RuntimeError);
  EXPECT_FALSE(db_->HasActiveService());

  auto result = conn->Query("MATCH (n) RETURN count(n);", "read");
  EXPECT_TRUE(result) << result.error().ToString();
  conn->Close();
  EXPECT_FALSE(db_->HasOpenConnections());
  EXPECT_NO_THROW({ neug::NeugDBService service(*db_, config_); });
}

TEST_F(NeugDBServiceTest, ConnectionManagerCountsOnlyOpenConnections) {
  ConnectionManager connection_manager(*db_, db_->config());
  auto conn = connection_manager.CreateConnection();

  EXPECT_EQ(connection_manager.ConnectionNum(), 1);
  EXPECT_TRUE(connection_manager.HasOpenConnections());

  conn->Close();

  EXPECT_EQ(connection_manager.ConnectionNum(), 0);
  EXPECT_FALSE(connection_manager.HasOpenConnections());
}

TEST_F(NeugDBServiceTest,
       OversizedThreadNumClampsAndReleasesRegistrationOnDestruction) {
  neug::ServiceConfig oversized_cfg;
  oversized_cfg.query_port = 0;
  oversized_cfg.host_str = "127.0.0.1";
  oversized_cfg.thread_num =
      static_cast<uint32_t>(db_->config().max_thread_num + 1);

  // An oversized thread_num is clamped instead of throwing, so construction
  // succeeds and the service registers itself.
  {
    neug::NeugDBService service(*db_, oversized_cfg);
    EXPECT_TRUE(db_->HasActiveService());
    EXPECT_EQ(service.GetServiceConfig().thread_num,
              static_cast<uint32_t>(db_->config().max_thread_num));
  }
  // Destruction releases the registration so the database can serve again.
  EXPECT_FALSE(db_->HasActiveService());

  // A second successful lifecycle verifies that teardown leaves no hidden
  // service state behind.
  neug::ServiceConfig good_cfg;
  good_cfg.query_port = 0;
  good_cfg.host_str = "127.0.0.1";
  EXPECT_NO_THROW(neug::NeugDBService service(*db_, good_cfg));
  EXPECT_FALSE(db_->HasActiveService());
}

TEST_F(NeugDBServiceTest, ConnectWhileServingThrows) {
  neug::ServiceConfig cfg;
  cfg.query_port = 0;
  cfg.host_str = "127.0.0.1";

  {
    neug::NeugDBService service(*db_, cfg);
    EXPECT_THROW(db_->Connect(), neug::exception::RuntimeError);
  }

  // After the TP-owned slots and their WAL writers are destroyed, a new
  // embedded connection receives a fresh, WAL-free slot.
  auto conn = db_->Connect();
  ASSERT_TRUE(conn != nullptr);
  EXPECT_TRUE(conn->Query("MATCH (n) RETURN count(n);", "read"));
}

TEST_F(NeugDBServiceTest, CloseWhileServingThrows) {
  neug::ServiceConfig cfg;
  cfg.query_port = 0;
  cfg.host_str = "127.0.0.1";

  {
    neug::NeugDBService service(*db_, cfg);
    EXPECT_THROW(db_->Close(), neug::exception::RuntimeError);
    // The failed Close() must not mark the database as closed.
    EXPECT_FALSE(db_->IsClosed());
  }

  // After the service is destructed, Close() works again.
  EXPECT_NO_THROW(db_->Close());
  EXPECT_TRUE(db_->IsClosed());
}

}  // namespace test
}  // namespace neug
