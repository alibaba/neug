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
#pragma once

#include <stddef.h>
#include <stdint.h>
#include <atomic>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "neug/config.h"
#include "neug/execution/execute/query_cache.h"
#include "neug/generated/proto/plan/cypher_ddl.pb.h"
#include "neug/generated/proto/plan/cypher_dml.pb.h"
#include "neug/generated/proto/plan/physical.pb.h"
#include "neug/main/connection.h"
#include "neug/storages/allocators.h"
#include "neug/storages/checkpoint_manager.h"
#include "neug/storages/graph/property_graph.h"
#include "neug/storages/graph_snapshot_store.h"
#include "neug/transaction/in_place_compaction_transaction.h"
#include "neug/transaction/mvcc_insert_transaction.h"
#include "neug/transaction/snapshot_read_transaction.h"
#include "neug/utils/api.h"
#include "neug/utils/property/types.h"
#include "neug/version.h"

#define STRINGIFY(x) #x
#define TOSTRING(x) STRINGIFY(x)

namespace neug {
namespace main {
class MetadataManager;
}

class NeugDBService;
class AppManager;
class CheckpointCoordinator;
class Connection;
class ConnectionManager;
class FileLock;
class IGraphPlanner;
class IVersionManager;
class IWalParser;
class WalWriterSet;
class Schema;
class ExecutionSlot;
class ExtensionManager;
class TpServiceRuntime;

/**
 * @brief Core database engine for NeuG graph database system.
 *
 * NeugDB serves as the **primary entry point** for all NeuG graph database
 * operations. It provides a complete lifecycle management API including
 * database initialization, query execution, and graceful shutdown.
 *
 * **Usage Example:**
 * @code{.cpp}
 * // Create and open database
 * neug::NeugDB db;
 * db.Open("/path/to/data", 4);  // 4 threads
 *
 * // Create connection and execute query
 * auto conn = db.Connect();
 * auto result = conn->Query("MATCH (n:Person) RETURN n LIMIT 10");
 *
 * // Process results
 * auto& qr = result.value();
 * while (qr.hasNext()) {
 *   std::cout << qr.GetCurrentRowAsString() << std::endl;
 *   qr.next();
 * }
 *
 * // Close database (persists data)
 * db.Close();
 * @endcode
 *
 * **Key Components:**
 * - PropertyGraph: Underlying graph data storage engine
 * - ExecutionSlot: Cypher query compilation and execution
 * - ConnectionManager: Client connection pool management
 * - IGraphPlanner: Query optimization (GOPT or Greedy planner)
 *
 * **Database Modes:**
 * - `DBMode::READ_ONLY`: Read-only access for analytics workloads
 * - `DBMode::READ_WRITE`: Full transactional read/write access
 *
 * **Thread Safety:** Connection creation and registration are synchronized,
 * and separate connections can execute queries concurrently. Individual
 * Connection instances are not thread-safe.
 *
 * **Resource Management:**
 * - File locking serializes write access across processes: a database opened
 *   in read-write mode is exclusive, while multiple read-only processes (or
 *   multiple read-only instances within one process) can share the same
 *   database directory concurrently
 * - Automatic WAL (Write-Ahead Log) for crash recovery
 * - Configurable checkpoint on close
 *
 * @note For query execution, obtain a Connection via Connect() method.
 * @note Always call Close() before destroying the NeugDB instance to ensure
 *       data persistence.
 *
 * @see Connection For executing queries against the database
 * @see PropertyGraph For direct graph storage access
 * @see NeugDBConfig For configuration options
 *
 * @since v0.1.0
 */
class NEUG_API NeugDB {
 public:
  NeugDB(const NeugDB&) = delete;
  NeugDB& operator=(const NeugDB&) = delete;
  NeugDB();
  ~NeugDB();

  /**
   * @brief Open the database from persistent storage.
   *
   * Initializes and opens the NeuG database from the specified data directory.
   * This method loads the graph schema, vertex/edge data, and initializes
   * the query processor and planner.
   *
   * **Data Directory Structure:**
   * Checkpointed data is organized as:
   * - `checkpoint/CURRENT`: atomically published manifest id
   * - `checkpoint/manifests/`: immutable manifest files
   * - `checkpoint/objects/`: immutable module objects
   * - `wal/<id>/`: WAL epoch for each manifest
   * - `runtime/open-<epoch>/`: mutable allocator workspace for an open process
   *
   * **Usage Example:**
   * @code{.cpp}
   * neug::NeugDB db;
   *
   * // Simple open with defaults
   * db.Open("/path/to/graph");
   *
   * // Open with custom settings (8 threads, read-write mode, GOPT planner)
   * db.Open("/path/to/graph", 8, neug::DBMode::READ_WRITE, "gopt");
   * @endcode
   *
   * @param data_dir Path to the graph data directory
   * @param max_thread_num Database query capacity. 0 selects hardware
   * concurrency (fallback 1); a positive value is honored as-is and a
   * negative value is rejected. AP queries are single-threaded; intra-query
   * parallelism is future work. In TP mode, it is the default service
   * execution-slot capacity; an explicit smaller ServiceConfig::thread_num
   * reduces the service-local pool.
   * @param mode Database access mode (READ_ONLY or READ_WRITE)
   * @param planner_kind Query planner type: "gopt" (Graph Optimizer) or
   * "greedy"
   * @param checkpoint_on_close Create checkpoint (persist data) when closing
   *
   * @return true if database opened successfully, false otherwise
   *
   * @note This overload is primarily designed for Python bindings.
   * @note For C++ usage, prefer the config-based Open(NeugDBConfig&) overload.
   *
   * @see NeugDBConfig For detailed configuration options
   * @see Close For proper database shutdown
   *
   * @since v0.1.0
   */
  bool Open(const std::string& data_dir, int32_t max_thread_num = 0,
            const DBMode mode = DBMode::READ_WRITE,
            const std::string& planner_kind = "gopt",
            bool checkpoint_on_close = true);

  /**
   * @brief Open the database with a configuration object.
   *
   * Opens the database using a NeugDBConfig structure that provides
   * comprehensive configuration options.
   *
   * **Usage Example:**
   * @code{.cpp}
   * neug::NeugDBConfig config;
   * config.data_dir = "/path/to/graph";
   * config.max_thread_num = 8;
   * config.mode = neug::DBMode::READ_WRITE;
   * config.memory_level = 1;  // Use memory-mapped virtual memory
   * config.auto_load_extension = false;  // Disabled by default
   * config.wal_sync_mode = neug::WalSyncMode::STANDARD;  // Default; or FULL
   *
   * neug::NeugDB db;
   * db.Open(config);
   * @endcode
   *
   * See <a href="../../transaction/checkpoint.md#wal-synchronization-policy">
   * WAL synchronization policy</a> for the meaning of `wal_sync_mode`.
   *
   * @param config Configuration object with all database settings.
   * config.auto_load_extension (bool, default false) controls automatic loading
   * of installed extensions before indexes are opened. See the <a
   * href="../python_api/database.md">Python configuration reference</a> for
   * details.
   *
   * @return true if database opened successfully, false otherwise
   *
   * @see NeugDBConfig For all available configuration options
   *
   * @since v0.1.0
   */
  bool Open(const NeugDBConfig& config);

  /**
   * @brief Close the database and release all resources.
   *
   * Performs a graceful shutdown of the database. Depending on configuration:
   * - Creates a checkpoint if checkpoint_on_close is enabled
   * - Closes all open connections
   * - Releases file locks
   *
   * **Important:** Always call Close() before destroying the NeugDB instance
   * to ensure data integrity and proper resource cleanup.
   *
   * **Usage Example:**
   * @code{.cpp}
   * neug::NeugDB db;
   * db.Open("/path/to/data");
   *
   * // ... perform operations ...
   *
   * db.Close();  // Persist data and cleanup
   * @endcode
   *
   * @note This method is idempotent after a successful close. If the optional
   *       shutdown checkpoint fails before consuming the live graph, Close()
   *       throws and leaves the database open so the caller can correct the
   *       failure and retry. A failure after consumption finishes teardown and
   *       is then rethrown; that instance cannot be reused.
   * @note After closing, the database cannot be reopened. Create a new
   *       NeugDB instance to open the database again.
   * @warning The caller must ensure no Connection operation is in progress.
   *
   * @since v0.1.0
   */
  void Close();

  /**
   * @brief Check if the database is closed.
   * @return true if the database is closed.
   */
  inline bool IsClosed() const { return closed_.load(); }

  /**
   * @brief Check if a NeugDBService is currently associated with this
   * database.
   *
   * At most one NeugDBService can be associated with a NeugDB instance at
   * any given time. While a service is associated, local connections via
   * Connect() are rejected and Close() fails.
   *
   * @return true if a NeugDBService is associated with this database.
   */
  bool HasActiveService() const;

  /**
   * @brief Check whether the database has an open local AP connection.
   *
   * Used to prevent an AP-to-TP transition from invalidating a connection
   * still held by a caller.
   */
  bool HasOpenConnections() const;

  /**
   * @brief Create a new connection to the database for query execution.
   *
   * Creates and returns a Connection object that can be used to execute
   * Cypher queries against the database. The connection shares the query
   * planner and global cache with other connections from the same database,
   * while exclusively owning its ExecutionSlot.
   *
   * **Usage Example:**
   * @code{.cpp}
   * auto conn = db.Connect();
   * auto result = conn->Query("MATCH (n) RETURN count(n)");
   * if (result.has_value()) {
   *     std::cout << "Query succeeded" << std::endl;
   * }
   * conn->Close();  // Optional: auto-closed on destruction
   * @endcode
   *
   * @return std::shared_ptr<Connection> A shared pointer to the new Connection
   *
   * @note In READ_ONLY mode, multiple connections can be created.
   * @note In READ_WRITE mode, only one write connection is allowed.
   * @note Calling Connection::Close automatically unregisters the connection.
   * @note Connections share the planner instance for efficiency.
   * @note Each Connection must be used by only one thread at a time.
   *
   * @throws std::runtime_error if database is not open or closed
   *
   * @see Connection::Query For executing Cypher queries
   * @see Connection::Close For closing the connection
   *
   * @since v0.1.0
   */
  std::shared_ptr<Connection> Connect();

  /**
   * @brief Prepare an opened database for TP service without rebuilding
   * planner.
   *
   * This requires local AP connections to be closed, persists and refreshes
   * the live graph when needed, then rebuilds query runtime handles against
   * the refreshed graph. The database registries and planner are
   * intentionally preserved so runtime extension registrations loaded in AP
   * mode stay available in TP mode. The version manager is replaced only when
   * a new durable checkpoint starts a fresh WAL timeline; otherwise the
   * existing timeline is preserved.
   *
   * New connections receive slots borrowing the refreshed resources.
   *
   * @warning The caller must close all local Connection objects first.
   */
  void PrepareForServing();

  inline const PropertyGraph& graph() const {
    return snapshot_store_->CurrentSnapshot();
  }

  inline const Schema& schema() const {
    return snapshot_store_->CurrentSnapshot().schema();
  }

  inline GraphSnapshotStore& graph_snapshot_store() { return *snapshot_store_; }
  inline const GraphSnapshotStore& graph_snapshot_store() const {
    return *snapshot_store_;
  }

  std::string work_dir() const { return checkpoint_mgr_.database_dir(); }

  inline const NeugDBConfig& config() const { return config_; }

  inline std::shared_ptr<IGraphPlanner> GetPlanner() const { return planner_; }

  inline std::shared_ptr<execution::GlobalQueryCache> GetQueryCache() const {
    return global_query_cache_;
  }
  inline ExtensionManager& extension_manager() const {
    return *extension_manager_;
  }

#ifdef NEUG_BUILD_TEST
  IVersionManager& GetVersionManagerForTest() { return *version_manager_; }
#endif

  inline const char* Version() const { return TOSTRING(NEUG_VERSION_STRING); }

 private:
  /** Keeps service mode active until all service runtime resources are gone. */
  class ServiceModeLease {
   public:
    ServiceModeLease(const ServiceModeLease&) = delete;
    ServiceModeLease& operator=(const ServiceModeLease&) = delete;
    ServiceModeLease(ServiceModeLease&&) = delete;
    ServiceModeLease& operator=(ServiceModeLease&&) = delete;
    ~ServiceModeLease() noexcept;

   private:
    friend class NeugDB;
    explicit ServiceModeLease(NeugDB& db) noexcept : db_(db) {}

    NeugDB& db_;
  };

  void preprocessConfig();
  void initAllocators(const std::string& allocator_dir);
  void reopenAllocators(const std::string& allocator_dir);
  timestamp_t openGraphAndIngestWals();
  timestamp_t ingestWals(IWalParser& parser,
                         std::shared_ptr<PropertyGraph>& graph,
                         timestamp_t base_timestamp);
  void initPlanner();
  void initQueryRuntime();
  void clearQueryRuntime() noexcept;
  void closeAllConnections();
  std::unique_ptr<ExecutionSlot> createExecutionSlot(size_t slot_id);
  void initVersionManager(timestamp_t initial_visibility_ts);
  void cleanupTemporaryWorkspace() noexcept;
  bool createCheckpointAfterRecovery();

  /**
   * @brief Create a checkpoint while closing the DB.
   *
   * The close path publishes the checkpoint, then releases the live graph,
   * snapshot, allocator, and mmap resources before removing retired checkpoint
   * directories. It does not reopen a graph because the DB is shutting down.
   *
   * A durable checkpoint is a transaction timeline reset boundary: it always
   * compacts storage timestamps before dumping. Must not be called while a
   * NeugDBService is running.
   *
   * @param live_graph_consumption_started Set before the live graph is
   * compacted or consumed. A failure after that point requires final database
   * teardown.
   */
  void createCheckpointOnClose(bool& live_graph_consumption_started);

  /**
   * @brief Enter exclusive TP service mode and return its ownership token.
   *
   * The returned lease must outlive every service runtime resource. Releasing
   * it deactivates transactional WAL writers and permits embedded connections
   * again.
   */
  ServiceModeLease enterServiceMode();
  void leaveServiceMode() noexcept;

  friend class ConnectionManager;
  friend class NeugDBService;
  friend class TpServiceRuntime;

  // Configuration and settings
  std::atomic<bool> closed_;
  // True only while the current Open() owns a generated temporary workspace.
  bool is_pure_memory_;
  int max_thread_num_;
  NeugDBConfig config_;
  CheckpointManager checkpoint_mgr_;
  std::unique_ptr<FileLock> file_lock_;

  // One set of registries per Open(). A planner returned by GetPlanner()
  // may outlive Close() and must keep its original registrations alive.
  std::shared_ptr<main::MetadataManager> metadata_;
  std::unique_ptr<ExtensionManager> extension_manager_;

  // GraphSnapshotStore - manages multiple versions of PropertyGraph for MVCC
  std::unique_ptr<GraphSnapshotStore> snapshot_store_;
  std::unique_ptr<CheckpointCoordinator> checkpoint_coordinator_;
  // One transaction timeline per open database. ExecutionSlot objects borrow
  // this manager; it is not recreated when a service is recreated.
  std::unique_ptr<IVersionManager> version_manager_;
  // Slot 0 is the stable direct-AP writer. TP activation adds writers for the
  // remaining logical slots, which the service pool borrows.
  std::unique_ptr<WalWriterSet> wal_writers_;

  std::shared_ptr<IGraphPlanner> planner_;
  std::unique_ptr<ConnectionManager> connection_manager_;
  std::shared_ptr<execution::GlobalQueryCache> global_query_cache_;

  std::mutex mutex_;
  std::vector<std::shared_ptr<Allocator>>
      allocators_;  // Allocators for logical execution slots

  // Serializes the check-and-set sections of Close() and enterServiceMode()
  // so that closing the database and entering service mode can never
  // interleave.
  mutable std::mutex service_mutex_;

  // True while a ServiceModeLease owns exclusive TP service mode. All access
  // is protected by service_mutex_.
  bool service_mode_active_{false};
};

}  // namespace neug
