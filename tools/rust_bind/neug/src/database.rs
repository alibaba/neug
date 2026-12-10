use std::{ffi::CStr, marker::PhantomData, path::Path, ptr::NonNull};

use crate::sys;

use crate::{Error, Params, QueryResult, Result, ffi};

/// The NeuG product version reported by the linked library.
pub fn version() -> Result<&'static str> {
    // SAFETY: neug_version returns a static NUL-terminated version string.
    unsafe { CStr::from_ptr(sys::neug_version()) }
        .to_str()
        .map_err(Error::Utf8)
}

/// Initializes process-wide NeuG logging. If the host already initialized
/// logging, its configuration takes precedence. The first call sets verbosity.
pub fn init_logging(verbose: bool) -> Result<()> {
    // SAFETY: C serializes initialization and accepts exactly 0 or 1.
    ffi::status(|error| unsafe { sys::neug_init_logging(u8::from(verbose), error) })
}

/// Storage buffer strategy for an embedded database.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BufferStrategy {
    #[default]
    InMemory,
    SyncToFile,
    HugePagePreferred,
}

/// Configuration for an embedded database. Defaults match the NeuG C API.
#[derive(Clone, Debug)]
pub struct DatabaseConfig<'a> {
    /// An empty planner lets NeuG use its default.
    pub planner: &'a str,
    /// Zero selects hardware concurrency.
    pub max_threads: u32,
    pub read_only: bool,
    pub checkpoint_on_close: bool,
    pub auto_load_extension: bool,
    pub wal_sync_full: bool,
    pub buffer_strategy: BufferStrategy,
}

impl Default for DatabaseConfig<'_> {
    fn default() -> Self {
        Self {
            planner: "",
            max_threads: 1,
            read_only: false,
            checkpoint_on_close: true,
            auto_load_extension: false,
            wal_sync_full: false,
            buffer_strategy: BufferStrategy::InMemory,
        }
    }
}

/// An embedded database. Open connections borrow this database.
#[derive(Debug)]
pub struct Database {
    raw: Option<NonNull<sys::neug_database>>,
}

impl Database {
    /// Opens a temporary database whose workspace is managed by NeuG.
    pub fn temporary() -> Result<Self> {
        Self::open_raw("", false)
    }

    /// Opens or creates a persistent database in a UTF-8 directory path.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_raw(Self::directory(path.as_ref())?, false)
    }

    /// Opens a checkpointed database in read-only mode.
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_raw(Self::directory(path.as_ref())?, true)
    }

    /// Opens or creates a persistent database with the given configuration.
    pub fn open_with_config(path: impl AsRef<Path>, config: &DatabaseConfig<'_>) -> Result<Self> {
        Self::open_configured(Self::directory(path.as_ref())?, config)
    }

    /// Opens a temporary database with the given configuration.
    pub fn temporary_with_config(config: &DatabaseConfig<'_>) -> Result<Self> {
        Self::open_configured("", config)
    }

    fn directory(path: &Path) -> Result<&str> {
        let path = path
            .to_str()
            .ok_or(Error::InvalidInput("database path must be UTF-8"))?;
        if matches!(path, "" | ":memory" | ":memory:") {
            return Err(Error::InvalidInput(
                "expected a database directory; use Database::temporary() for a temporary database",
            ));
        }
        Ok(path)
    }

    fn open_raw(path: &str, read_only: bool) -> Result<Self> {
        let mut options = sys::neug_db_options::default();
        // SAFETY: options is writable and has the layout of the C options struct.
        unsafe { sys::neug_db_options_init(&mut options) };
        options.path = ffi::input(path.as_bytes());
        options.read_only = u8::from(read_only);
        // SAFETY: options and its path are valid until open returns; C copies the path.
        let raw = ffi::handle(|out, error| unsafe { sys::neug_db_open(&options, out, error) })?;
        Ok(Self { raw: Some(raw) })
    }

    fn open_configured(path: &str, config: &DatabaseConfig<'_>) -> Result<Self> {
        let max_threads = i32::try_from(config.max_threads)
            .map_err(|_| Error::InvalidInput("max_threads must fit in a signed 32-bit integer"))?;
        let mut options = sys::neug_db_config::default();
        // SAFETY: options is writable and has the layout of the C configuration.
        unsafe { sys::neug_db_config_init(&mut options) };
        options.path = ffi::input(path.as_bytes());
        options.planner = ffi::input(config.planner.as_bytes());
        options.max_thread_num = max_threads;
        options.read_only = u8::from(config.read_only);
        options.checkpoint_on_close = u8::from(config.checkpoint_on_close);
        options.auto_load_extension = u8::from(config.auto_load_extension);
        options.wal_sync_full = u8::from(config.wal_sync_full);
        options.buffer_strategy = match config.buffer_strategy {
            BufferStrategy::InMemory => sys::NEUG_BUFFER_IN_MEMORY as u8,
            BufferStrategy::SyncToFile => sys::NEUG_BUFFER_SYNC_TO_FILE as u8,
            BufferStrategy::HugePagePreferred => sys::NEUG_BUFFER_HUGE_PAGE_PREFERRED as u8,
        };
        // SAFETY: the configuration and both strings live until C copies them.
        let raw = ffi::handle(|out, error| unsafe {
            sys::neug_db_open_with_config(&options, out, error)
        })?;
        Ok(Self { raw: Some(raw) })
    }

    pub fn connect(&self) -> Result<Connection<'_>> {
        let db = self.raw.ok_or(Error::InvalidState("database is closed"))?;
        // SAFETY: db is live, and the returned connection borrows this database.
        let raw =
            ffi::handle(|out, error| unsafe { sys::neug_db_connect(db.as_ptr(), out, error) })?;
        Ok(Connection {
            raw: Some(raw),
            state: TransactionState::Idle,
            database: PhantomData,
        })
    }

    pub fn is_closed(&self) -> Result<bool> {
        let Some(raw) = self.raw else {
            return Ok(true);
        };
        // SAFETY: the wrapper owns this live handle.
        let closed =
            ffi::output(|out, error| unsafe { sys::neug_db_is_closed(raw.as_ptr(), out, error) })?;
        Ok(closed != 0)
    }

    /// Saves and closes the database. If it remains open after an error, the
    /// handle is retained so close can be retried.
    pub fn close(&mut self) -> Result<()> {
        let Some(raw) = self.raw else {
            return Ok(());
        };
        // SAFETY: this wrapper owns raw and has exclusive access for closure.
        let closed = ffi::status(|error| unsafe { sys::neug_db_close(raw.as_ptr(), error) });
        if let Err(error) = closed {
            return Err(match self.is_closed() {
                Ok(true) => error.with_cleanup(self.destroy()),
                Ok(false) => error,
                Err(probe) => error.with_cleanup(Err(probe)),
            });
        }
        self.destroy()
    }

    fn destroy(&mut self) -> Result<()> {
        let mut raw = self
            .raw
            .expect("destroy requires a database handle")
            .as_ptr();
        // SAFETY: this is the original handle and C close reported it closed.
        ffi::status(|error| unsafe { sys::neug_db_destroy(&mut raw, error) })?;
        self.raw = None;
        Ok(())
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        // If checkpointing fails while the database is open, C cannot safely
        // destroy the handle. Explicit close lets callers recover and retry.
        let _ = self.close();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionMode {
    ReadOnly,
    ReadWrite,
}

/// The access mode NeuG should use for a Cypher query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccessMode {
    Read,
    Insert,
    Update,
    Schema,
}

impl AccessMode {
    fn as_bytes(self) -> &'static [u8] {
        match self {
            Self::Read => b"read",
            Self::Insert => b"insert",
            Self::Update => b"update",
            Self::Schema => b"schema",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TransactionState {
    Idle,
    Active,
    RollbackOnly,
    Poisoned,
}

/// A synchronous connection to an embedded database.
#[derive(Debug)]
pub struct Connection<'db> {
    raw: Option<NonNull<sys::neug_connection>>,
    state: TransactionState,
    database: PhantomData<&'db Database>,
}

impl<'db> Connection<'db> {
    pub fn query(&mut self, cypher: &str) -> Result<QueryResult> {
        self.require_idle()?;
        self.run_query(cypher, None, None)
    }

    pub fn query_with(&mut self, cypher: &str, params: &Params) -> Result<QueryResult> {
        self.require_idle()?;
        self.run_query(cypher, None, Some(params))
    }

    /// Runs a query with an explicit access mode. Parameters may include NaN
    /// and infinities when the query declares a floating-point type.
    pub fn query_with_mode(
        &mut self,
        cypher: &str,
        mode: AccessMode,
        params: Option<&Params>,
    ) -> Result<QueryResult> {
        self.require_idle()?;
        self.run_query(cypher, Some(mode), params)
    }

    /// Returns the database schema visible to this connection as owned JSON.
    pub fn schema_json(&self) -> Result<String> {
        self.require_idle()?;
        self.read_schema_json()
    }

    pub fn execute(&mut self, cypher: &str) -> Result<()> {
        self.query(cypher).map(drop)
    }

    pub fn execute_with(&mut self, cypher: &str, params: &Params) -> Result<()> {
        self.query_with(cypher, params).map(drop)
    }

    pub fn begin(&mut self, mode: TransactionMode) -> Result<Transaction<'_, 'db>> {
        self.require_idle()?;
        let raw = self.handle()?;
        let read_only = u8::from(mode == TransactionMode::ReadOnly);
        // SAFETY: raw is live and exclusively accessed through this connection.
        ffi::status(|error| unsafe { sys::neug_connection_begin(raw.as_ptr(), read_only, error) })?;
        self.state = TransactionState::Active;
        Ok(Transaction {
            connection: self,
            managed: false,
        })
    }

    /// Commits when the callback succeeds and rolls back on callback or commit
    /// failure. The callback can use the transaction's query methods.
    pub fn transaction<T>(
        &mut self,
        mode: TransactionMode,
        run: impl FnOnce(&mut Transaction<'_, 'db>) -> Result<T>,
    ) -> Result<T> {
        let mut tx = self.begin(mode)?;
        tx.managed = true;
        let operation = run(&mut tx).and_then(|value| {
            tx.connection.commit()?;
            Ok(value)
        });
        operation.map_err(|error| error.with_cleanup(tx.connection.rollback()))
    }

    /// Closes the connection and rolls back any unfinished transaction.
    pub fn close(&mut self) -> Result<()> {
        let Some(raw) = self.raw else {
            return Ok(());
        };
        let mut raw = raw.as_ptr();
        // SAFETY: the wrapper owns the live handle and serializes destruction.
        match ffi::status(|error| unsafe { sys::neug_connection_destroy(&mut raw, error) }) {
            Ok(()) => {
                self.raw = None;
                self.state = TransactionState::Idle;
                Ok(())
            }
            Err(error) => {
                self.state = TransactionState::Poisoned;
                Err(error)
            }
        }
    }

    pub(crate) fn handle(&self) -> Result<NonNull<sys::neug_connection>> {
        self.raw.ok_or(Error::InvalidState("connection is closed"))
    }

    pub(crate) fn require_idle(&self) -> Result<()> {
        match self.state {
            TransactionState::Idle => Ok(()),
            TransactionState::Poisoned => Err(Error::InvalidState(
                "connection cleanup failed; close the connection",
            )),
            _ => Err(Error::InvalidState(
                "connection has an unfinished explicit transaction",
            )),
        }
    }

    fn require_active(&self) -> Result<()> {
        match self.state {
            TransactionState::Active => Ok(()),
            TransactionState::RollbackOnly => {
                Err(Error::InvalidState("transaction must be rolled back"))
            }
            _ => Err(Error::InvalidState(
                "transaction cannot execute further queries",
            )),
        }
    }

    fn read_schema_json(&self) -> Result<String> {
        let raw = self.handle()?;
        // SAFETY: this connection is live, and C returns an owned string.
        ffi::owned_text(|out, error| unsafe {
            sys::neug_connection_get_schema(raw.as_ptr(), out, error)
        })
    }

    fn run_query(
        &mut self,
        cypher: &str,
        mode: Option<AccessMode>,
        params: Option<&Params>,
    ) -> Result<QueryResult> {
        let raw = self.handle()?;
        let json = params
            .map(|params| params.to_json(mode.is_some()))
            .transpose()?
            .unwrap_or_default();
        let query = ffi::input(cypher.as_bytes());
        let parameters = ffi::input(&json);
        // SAFETY: raw is live and all input views remain valid for the synchronous call.
        let result = ffi::handle(|out, error| unsafe {
            match mode {
                Some(mode) => sys::neug_query_with_mode(
                    raw.as_ptr(),
                    query,
                    ffi::input(mode.as_bytes()),
                    parameters,
                    out,
                    error,
                ),
                None => sys::neug_query(raw.as_ptr(), query, parameters, out, error),
            }
        });
        if result.is_err() && self.state == TransactionState::Active {
            self.state = TransactionState::RollbackOnly;
        }
        result.map(QueryResult::new)
    }

    fn commit(&mut self) -> Result<()> {
        self.require_active()?;
        let raw = self.handle()?;
        // SAFETY: raw is live and this connection has an active transaction.
        let result =
            ffi::status(|error| unsafe { sys::neug_connection_commit(raw.as_ptr(), error) });
        self.state = if result.is_ok() {
            TransactionState::Idle
        } else {
            TransactionState::RollbackOnly
        };
        result
    }

    fn rollback(&mut self) -> Result<()> {
        if !matches!(
            self.state,
            TransactionState::Active | TransactionState::RollbackOnly
        ) {
            return Err(Error::InvalidState(
                "no transaction is available for rollback",
            ));
        }
        let raw = self.handle()?;
        // SAFETY: raw is live and the transaction is active or rollback-only.
        let result =
            ffi::status(|error| unsafe { sys::neug_connection_rollback(raw.as_ptr(), error) });
        self.state = if result.is_ok() {
            TransactionState::Idle
        } else {
            TransactionState::Poisoned
        };
        result
    }
}

impl Drop for Connection<'_> {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

/// An explicit transaction. Dropping an unfinished transaction attempts rollback.
#[derive(Debug)]
pub struct Transaction<'conn, 'db> {
    connection: &'conn mut Connection<'db>,
    managed: bool,
}

impl Transaction<'_, '_> {
    pub fn query(&mut self, cypher: &str) -> Result<QueryResult> {
        self.connection.require_active()?;
        self.connection.run_query(cypher, None, None)
    }

    pub fn query_with(&mut self, cypher: &str, params: &Params) -> Result<QueryResult> {
        self.connection.require_active()?;
        self.connection.run_query(cypher, None, Some(params))
    }

    /// Runs a query with an explicit access mode within this transaction.
    pub fn query_with_mode(
        &mut self,
        cypher: &str,
        mode: AccessMode,
        params: Option<&Params>,
    ) -> Result<QueryResult> {
        self.connection.require_active()?;
        self.connection.run_query(cypher, Some(mode), params)
    }

    /// Returns owned schema JSON including uncommitted changes visible here.
    pub fn schema_json(&self) -> Result<String> {
        self.connection.require_active()?;
        self.connection.read_schema_json()
    }

    pub fn execute(&mut self, cypher: &str) -> Result<()> {
        self.query(cypher).map(drop)
    }

    pub fn execute_with(&mut self, cypher: &str, params: &Params) -> Result<()> {
        self.query_with(cypher, params).map(drop)
    }

    pub fn commit(&mut self) -> Result<()> {
        if self.managed {
            return Err(Error::InvalidState(
                "the transaction callback manages commit and rollback",
            ));
        }
        self.connection.commit()
    }

    pub fn rollback(&mut self) -> Result<()> {
        if self.managed {
            return Err(Error::InvalidState(
                "the transaction callback manages commit and rollback",
            ));
        }
        self.connection.rollback()
    }
}

impl Drop for Transaction<'_, '_> {
    fn drop(&mut self) {
        if matches!(
            self.connection.state,
            TransactionState::Active | TransactionState::RollbackOnly
        ) {
            let _ = self.connection.rollback();
        }
    }
}
