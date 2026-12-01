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
        Self::open_directory(path.as_ref(), false)
    }

    /// Opens a checkpointed database in read-only mode.
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_directory(path.as_ref(), true)
    }

    fn open_directory(path: &Path, read_only: bool) -> Result<Self> {
        let path = path
            .to_str()
            .ok_or(Error::InvalidInput("database path must be UTF-8"))?;
        if matches!(path, "" | ":memory" | ":memory:") {
            return Err(Error::InvalidInput(
                "expected a database directory; use Database::temporary() for a temporary database",
            ));
        }
        Self::open_raw(path, read_only)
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
        self.run_query(cypher, None)
    }

    pub fn query_with(&mut self, cypher: &str, params: &Params) -> Result<QueryResult> {
        self.require_idle()?;
        self.run_query(cypher, Some(params))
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

    fn run_query(&mut self, cypher: &str, params: Option<&Params>) -> Result<QueryResult> {
        let raw = self.handle()?;
        let json = params.map(Params::to_json).transpose()?.unwrap_or_default();
        // SAFETY: raw is live and both input views remain valid for the synchronous call.
        let result = ffi::handle(|out, error| unsafe {
            sys::neug_query(
                raw.as_ptr(),
                ffi::input(cypher.as_bytes()),
                ffi::input(&json),
                out,
                error,
            )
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
        self.connection.run_query(cypher, None)
    }

    pub fn query_with(&mut self, cypher: &str, params: &Params) -> Result<QueryResult> {
        self.connection.require_active()?;
        self.connection.run_query(cypher, Some(params))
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
