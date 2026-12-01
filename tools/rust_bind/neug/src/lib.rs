//! Synchronous Rust bindings for the embedded NeuG graph database.
//!
//! The crate links to the prebuilt NeuG Lite C SDK matching its version.
//! See the [Rust API guide](https://neug.io/docs/reference/rust_api/) for
//! installation, database configuration, transactions, and query examples.
//!
//! A query result owns its native data and can outlive the connection and database.
//! Rows, value references, and borrowed strings are valid while that result lives.
#![deny(unsafe_op_in_unsafe_fn)]

mod database;
mod error;
mod ffi;
mod params;
mod projection;
mod result;
#[allow(dead_code, non_camel_case_types)]
mod sys;
mod value;

pub use database::{
    AccessMode, BufferStrategy, Connection, Database, DatabaseConfig, Transaction, TransactionMode,
    init_logging, version,
};
pub use error::{Error, Result, StatusCode};
pub use params::{Param, Params};
pub use projection::{NodeProjection, RelationshipProjection};
pub use result::{Column, QueryResult, Row};
pub use value::{Date, FromValue, Interval, Timestamp, Value, ValueRef, ValueType};
