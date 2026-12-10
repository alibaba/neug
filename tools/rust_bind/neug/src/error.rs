use crate::sys;
use std::{fmt, str::Utf8Error};

use crate::ValueType;

pub type Result<T> = std::result::Result<T, Error>;

/// A status returned by the NeuG C API, including codes unknown to this crate.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StatusCode(pub i32);

impl StatusCode {
    pub const PERMISSION: Self = Self(sys::NEUG_ERROR_PERMISSION as i32);
    pub const DATABASE_LOCKED: Self = Self(sys::NEUG_ERROR_DATABASE_LOCKED as i32);
    pub const INVALID_ARGUMENT: Self = Self(sys::NEUG_ERROR_INVALID_ARGUMENT as i32);
    pub const NOT_FOUND: Self = Self(sys::NEUG_ERROR_NOT_FOUND as i32);
    pub const NOT_SUPPORTED: Self = Self(sys::NEUG_ERROR_NOT_SUPPORTED as i32);
    pub const INTERNAL: Self = Self(sys::NEUG_ERROR_INTERNAL as i32);
    pub const ILLEGAL_STATE: Self = Self(sys::NEUG_ERROR_ILLEGAL_STATE as i32);
    pub const IO: Self = Self(sys::NEUG_ERROR_IO as i32);
    pub const BAD_ENCODING: Self = Self(sys::NEUG_ERROR_BAD_ENCODING as i32);
    pub const NO_CHECKPOINT: Self = Self(sys::NEUG_ERROR_NO_CHECKPOINT as i32);
    pub const CONNECTION_CLOSED: Self = Self(sys::NEUG_ERROR_CONNECTION_CLOSED as i32);
    pub const COMPILATION: Self = Self(sys::NEUG_ERROR_COMPILATION as i32);
    pub const QUERY: Self = Self(sys::NEUG_ERROR_QUERY as i32);
    pub const TRANSACTION: Self = Self(sys::NEUG_ERROR_TRANSACTION as i32);
    pub const TYPE: Self = Self(sys::NEUG_ERROR_TYPE as i32);
    pub const OVERFLOW: Self = Self(sys::NEUG_ERROR_OVERFLOW as i32);
    pub const INDEX: Self = Self(sys::NEUG_ERROR_INDEX as i32);
    pub const OUT_OF_MEMORY: Self = Self(sys::NEUG_ERROR_OUT_OF_MEMORY as i32);
}

#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    Engine {
        code: StatusCode,
        message: Option<String>,
    },
    InvalidInput(&'static str),
    InvalidState(&'static str),
    InvalidResult(&'static str),
    Parameters(serde_json::Error),
    Utf8(Utf8Error),
    NullValue,
    UnexpectedType {
        expected: &'static str,
        actual: ValueType,
    },
    UnsupportedType(i32),
    RowOutOfBounds {
        index: u64,
        count: u64,
    },
    Cleanup {
        operation: Box<Error>,
        cleanup: Box<Error>,
    },
}

impl Error {
    /// Returns the native status for the primary failure, when available.
    pub fn status_code(&self) -> Option<StatusCode> {
        match self {
            Self::Engine { code, .. } => Some(*code),
            Self::Cleanup { operation, .. } => operation.status_code(),
            _ => None,
        }
    }

    pub(crate) fn with_cleanup(self, cleanup: Result<()>) -> Self {
        match cleanup {
            Ok(()) => self,
            Err(cleanup) => Self::Cleanup {
                operation: Box::new(self),
                cleanup: Box::new(cleanup),
            },
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Engine { code, message } => {
                write!(f, "NeuG status {}", code.0)?;
                if let Some(message) = message {
                    write!(f, ": {message}")?;
                }
                Ok(())
            }
            Self::InvalidInput(message)
            | Self::InvalidState(message)
            | Self::InvalidResult(message) => f.write_str(message),
            Self::Parameters(error) => write!(f, "could not serialize query parameters: {error}"),
            Self::Utf8(error) => write!(f, "invalid UTF-8 in NeuG result: {error}"),
            Self::NullValue => f.write_str("expected a non-NULL value"),
            Self::UnexpectedType { expected, actual } => {
                write!(f, "expected {expected}, got {actual:?}")
            }
            Self::UnsupportedType(code) => write!(f, "unsupported NeuG value type {code}"),
            Self::RowOutOfBounds { index, count } => {
                write!(f, "row {index} is outside the {count}-row result")
            }
            Self::Cleanup { operation, cleanup } => {
                write!(f, "{operation} (cleanup also failed: {cleanup})")
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Parameters(error) => Some(error),
            Self::Utf8(error) => Some(error),
            Self::Cleanup { operation, .. } => Some(operation.as_ref()),
            _ => None,
        }
    }
}
