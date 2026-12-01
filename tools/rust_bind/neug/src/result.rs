use std::ptr::NonNull;

use crate::sys;

use crate::{Error, FromValue, Result, ValueRef, ValueType, ffi};

/// A materialized result that can outlive its connection and database.
#[derive(Debug)]
pub struct QueryResult {
    raw: NonNull<sys::neug_result>,
}

impl QueryResult {
    pub(crate) fn new(raw: NonNull<sys::neug_result>) -> Self {
        Self { raw }
    }

    /// Decodes a serialized NeuG `QueryResponse` protobuf message.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        // SAFETY: C reads the exact byte range during this synchronous call.
        ffi::handle(|out, error| unsafe {
            sys::neug_result_from_bytes(ffi::input(bytes), out, error)
        })
        .map(Self::new)
    }

    /// Returns the Bolt-style JSON response. Non-finite numbers cause a bad
    /// encoding error and remain available through the typed value readers.
    pub fn bolt_response_json(&self) -> Result<String> {
        // SAFETY: the result is live, and C returns an owned string.
        ffi::owned_text(|out, error| unsafe {
            sys::neug_result_get_bolt_response(self.raw.as_ptr(), out, error)
        })
    }

    /// Returns profiling metrics as JSON, or `{}` when profiling was disabled.
    pub fn profile_metrics_json(&self) -> Result<String> {
        // SAFETY: the result is live, and C returns an owned string.
        ffi::owned_text(|out, error| unsafe {
            sys::neug_result_get_profile_metrics(self.raw.as_ptr(), out, error)
        })
    }

    pub fn row_count(&self) -> Result<u64> {
        // SAFETY: the result is live for the duration of the call.
        ffi::output(|out, error| unsafe {
            sys::neug_result_row_count(self.raw.as_ptr(), out, error)
        })
    }

    pub fn column_count(&self) -> Result<u64> {
        // SAFETY: the result is live for the duration of the call.
        ffi::output(|out, error| unsafe {
            sys::neug_result_column_count(self.raw.as_ptr(), out, error)
        })
    }

    pub fn column(&self, index: u64) -> Result<Column<'_>> {
        // SAFETY: the result is live and the C API checks the index.
        let name = ffi::output(|out, error| unsafe {
            sys::neug_result_column_name(self.raw.as_ptr(), index, out, error)
        })?;
        let data_type = ffi::output(|out, error| unsafe {
            sys::neug_result_column_type(self.raw.as_ptr(), index, out, error)
        })?;
        // SAFETY: C keeps column names valid for the life of the result.
        let name = unsafe { ffi::text(name, self) }?;
        Ok(Column {
            index,
            name,
            data_type: ValueType::from_raw(data_type),
        })
    }

    pub fn columns(&self) -> Result<impl Iterator<Item = Result<Column<'_>>> + '_> {
        Ok((0..self.column_count()?).map(|index| self.column(index)))
    }

    pub fn row(&self, index: u64) -> Result<Row<'_>> {
        let count = self.row_count()?;
        if index >= count {
            return Err(Error::RowOutOfBounds { index, count });
        }
        Ok(Row {
            result: self,
            index,
        })
    }

    pub fn rows(&self) -> Result<impl Iterator<Item = Row<'_>> + '_> {
        Ok((0..self.row_count()?).map(|index| Row {
            result: self,
            index,
        }))
    }

    pub fn value(&self, row: u64, column: u64) -> Result<ValueRef<'_>> {
        // SAFETY: the result is live and the C API checks both indexes.
        let raw = ffi::output(|out, error| unsafe {
            sys::neug_result_get_value(self.raw.as_ptr(), row, column, out, error)
        })?;
        Ok(ValueRef::new(raw, self))
    }
}

impl Drop for QueryResult {
    fn drop(&mut self) {
        let mut raw = self.raw.as_ptr();
        // SAFETY: this wrapper owns the result, and its views borrow self.
        unsafe { sys::neug_result_destroy(&mut raw) };
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Column<'r> {
    pub index: u64,
    pub name: &'r str,
    pub data_type: ValueType,
}

#[derive(Clone, Copy, Debug)]
pub struct Row<'r> {
    result: &'r QueryResult,
    index: u64,
}

impl<'r> Row<'r> {
    pub fn index(&self) -> u64 {
        self.index
    }

    pub fn value(&self, column: u64) -> Result<ValueRef<'r>> {
        self.result.value(self.index, column)
    }

    pub fn get<T: FromValue<'r>>(&self, column: u64) -> Result<T> {
        self.value(column)?.get()
    }
}
