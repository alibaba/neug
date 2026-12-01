use crate::sys;

use crate::{Error, QueryResult, Result, ffi};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ValueType {
    Null,
    Bool,
    Int32,
    UInt32,
    Int64,
    UInt64,
    Float,
    Double,
    String,
    Date,
    Timestamp,
    Interval,
    List,
    Struct,
    Tuple,
    Node,
    Relationship,
    Path,
    Object,
    Unknown(i32),
}

impl ValueType {
    pub(crate) fn from_raw(raw: i32) -> Self {
        match raw as u32 {
            sys::NEUG_TYPE_NULL => Self::Null,
            sys::NEUG_TYPE_BOOL => Self::Bool,
            sys::NEUG_TYPE_INT32 => Self::Int32,
            sys::NEUG_TYPE_UINT32 => Self::UInt32,
            sys::NEUG_TYPE_INT64 => Self::Int64,
            sys::NEUG_TYPE_UINT64 => Self::UInt64,
            sys::NEUG_TYPE_FLOAT => Self::Float,
            sys::NEUG_TYPE_DOUBLE => Self::Double,
            sys::NEUG_TYPE_STRING => Self::String,
            sys::NEUG_TYPE_DATE => Self::Date,
            sys::NEUG_TYPE_TIMESTAMP => Self::Timestamp,
            sys::NEUG_TYPE_INTERVAL => Self::Interval,
            sys::NEUG_TYPE_LIST => Self::List,
            sys::NEUG_TYPE_STRUCT => Self::Struct,
            sys::NEUG_TYPE_TUPLE => Self::Tuple,
            sys::NEUG_TYPE_NODE => Self::Node,
            sys::NEUG_TYPE_RELATIONSHIP => Self::Relationship,
            sys::NEUG_TYPE_PATH => Self::Path,
            sys::NEUG_TYPE_OBJECT => Self::Object,
            _ => Self::Unknown(raw),
        }
    }
}

/// A date in epoch milliseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Date(pub i64);

/// A timestamp in epoch milliseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Timestamp(pub i64);

/// The engine's text representation of an interval.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Interval<'r>(pub &'r str);

/// An owned copy of a result value. Named fields retain their native order.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Value {
    Null(ValueType),
    Bool(bool),
    Int32(i32),
    UInt32(u32),
    Int64(i64),
    UInt64(u64),
    Float(f32),
    Double(f64),
    String(String),
    Date(Date),
    Timestamp(Timestamp),
    Interval(String),
    List(Vec<Value>),
    Struct(Vec<(String, Value)>),
    Tuple(Vec<Value>),
    Node(Vec<(String, Value)>),
    Relationship(Vec<(String, Value)>),
    Path(Vec<(String, Value)>),
    Object(Vec<(String, Value)>),
}

/// A cell or nested value borrowed from its result.
///
/// ```compile_fail,E0597
/// # use neug::{Database, Result};
/// # fn example() -> Result<()> {
/// let db = Database::temporary()?;
/// let mut conn = db.connect()?;
/// let cell = {
///     let result = conn.query("RETURN 1")?;
///     result.value(0, 0)?
/// };
/// println!("{}", cell.get::<i64>()?);
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Copy, Debug)]
pub struct ValueRef<'r> {
    raw: sys::neug_value_view,
    owner: &'r QueryResult,
}

type Reader<T> = unsafe extern "C" fn(
    *const sys::neug_value_view,
    *mut T,
    *mut *mut sys::neug_error,
) -> sys::neug_status;

impl<'r> ValueRef<'r> {
    pub(crate) fn new(raw: sys::neug_value_view, owner: &'r QueryResult) -> Self {
        Self { raw, owner }
    }

    pub fn data_type(&self) -> Result<ValueType> {
        self.read(sys::neug_value_type).map(ValueType::from_raw)
    }

    pub fn is_null(&self) -> Result<bool> {
        Ok(self.read(sys::neug_value_is_null)? != 0)
    }

    pub fn get<T: FromValue<'r>>(self) -> Result<T> {
        T::from_value(self)
    }

    /// Borrows the original JSON of a non-null node, relationship, or path.
    pub fn graph_json(self) -> Result<&'r str> {
        let view = self.read(sys::neug_value_get_graph_json)?;
        // SAFETY: C keeps graph JSON valid for the life of the result.
        unsafe { ffi::text(view, self.owner) }
    }

    /// Formats a DATE cell as calendar year, month, and day.
    pub fn format_date(&self) -> Result<String> {
        // SAFETY: the cell borrows a live result, and C returns an owned string.
        ffi::owned_text(|out, error| unsafe { sys::neug_value_format_date(&self.raw, out, error) })
    }

    pub fn child_count(&self) -> Result<u64> {
        self.read(sys::neug_value_size)
    }

    pub fn child(&self, index: u64) -> Result<Self> {
        // SAFETY: the locator borrows the live result and C checks the index.
        let raw = ffi::output(|out, error| unsafe {
            sys::neug_value_child(&self.raw, index, out, error)
        })?;
        Ok(Self::new(raw, self.owner))
    }

    pub fn children(self) -> Result<impl Iterator<Item = Result<Self>> + 'r> {
        Ok((0..self.child_count()?).map(move |index| self.child(index)))
    }

    pub fn fields(self) -> Result<impl Iterator<Item = Result<(&'r str, Self)>> + 'r> {
        self.expect_type("a named container", |kind| {
            matches!(
                kind,
                ValueType::Struct
                    | ValueType::Object
                    | ValueType::Node
                    | ValueType::Relationship
                    | ValueType::Path
            )
        })?;
        Ok((0..self.child_count()?).map(move |index| {
            // SAFETY: the locator borrows the live result and C checks the index.
            let name = ffi::output(|out, error| unsafe {
                sys::neug_value_field_name(&self.raw, index, out, error)
            })?;
            // SAFETY: C keeps field names valid for the life of the result.
            let name = unsafe { ffi::text(name, self.owner) }?;
            Ok((name, self.child(index)?))
        }))
    }

    pub fn field(self, name: &str) -> Result<Option<Self>> {
        for field in self.fields()? {
            let (field_name, value) = field?;
            if field_name == name {
                return Ok(Some(value));
            }
        }
        Ok(None)
    }

    /// Materializes this value, including its children, in Rust-owned memory.
    pub fn to_owned(self) -> Result<Value> {
        let kind = self.data_type()?;
        if self.is_null()? {
            return Ok(Value::Null(kind));
        }
        let value = match kind {
            ValueType::Null => return Err(Error::InvalidResult("non-NULL cell has NULL type")),
            ValueType::Bool => Value::Bool(self.read(sys::neug_value_get_bool)? != 0),
            ValueType::Int32 => Value::Int32(self.read(sys::neug_value_get_int64)? as i32),
            ValueType::UInt32 => Value::UInt32(self.read(sys::neug_value_get_uint64)? as u32),
            ValueType::Int64 => Value::Int64(self.read(sys::neug_value_get_int64)?),
            ValueType::UInt64 => Value::UInt64(self.read(sys::neug_value_get_uint64)?),
            ValueType::Float => Value::Float(self.read(sys::neug_value_get_double)? as f32),
            ValueType::Double => Value::Double(self.read(sys::neug_value_get_double)?),
            ValueType::String => Value::String(self.read_text()?.to_owned()),
            ValueType::Date => Value::Date(Date(self.read(sys::neug_value_get_int64)?)),
            ValueType::Timestamp => {
                Value::Timestamp(Timestamp(self.read(sys::neug_value_get_int64)?))
            }
            ValueType::Interval => Value::Interval(self.read_text()?.to_owned()),
            ValueType::List => Value::List(self.owned_children()?),
            ValueType::Tuple => Value::Tuple(self.owned_children()?),
            ValueType::Struct => Value::Struct(self.owned_fields()?),
            ValueType::Object => Value::Object(self.owned_fields()?),
            ValueType::Node => Value::Node(self.owned_fields()?),
            ValueType::Relationship => Value::Relationship(self.owned_fields()?),
            ValueType::Path => Value::Path(self.owned_fields()?),
            ValueType::Unknown(raw) => return Err(Error::UnsupportedType(raw)),
        };
        Ok(value)
    }

    fn owned_children(self) -> Result<Vec<Value>> {
        self.children()?.map(|child| child?.to_owned()).collect()
    }

    fn owned_fields(self) -> Result<Vec<(String, Value)>> {
        self.fields()?
            .map(|field| {
                let (name, value) = field?;
                Ok((name.to_owned(), value.to_owned()?))
            })
            .collect()
    }

    fn read<T: Default>(&self, reader: Reader<T>) -> Result<T> {
        // SAFETY: reader is a C value getter and self.raw borrows a live result.
        ffi::output(|out, error| unsafe { reader(&self.raw, out, error) })
    }

    fn read_text(self) -> Result<&'r str> {
        let view = self.read(sys::neug_value_get_string)?;
        // SAFETY: C keeps string values valid for the life of the result.
        unsafe { ffi::text(view, self.owner) }
    }

    fn expect_type(
        self,
        expected: &'static str,
        accepts: impl FnOnce(ValueType) -> bool,
    ) -> Result<()> {
        if self.is_null()? {
            return Err(Error::NullValue);
        }
        let actual = self.data_type()?;
        if !accepts(actual) {
            return Err(Error::UnexpectedType { expected, actual });
        }
        Ok(())
    }
}

/// Typed decoding for borrowed result cells.
pub trait FromValue<'r>: Sized {
    fn from_value(value: ValueRef<'r>) -> Result<Self>;
}

impl<'r, T: FromValue<'r>> FromValue<'r> for Option<T> {
    fn from_value(value: ValueRef<'r>) -> Result<Self> {
        if value.is_null()? {
            Ok(None)
        } else {
            T::from_value(value).map(Some)
        }
    }
}

impl<'r> FromValue<'r> for &'r str {
    fn from_value(value: ValueRef<'r>) -> Result<Self> {
        value.expect_type("STRING", |kind| kind == ValueType::String)?;
        value.read_text()
    }
}

impl FromValue<'_> for String {
    fn from_value(value: ValueRef<'_>) -> Result<Self> {
        value.get::<&str>().map(str::to_owned)
    }
}

impl<'r> FromValue<'r> for Interval<'r> {
    fn from_value(value: ValueRef<'r>) -> Result<Self> {
        value.expect_type("INTERVAL", |kind| kind == ValueType::Interval)?;
        value.read_text().map(Self)
    }
}

impl FromValue<'_> for Value {
    fn from_value(value: ValueRef<'_>) -> Result<Self> {
        value.to_owned()
    }
}

macro_rules! scalar {
    ($rust:ty, $expected:literal, $($kind:ident)|+, $getter:ident, $convert:expr) => {
        impl FromValue<'_> for $rust {
            fn from_value(value: ValueRef<'_>) -> Result<Self> {
                value.expect_type($expected, |kind| matches!(kind, $(ValueType::$kind)|+))?;
                value.read(sys::$getter).map($convert)
            }
        }
    };
}

scalar!(bool, "BOOL", Bool, neug_value_get_bool, |value| value != 0);
scalar!(i32, "INT32", Int32, neug_value_get_int64, |value| value
    as i32);
scalar!(u32, "UINT32", UInt32, neug_value_get_uint64, |value| value
    as u32);
scalar!(
    i64,
    "INT32 or INT64",
    Int32 | Int64,
    neug_value_get_int64,
    std::convert::identity
);
scalar!(
    u64,
    "UINT32 or UINT64",
    UInt32 | UInt64,
    neug_value_get_uint64,
    std::convert::identity
);
scalar!(f32, "FLOAT", Float, neug_value_get_double, |value| value
    as f32);
scalar!(
    f64,
    "FLOAT or DOUBLE",
    Float | Double,
    neug_value_get_double,
    std::convert::identity
);
scalar!(Date, "DATE", Date, neug_value_get_int64, Date);
scalar!(
    Timestamp,
    "TIMESTAMP",
    Timestamp,
    neug_value_get_int64,
    Timestamp
);
