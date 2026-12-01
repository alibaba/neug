use std::collections::BTreeMap;

use serde::Serialize;

use crate::{Error, Result};

/// A JSON-compatible parameter. The Cypher query determines its NeuG type.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub enum Param {
    Null,
    Bool(bool),
    I64(i64),
    U64(u64),
    F64(f64),
    String(String),
    Array(Vec<Param>),
}

impl Param {
    fn validate(&self, depth: usize) -> Result<()> {
        if depth > 64 {
            return Err(Error::InvalidInput(
                "query parameters exceed the C API nesting limit of 64",
            ));
        }
        match self {
            Self::F64(value) if !value.is_finite() => {
                return Err(Error::InvalidInput(
                    "query parameters must contain finite floats",
                ));
            }
            Self::Array(items) => {
                for item in items {
                    item.validate(depth + 1)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
}

macro_rules! param_from {
    ($($source:ty => $variant:ident),* $(,)?) => {
        $(
            impl From<$source> for Param {
                fn from(value: $source) -> Self {
                    Self::$variant(value.into())
                }
            }
        )*
    };
}

param_from! {
    bool => Bool,
    i8 => I64, i16 => I64, i32 => I64, i64 => I64,
    u8 => U64, u16 => U64, u32 => U64, u64 => U64,
    f32 => F64, f64 => F64,
    &str => String, String => String,
    Vec<Param> => Array,
}

impl<T: Into<Param>> From<Option<T>> for Param {
    fn from(value: Option<T>) -> Self {
        value.map_or(Self::Null, Into::into)
    }
}

/// Named parameters. Use names such as `id` here and `$id` in Cypher.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Params(BTreeMap<String, Param>);

impl Params {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, name: impl Into<String>, value: impl Into<Param>) -> Option<Param> {
        self.0.insert(name.into(), value.into())
    }

    pub(crate) fn to_json(&self) -> Result<Vec<u8>> {
        if self.0.is_empty() {
            return Ok(Vec::new());
        }
        for value in self.0.values() {
            value.validate(1)?;
        }
        serde_json::to_vec(&self.0).map_err(Error::Parameters)
    }
}
