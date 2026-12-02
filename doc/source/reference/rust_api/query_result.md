# Query results

`QueryResult` owns its native data and may outlive the connection and database. Rows, column names, `ValueRef` values, and borrowed strings remain valid for the lifetime of the result.

Use `row_count()` and `column_count()` for result dimensions. `columns()` yields column names and types even when no rows match. Rows and columns are zero-indexed. Use `rows()` to iterate, `row(index)` for random access, or `value(row, column)` to get a borrowed cell.

## Decode values

`Row::get::<T>()` and `ValueRef::get::<T>()` decode a compatible native type. Use `Option<T>` to represent a Cypher `NULL`.

| Cypher value | Rust reader |
| --- | --- |
| `BOOL` | `bool` |
| `INT32`, `INT64` | `i32` for `INT32`, or `i64` for either |
| `UINT32`, `UINT64` | `u32` for `UINT32`, or `u64` for either |
| `FLOAT`, `DOUBLE` | `f32` for `FLOAT`, or `f64` for either |
| `STRING` | Borrowed `&str` or owned `String` |
| `DATE`, `TIMESTAMP` | `Date` or `Timestamp`, with signed epoch milliseconds |
| `INTERVAL` | `Interval<'_>`, borrowing NeuG's string representation |
| Lists and tuples | `child` or `children` |
| Structs and graph objects | `field` or `fields` |

Use `ValueRef::data_type()` to inspect a cell dynamically. Call `to_owned()` to copy a cell into a `Value` you can keep after dropping the result.

```rust
use neug::{Database, Date, Result};

fn main() -> Result<()> {
    let db = Database::temporary()?;
    let mut conn = db.connect()?;
    let result = conn.query("RETURN CAST(NULL, 'INT64') AS missing, date('1970-01-02') AS day")?;
    let row = result.row(0)?;

    assert_eq!(result.column(0)?.name, "missing");
    assert_eq!(row.get::<Option<i64>>(0)?, None);
    assert_eq!(row.get::<Date>(1)?, Date(86_400_000));
    assert_eq!(row.value(1)?.format_date()?, "1970-01-02");
    Ok(())
}
```

## Export and inspect results

| Method | Output |
| --- | --- |
| `QueryResult::from_bytes(&bytes)` | A result decoded from a serialized NeuG `QueryResponse` protobuf. Binary input may contain zero bytes. |
| `result.bolt_response_json()` | Owned Bolt-style JSON with graph data and tabular rows. |
| `result.profile_metrics_json()` | Owned JSON with elapsed time, output rows, and operator metrics after a `PROFILE` query. Other results return `{}`. |
| `value.graph_json()` | Original JSON borrowed from a non-null `NODE`, `RELATIONSHIP`, or `PATH` cell. |
| `value.format_date()` | Owned calendar date text for a `DATE` cell. |

Malformed query response bytes and non-finite numbers in Bolt JSON return `StatusCode::BAD_ENCODING`. The typed floating-point readers can still read non-finite result values.

## Handle errors

Operations return `neug::Result<T>`. Use `Error::status_code()` for a native status when available and the error's display text for context. Rust-side errors such as a type mismatch, an unexpected `NULL`, or an out-of-bounds row have separate variants. If an operation and its subsequent cleanup both fail, `Error::Cleanup` retains both errors.
