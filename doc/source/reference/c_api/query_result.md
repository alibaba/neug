# C Query Result

`neug_result` owns a successful query result. It provides zero-based row and column access. Release each result with `neug_result_destroy(&result)`, including write results you do not read.

## Inspect rows and columns

| Function | Output |
| --- | --- |
| `neug_result_row_count(result, &count, &error)` | Number of rows (`uint64_t`). |
| `neug_result_column_count(result, &count, &error)` | Number of columns (`uint64_t`). |
| `neug_result_column_name(result, column, &name, &error)` | Borrowed `neug_string_view` containing the column name. |
| `neug_result_column_type(result, column, &type, &error)` | Column `neug_type`, available even when the result has no rows. |
| `neug_result_get_value(result, row, column, &value, &error)` | Borrowed `neug_value_view` locating a cell. |

## Decode a cell

After getting the cell, call `neug_value_is_null(&value, &is_null, &error)` with a `uint8_t` output. If the value is present, select a reader using `neug_value_type(&value, &type, &error)`.

| `neug_type` (without the `NEUG_TYPE_` prefix) | Reader | Output |
| --- | --- | --- |
| `BOOL` | `neug_value_get_bool` | `uint8_t` (`0` or `1`) |
| `INT32`, `INT64` | `neug_value_get_int64` | `int64_t` |
| `UINT32`, `UINT64` | `neug_value_get_uint64` | `uint64_t` |
| `FLOAT`, `DOUBLE` | `neug_value_get_double` | `double` |
| `STRING`, `INTERVAL` | `neug_value_get_string` | Borrowed UTF-8 `neug_string_view` |
| `DATE`, `TIMESTAMP` | `neug_value_get_int64` | Signed epoch milliseconds |
| `LIST`, `TUPLE` | `neug_value_size`, `neug_value_child` | An ordered sequence of child values |
| `STRUCT`, `OBJECT`, `NODE`, `RELATIONSHIP`, `PATH` | `neug_value_size`, `neug_value_field_name`, `neug_value_child` | Names and child values |
| `NULL`, `UNKNOWN` | `neug_value_is_null` | NULL check. `UNKNOWN` has no generic decoding contract. |

Use integer readers to preserve full precision. `neug_value_get_double` also accepts integers and may round large values. An incompatible reader or a reader called on NULL returns `NEUG_ERROR_TYPE`. An integer outside the getter's range returns `NEUG_ERROR_OVERFLOW`. Out-of-range indexes return `NEUG_ERROR_INDEX`.

## Decode nested and graph values

Call `neug_value_size` for the child count and `neug_value_child` for each zero-based index. Decode every child as a separate value, including its NULL check. Fixed-size arrays are exposed as `LIST`. Use `neug_value_field_name` to read named fields. It returns an empty view for tuple fields and rejects lists.

| Graph value | Fields |
| --- | --- |
| `NODE` | `_ID`, `_LABEL`, then properties. |
| `RELATIONSHIP` | `_ID`, `_LABEL`, `_SRC_ID`, `_DST_ID`, then properties. |
| `PATH` | `nodes` and `rels` (lists), and `length` (integer). List elements have `OBJECT` type and the corresponding node or relationship fields. |

Use application keys for persistent identity. Graph properties follow the engine's JSON representation, so a graph object's date and time properties appear as strings.

## Format and deserialize results

| Function | Output |
| --- | --- |
| `neug_value_get_graph_json(&value, &json, &error)` | Borrowed UTF-8 view of the original JSON bytes of a non-null `NODE`, `RELATIONSHIP`, or `PATH` cell. |
| `neug_value_format_date(&value, &date, &error)` | Owned `neug_string` with the calendar date formatted as year, month, and day. The cell must have type `DATE`. |
| `neug_result_get_bolt_response(result, &json, &error)` | Owned `neug_string` with the Bolt-style JSON representation, including `nodes`, `edges`, `raw`, and `table`. |
| `neug_result_get_profile_metrics(result, &json, &error)` | Owned `neug_string` with query metrics as JSON. Results without profile data return `{}`. |
| `neug_result_from_bytes(bytes, &result, &error)` | Owned result decoded from a serialized NeuG `QueryResponse` protobuf message. Pass the exact byte count, including any embedded zero bytes. Malformed results return `NEUG_ERROR_BAD_ENCODING`. |

Profile metrics contain `total_elapsed_ms`, `total_output_rows`, and an `operators` array. Each operator contains `operator_id`, `parent_id`, `operator_name`, `elapsed_ms`, `output_rows`, and `child_ids`. Use a JSON parser that preserves 64-bit integers if you need exact counts or identifiers.

Bolt JSON renders timestamps in UTC, including values before 1970-01-01. If a value cannot be encoded as JSON, such as `NaN` or either infinity, `neug_result_get_bolt_response` returns `NEUG_ERROR_BAD_ENCODING` and leaves the output pointer `NULL`. The result remains available to the typed readers.

Initialize owned string outputs to `NULL`. Read their views with `neug_string_data` and release them with `neug_string_destroy`. Use the typed readers when you need an exact representation of numeric results.

## Keep the result alive while reading

Cell, child, column name, and string views borrow from the result. They remain valid across subsequent reads and connection closure, up to `neug_result_destroy`. A copy of the view shares the same lifetime. Copy any bytes you need to keep, using the reported `size` because a view may lack a terminating NUL. Independent result reads can run concurrently while the result remains alive.
