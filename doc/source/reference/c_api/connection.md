# C Connection

A `neug_connection` executes Cypher against an open embedded database. Obtain it with `neug_db_connect` and release it with `neug_connection_destroy`. Use `neug_connection_is_closed(conn, &closed, &error)` to inspect its state. It writes `1` for closed or `0` for open to a `uint8_t` output.

## Execute a query

```c
neug_status neug_query(neug_connection *connection, neug_string_view query,
                       neug_string_view parameters_json,
                       neug_result **out_result, neug_error **out_error);
```

Pass the Cypher and parameters as UTF-8 byte ranges. The synchronous call copies its inputs and infers the access mode from the Cypher. On success, the caller owns the [result](query_result.md), including results from write statements.

| Cypher | Parameters |
| --- | --- |
| `MATCH (p:Person {id: 1}) RETURN p.name` | A zero-length view such as `{NULL, 0}`, or a view of `{}` |
| `MATCH (p:Person {id: $id}) RETURN p.name` | A view of `{"id":1}` |
| `RETURN CAST($ids, 'INT64[]')` | A view of `{"ids":[1,2,3]}` |

Pass application-provided values in the JSON object. Supply every referenced parameter and use the name without the `$` prefix. Extra keys are ignored. The engine gets parameter types from the query. Use `CAST($name, 'TYPE')` when the query needs an explicit type.

| Expected NeuG type | Accepted non-null JSON value |
| --- | --- |
| `BOOL` | A boolean or an `INT32` integer (`0` is false and all other values are true). |
| `INT32`, `INT64`, `UINT32`, `UINT64` | An integer within the target type's signed or unsigned range. |
| `FLOAT`, `DOUBLE` | A JSON number. Conversion may round the value. |
| `STRING` | A JSON string. |
| `DATE`, `TIMESTAMP` | A signed epoch-millisecond integer or a date/time string such as `"2026-11-17"` or `"2026-11-17 12:00:00"`. |
| `INTERVAL` | A duration string such as `"1 day"`. |
| `LIST`, `ARRAY` | A JSON array. Each element must match the expected element type. A fixed-size `ARRAY` requires the declared length. |

JSON `null` produces a typed NULL. Binding non-null `STRUCT` or graph objects is unsupported. For integer parameters, use whole JSON numbers and serialize large integers directly so that all 64 bits are preserved. Malformed JSON, a root other than an object, and nesting deeper than 64 are rejected before execution.

### Set an explicit access mode

```c
neug_status neug_query_with_mode(neug_connection *connection,
                                 neug_string_view query,
                                 neug_string_view access_mode,
                                 neug_string_view parameters_json,
                                 neug_result **out_result,
                                 neug_error **out_error);
```

Accepts `read` or `r`, `insert` or `i`, `update` or `u`, and `schema` or `s`. An empty mode lets the engine infer it. The engine checks the requested mode against the query and active transaction. This entry point passes empty queries to the engine and also accepts the literals `NaN`, `Infinity`, and `-Infinity` as floating-point parameters.

## Read the schema

`neug_connection_get_schema(conn, &schema, &error)` returns an owned `neug_string` containing the schema as JSON. The schema reflects the connection's current transaction, including uncommitted schema changes visible on that connection. Initialize `schema` to `NULL`, read its bytes with `neug_string_data(schema)`, and release it with `neug_string_destroy(&schema)`. You can also query metadata with Cypher, for example `CALL SHOW_NODE_TABLES() RETURN *`.

## Manage transactions

Queries run in auto-commit mode by default. Begin an explicit transaction to commit or roll back multiple operations together.

| Function | Contract |
| --- | --- |
| `neug_connection_begin(conn, read_only, &error)` | Starts a read-write transaction for `0`, or a read-only transaction for `1`. Nested transactions and read-to-write upgrades are unsupported. |
| `neug_connection_commit(conn, &error)` | Commits the active transaction and returns to auto-commit on success. |
| `neug_connection_rollback(conn, &error)` | Rolls back an active or rollback-only transaction and returns to auto-commit on success. |
| `neug_connection_has_transaction(conn, &active, &error)` | Sets `active` to `1` for both active and rollback-only transactions, or `0` for auto-commit. Use a `uint8_t` output. |
| `neug_connection_destroy(&conn, &error)` | Closes the connection, rolls back an unfinished transaction, and clears the caller's pointer on success. |

Check each query, commit, and rollback status. An engine query error (including missing or incompatible parameters) or a failed write commit makes the transaction rollback-only. It must be rolled back before running another query, beginning another transaction, or committing. Early C API input validation errors such as malformed JSON leave transaction state unchanged. An application can handle any query error by rolling back when a transaction is active. If rollback fails, report the error and destroy the connection before continuing work with another connection.
