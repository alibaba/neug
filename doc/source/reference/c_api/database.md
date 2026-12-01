# C Database

`neug_database` represents an open embedded database. Initialize a `neug_db_options` struct with `neug_db_options_init` before setting any options. `neug_db_open` copies the path during the call.

| Option | Meaning |
| --- | --- |
| `struct_size` | Set by `neug_db_options_init`. Leave it at the initialized value. |
| `path` | A UTF-8 `neug_string_view` naming the database directory. An empty view, `:memory`, or `:memory:` selects a temporary database. |
| `read_only` | `0` (default) opens a read-write database. `1` opens an existing database in read-only mode. |

For example, set `options.path = (neug_string_view){"graph-db", sizeof("graph-db") - 1};` in C to use a persistent database directory named `graph-db`. A writable C API database checkpoints on close. The API uses one execution slot, and a read-write database allows one connection at a time. Serialize operations on a database and its connections with open, close, and other lifecycle changes.

| Function | Contract |
| --- | --- |
| `neug_db_options_init(&options)` | Initializes defaults for the installed ABI. |
| `neug_db_open(&options, &db, &error)` | Creates or opens the database and returns an owned handle. |
| `neug_db_connect(db, &conn, &error)` | Returns an owned [connection](connection.md) for running queries. |
| `neug_db_close(db, &error)` | Closes the database and its connections, rolling back unfinished transactions. It can fail during checkpointing. |
| `neug_db_is_closed(db, &closed, &error)` | Writes `1` for a closed database or `0` for an open database. Use a `uint8_t` output. |
| `neug_db_destroy(&db, &error)` | Releases the closed database handle and clears the caller's pointer. |

For normal shutdown, destroy each connection, close the database, and destroy the database handle. If `neug_db_close` fails, report the error and call `neug_db_is_closed`. If the database is still open, keep its handle and retry close after resolving the cause. If it is closed, destroy the handle. Release any connection handles you still own even if the database has already closed them. Previously closed connections stay closed when a database close is retried.
