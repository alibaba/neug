# C Database

`neug_database` represents an open embedded database. Initialize a `neug_db_options` struct with `neug_db_options_init` before setting any options. `neug_db_open` copies the path during the call.

| Option | Meaning |
| --- | --- |
| `struct_size` | Set by `neug_db_options_init`. Leave it at the initialized value. |
| `path` | A UTF-8 `neug_string_view` naming the database directory. An empty view, `:memory`, or `:memory:` selects a temporary database. |
| `read_only` | `0` (default) opens a read-write database. `1` opens an existing database in read-only mode. |

For example, set `options.path = (neug_string_view){"graph-db", sizeof("graph-db") - 1};` in C to use a persistent database directory named `graph-db`. This basic configuration uses one execution slot and enables checkpoint-on-close for writable databases. A read-write database allows one connection at a time. Serialize operations on a database and its connections with open, close, and other lifecycle changes.

## Configure a database

Use `neug_db_config_init(&config)` and `neug_db_open_with_config(&config, &db, &error)` to configure the embedded engine. The configuration has a fixed layout within ABI version 1. All Boolean fields accept `0` or `1` and the call copies both string views.

| Field | Default | Meaning |
| --- | --- | --- |
| `struct_size` | Set by the initializer | Leave it at the initialized value. |
| `path` | Empty | Same database path as `neug_db_options.path`. |
| `planner` | Empty | Selects the engine's default planner, `gopt`. |
| `max_thread_num` | `1` | Execution slot limit. Use `0` to select hardware concurrency. |
| `read_only` | `0` | Use `1` to open read-only. |
| `checkpoint_on_close` | `1` | Checkpoint a writable persistent database during close. |
| `auto_load_extension` | `0` | Automatically load installed extensions supported by the linked build. |
| `wal_sync_full` | `0` | Use standard WAL synchronization by default. Set to `1` for full synchronization. |
| `buffer_strategy` | `NEUG_BUFFER_IN_MEMORY` | Also accepts `NEUG_BUFFER_SYNC_TO_FILE` and `NEUG_BUFFER_HUGE_PAGE_PREFERRED`. |

## Manage the database handle

| Function | Contract |
| --- | --- |
| `neug_db_options_init(&options)` | Initializes defaults for the installed ABI. |
| `neug_db_open(&options, &db, &error)` | Creates or opens the database and returns an owned handle. |
| `neug_db_config_init(&config)` | Initializes the extended configuration. |
| `neug_db_open_with_config(&config, &db, &error)` | Opens the database with the extended configuration and returns the same kind of owned handle. |
| `neug_db_connect(db, &conn, &error)` | Returns an owned [connection](connection.md) for running queries. |
| `neug_db_close(db, &error)` | Closes the database and its connections, rolling back unfinished transactions. It can fail during checkpointing. |
| `neug_db_close_without_checkpoint(db, &error)` | Closes the database and its connections while skipping the shutdown checkpoint. Committed changes in a persistent database remain recoverable from the WAL. |
| `neug_db_is_closed(db, &closed, &error)` | Writes `1` for a closed database or `0` for an open database. Use a `uint8_t` output. |
| `neug_db_destroy(&db, &error)` | Releases the closed database handle and clears the caller's pointer. |

For normal shutdown, destroy each connection, close the database, and destroy the database handle. If `neug_db_close` fails, report the error and call `neug_db_is_closed`. If the database is still open, keep its handle and retry close after resolving the cause. If it is closed, destroy the handle. Release any connection handles you still own even if the database has already closed them. Previously closed connections stay closed when a database close is retried.

When the database is still open after a checkpoint preparation failure, `neug_db_close_without_checkpoint` lets a binding release its resources even if it cannot retry the checkpoint. It rolls back unfinished transactions and releases the database lock. Reopening a persistent database replays committed WAL records. Call `neug_db_destroy` after the database closes.
