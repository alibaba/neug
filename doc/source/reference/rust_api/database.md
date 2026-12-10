# Database

## Open and close a database

| Method | Use |
| --- | --- |
| `Database::temporary()` | Open a database in a temporary directory managed by NeuG. |
| `Database::open(path)` | Open or create a writable database at a UTF-8 directory path. |
| `Database::open_read_only(path)` | Open an existing database checkpoint for reads. |
| `Database::open_with_config(path, &config)` | Open a persistent database with explicit options. |
| `Database::temporary_with_config(&config)` | Apply the same options to a temporary database. |

Use `DatabaseConfig::default()` as the starting point for configuration. Change `planner`, `max_threads`, `read_only`, `checkpoint_on_close`, `auto_load_extension`, `wal_sync_full`, or `buffer_strategy` as needed. The default uses one thread and checkpoints on close. Set `max_threads` to zero to select hardware concurrency. `BufferStrategy` offers `InMemory`, `SyncToFile`, and `HugePagePreferred`.

Call `neug::init_logging(true)` before opening a database to enable informational logs on stderr. The first initialization applies process-wide unless the host already configured logging.

Keep database handles on their creating thread. Drop or close all [connections](connection.md) before calling `Database::close()`. If explicit close returns an error, call `is_closed()` to determine whether the database remains open and close can be retried.
