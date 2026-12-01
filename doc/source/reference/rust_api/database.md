# Database and connection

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

Connections borrow their database and operations are synchronous. Keep native handles on their creating thread. A writable database allows one live connection. Drop or close connections before calling `Database::close()`. If explicit close returns an error, call `is_closed()` to determine whether the database remains open and close can be retried.

## Queries and transactions

- `query` infers the access mode. `query_with` also accepts a `Params` map. Insert keys such as `id` and reference them as `$id` in Cypher.
- `query_with_mode` takes `AccessMode::Read`, `Insert`, `Update`, or `Schema`, and optional parameters. It accepts `NaN` and infinities as floating-point parameters. The inferred-mode methods require finite floating-point parameters.
- `execute` and `execute_with` discard the query result.
- `schema_json` returns an owned JSON string. Within a transaction, it includes uncommitted schema changes visible to that transaction.

`Connection::transaction` commits a successful callback and attempts rollback if the callback or commit fails. For manual control, call `begin`, then `commit` or `rollback` on the returned transaction. A native query error in an explicit transaction requires rollback. Dropping an unfinished transaction attempts rollback.

```rust
use neug::{AccessMode, Database, DatabaseConfig, Params, Result, TransactionMode};

fn main() -> Result<()> {
    let config = DatabaseConfig {
        max_threads: 2,
        ..DatabaseConfig::default()
    };
    let mut db = Database::temporary_with_config(&config)?;
    {
        let mut conn = db.connect()?;
        conn.query_with_mode(
            "CREATE NODE TABLE Person(id INT64, name STRING, PRIMARY KEY(id))",
            AccessMode::Schema,
            None,
        )?;

        conn.transaction(TransactionMode::ReadWrite, |tx| {
            let mut params = Params::new();
            params.insert("id", 1_i64);
            params.insert("name", "Alice");
            tx.execute_with("CREATE (:Person {id:$id, name:$name})", &params)
        })?;

        let result = conn.query("MATCH (p:Person) RETURN p.name")?;
        assert_eq!(result.row(0)?.get::<&str>(0)?, "Alice");
    }
    db.close()
}
```

## Named graph projections

`project_graph` defines a named Cypher namespace. Use `NodeProjection` to select a node label with an optional predicate over `n`, and `RelationshipProjection` to select a directed source-label, relationship-label, target-label triplet with an optional predicate over `r`. An empty node predicate selects every node of that label. An empty relationship predicate selects every relationship in the triplet whose endpoints are visible. For a parameterized predicate, use `project_graph_with` and pass the parameters again when querying the namespace.

```rust
use neug::{Database, NodeProjection, Result};

fn main() -> Result<()> {
    let db = Database::temporary()?;
    let mut conn = db.connect()?;
    conn.execute("CREATE NODE TABLE Person(id INT64, name STRING, PRIMARY KEY(id))")?;
    conn.execute("CREATE (:Person {id:1, name:'Alice'}), (:Person {id:2, name:'Bob'})")?;
    conn.project_graph(
        "selected_people",
        &[NodeProjection {
            label: "Person",
            predicate: "n.id = 1",
        }],
        &[],
    )?;

    let result = conn.query("USE NAMESPACE selected_people MATCH (p) RETURN p.name")?;
    assert_eq!(result.row_count()?, 1);
    assert_eq!(result.row(0)?.get::<&str>(0)?, "Alice");
    conn.drop_projected_graph("selected_people")
}
```

Use `projected_graph_names` to list namespaces and `projected_graph_info` to inspect a namespace's labels and predicates. Dropping the namespace removes its definition and retains the underlying data. For named projection operations, keep one database active in the process because opening another can replace the catalog used by those operations.

See the [Cypher namespace guide](../../cypher_manual/namespace.md) for supported queries and predicate syntax.
