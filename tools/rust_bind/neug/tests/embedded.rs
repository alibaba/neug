use std::fs;

use neug::{
    AccessMode, BufferStrategy, Database, DatabaseConfig, Date, Error, Interval, Param, Params,
    QueryResult, StatusCode, Timestamp, TransactionMode, Value, ValueType,
};

const CREATE_PERSON: &str = "CREATE NODE TABLE Person(id INT64, name STRING, PRIMARY KEY(id))";

#[test]
fn database_can_be_reopened_in_the_same_process() -> neug::Result<()> {
    assert_eq!(neug::version()?, env!("NEUG_EXPECTED_LIBRARY_VERSION"));
    for _ in 0..8 {
        let mut db = Database::temporary()?;
        {
            let mut conn = db.connect()?;
            assert_eq!(
                conn.query("RETURN CAST(42, 'INT64')")?
                    .row(0)?
                    .get::<i64>(0)?,
                42
            );
        }
        db.close()?;
    }
    Ok(())
}

#[test]
fn configured_database_and_query_modes() -> neug::Result<()> {
    neug::init_logging(false)?;
    let dir = tempfile::tempdir().unwrap();
    let config = DatabaseConfig {
        planner: "gopt",
        max_threads: 2,
        buffer_strategy: BufferStrategy::SyncToFile,
        ..DatabaseConfig::default()
    };
    {
        let mut db = Database::open_with_config(dir.path(), &config)?;
        {
            let mut conn = db.connect()?;
            assert!(
                conn.query_with_mode(CREATE_PERSON, AccessMode::Read, None)
                    .is_err()
            );
            conn.query_with_mode(CREATE_PERSON, AccessMode::Schema, None)?;
            conn.query_with_mode(
                "CREATE (:Person {id:1, name:'Alice'})",
                AccessMode::Insert,
                None,
            )?;
            conn.query_with_mode(
                "MATCH (p:Person {id:1}) SET p.name = 'Alicia'",
                AccessMode::Update,
                None,
            )?;
        }
        db.close()?;
    }
    let db = Database::open_with_config(
        dir.path(),
        &DatabaseConfig {
            read_only: true,
            ..config
        },
    )?;
    let mut conn = db.connect()?;
    let result = conn.query_with_mode("MATCH (p:Person) RETURN p.name", AccessMode::Read, None)?;
    assert_eq!(result.row(0)?.get::<&str>(0)?, "Alicia");
    assert!(conn.execute("CREATE (:Person {id:2, name:'Bob'})").is_err());
    Ok(())
}

#[test]
fn transaction_schema_includes_uncommitted_changes() -> neug::Result<()> {
    let mut db = Database::temporary_with_config(&DatabaseConfig::default())?;
    let schema = {
        let mut conn = db.connect()?;
        let mut tx = conn.begin(TransactionMode::ReadWrite)?;
        tx.query_with_mode(CREATE_PERSON, AccessMode::Schema, None)?;
        let schema = tx.schema_json()?;
        tx.rollback()?;
        drop(tx);
        assert!(!conn.schema_json()?.contains("Person"));
        schema
    };
    db.close()?;
    assert!(schema.contains("Person"));
    assert!(serde_json::from_str::<serde_json::Value>(&schema).is_ok());
    Ok(())
}

#[test]
fn explicit_mode_accepts_non_finite_parameters() -> neug::Result<()> {
    let db = Database::temporary()?;
    let mut conn = db.connect()?;
    let mut params = Params::new();
    params.insert(
        "values",
        vec![
            f64::NAN.into(),
            f64::INFINITY.into(),
            f64::NEG_INFINITY.into(),
        ],
    );
    let query = "RETURN CAST($values, 'DOUBLE[]')";
    assert!(matches!(
        conn.query_with(query, &params),
        Err(Error::InvalidInput(_))
    ));
    let result = conn.query_with_mode(query, AccessMode::Read, Some(&params))?;
    let values = result.value(0, 0)?;
    assert!(values.child(0)?.get::<f64>()?.is_nan());
    assert_eq!(values.child(1)?.get::<f64>()?, f64::INFINITY);
    assert_eq!(values.child(2)?.get::<f64>()?, f64::NEG_INFINITY);
    assert_eq!(
        result.bolt_response_json().unwrap_err().status_code(),
        Some(StatusCode::BAD_ENCODING)
    );
    Ok(())
}

#[test]
fn serialized_query_response_uses_the_whole_byte_range() -> neug::Result<()> {
    // QueryResponse with one row, one column named "value", and an INT64 zero.
    let bytes = b"\x08\x01\x12\x07\x0a\x05value\x1a\x05\x1a\x03\x0a\x01\x00";
    let result = QueryResult::from_bytes(bytes)?;
    assert_eq!(result.column(0)?.name, "value");
    assert_eq!(result.row(0)?.get::<i64>(0)?, 0);
    assert_eq!(
        QueryResult::from_bytes(&bytes[..bytes.len() - 1])
            .unwrap_err()
            .status_code(),
        Some(StatusCode::BAD_ENCODING)
    );
    Ok(())
}

#[test]
fn typed_parameters_and_borrowed_results() -> neug::Result<()> {
    let mut db = Database::temporary()?;
    let expected = "中文🙂 O'Connor\\line\nnext\0tail";
    let result = {
        let mut conn = db.connect()?;
        let mut params = Params::new();
        params.insert("signed", i64::MIN);
        params.insert("unsigned", u64::MAX);
        params.insert("name", expected);
        params.insert("missing", Param::Null);
        conn.query_with(
            "RETURN CAST($signed, 'INT64'), CAST($unsigned, 'UINT64'), \
             CAST($name, 'STRING') AS name, CAST($missing, 'INT64')",
            &params,
        )?
    };
    db.close()?;

    assert_eq!(result.column(2)?.name, "name");
    let row = result.row(0)?;
    assert_eq!(row.get::<i64>(0)?, i64::MIN);
    assert_eq!(row.get::<u64>(1)?, u64::MAX);
    assert_eq!(row.get::<&str>(2)?, expected);
    assert_eq!(row.get::<Option<i64>>(3)?, None);
    assert_eq!(row.get::<Value>(3)?, Value::Null(ValueType::Int64));
    assert!(matches!(row.get::<i64>(3), Err(Error::NullValue)));
    assert!(matches!(
        row.get::<Option<i64>>(2),
        Err(Error::UnexpectedType { .. })
    ));
    assert_eq!(
        row.value(4).unwrap_err().status_code(),
        Some(StatusCode::INDEX)
    );
    Ok(())
}

#[test]
fn compound_values_and_empty_schema() -> neug::Result<()> {
    let db = Database::temporary()?;
    let mut conn = db.connect()?;
    conn.execute(CREATE_PERSON)?;
    let empty = conn.query("MATCH (p:Person) RETURN p.name AS name")?;
    assert_eq!(empty.rows()?.count(), 0);
    assert_eq!(empty.column(0)?.data_type, ValueType::String);

    let mut params = Params::new();
    params.insert("ids", vec![1_i64.into(), Param::Null, 3_i64.into()]);
    let result = conn.query_with(
        "RETURN CAST($ids, 'INT64[]'), [1,'a'], \
         CAST({name:'Alice'}, 'STRUCT(name STRING)'), \
         date('1970-01-02'), timestamp('1970-01-01 00:00:01'), \
         INTERVAL('1 day'), CAST('NaN', 'DOUBLE')",
        &params,
    )?;
    let row = result.row(0)?;
    assert_eq!(
        row.get::<Value>(0)?,
        Value::List(vec![
            Value::Int64(1),
            Value::Null(ValueType::Int64),
            Value::Int64(3)
        ])
    );
    assert_eq!(row.value(1)?.data_type()?, ValueType::Tuple);
    assert_eq!(row.value(1)?.child(1)?.get::<&str>()?, "a");
    assert_eq!(
        row.value(2)?.field("name")?.unwrap().get::<&str>()?,
        "Alice"
    );
    assert_eq!(row.get::<Date>(3)?, Date(86_400_000));
    assert_eq!(row.value(3)?.format_date()?, "1970-01-02");
    assert_eq!(row.get::<Timestamp>(4)?, Timestamp(1_000));
    assert!(!row.get::<Interval>(5)?.0.is_empty());
    assert!(row.get::<f64>(6)?.is_nan());
    Ok(())
}

#[test]
fn graph_values_survive_database_close() -> neug::Result<()> {
    let mut db = Database::temporary()?;
    let result = {
        let mut conn = db.connect()?;
        conn.execute(CREATE_PERSON)?;
        conn.execute("CREATE REL TABLE KNOWS(FROM Person TO Person, since INT64)")?;
        conn.execute("CREATE (:Person {id:1, name:'Alice'}), (:Person {id:2, name:'Bob'})")?;
        conn.execute(
            "MATCH (a:Person {id:1}), (b:Person {id:2}) CREATE (a)-[:KNOWS {since:2024}]->(b)",
        )?;
        let profiled = conn.query("PROFILE MATCH (p:Person) RETURN p.id")?;
        let metrics: serde_json::Value =
            serde_json::from_str(&profiled.profile_metrics_json()?).unwrap();
        assert_eq!(metrics["total_output_rows"], 2);
        assert!(!metrics["operators"].as_array().unwrap().is_empty());
        conn.query("MATCH p=(a:Person {id:1})-[r:KNOWS]->(b:Person) RETURN a, r, p")?
    };
    db.close()?;
    assert_eq!(result.profile_metrics_json()?, "{}");
    assert!(result.bolt_response_json()?.contains("Alice"));
    let row = result.row(0)?;
    assert_eq!(row.value(0)?.data_type()?, ValueType::Node);
    assert!(row.value(0)?.graph_json()?.contains("Alice"));
    assert_eq!(row.value(1)?.data_type()?, ValueType::Relationship);
    assert!(row.value(1)?.graph_json()?.contains("KNOWS"));
    let path = row.value(2)?;
    assert!(path.graph_json()?.contains("Bob"));
    let node = path.field("nodes")?.unwrap().child(1)?;
    assert_eq!(node.data_type()?, ValueType::Object);
    assert_eq!(node.field("name")?.unwrap().get::<&str>()?, "Bob");
    assert!(matches!(path.to_owned()?, Value::Path(_)));
    Ok(())
}

#[test]
fn transactions_commit_rollback_and_recover() -> neug::Result<()> {
    let db = Database::temporary()?;
    let mut conn = db.connect()?;
    conn.execute(CREATE_PERSON)?;
    conn.transaction(TransactionMode::ReadWrite, |tx| {
        tx.execute("CREATE (:Person {id:1, name:'committed'})")
    })?;
    {
        let mut dropped = conn.begin(TransactionMode::ReadWrite)?;
        dropped.execute("CREATE (:Person {id:2, name:'dropped'})")?;
    }
    let failure = conn.transaction(TransactionMode::ReadWrite, |tx| {
        tx.execute("CREATE (:Person {id:3, name:'rolled back'})")?;
        tx.execute("THIS IS NOT CYPHER")
    });
    assert!(matches!(failure, Err(Error::Engine { .. })));
    {
        let mut tx = conn.begin(TransactionMode::ReadOnly)?;
        let mut params = Params::new();
        params.insert("bad", f64::NAN);
        assert!(matches!(
            tx.query_with("RETURN 1", &params),
            Err(Error::InvalidInput(_))
        ));
        tx.query("RETURN 1")?;
        assert!(tx.query("THIS IS NOT CYPHER").is_err());
        assert!(matches!(tx.query("RETURN 1"), Err(Error::InvalidState(_))));
        assert!(matches!(tx.commit(), Err(Error::InvalidState(_))));
        tx.rollback()?;
    }
    let result = conn.query("MATCH (p:Person) RETURN p.id")?;
    assert_eq!(result.row_count()?, 1);
    assert_eq!(result.row(0)?.get::<i64>(0)?, 1);
    Ok(())
}

#[test]
fn forgotten_transaction_cannot_become_implicit() -> neug::Result<()> {
    let db = Database::temporary()?;
    let mut conn = db.connect()?;
    conn.execute(CREATE_PERSON)?;
    let mut tx = conn.begin(TransactionMode::ReadWrite)?;
    tx.execute("CREATE (:Person {id:1, name:'forgotten'})")?;
    std::mem::forget(tx);
    assert!(matches!(
        conn.query("RETURN 1"),
        Err(Error::InvalidState(_))
    ));
    conn.close()?;
    let mut next = db.connect()?;
    assert_eq!(next.query("MATCH (p:Person) RETURN p.id")?.row_count()?, 0);
    Ok(())
}

#[test]
fn checkpoint_failure_keeps_database_available_for_close_retry()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let mut db = Database::open(dir.path())?;
    {
        let mut conn = db.connect()?;
        conn.execute(CREATE_PERSON)?;
        conn.execute("CREATE (:Person {id:1, name:'persisted'})")?;
    }
    let duplicate = Database::open(dir.path()).unwrap_err();
    assert_eq!(duplicate.status_code(), Some(StatusCode::DATABASE_LOCKED));
    // Block staging the next checkpoint while preserving the live files.
    let runtime = dir.path().join("runtime");
    let saved = dir.path().join("runtime.saved");
    fs::rename(&runtime, &saved)?;
    fs::write(&runtime, "not a directory")?;
    let close = db.close();
    let closed = db.is_closed();
    fs::remove_file(&runtime)?;
    fs::rename(&saved, &runtime)?;
    assert!(close.is_err());
    assert!(!closed?);
    db.close()?;
    assert!(db.is_closed()?);

    let mut read_only = Database::open_read_only(dir.path())?;
    {
        let second_reader = Database::open_read_only(dir.path())?;
        let mut second_conn = second_reader.connect()?;
        let result = second_conn.query("MATCH (p:Person) RETURN p.id")?;
        assert_eq!(result.row_count()?, 1);

        let mut conn = read_only.connect()?;
        let result = conn.query("MATCH (p:Person) RETURN p.name")?;
        assert_eq!(result.row(0)?.get::<&str>(0)?, "persisted");
        assert!(
            conn.execute("CREATE (:Person {id:2, name:'blocked'})")
                .is_err()
        );
    }
    read_only.close()?;
    Ok(())
}

#[test]
fn checkpoint_publish_error_can_leave_database_closed() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let mut db = Database::open(dir.path())?;
    {
        let mut conn = db.connect()?;
        conn.execute(CREATE_PERSON)?;
    }
    // Prevent publishing the checkpoint after the engine consumes the live graph.
    let current = dir.path().join("checkpoint/CURRENT");
    let saved = current.with_extension("saved");
    fs::rename(&current, &saved)?;
    fs::create_dir(&current)?;
    fs::write(current.join("block"), "block the checkpoint rename")?;
    let close = db.close();
    let closed = db.is_closed();
    fs::remove_dir_all(&current)?;
    fs::rename(&saved, &current)?;
    assert!(close.is_err());
    assert!(closed?);
    db.close()?;
    assert!(matches!(db.connect(), Err(Error::InvalidState(_))));
    Ok(())
}
