use neug::{Database, Error, NodeProjection, Params, Result};

#[test]
fn projection_lifecycle_and_literals() -> Result<()> {
    let db = Database::temporary()?;
    let mut conn = db.connect()?;
    conn.execute("CREATE NODE TABLE Person(id INT64, name STRING, PRIMARY KEY(id))")?;
    let mut params = Params::new();
    params.insert("name", "O'Connor");
    conn.execute_with(
        "CREATE (:Person {id:1, name:$name}), (:Person {id:2, name:'Other'})",
        &params,
    )?;

    let name = "people's view";
    let predicate = r#"n.name = "O'Connor""#;
    let nodes = [NodeProjection {
        label: "Person",
        predicate,
    }];
    assert!(matches!(
        conn.project_graph("bad`name", &nodes, &[]),
        Err(Error::InvalidInput(_))
    ));
    conn.project_graph(name, &nodes, &[])?;
    assert_eq!(conn.projected_graph_names()?, vec![name]);

    let info = conn.projected_graph_info(name)?;
    assert_eq!(info.row(0)?.get::<&str>(0)?, "Person");
    assert_eq!(info.row(0)?.get::<&str>(1)?, predicate);
    let result = conn.query("USE NAMESPACE `people's view` MATCH (n) RETURN n.name")?;
    assert_eq!(result.row_count()?, 1);
    assert_eq!(result.row(0)?.get::<&str>(0)?, "O'Connor");

    conn.drop_projected_graph(name)?;
    assert!(conn.projected_graph_names()?.is_empty());
    assert_eq!(conn.query("MATCH (n:Person) RETURN n")?.row_count()?, 2);
    Ok(())
}
