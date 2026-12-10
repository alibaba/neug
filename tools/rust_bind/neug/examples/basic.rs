use neug::{Database, Params, Result, TransactionMode};

fn main() -> Result<()> {
    let mut db = Database::temporary()?;
    let result = {
        let mut conn = db.connect()?;
        conn.execute("CREATE NODE TABLE Person(id INT64, name STRING, PRIMARY KEY(id))")?;

        let mut params = Params::new();
        params.insert("id", 1_i64);
        params.insert("name", "O'Connor");

        conn.transaction(TransactionMode::ReadWrite, |tx| {
            tx.execute_with("MERGE (p:Person {id: $id}) SET p.name = $name", &params)?;
            tx.query_with("MATCH (p:Person {id: $id}) RETURN p.id, p.name", &params)
        })?
    };

    db.close()?;
    for row in result.rows()? {
        let id: i64 = row.get(0)?;
        let name: &str = row.get(1)?;
        println!("{id} | {name}");
    }
    Ok(())
}
