# Traverse a projected graph in Rust

Select a [named projection](connection.md#named-graph-projections) with `conn.graph("roads")`. Call `.read(...)` to open a snapshot and borrow a `&GraphView` for the duration of a synchronous callback. Several algorithms can share that snapshot without copying the graph.

## Traverse nodes and edges

Graph reads are part of the base `neug` crate. From your Cargo project, add NeuG with its default settings.

```sh
cargo add neug
```

Cargo downloads the matching Lite SDK automatically. Graph reads also work with `default-features = false` and a [local SDK](index.md#use-a-local-sdk).

Save this example as `src/main.rs` and run `cargo run`. The projection contains four places, including the isolated place 40. Place 10 has two outgoing roads with costs 5 and 12.

```rust
use neug::{Database, Result, graph::Direction::Outgoing};

fn main() -> Result<()> {
    let db = Database::temporary()?;
    let mut conn = db.connect()?;
    conn.execute("CREATE NODE TABLE Place(id INT64, PRIMARY KEY(id))")?;
    conn.execute("CREATE REL TABLE ROAD(FROM Place TO Place, cost INT64)")?;
    conn.execute(
        "CREATE (a:Place {id:10}), (b:Place {id:20}), (c:Place {id:30}), (:Place {id:40}), \
         (a)-[:ROAD {cost:5}]->(b), (a)-[:ROAD {cost:12}]->(c), (b)-[:ROAD {cost:3}]->(c)",
    )?;
    conn.execute("CALL project_graph('roads', ['Place'], {'[Place,ROAD,Place]': 'r.cost >= 0'})")?;

    let ids = conn.query("MATCH (p:Place {id:10}) RETURN id(p)")?;
    let start: i64 = ids.row(0)?.get(0)?;
    conn.graph("roads").weight("cost").read(|graph| {
        let places = graph.try_nodes()?.collect::<Result<Vec<_>>>()?;
        let neighbors = graph
            .try_neighbors(start, Outgoing)?
            .collect::<Result<Vec<_>>>()?;
        let mut total_cost = 0.0;
        for edge in graph.try_edges(start, Outgoing)? {
            total_cost += edge?.weight;
        }
        assert_eq!(places.len(), 4);
        assert_eq!(neighbors.len(), 2);
        assert_eq!(total_cost, 17.0);
        Ok(())
    })?;
    Ok(())
}
```

Use Cypher `id(p)` for traversal. The primary key `p.id` identifies a place in the application. NeuG's internal `i64` IDs include the node label and can be sparse.

Choose `Outgoing` or `Incoming` from `neug::graph::Direction`. Opening a cursor and advancing it can both fail. Use `?` on each item or collect the iterator into a `Result`.

| Method on `&GraphView` | Items |
| --- | --- |
| `try_nodes()?` | Visible node IDs, including isolated nodes such as place 40. |
| `try_neighbors(start, direction)?` | Neighbor IDs, with one entry per visible relationship. |
| `try_edges(start, direction)?` | `GraphEdge` values with `source`, `target`, `relationship_type` and `weight`. Incoming edges keep their original orientation. |

## Run BFS and Dijkstra with petgraph

The optional `petgraph` feature implements petgraph 0.8 traversal traits for `&GraphView`. Enable it and add the algorithm library to your application.

```sh
cargo add neug --features petgraph
cargo add petgraph@0.8.3
```

Insert the following code before the final `Ok(())` in `main`. Breadth-first search reaches three places. Dijkstra finds the route from 10 through 20 to 30 with a total cost of 8, compared with 12 for the direct road. The projection excludes negative costs because Dijkstra requires nonnegative weights.

```rust
use petgraph::{
    algo::dijkstra,
    visit::{Bfs, EdgeRef},
};

let ids = conn.query("MATCH (p:Place {id:30}) RETURN id(p)")?;
let goal: i64 = ids.row(0)?.get(0)?;
let (visited, distances) = conn.graph("roads").weight("cost").read(|graph| {
    let mut bfs = Bfs::new(graph, start);
    let mut visited = 0;
    while bfs.next(graph).is_some() {
        visited += 1;
    }
    Ok((visited, dijkstra(graph, start, None, |edge| *edge.weight())))
})?;
assert_eq!(visited, 3);
assert_eq!(distances[&goal], 8.0);
```

## Read options and callback lifetime

`conn.graph(name)` borrows the connection while you configure a single read. Calling `.read(...)` consumes the builder, validates the options and starts the read transaction.

| Call | Edge weights and predicates |
| --- | --- |
| `conn.graph("roads").read(callback)` | Each edge has weight `1.0`. |
| `conn.graph("roads").weight("cost").read(callback)` | Read the numeric `cost` property as `f64`. Every projected relationship type must have this property. Reading a null weight fails. |
| `conn.graph(name).params(&params).read(callback)` | Supply the current values for a parameterized projection. Pass them on each read. You can combine `.params(&params)` with `.weight("cost")`. |

- Use an idle connection with the GOpt planner and both adjacency directions available. Keep the view and cursors on the callback thread. Return owned values such as counts or distances. The snapshot is released when the callback finishes. You can then reuse the connection and start a fresh read to see committed changes.
- A petgraph iterator stops on a native error. Check the enclosing read with `?` before using algorithm results.

## Repeated traversals

Within a callback, neighbor iterators can reuse complete adjacency rows borrowed from the same snapshot. Incoming and outgoing rows share an 8 MiB budget for the lookup table. Partial rows still use a cursor. A new callback starts with an empty table.

The [petgraph benchmarks](https://github.com/neug-ai/neug-rust/blob/0658ba3662b0e2791f170890d19701f55bd9983c/benches/README.md#local-results) compare warm traversals in one open read with prebuilt `Csr` and `DiGraph` graphs. For filtered inputs, NeuG applies the projection during traversal while the native graphs already contain only the selected nodes and edges.
