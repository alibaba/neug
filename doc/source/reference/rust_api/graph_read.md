# Traverse a projected graph in Rust

Use `Connection::read_graph` to visit a [named projection](connection.md#named-graph-projections) in one synchronous read transaction. The callback borrows a `&GraphView` directly from NeuG. You can run several algorithms on the same snapshot without copying the graph into a second data structure.

## Enable graph traversal

From your application's Cargo project, enable the `petgraph` feature and add the algorithm library:

```sh
cargo add neug --features petgraph
cargo add petgraph@0.8.3
```

The `petgraph` feature enables `graph-read` and implements petgraph 0.8 traversal traits for `&GraphView`. The application also needs a direct dependency on `petgraph` to import its algorithms. Cargo downloads the matching Lite SDK automatically; see [Rust SDK installation](index.md) for supported platforms and offline builds.

## Run BFS and Dijkstra

Save this as `src/main.rs` and run `cargo run` from your application in the same shell. The projection excludes negative costs because Dijkstra requires nonnegative weights. Breadth-first search reaches three places. The cheapest route from 10 to 30 goes through 20 and costs 8, compared with 12 for the direct road.

```rust
use neug::{Database, Result};
use petgraph::{
    algo::dijkstra,
    visit::{Bfs, EdgeRef},
};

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

    let ids = conn.query("MATCH (p:Place) WHERE p.id IN [10, 30] RETURN id(p) ORDER BY p.id")?;
    let start: i64 = ids.row(0)?.get(0)?;
    let goal: i64 = ids.row(1)?.get(0)?;
    let (visited, distances) = conn.read_graph("roads", Some("cost"), |graph| {
        let mut bfs = Bfs::new(graph, start);
        let mut visited = 0;
        while bfs.next(graph).is_some() {
            visited += 1;
        }
        Ok((visited, dijkstra(graph, start, None, |edge| *edge.weight())))
    })?;

    assert_eq!(visited, 3);
    assert_eq!(distances[&goal], 8.0);
    Ok(())
}
```

Use Cypher `id(p)` for traversal. The primary key `p.id` identifies a place in the application. NeuG's internal `i64` IDs include the node label and can be sparse.

## Iterate without petgraph

To use only NeuG's iterators, change the `neug` feature list to `["graph-read"]` and remove the `petgraph` dependency and imports. Choose `Outgoing` or `Incoming` from `neug::graph::Direction`.

| Method on `&GraphView` | Items |
| --- | --- |
| `try_nodes()?` | Visible node IDs, including isolated nodes such as place 40. |
| `try_neighbors(start, direction)?` | Neighbor IDs, with one entry per visible relationship. |
| `try_edges(start, direction)?` | `GraphEdge` values with `source`, `target`, `relationship_type` and `weight`. Incoming edges keep their original orientation. |

In the example above, replace the lines from `let goal` through the last assertion with this snippet. The first `?` checks that the cursor opened. Collecting into a `Result` also catches errors while advancing it.

```rust
use neug::graph::Direction::Outgoing;

let neighbors = conn.read_graph("roads", None, |graph| {
    graph
        .try_neighbors(start, Outgoing)?
        .collect::<Result<Vec<_>>>()
})?;
assert_eq!(neighbors.len(), 2);
```

## Read options and callback lifetime

- For a projection created with `project_graph_with`, supply the predicate values on each read using `conn.read_graph_with(name, weight, &params, callback)`.
- Pass `None` for unit weights or `Some("cost")` for a numeric property present on every projected relationship type. Edge weights are converted to `f64`. Reading a null weight fails.
- Use an idle connection with the GOpt planner and both adjacency directions available. Keep the view and cursors on the callback thread. Return owned values such as counts or distances. Finish the read before writing, then open a new read to see committed changes.
- A petgraph iterator stops on a native error. Check the enclosing read with `?` before using algorithm results.

## Repeated traversals

Within a callback, neighbor iterators can reuse complete adjacency rows borrowed from the same snapshot. Incoming and outgoing rows share an 8 MiB budget for the lookup table. Partial rows still use a cursor. A new callback starts with an empty table.

The [petgraph benchmarks](https://github.com/neug-ai/neug-rust/blob/0658ba3662b0e2791f170890d19701f55bd9983c/benches/README.md#local-results) compare warm traversals in one open read with prebuilt `Csr` and `DiGraph` graphs. For filtered inputs, NeuG applies the projection during traversal while the native graphs already contain only the selected nodes and edges.
