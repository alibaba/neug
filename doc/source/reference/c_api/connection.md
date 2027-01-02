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

## Traverse a projected graph

Create a named projection with Cypher, for example
`CALL project_graph('social', ['Person'], {'[Person,KNOWS,Person]':''})`.
On an idle connection, `neug_connection_read_graph` binds this projection and
runs a synchronous callback in a single read transaction. The callback can
visit vertices and follow edges without exporting the graph. The GOpt planner
and both CSR directions are required. A projected relationship missing
either direction returns `NEUG_ERROR_NOT_SUPPORTED` before the callback.
Supply predicate parameters as a JSON object on each read, using the same
parameter names as in the projection.

This example counts outgoing edges for a projected node. Pass the internal
ID returned by Cypher `id(n)` or by `neug_graph_nodes_next`. The application's
primary key can differ from this ID.

```c
#include "neug/c/neug.h"

struct degree {
    int64_t node;
    size_t count;
};

static neug_status count_edges(const neug_graph_view *graph, void *data,
                               neug_error **error) {
    struct degree *d = data;
    neug_edge_cursor edges;
    neug_status status = neug_graph_edges(graph, d->node, NEUG_OUTGOING,
                                          &edges, error);
    while (status == NEUG_OK) {
        neug_neighbor_span span;
        status = neug_graph_neighbors_next_span(&edges, &span, error);
        if (status != NEUG_OK || span.count == 0)
            break;
        d->count += span.count;
    }
    return status;
}

neug_status out_degree(neug_connection *conn, struct degree *d,
                       neug_error **error) {
    neug_string_view name = {"social", sizeof("social") - 1};
    neug_string_view empty = {NULL, 0};
    d->count = 0;
    return neug_connection_read_graph(conn, name, empty, empty,
                                      count_edges, d, error);
}
```

- Initialize a `neug_node_cursor` with `neug_graph_nodes`. Call
  `neug_graph_nodes_next` until `has_value` is zero. This includes isolated
  vertices. For bulk reads, `neug_graph_nodes_next_range` returns consecutive
  visible IDs starting at `first` with length `count`. A zero count ends the
  scan. Ranges stop at label boundaries and visibility gaps. Filtered nodes
  are returned one at a time to preserve lazy predicate evaluation. Both
  functions advance the same cursor and can be interleaved.
- Start a `neug_edge_cursor` with `neug_graph_edges` and either `NEUG_OUTGOING`
  or `NEUG_INCOMING`. Use `neug_graph_edges_next` for individual edges in their
  stored orientation. Parallel edges are distinct. An empty weight property
  gives weight 1.0. A named weight must be numeric on every projected
  relationship type. Missing or nonnumeric properties cause
  `NEUG_ERROR_TYPE` before the callback. A NULL weight returns the same
  error when reading that edge. Weights are converted to `double`, which
  can round large integers.
- To read a whole row in one call when possible, use `neug_graph_open_row`
  with a span, cursor and completion flag. On success with `complete == 1`,
  ignore the cursor and use the returned span. You can reuse the complete
  span, even an empty one, for that node and direction until the callback
  returns. A potentially volatile root predicate always takes the cursor path.
  With `complete == 0`, the span is empty. Read from the start of the cursor
  using any of the edge or neighbor functions. The complete path checks
  visibility through the same snapshot as the cursor and requires a single
  contiguous run with a constant or inline weight.
- For zero-copy neighbor access, `neug_graph_neighbors_next_span` advances the
  same cursor over a contiguous run of visible entries. It skips weight
  decoding. For each `i < span.count`, use
  `uint32_t local; memcpy(&local, span.data + i * span.stride, sizeof local);`
  from `<string.h>`. The neighbor ID is `(int64_t)(span.id_prefix | local)`.
  Only these four bytes per entry are readable. Continue until the count is
  zero, since filters and gaps can split a row into multiple spans.
- On SDKs that provide `neug_graph_open_neighbor_window`, you can read
  several disjoint runs from a filtered row at once. Decode `window.first`
  like a neighbor span. Then, for each set bit `i` of `window.tail_mask`
  in ascending order, use the same ID formula at position
  `window.first.count + i`. Skip all other positions. For example, if the
  matching positions are 0, 2, 3 and 6, the first span can contain position
  0 and the mask can have bits 1, 2 and 5 set.
  After consuming the window, call `neug_graph_neighbors_next_window` only
  for `NEUG_WINDOW_MORE`. Opening can yield an empty first window while
  leaving a live cursor. A final window can contain data. Only
  `NEUG_WINDOW_COMPLETE_ROW` allows reusing the first span for this row
  during the callback. Older SDKs can continue using the span API.
- For weighted traversal, pass a `neug_edge_span` to
  `neug_graph_edges_next_span` on the same cursor. Read `span.neighbors`
  as above. A zero count ends the row. Each run has one
  `span.relationship_type`. If `span.weights` is non-null, use `memcpy` at
  `span.weights + i * span.neighbors.stride` with the native numeric type
  indicated by `span.weight_type`. For example, use `int64_t` for
  `NEUG_TYPE_INT64`. Otherwise use `span.constant_weight` for the entire
  run. This covers unit weights and single entries whose weights come
  from separate property columns. No property column index is exposed.

Within a single callback NeuG can reuse predicate results for the same
projection and parameters. Node enumeration, row validation and neighbor
traversal share the same per-label mask of stable vertex predicate results.
Both matches and rejections are recorded on demand after visibility checks.
An edge predicate gets its own cache when a row is scanned again in the
same direction. When both the edge predicate and the opposite vertex
predicate are stable, a single bit records whether both passed. A vertex
predicate alone needs no edge cache. Each traversal still checks edge
visibility and endpoint validity against the read snapshot.
The graph view budgets up to 8 MiB for bitmap data plus indexing overhead.
After the budget is exhausted, uncached records use ordinary predicate
evaluation. Unfiltered traversals need no masks. A new graph read always
starts with fresh predicate state. No adjacency lists are copied.

All views, cursors and spans expire on return from the callback. Use them
only on the calling thread. Return a failing traversal's status with its
error, or return a nonzero status to stop early. Never unwind or jump across
the callback boundary. NeuG releases the read on success and on failure.

The callback cannot reuse or destroy its connection. As with `neug_query`,
the caller must keep the database open until `neug_connection_read_graph`
returns. This applies to the callback and all other threads.
The usual [connection limits](database.md) apply.
A read-write embedded database allows one connection. A long traversal
keeps its snapshot alive and can delay memory reclamation. Start a fresh
read to observe subsequent commits.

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
