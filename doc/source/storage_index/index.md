# Storage Indexes

Storage indexes accelerate queries while remaining integrated with NeuG's
graph storage and transaction model. Index types are provided by the core
engine or by extensions, so this section describes the lifecycle and behavior
shared by every storage index.

## Supported Index Types

NeuG currently supports:

| Index type | Use case | Documentation |
| ---------- | -------- | ------------- |
| `HNSW` | Approximate nearest-neighbor search over vector properties | [Vector Search](../extensions/vector_search.md) |
| `FTS` | BM25-ranked full-text search over string properties | [Full-Text Search](../extensions/fts_search.md) |
| `RANGE` | Equality, membership, ranges, and literal string prefixes on one node property | [Range Indexes](#range-indexes) |

NeuG plans to support the following index type and capabilities in the future:

- Equality and range indexes over date properties, and index-backed ordered retrieval.
- A dedicated string index for suffix/substring lookup and richer prefix support ([#1295](https://github.com/alibaba/neug/issues/1295)).
- Composite indexes that index multiple properties together.
- Result reranking for reordering index candidates using additional scoring criteria.

The common index syntax and guarantees below also apply to index types added in
the future. See an index type's documentation for supported properties,
options, and query expressions.

## Create an Index

Use `CREATE INDEX` to build an index on a node property:

```cypher
CREATE INDEX <index_name> [IF NOT EXISTS]
ON <node_table>
USING <index_type> (<property>)
[WITH (
    <option> = <value>
    [, ...]
)];
```

- `index_name` uniquely identifies the index within the database.
- `IF NOT EXISTS` makes the statement succeed when that name already exists.
- `node_table` and `property` identify the indexed property.
- `index_type` selects the index implementation.
- `WITH` passes implementation-specific construction options.

Existing values are indexed when the index is created. Later inserts, updates,
and deletes maintain the index together with the underlying graph data.

## Range Indexes

`RANGE` is a built-in ART index for one numeric or string node property (`INT32`,
`INT64`, `UINT32`, `UINT64`, `FLOAT`, `DOUBLE`, or `STRING`). It takes no options.

```cypher
CREATE INDEX person_age IF NOT EXISTS ON Person USING RANGE (age);

MATCH (person:Person) WHERE person.age = 20 RETURN person;
MATCH (person:Person) WHERE person.age IN [20, 25, 30] RETURN person;
MATCH (person:Person) WHERE person.age >= 20 AND person.age < 30 RETURN person;

CREATE INDEX doc_uri ON Doc USING RANGE (uri);
MATCH (n:Doc) WHERE n.uri = '/path/sub1/sub2/file' RETURN n;
MATCH (n:Doc) WHERE n.uri >= '/path/a/' AND n.uri < '/path/b/' RETURN n;
MATCH (n:Doc) WHERE n.uri STARTS WITH '/path/a/' RETURN n;
```

For a single-label scan, NeuG prefers an indexed `=` or `IN` predicate over
inequalities. Otherwise, it combines inequalities on one indexed property into
a range. String comparisons are case-sensitive and literal. A non-empty literal
`STARTS WITH` prefix also uses this path: for example, `STARTS WITH 'abc'`
derives `uri >= 'abc' AND uri < 'abd'`. The original predicate remains a filter.
UTF-8 upper bounds advance the last Unicode scalar, carrying over U+10FFFF;
when no finite successor exists, only the lower bound is used.

Empty prefixes and dynamic prefix parameters retain scan plans. Parameter
values are not captured in cached range bounds. `ENDS WITH` and `CONTAINS`
remain ordinary filters; their index acceleration is future work in #1295.
They can also filter candidates selected by another supported indexed predicate.
Other predicates still filter the results.
`OR` expressions are not split into separate index searches, but can filter
results from a search chosen using another `AND` clause.

Range indexes are best suited to equality, `IN`, and highly selective range
queries. NeuG currently selects an eligible range index without estimating how
many rows will match, and there is no query-level switch to disable it. Queries
that match a large portion of the table can be slower than a full table scan.

Missing numeric properties use NeuG's default value of zero and are indexed as
zero. For example, `person.age = 0` also matches nodes created without an `age`
value.

Missing string properties use the empty string, so they match `uri = ''` and
`uri STARTS WITH ''`.

The C++ `RangeIndex::CandidateCount` API derives the exact visible candidate
cardinality using the same lookup and ID/visibility filtering as search. Callers
must supply the query snapshot's `vertex_set` to exclude invisible inserts.
It visits matching entries, including tombstones, rather than returning a
constant-time statistic. Divide the count by the visible table cardinality to
derive selectivity. Automatic cost-based selection remains tracked in
[#1291](https://github.com/alibaba/neug/issues/1291).

`tools/python_bind/benchmarks/string_range_index.py` compares full scans with
indexed equality, selective/broad URI ranges, literal prefixes, and filtered 16-dimensional
exact squared-L2 top-K retrieval. It also records build time, update cost, and
process RSS before/after creation (including allocator overhead). This measures
scalar candidate generation with exhaustive distance evaluation, not HNSW plan
selection.

## Drop an Index

Remove an index by its unique name:

```cypher
DROP INDEX <index_name> [IF EXISTS];
```

`IF EXISTS` makes the statement succeed when the named index does not exist.
An index is also removed when its indexed property or owning node table is
dropped.

## Inspect Indexes

Use the read-only `show_indexes` procedure to inspect index metadata, activation
state, and buffered data counts across all index types:

```cypher
// List all indexes.
CALL show_indexes() RETURN *;

// List all HNSW indexes.
CALL show_indexes('hnsw') RETURN *;

// Select an index by name.
CALL show_indexes(name := 'entity_embedding_hnsw') RETURN *;

// Select by both type and name.
CALL show_indexes(type := 'hnsw', name := 'entity_embedding_hnsw') RETURN *;
```

Both arguments are optional strings:

| Argument | Position | Meaning |
| --- | --- | --- |
| `type` | 1 | Index type, such as `'hnsw'` or `'fts'`; case-insensitive. |
| `name` | 2 | Exact index name. |

Named arguments use `:=`, not `=`. Arguments also support query parameters,
for example `CALL show_indexes($type, $name) RETURN *;`. Omitting both arguments
lists all indexes. Unmatched filters return no rows, and results are sorted by
index name.

Example output:

| name | type | label | property | options | state | buffered_count |
| --- | --- | --- | --- | --- | --- | ---: |
| entity_embedding_hnsw | hnsw | Entity | embedding | `{"metric":"cosine"}` | active | 6000 |
| entity_text_fts | fts | Entity | text | `{}` | active | 0 |

| Column | Meaning |
| --- | --- |
| `name` | Index name. |
| `type` | Index type. |
| `label` | Node table containing the indexed property. |
| `property` | Indexed property name; multiple properties are represented as a string such as `["title","body"]`. |
| `options` | Index options as a JSON string, with option values represented as strings. |
| `state` | `active` when the index implementation is loaded; `pending` when the index has not been activated because its provider extension is not loaded. |
| `buffered_count` | Number of data slots buffered in the index's LocalBuffer. The exact counting rules depend on the index implementation. Returns 0 for active indexes without a LocalBuffer and `NULL` for pending indexes. |

To inspect only the buffer size:

```cypher
CALL show_indexes() RETURN name, type, buffered_count;
```

## Optimize Indexes

Use `optimize_indexes` to explicitly perform maintenance on selected indexes.
Each index type implements its own maintenance logic, such as merging buffered
data into its main index structure. The procedure is available to all index
types.

For example, HNSW merges LocalBuffer data into its graph. That data is already
searchable before optimization, so applications do not need to change their
queries.

The procedure accepts the same optional string arguments, `type` and `name`,
as `show_indexes`, with the same positional order and support for named and
query parameters:

```cypher
// Optimize one HNSW index.
CALL optimize_indexes(type := 'hnsw', name := 'entity_embedding_hnsw');

// Equivalent positional arguments.
CALL optimize_indexes('hnsw', 'entity_embedding_hnsw');

// Select by name without specifying a type.
CALL optimize_indexes(name := 'entity_embedding_hnsw');

// Optimize all HNSW indexes.
CALL optimize_indexes('hnsw');
```

Omitting both arguments selects all indexes. Each index uses its own maintenance
implementation; an index with no maintenance work returns zero counts. A type with
no matching indexes returns no rows. An explicitly specified unknown name or
a name/type mismatch is an error. If any selected index is pending, the call
fails before optimizing any index. Load its provider extension first, or select
only active indexes.

The call waits for maintenance to finish and returns one row per selected index,
sorted by index name. Example output (counts and duration are illustrative):

| type | index_name | indexed_count | skipped_count | duration_ms |
| --- | --- | ---: | ---: | ---: |
| hnsw | entity_embedding_hnsw | 5800 | 200 | 1250.0 |

| Column | Meaning |
| --- | --- |
| `type` | Index type. |
| `index_name` | Index name. |
| `indexed_count` | Number of entries incorporated into the index by this call, as reported by its maintenance implementation. |
| `skipped_count` | Number of entries skipped during maintenance. Reasons depend on the index implementation; HNSW skips deleted or replaced entries, allocation gaps, and entries already added during an earlier attempt. |
| `duration_ms` | Time spent optimizing this index, in milliseconds. |

Optimization uses a write transaction. All selected indexes publish their
maintenance changes together; a failure aborts the operation rather than
returning partial success. Inside an explicit write transaction, changes become
committed when that transaction commits. Read-only transactions can inspect
indexes but cannot optimize them.

See [Local Buffer guidance](../extensions/vector_search.md#when-and-how-to-optimize)
for advice on when to optimize HNSW indexes.

## Index-Accelerated Queries

Index use is integrated into normal Cypher queries. Write the query using
`MATCH`, filtering or ordering expressions, and `LIMIT` as appropriate for the
index type. When an eligible active index exists, the optimizer rewrites the
matching scan or top-K operation into an index scan. The query does not need a
separate index-search procedure.

Eligibility is index-specific. HNSW recognizes supported vector distance
expressions in `ORDER BY`; see [Vector Similarity
Search](../extensions/vector_search.md#vector-similarity-search). FTS recognizes `bm25`
expressions; see [Full-Text Search](../extensions/fts_search.md#full-text-search).

## Transactions

Index lifecycle operations and index data changes participate in the same
transaction as graph changes:

- `CREATE INDEX` and `DROP INDEX` become visible atomically at commit.
- Inserts, updates, and deletes change graph properties and corresponding index
  entries atomically.
- Aborted transactions publish neither the graph changes nor their index
  changes.

Readers therefore cannot observe committed graph data with stale index data,
or an index lifecycle change without its associated transaction. For the
general ACID and isolation model, see [Transaction
Management](../transaction/transaction.mdx).

### Concurrent Inserts with Indexes

In Service mode, multiple sessions can concurrently create nodes in tables
with HNSW or FTS indexes. Set `access_mode="insert"` for queries that only
append new data. NeuG maintains the indexes automatically, and committed
data is available to subsequent searches.

Use a separate `Session` for each writer and distinct primary keys. For
example, given an `Entity(id INT64 PRIMARY KEY, embedding FLOAT[3])` table with
an active HNSW index on `embedding`, the following uses four concurrent writers:

```python
from concurrent.futures import ThreadPoolExecutor
from neug import Session

def append_vectors(worker_id):
    session = Session.open("http://localhost:10000")
    try:
        for i in range(100):
            session.execute(
                "CREATE (:Entity {id: $id, "
                "embedding: CAST($embedding, 'FLOAT[3]')})",
                parameters={
                    "id": worker_id * 100 + i,
                    "embedding": [float(worker_id), float(i), 1.0],
                },
                access_mode="insert",
            )
    finally:
        session.close()

with ThreadPoolExecutor(max_workers=4) as pool:
    list(pool.map(append_vectors, range(4)))
```

The example assumes IDs 0–399 are unused. Each `CREATE` commits independently;
no explicit transaction is needed. The same session pattern applies to
inserting text properties into a table with an FTS index.

## Persistence and Recovery

Index metadata and data are stored with the database checkpoint. Committed
index lifecycle and maintenance operations are also recorded in the
write-ahead log (WAL). When a database is reopened, NeuG restores the checkpoint
and replays later WAL records, so committed indexes recover with the graph.

For an extension-backed index, recovery can initially expose the index as
`pending` because extensions and functions have the same lifetime as their
database. Load the provider extension in the reopened database to activate the
restored index; see [Extensions](../extensions/index.md).
