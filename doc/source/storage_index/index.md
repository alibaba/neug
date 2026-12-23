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
| `RANGE` | Equality, membership, ranges, and string prefixes on one node property | [Range Indexes](#range-indexes) |
| `TEXT` | Literal substring, suffix, prefix, equality, and membership searches on one string property | [Text Indexes](#text-indexes) |

See an index type's documentation for supported properties, options, and query
expressions.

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

`RANGE` is a built-in ART index for one numeric, string, or date/time node
property (`INT32`, `INT64`, `UINT32`, `UINT64`, `FLOAT`, `DOUBLE`, `STRING`,
`DATE`, or `DATETIME`). `TIMESTAMP` and `TIMESTAMP_MS` are aliases for
`DATETIME`, with millisecond precision. The optional `scan_threshold` sets the
maximum candidate row count before execution falls back to the normal full
scan (default: 10000).

```cypher
CREATE INDEX person_age IF NOT EXISTS ON Person USING RANGE (age);
// Or configure the candidate budget when creating the index:
CREATE INDEX person_age_limited ON Person USING RANGE (age) WITH (scan_threshold = 1000);

MATCH (person:Person) WHERE person.age = 20 RETURN person;
MATCH (person:Person) WHERE person.age IN [20, 25, 30] RETURN person;
MATCH (person:Person) WHERE person.age >= 20 AND person.age < 30 RETURN person;

CREATE INDEX doc_uri ON Doc USING RANGE (uri);
MATCH (n:Doc) WHERE n.uri = '/path/sub1/sub2/file' RETURN n;
MATCH (n:Doc) WHERE n.uri >= '/path/a/' AND n.uri < '/path/b/' RETURN n;
MATCH (n:Doc) WHERE n.uri STARTS WITH '/path/a/' RETURN n;

CREATE INDEX event_time ON Event USING RANGE (at);
MATCH (e:Event) WHERE e.at >= DATETIME('2024-01-01 00:00:00')
  AND e.at < DATETIME('2024-02-01 00:00:00') RETURN e;
```

For a single-label scan, NeuG prefers an indexed `=` or `IN` predicate over
inequalities. Otherwise, it combines inequalities on one indexed property into
a range. String comparisons are case-sensitive and literal. NeuG computes
prefix bounds at execution time for both literals and parameters such as
`STARTS WITH $prefix`. For example, `uri STARTS WITH 'abc'` uses
`uri >= 'abc' AND uri < 'abd'` and retains the original predicate as a filter.
Empty prefixes and candidate sets exceeding `scan_threshold` fall back to a
scan. A RANGE lookup with a NULL prefix matches no rows. Avoid binding a
NULL prefix because [node scans](../cypher_manual/query_clauses/where_clause.md)
have a known limitation with NULL parameters in v0.4.1.
For `ENDS WITH` and `CONTAINS`, add a
[TEXT index](#text-indexes). With RANGE alone, these predicates can still
filter candidates selected by another indexed predicate.
`OR` expressions are not split into separate index searches, but can filter
results from a search chosen using another `AND` clause.

Range indexes are best suited to equality, `IN`, and highly selective range
queries. Execution stops ART traversal after at most `scan_threshold + 1`
candidates and discards partial results before running the original scan with
the full predicate. Exactly `scan_threshold` candidates can still use the index.
The budget applies to equality and ranges, and is shared across distinct `IN`
keys. Candidates are counted before visibility and residual filtering, so stale
index entries can cause an earlier, conservative fallback. A threshold of `0`
forces a full scan for nonempty searches. It is an unsigned integer row count
smaller than `SIZE_MAX`, persisted with the index; drop and recreate the index
to change it. A fallback still pays for the bounded index probe; this is a
candidate budget rather than a cost estimate.

Missing numeric properties use NeuG's default value of zero and are indexed as
zero. For example, `person.age = 0` also matches nodes created without an `age`
value.

Missing string properties use the empty string, so they match `uri = ''` and
`uri STARTS WITH ''`.

## Text Indexes

Use the built-in `TEXT` index for case-sensitive, literal matches within a
single `STRING` or `VARCHAR` node property. It works with ordinary Cypher
predicates and requires no extension. For word queries and BM25 relevance
ranking, see [Full-Text Search](../extensions/fts_search.md).

### Search a string property

The following example finds pages by part of their path.

```cypher
CREATE NODE TABLE Page(id INT64, path STRING, PRIMARY KEY(id));
CREATE (:Page {id: 1, path: '/docs/abcd.pdf'}),
       (:Page {id: 2, path: '/docs/abcXbcd.pdf'}),
       (:Page {id: 3, path: '/docs/图数据库.html'});
CREATE INDEX page_text ON Page USING TEXT (path);

MATCH (p:Page) WHERE p.path CONTAINS 'abcd' RETURN p.id;
MATCH (p:Page) WHERE p.path ENDS WITH '.pdf' RETURN p.id ORDER BY p.id;
MATCH (p:Page) WHERE p.path CONTAINS '图数据库' RETURN p.id;
```

The queries return `1`, then `1` and `2`, then `3`. With the default
three-character tokens, both PDF paths contain `abc` and `bcd`. NeuG
checks the original property and excludes page 2 from the first result
because the extra `X` breaks the substring `abcd`.

### Configure token length and scan fallback

Both options are optional. To support two-character patterns in the example,
recreate the TEXT index with a smaller token length.

```cypher
DROP INDEX page_text;
CREATE INDEX page_text ON Page USING TEXT (path)
WITH (ngram_size = 2, scan_threshold = 10000);
MATCH (p:Page) WHERE p.path CONTAINS '数据' RETURN p.id;
CALL show_indexes('text') RETURN *;
```

- `ngram_size` defaults to `3` and must be a positive integer. NeuG counts
  Unicode code points. For example, `数据` has two code points and six UTF-8
  bytes. The query returns page 3 with either setting. The default requires
  a scan for this pattern, while `ngram_size = 2` permits a TEXT lookup.
- `scan_threshold` defaults to `10000`. It limits the number of posting IDs
  read across all tokens and distinct `IN` values in one lookup. The same
  node can count more than once across tokens. If the lookup exceeds the
  budget, NeuG discards partial results and scans with the original predicate.

For `STARTS WITH`, `ENDS WITH`, and `CONTAINS`, patterns shorter than
`ngram_size` require a scan unless RANGE can handle a nonempty prefix.
An empty pattern matches every non-NULL string. Equality and `IN` can still
use TEXT for short values because the index stores those values whole.

NeuG checks the bound pattern on each execution, including for parameters
such as `p.path CONTAINS $keyword`. A plan showing `TextIndexScanOpr` can
therefore fall back to a scan at runtime.

## Index Priority

Multiple indexes on the same property can accelerate the same predicate.
When more than one index is eligible, NeuG uses a fixed priority order to
prefer the index that is typically more efficient for that predicate.

For example, both `RANGE` and `TEXT` can accelerate `=`, `IN`, and
`STARTS WITH` on a string property. NeuG prefers `RANGE` for all three
because it can look up exact values or scan a prefix range directly,
avoiding the work of intersecting n-gram postings. For `ENDS WITH` and
`CONTAINS`, NeuG uses `TEXT` when eligible.

The table shows the default choice for a single predicate on one node label.

| Predicate | TEXT only | RANGE only | Both |
| --- | --- | --- | --- |
| `=`, `IN` | TEXT | RANGE | RANGE |
| `STARTS WITH` | TEXT | RANGE | RANGE |
| `ENDS WITH`, `CONTAINS` | TEXT | Scan | TEXT |
| `<`, `<=`, `>`, `>=` | Scan | RANGE | RANGE |

For example, create both indexes on `Asset.path`. The first three queries
use RANGE. The last two use TEXT.

```cypher
CREATE NODE TABLE Asset(id INT64, path STRING, PRIMARY KEY(id));
CREATE (:Asset {id: 1, path: '/docs/guide.pdf'}),
       (:Asset {id: 2, path: '/images/guide.png'});
CREATE INDEX asset_range ON Asset USING RANGE (path);
CREATE INDEX asset_text ON Asset USING TEXT (path);

MATCH (a:Asset) WHERE a.path = '/docs/guide.pdf' RETURN a.id;
MATCH (a:Asset) WHERE a.path IN ['/docs/guide.pdf', '/images/guide.png'] RETURN a.id;
MATCH (a:Asset) WHERE a.path STARTS WITH '/docs/' RETURN a.id;
MATCH (a:Asset) WHERE a.path ENDS WITH '.pdf' RETURN a.id;
MATCH (a:Asset) WHERE a.path CONTAINS 'guide' RETURN a.id;
```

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

[RANGE](#range-indexes) and [TEXT](#text-indexes) accelerate supported
`WHERE` predicates. [HNSW](../extensions/vector_search.md#vector-similarity-search)
recognizes vector distance expressions in `ORDER BY`. For ranked text
search with `bm25`, see [Full-Text Search](../extensions/fts_search.md).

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
