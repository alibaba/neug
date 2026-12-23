# Introduction

**NeuG** is a high-performance, graph-native transactional database that runs embedded in your application or behind a service. It provides durable storage, explicit transactions, Cypher-native querying, and in-place graph analytics.

NeuG lets you traverse relationships, filter properties, find similar vectors, and rank text matches in the same graph. See the [release notes](releases.md) for recent changes or visit the [NeuG repository](https://github.com/alibaba/neug) for community support.

## Key Capabilities

- **Graph-native data management** — Store entities, relationships, and properties with durable storage, explicit transactions, checkpoints, and write-ahead logging.
- **Unified retrieval** — Combine graph traversal with indexed property filters, vector similarity search, and full-text ranking.
- **Cypher query and graph analytics** — Traverse and filter with Cypher, then run algorithms such as PageRank, Leiden, and shortest path without exporting the graph to another system.
- **Embedded or service deployment** — Run NeuG in-process for low-overhead local workflows, or expose the same database as a service for concurrent applications. See the [dual-mode benchmark](../../tutorials/benchmark-neug-dual-mode) for reproducible results.
- **Extensible and interoperable** — Add capabilities through extensions and exchange data through formats and systems such as Apache Arrow, Parquet, S3, and OSS.

## One Dataset, Indexed in Multiple Ways

NeuG provides complementary access paths over one graph:

| | What is indexed | What it enables |
|---|---|---|
| **Structure** | Entities, relationships, and topology | Cypher traversal, pattern matching, and structural analysis with algorithms such as PageRank, Leiden, shortest paths, and community detection |
| **Ranges** | Numeric, string, and temporal node properties | `RANGE` accelerates equality, membership, ordered comparisons, and string prefix searches |
| **Literal text** | String node properties | `TEXT` accelerates substring, suffix, and prefix matching with Unicode n-grams |
| **Semantics** | Dense vector properties | HNSW-based similarity retrieval using cosine, L2, or inner-product distance |
| **Keywords** | Natural-language text | Full-text retrieval with BM25 ranking, phrase queries, prefix queries, and Boolean operators |

NeuG stores graph structure directly. The built-in RANGE and TEXT indexes and the HNSW and FTS extensions share the same [storage index lifecycle](../storage_index/index.md).

Inserts, updates, and deletes maintain properties and their indexes atomically. Checkpoints and the write-ahead log recover committed changes together with the graph.

> **Roadmap** — NeuG's unified indexing layer will continue to support more data types and access patterns, all over the same transactional data.

## Quick Example

The following example indexes the same `Runbook` data by semantics and keywords, while keeping its graph structure directly queryable:

```cypher
LOAD vector_search;
LOAD fts;

CREATE INDEX runbook_vec ON Runbook
USING HNSW (embedding) WITH (metric = 'l2');

CREATE INDEX runbook_text ON Runbook
USING FTS (content);

// Structure: follow relationships
MATCH (:Service {name: 'PaymentService'})-[:HAS_RUNBOOK]->(r:Runbook)
RETURN r.title;

// Semantics: find similar meaning
MATCH (r:Runbook)
RETURN r.title,
       vector_distance_l2(r.embedding, [0.1, 0.2, 0.3, 0.4]) AS distance
ORDER BY distance ASC LIMIT 5;

// Keywords: rank exact terms
MATCH (r:Runbook)
RETURN r.title, bm25(r.content, 'retry timeout') AS score
ORDER BY score ASC LIMIT 5;
```

See [Vector Search](../../extensions/vector_search) and [Full-Text Search](../../extensions/fts_search) for setup, index options, and complete examples.

## Start Exploring

- **[Installation](../../installation/installation)** — Set up NeuG for Python, Node.js, Rust, C, C++, Java, or Flutter
- **[Getting Started](../../getting_started/getting_started)** — Create a database and run your first queries
- **[Vector Search](../../extensions/vector_search)** — Store vectors and build HNSW indexes
- **[Full-Text Search](../../extensions/fts_search)** — Build full-text indexes and run BM25-ranked queries
- **[Graph Algorithms](../../extensions/load_gds)** — Project a graph and run graph algorithms
- **[Transaction Management](../../transaction/transaction)** — Understand NeuG's transaction and isolation model
