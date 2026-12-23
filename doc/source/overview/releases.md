# Release Notes

## NeuG v0.4.1

Released December 22, 2026 · [Installation](../installation/installation.mdx) · [Release assets](https://github.com/alibaba/neug/releases/tag/v0.4.1) · [All changes since v0.4.0](https://github.com/alibaba/neug/compare/v0.4.0...v0.4.1)

### Choosing an index

Two built-in [storage indexes](../storage_index/index.md) accelerate Cypher filters on node properties.

| If you need to find… | Use | Example |
| --- | --- | --- |
| A value, a range, or a string prefix | `RANGE` (adaptive radix tree) | `n.created >= $start` or `n.path STARTS WITH $prefix` |
| A literal substring or suffix | `TEXT` (Unicode n-grams) | `n.title CONTAINS '数据库'` or `n.path ENDS WITH '.pdf'` |

`RANGE` supports numbers, strings, dates, and datetimes. It computes prefix bounds at execution time and avoids materializing unnecessary candidates. Both indexes limit lookup work with `scan_threshold`. If a lookup exceeds its budget, NeuG scans the data and evaluates the original filter.

### Query behavior and imports

- Node scans evaluate simple comparisons and string predicates directly. **Check parameters before binding them.** On this optimized path, a `NULL` parameter can cause incorrect matches or an error. Some compound expressions still use general evaluation. See [WHERE](../cypher_manual/query_clauses/where_clause.md).
- A projected property can now be used in `WITH ... WHERE` with another condition joined by `AND EXISTS` or `AND NOT EXISTS`.
- Casting a `DATETIME` to [`DATE`](../cypher_manual/data_types.md) now keeps the UTC calendar day, including for times before 1970.
- Persistent `COPY` skips redundant edge compaction when the compressed sparse row (CSR) data needs no cleanup or sorting.
- After `fork()`, each child reseeds its UUID generator so concurrent readers avoid reusing the same runtime directory.

### SDKs and compatibility

- The [C API](../reference/c_api/index.md) adds configuration, explicit access modes, result metadata, formatting, and `PROFILE` metrics. Use the header and library from the same release.
- The standalone [Node.js](../reference/nodejs_api/index.md) and [Rust](../reference/rust_api/index.md) SDKs use the C API. The [Dart SDK](../reference/dart_api/index.md) packages NeuG Lite for Android and iOS and includes a Flutter example tested on both platforms.
- Run [`CALL DB_VERSION() RETURN *;`](../cypher_manual/schema_introspection.md) to check the engine version and the highest checkpoint format it can read.
- In [Java](../reference/java_api/session.md), `txn.getExpiresAt()` returns the server's suggested transaction deadline when available. The server decides when a transaction expires.

### Packaging and verification

This release fixes Windows path escaping, npm cache permissions, and SDK packaging on macOS and Windows. The release workflow checks standalone SDKs and published artifacts, supports recovery from partial Python wheel uploads, and reuses cached mobile builds. Build images now have their own version numbers.
