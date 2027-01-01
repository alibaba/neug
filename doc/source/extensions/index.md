# Overview

The Extension framework in database systems is a mechanism that allows dynamically adding new functionality without modifying the core engine code. NeuG also provides an Extension framework that enables external users to flexibly load new features, with the following key advantages:

- **Core engine remains lean**: Provides essential functionality for query parsing, optimization, and execution
- **New features developed as plugins**: Offers rich external extension capabilities, such as external data import, graph algorithm analysis, etc.
- **Reduced maintenance complexity**: Avoids core code bloat, improving readability and stability

## Available Extensions

The following extensions are currently supported or planned to be supported in NeuG:

| Category        | Extension                        | Description                                                               |
| --------------- | -------------------------------- | ------------------------------------------------------------------------- |
| Data Source     | [PARQUET](load_parquet.md)          | Import and export data in Parquet format                                  |
| File System     | [HTTP/HTTPS/S3/OSS](load_httpfs.md) | Provide data sources over HTTP, HTTPS, S3, and OSS                         |
| Graph Algorithm | [GDS](load_gds.md)                  | Graph Data Science algorithms (PageRank, BFS, SSSP, WCC, LCC, K-Core, Label Propagation, Louvain, Leiden) |
| Graph Query     | [Pattern Match](pattern_match.md)    | Subgraph pattern matching with exact DAF matching and sampled FaSTest matching |
| Vector Search   | [Vector Search](vector_search.md)    | Vector distance functions and HNSW-based approximate nearest neighbor search |
| Search          | [Full-Text Search](fts_search.md)    | BM25-ranked full-text search over string properties with SQLite FTS5 indexes |

To author a custom extension outside the NeuG tree (NeuG as submodule), see [Developing Extensions](../development/develop_extension.md).

## Using Extensions

The following sections detail how to install and use the extensions listed above.

### Install Extension

The `INSTALL` command downloads official extensions from the NeuG Official Repository to your local machine. NeuG automatically downloads the appropriate platform-specific dynamic library based on your current operating system.

Regarding the local download path, please note the following:

The runtime stores each library at
`<home>/extension/v<NeuG version>/<name>/lib<name>.neug_extension`.
Python uses its installation directory as the default home. To share one
home across installations, set `NEUG_EXTENSION_HOME_PYENV` before starting
the process. Give it the base directory and let NeuG append the version
and extension name.

NeuG automatically performs checksum verification on downloaded content to detect issues caused by network interruptions that might make extensions unusable. If the checksum verification fails, the downloaded file will be automatically removed and an error will be returned.

```cypher
INSTALL <extension_name>;
```

Example: Download PARQUET Extension

```cypher
INSTALL PARQUET;
```

### Upgrading installed extensions

Reinstall extensions when you upgrade NeuG. For example, to use full-text
search after upgrading, run the following commands in the new runtime.

```cypher
INSTALL fts;
LOAD fts;
```

Two NeuG versions can share one home. For example, each of these runtimes
uses its own copy of FTS.

```text
<home>/extension/v0.4.2/fts/libfts.neug_extension
<home>/extension/v0.5.0/fts/libfts.neug_extension
```

`LOAD` and automatic discovery only inspect the current version. They skip
older flat directories and files with numeric ABI tags. If the library is
missing, automatic discovery lets the database open and explicit `LOAD`
reports the missing file. Reinstall or rebuild the library for this runtime.
Moving or renaming an older binary can cause a loading or execution failure.

### Load Extension

Each open database has its own functions and index factories. If two databases use
the same extension, load it in both. When reopening a database, set
`auto_load_extension=True` to discover installed extensions before recovery.
Otherwise, indexes that require an unloaded extension stay pending until you run
`LOAD` in that database.

```cypher
LOAD <extension_name>;
```

Example: Load PARQUET Extension

```cypher
LOAD PARQUET;
```

Other connections can use the new functions once `LOAD` succeeds. If
initialization or index activation fails, fix the cause and retry `LOAD`
on the same database. The failed attempt leaves pending indexes pending
and discards new registrations.

The first successful load invalidates cached Cypher and projected graph
plans so subsequent requests can use the new optimizer rules. Repeating
`LOAD` for an already loaded extension skips initialization.

### List Extensions

Use the `CALL` command to view currently loaded extensions. This command outputs the extension name and description.

```cypher
CALL SHOW_LOADED_EXTENSIONS() RETURN *;
```

Example output:

| Extension Name | Description                                            |
| -------------- | ------------------------------------------------------ |
| PARQUET        | Provides functions to read and write PARQUET files.    |

### Uninstall Extensions

The `UNINSTALL` command removes the library for the running NeuG version. It leaves other versions and legacy installations untouched.

```cypher
UNINSTALL <extension_name>;
```

Example: Uninstall PARQUET Extension

```cypher
UNINSTALL PARQUET;
```

## Extension Lifecycle

The typical lifecycle of an extension follows these steps:

1. **Install**: Download the extension from the official repository to your local system
2. **Load**: Load the extension into your current database to make it available for use
3. **Use**: Execute queries that utilize the extension's functionality
4. **Uninstall**: Remove the extension files from your local system when no longer needed
