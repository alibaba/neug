# Developing Extensions

NeuG can build extensions that live **outside** the NeuG source tree. This is the recommended layout when NeuG is a git submodule (or sibling checkout) of your extension repository.

## Layout

```text
my-extension/
  neug/                      # NeuG submodule or sibling
  extension_config.cmake     # registers this repo with NeuG
  CMakeLists.txt             # extension build rules
  src/
  include/
```

## Register the extension

Create `extension_config.cmake` at the root of your extension repo:

```cmake
neug_extension_load(my_ext
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
)
```

`neug_extension_load` records the extension name and source directory so NeuG's build can `add_subdirectory` it.

## Configure and build

Open **NeuG** as the CMake project (not the extension repo root), and pass:

- `BUILD_EXTENSIONS` — semicolon-separated names to build (`my_ext`, and optionally builtins such as `parquet`)
- `NEUG_EXTENSION_CONFIGS` — path(s) to `extension_config.cmake` files

Relative entries in `NEUG_EXTENSION_CONFIGS` are resolved from the NeuG source tree root (`CMAKE_SOURCE_DIR`).

```sh
cmake -S my-extension/neug -B my-extension/build/release \
  -DBUILD_EXTENSIONS=my_ext \
  -DNEUG_EXTENSION_CONFIGS=/absolute/path/to/my-extension/extension_config.cmake

cmake --build my-extension/build/release --target neug_my_ext_extension -j$(nproc)
```

Built-in extensions under `neug/extension/` (`parquet`, `pattern_matching`, `gds`, `httpfs`) do not need `NEUG_EXTENSION_CONFIGS`; list them in `BUILD_EXTENSIONS` only.

If `BUILD_EXTENSIONS` names an extension that is neither built-in nor registered via `neug_extension_load`, configure fails with a clear error.

## Artifacts and LOAD

The shared library is written to:

```text
<build>/extension/<name>/lib<name>-abi2.neug_extension
```

At runtime, name-based `LOAD <name>` resolves under `$NEUG_EXTENSION_HOME_PYENV/extension/<name>/`. Point that home at your NeuG build directory (or copy/symlink the artifact into the directory used by your installed NeuG), then:

```cypher
LOAD my_ext;
```

The root `NEUG_EXTENSION_ABI` file defines the native extension ABI. The CMake
helper adds the current tag (`-abi2`) to the filename. Keep this tag when
packaging the library. Linux repositories may additionally use
`lib<name>-cxx11abi-abi2.neug_extension` for the libstdc++ C++11 variant.
Both variants install locally under the normal ABI-tagged name.

Rebuild older extensions against the matching NeuG runtime. Changing a
filename cannot update a library's registration behavior. If your extension
called `ExtensionAPI::getLoadedExtensions()`, switch to
`ExtensionAPI::getLoadedExtensionsSnapshot()` and rebuild. The new function
returns a copy of the current database's entries. It uses a distinct symbol so
an older binary expecting a reference cannot bind to the new implementation.

Register functions and index factories in `Init` for each database. Both
Cypher `LOAD` and C++ `db.extension_manager().LoadExtension(...)` run the
initializer in the owning database's scope. If a worker needs to look up a
function, capture the calling database's metadata and establish an
`ExtensionScope` on that worker. Join the worker before the database can close.

In [lite builds](dev_guide.md#lite-builds), `INSTALL`, `LOAD`, and `UNINSTALL` return `ERR_NOT_SUPPORTED`.

## Database and compilation lifetimes

Each successful `NeugDB::Open()` creates one `MetadataManager` for the
database's function, type and rule registries, extension registrations,
module factories, memory manager and file systems. `PrepareForServing()`
keeps these registrations. After `Close()`, reopening starts with fresh
registries and follows `auto_load_extension`. A retained `GetPlanner()`
handle keeps its original registries alive. It does not pin a graph.

For example, a reader may pin a graph where `person.name` exists before
another transaction renames it to `username`. When the reader compiles
`RETURN n.name AS display_name`, its catalog still resolves `name`.
The alias belongs to that query. The next reader sees `username`.
Both readers can use the same registered functions.

### Updating C++ integrations

Rebuild C++ applications and native extensions with matching headers and
libraries. The layouts of `NeugDB`, `MetadataManager` and the planner have
changed. The C and Rust APIs are unchanged. This development change keeps
the current extension filename. Rebuild local extensions compiled against
earlier development snapshots before loading them into this build.

- For a scoped lookup, keep `auto scope = db.extension_manager().EnterScope();`
  alive for the duration of the lookup. It restores the previous database on
  exit. This replaces `IGraphPlanner::metadata()`.
- Obtain `GraphStats` from the pinned transaction with `txn.statistic()`.
  Construct a new value for each view. The default constructor and
  `UpdateView()` have been removed. Pass it to `compilePlan(query, stats)`
  or `compileProjectedGraph(name, stats, validateEdge)`. The latter returns
  `result<physical::Subgraph>`. Keep the transaction alive through compilation.
  The schema, projected graph definition, statistics and planning generation
  all come from that view.
- The planner constructs a `CompilationContext` with a local catalog view.
  `ClientContext` borrows it. Use `getCatalog()` for binding and
  `getGraphStats()` for statistics. The latter now returns a const reference.
  Do not retain either after compilation. A cached Cypher plan can execute
  after both contexts have been destroyed.
