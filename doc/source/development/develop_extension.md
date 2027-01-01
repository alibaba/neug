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
<build>/extension/v<NeuG version>/<name>/lib<name>.neug_extension
```

At runtime, name-based `LOAD <name>` resolves under `$NEUG_EXTENSION_HOME_PYENV/extension/v<NeuG version>/<name>/`. Point that home at your NeuG build directory (or copy/symlink the artifact into the directory used by your installed NeuG), then:

```cypher
LOAD my_ext;
```

CMake derives `NEUG_EXTENSION_DIR` from the complete `NEUG_VERSION` string.
Build each plugin with the same headers and libraries as the core. The
loader checks the directory before opening the library. It never searches
older or unversioned directories. Development builds can share a version,
so rebuild extensions when switching revisions or use separate build homes.

Publish the binary and its checksum under
`v<version>/<platform>/extension/<name>/` in the extension repository.
This path avoids collisions with older untagged packages. Linux repositories
may also contain `lib<name>-cxx11abi.neug_extension` for the libstdc++ C++11
variant. Both variants install locally as `lib<name>.neug_extension`.

When porting an older plugin, replace `ExtensionAPI::getLoadedExtensions()`
with `ExtensionAPI::getLoadedExtensionsSnapshot()`. The latter returns a
copy of the current database's entries.

Register functions, optimizer rules, file systems and index factories in
`Init` for each database. Cypher `LOAD` and the C++ call
`db.extension_manager().LoadExtension(...)` give the initializer a temporary
registration scope. It can look up its own additions.

Cypher `LOAD` waits for graph write access before locking the extension
manager. In embedded mode, existing readers finish before `Init` starts.
In service mode, readers can keep using published registrations during
initialization. Pending index activation must commit before the new
registrations become visible.

A failed load discards the additions. The extension is responsible for
cleaning up external side effects such as files created by `Init`.

Use the registration APIs to add entries. Treat existing catalog entries
as read-only. Removing or replacing functions at runtime is unsupported.
Keep all work that borrows the initialization scope within `Init`, including
joining any workers that inherit it. Never capture that scope in a stored
callback. At query time, a worker can borrow the calling database's metadata
and establish an `ExtensionScope` for the duration of the lookup.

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
changed. The C and Rust APIs are unchanged. NeuG selects native extensions
by the exact NeuG version. When switching between development builds with
the same version, rebuild the extensions with the core or use separate
extension homes.

- For a scoped lookup, keep `auto scope = db.extension_manager().EnterScope();`
  alive for the duration of the lookup. It restores the previous database on
  exit. This replaces `IGraphPlanner::metadata()`.
- Obtain `GraphStats` from the pinned transaction with `txn.statistic()`.
  Construct a new value for each view. The default constructor and
  `UpdateView()` have been removed. Pass it to `compilePlan(query, stats)`
  or `compileProjectedGraph(name, stats, validateEdge)`. The latter returns
  `result<physical::Subgraph>`. Keep the transaction alive through compilation.
  The schema, projected graph definition, statistics and planning generation
  all come from that view. For graph reads, `ExecutionSlot` passes a
  fourth argument that receives the compiler's cacheability decision.
  Projections that depend on values computed at bind time are recompiled
  for each read.
- The planner constructs a `CompilationContext` with a local catalog view.
  Physical plan conversion reads that view through a `const Catalog&`.
  Extension code can continue to use `ClientContext::getCatalog()` and
  `ClientContext::getMemoryManager()`. Both return borrowed pointers.
  `ClientContext::getGraphStats()` now returns a const reference. Keep these
  borrows within the compilation. A cached Cypher plan can execute after both
  contexts have been destroyed.
