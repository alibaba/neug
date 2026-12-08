# The Node.js binding API for NeuG

## Prerequisites

Source builds use the same system dependencies as NeuG. The standalone addon
build uses CMake >= 3.16, a C++17 compiler, and an installed NeuG C SDK.

- Node.js >= 20.0.0
- macOS package builds only: `delocate==0.13.0`
- Linux package builds only: `ldd` and `patchelf==0.19.0`

Install the macOS packaging dependency with:

```bash
python3 -m pip install delocate==0.13.0
```

On Linux, install `patchelf==0.19.0` from the system package manager or the
[official releases](https://github.com/NixOS/patchelf/releases):

```bash
patchelf --version
```

### Installing Node.js

NeuG Node.js bindings require **Node.js >= 20.0.0** (N-API v8). Install via nvm:

```bash
# Install nvm
curl -o- https://raw.githubusercontent.com/nvm-sh/nvm/v0.40.1/install.sh | bash

# Reload shell in Linux
source ~/.bashrc
# Or MacOS
source ~/.zshrc

# Install Node.js LTS (v22)
nvm install --lts && nvm use --lts
# Or install a specific version (>= 20)
nvm install 20 && nvm use 20

# Verify
node -v   # should be >= 20.0.0
npm -v
```

## Building

### Build

```bash
cd tools/nodejs_bind
make build
```

This will:
1. Install Node.js dependencies (`npm install`)
2. Build the native addon via the main NeuG CMake project (`-DBUILD_NODEJS=ON`)
   and link it to the C ABI exported by `libneug`
3. Copy the resulting `neug_node_bind.node` to `build/Release/`

### Build against an installed C SDK

For example, from `tools/nodejs_bind` on Apple Silicon:

```bash
npm ci
cmake -S . -B build/sdk -DNEUG_C_SDK_DIR=/path/to/sdk -DCMAKE_BUILD_TYPE=Release
cmake --build build/sdk --config Release --parallel 2
cmake --install build/sdk --config Release --prefix "$PWD/build/Release/osx_arm64"
```

Use the SDK built from the same NeuG source revision as the addon. The SDK
prefix contains `include/neug/c/neug.h` and the link library under `lib/`.
On Windows pass `-DNODE_IMPORT_LIB=/path/to/node.lib` and use an SDK with
`bin/neug.dll`. Install under the matching platform directory, such as
`linux_x86_64` or `windows_arm64`.

The npm release builds use the full NeuG core so that extension installation
and loading continue to work as before. A compatible Lite SDK can also build
the addon for applications that only need the capabilities of the Lite core.

### Pack

```bash
make pack
```

Create a self-contained, distributable npm package tarball (`.tgz`). This will:

1. Build the native addon (same as `make build`)
2. Copy NeuG's first-party binaries into `build/Release/<platform>/`:
   - `neug_node_bind.node` — the native addon
   - `libneug.so` / `libneug.dylib` — core shared library
3. Collect the third-party libraries actually selected at link time:
   - macOS uses `delocate-path` to copy them into `neug/.dylibs/` and rewrite their
     install names.
   - Linux uses `ldd` to resolve the dependency closure, copies non-system
     libraries into `neug.libs/`, matching the wheel dependency directory, and
     uses `patchelf` to set package-relative `$ORIGIN` RPATHs.
4. Print the bundled native dependencies for inspection.
5. Run `npm pack` to produce `neug-<version>.tgz`

Npm package builds always force `NEUG_PACKAGE_BUILD=ON` and
`NEUG_NATIVE_ARCH=OFF`.
For local source builds, use `NEUG_NATIVE_ARCH=ON make dev`.

The resulting tarball can be installed without a C++ build environment:

```bash
npm install ./neug-0.4.0.tgz
```

 
### Clean

```bash
make clean
```


## Electron smoke test

Windows addons use a delay-load hook to resolve Node-API symbols from the
running host executable. For an Electron-targeted build, set CMake's
`NODE_IMPORT_LIB` to Electron's `node.lib` as described in the
[Electron native module guidance](https://www.electronjs.org/docs/latest/tutorial/using-native-node-modules#a-note-about-win_delay_load_hook).

Run the standalone smoke test from `tools/nodejs_bind` after building the
binding or installing a packaged build. Install Electron separately, then pass
its executable path (on Windows, `electron.exe`):

```powershell
node tests/test_electron.js C:\electron\electron.exe
```

To test an installed npm package instead of the local build, pass its package
directory as the second argument:

```powershell
node tests/test_electron.js C:\electron\electron.exe C:\smoke\node_modules\@neug-ai\windows-x86_64
```

The script starts Electron with `ELECTRON_RUN_AS_NODE=1`, loads NeuG, and queries
an in-memory database. It checks the query result, successful process exit, and
a completion marker, with a 60-second timeout. It runs without a GUI and does
not test worker loading (#1168). The default test suite discovers this test and
skips it unless `NEUG_ELECTRON_PATH` is set:

```powershell
$env:NEUG_ELECTRON_PATH = 'C:\electron\electron.exe'
npm test
```

Windows nightly jobs install Electron 40.0.0 and set `NEUG_ELECTRON_PATH` for
this test on both x86-64 and ARM64. Other callers of `Windows.yml` can enable
it with the `test_electron` workflow input.

## API Example

A complete runnable example is provided in [`example.js`](example.js):

```bash
node example.js
```


```js
const { Database } = require('neug');

// Open an in-memory database
const db = new Database({ databasePath: '', mode: 'w' });
const conn = db.connect();

// Create schema
conn.execute('CREATE NODE TABLE person(id INT64, name STRING, age INT32, PRIMARY KEY(id));');
conn.execute('CREATE REL TABLE knows(FROM person TO person, since INT64);');

// Insert vertices
conn.execute("CREATE (p:person {id: 1, name: 'Alice', age: 30});");
conn.execute("CREATE (p:person {id: 2, name: 'Bob', age: 25});");

// Insert edge
conn.execute(
  "MATCH (a:person), (b:person) WHERE a.name = 'Alice' AND b.name = 'Bob' " +
  "CREATE (a)-[:knows {since: 2020}]->(b);"
);

// Query
const result = conn.execute(
  'MATCH (a:person)-[r:knows]->(b:person) RETURN a.name, r.since, b.name;'
);
for (const row of result) {
  console.log(row);
}

conn.close();
db.close();
```

## Sharing a database with Worker threads

Use `db.share()` and `Database.attach(handle)` to share an open database between
Worker threads in the same process. Each Worker creates its own connection.

```js
// main.cjs
const { Worker } = require('node:worker_threads');
const { Database } = require('neug');

const db = new Database({ databasePath: '', mode: 'r' });
const worker = new Worker(require.resolve('./worker.cjs'), {
  workerData: { handle: db.share() },
});
worker.on('message', (value) => console.log(value));
worker.on('exit', () => db.close());
```

```js
// worker.cjs
const { parentPort, workerData } = require('node:worker_threads');
const { Database } = require('neug');

const db = Database.attach(workerData.handle);
const conn = db.connect();
try {
  const result = conn.execute('RETURN 1 AS value;');
  parentPort.postMessage(result.getNext()[0]);
  result.close();
} finally {
  conn.close();
  db.close();
}
```

Closing an attached Database releases only its own connections. Close the
original database after all Workers finish; shared handles then become invalid.
Read-only databases allow multiple connections; read-write databases allow one.

## Explicit Transactions

Since v0.2, the embedded Node.js `Connection` API supports explicit AP
transactions. Auto-commit remains the default; begin a transaction when
multiple queries must share one private view and one final commit.

```js
const conn = db.connect();

conn.beginTransaction();
conn.execute("CREATE (p:person {id: 3, name: 'Carol'});");
// Reads on this connection see the new vertex before publication.
conn.execute('MATCH (p:person) RETURN p.name;');
conn.commit();

conn.beginTransaction({ readOnly: true });
// This transaction pins one read view and rejects writes.
conn.execute('MATCH (p:person) RETURN p.name;');
conn.rollback();
```

`hasActiveTransaction` remains true after a failed statement because the
connection is rollback-only. Call `rollback()` before issuing another query.
Nested transactions, read-to-write upgrades, Cypher `BEGIN`/`COMMIT`/`ROLLBACK`,
checkpoint/maintenance, and mutating procedure calls are not supported. Since
v0.2.1, embedded read-write transactions may group persistent `COPY FROM`
statements with ordinary DML and DDL into one checkpoint at `commit()`;
graph-read-only `LOAD FROM`/`COPY TO` and `COPY TEMP` may run in either
transaction mode, and `COPY TEMP` may be mixed with durable writes (only
persistent changes reach disk).
