# NeuG Rust API

The `neug` crate runs Cypher against an embedded NeuG database in your Rust process. It links to the prebuilt NeuG Lite C SDK and requires Rust 1.85 or later.

The published `neug` 0.4.1 crate supports named projections through Cypher. To traverse a projection directly in Rust or run petgraph algorithms, follow the [graph traversal guide](graph_read.md) for the development build.

## Install

From your application's Cargo project, add the crate and build.

```sh
cargo add neug
cargo build
```

The first build downloads the prebuilt Lite C SDK from the [GitHub release](https://github.com/alibaba/neug/releases) matching the resolved crate version and Cargo target. It verifies the archive SHA-256, SDK manifest, and required files before caching the SDK in Cargo's build outputs. Builds that share the same output directory reuse the validated cache. Cargo links against the SDK library without compiling the NeuG engine. `cargo run` and `cargo test` locate the downloaded library automatically.

| Rust target | Archive platform | Runtime library |
| --- | --- | --- |
| `x86_64-unknown-linux-gnu` | `linux-x86_64` | `lib/libneug.so` |
| `aarch64-unknown-linux-gnu` | `linux-arm64` | `lib/libneug.so` |
| `aarch64-apple-darwin` | `osx-arm64` | `lib/libneug.dylib` |
| `x86_64-pc-windows-msvc` | `windows-x86_64` | `bin/neug.dll` |
| `aarch64-pc-windows-msvc` | `windows-arm64` | `bin/neug.dll` |

### Use a local SDK

To prepare an offline build or use an existing SDK, download `neug-c-api-VERSION-lite-PLATFORM.tar.gz` and its `.sha256` file from the release matching the crate. Check the archive hash before extracting it. On Linux, use `sha256sum -c ARCHIVE.sha256`. On macOS, use `shasum -a 256 -c ARCHIVE.sha256`. In PowerShell, compare `(Get-FileHash ARCHIVE -Algorithm SHA256).Hash` with the hash in the checksum file. The [Lite package guide](https://github.com/alibaba/neug/blob/main/examples/c/README.md) explains platform requirements and the SDK layout.

Set `NEUG_C_API_DIR` to the extracted directory that contains `manifest.json`, `include/`, and `lib/`. This takes precedence over automatic download. Configure your shell to load the library from that directory at runtime.

#### Linux

```sh
export NEUG_C_API_DIR="/absolute/path/to/extracted-sdk"
export LD_LIBRARY_PATH="$NEUG_C_API_DIR/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
```

#### macOS

```sh
export NEUG_C_API_DIR="/absolute/path/to/extracted-sdk"
export DYLD_LIBRARY_PATH="$NEUG_C_API_DIR/lib${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"
```

#### Windows

Use the MSVC Rust target and Visual Studio C++ Build Tools for your architecture. Cargo links `lib/neug.lib`, and your program loads `bin/neug.dll`.

```powershell
$env:NEUG_C_API_DIR = "C:\sdk\extracted-sdk"
$env:PATH = "$env:NEUG_C_API_DIR\bin;$env:PATH"
```

Use `CARGO_NET_OFFLINE=true cargo build --offline` for an offline build with cached Rust dependencies and a validated SDK cache or local SDK. Set `NEUG_DOWNLOAD_LIB=0` to disable just the SDK download. To omit the download dependencies for a local SDK, declare `neug = { version = "X.Y.Z", default-features = false }` with your SDK version.

### Deploy an application

Ship the matching shared library with the executable and configure the loader to find it. On Windows, place `neug.dll` beside the executable. For automatic downloads, find the SDK under `neug-sdk/` in the crate's Cargo build output directory.

## Run a query

Save this example as `src/main.rs` and run `cargo run` in the same shell. It opens a temporary database and prints `42`.

```rust
use neug::{Database, Params, Result};

fn main() -> Result<()> {
    let mut db = Database::temporary()?;
    let result = {
        let mut conn = db.connect()?;
        let mut params = Params::new();
        params.insert("number", 42_i64);
        conn.query_with("RETURN CAST($number, 'INT64') AS answer", &params)?
    };
    db.close()?;

    println!("{}", result.row(0)?.get::<i64>(0)?);
    Ok(())
}
```

The result owns its data, so the example can read it after closing the database.

## Troubleshoot installation

| Symptom | What to check |
| --- | --- |
| Cargo cannot download the SDK | Confirm that a Lite SDK for the crate version and target is published and reachable, or use a local SDK. |
| Cargo cannot find the SDK header or manifest | Point `NEUG_C_API_DIR` at the extracted SDK root. |
| Cargo rejects the SDK version or C API | Use the same release as the resolved crate version and keep the archive's header and library together. |
| An executable reports a missing NeuG shared library | Check the runtime search path or, on Windows, the DLL next to the executable. |

`neug::version()` returns the version reported by the loaded library. For a repository checkout before its matching SDK release is available, see the [crate development instructions](https://github.com/neug-ai/neug-rust#development).

## API reference

| Reference | What it covers |
| --- | --- |
| [Database](database.md) | Open, configure, and close an embedded database. |
| [Connection](connection.md) | Parameterized queries, transactions, and named Cypher projections. |
| [Graph traversal](graph_read.md) | Read projected nodes and edges or run BFS and Dijkstra with petgraph. |
| [Query results](query_result.md) | Typed and nullable values, borrowed data, result formatting, and errors. |

The [crate API documentation](https://docs.rs/neug) lists the public types and method signatures for published versions.
