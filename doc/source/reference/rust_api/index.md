# NeuG Rust API

The `neug` crate runs Cypher against an embedded NeuG database in your Rust process. It links to the prebuilt NeuG Lite C SDK and requires Rust 1.85 or later.

## Install

From your application's Cargo project, add the crate and check the resolved version.

```sh
cargo add neug
cargo tree -p neug --depth 0
```

Download the Lite C SDK archive and its `.sha256` file from the [GitHub release](https://github.com/alibaba/neug/releases) matching the crate version. Keep the version in `Cargo.lock` and the SDK's product version in sync when upgrading. The archive name follows `neug-c-api-VERSION-lite-PLATFORM.tar.gz`.

| Rust target | Archive platform | Runtime library |
| --- | --- | --- |
| `x86_64-unknown-linux-gnu` | `linux-x86_64` | `lib/libneug.so` |
| `aarch64-unknown-linux-gnu` | `linux-arm64` | `lib/libneug.so` |
| `aarch64-apple-darwin` | `osx-arm64` | `lib/libneug.dylib` |
| `x86_64-pc-windows-msvc` | `windows-x86_64` | `bin/neug.dll` |
| `aarch64-pc-windows-msvc` | `windows-arm64` | `bin/neug.dll` |

Check the archive hash before extracting it. On Linux, use `sha256sum -c ARCHIVE.sha256`. On macOS, use `shasum -a 256 -c ARCHIVE.sha256`. In PowerShell, compare `(Get-FileHash ARCHIVE -Algorithm SHA256).Hash` with the hash in the checksum file. The [Lite package guide](https://github.com/alibaba/neug/blob/main/examples/c/README.md) explains platform requirements and the SDK layout.

Set `NEUG_C_API_DIR` to the extracted directory that contains `manifest.json`, `include/`, and `lib/`. Cargo compiles the Rust code and links the SDK library. Configure your shell to load that library at runtime.

### Linux

```sh
export NEUG_C_API_DIR="/absolute/path/to/extracted-sdk"
export LD_LIBRARY_PATH="$NEUG_C_API_DIR/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
```

### macOS

```sh
export NEUG_C_API_DIR="/absolute/path/to/extracted-sdk"
export DYLD_LIBRARY_PATH="$NEUG_C_API_DIR/lib${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"
```

### Windows

Use the MSVC Rust target and Visual Studio C++ Build Tools for your architecture. Cargo links `lib/neug.lib`, and your program loads `bin/neug.dll`.

```powershell
$env:NEUG_C_API_DIR = "C:\sdk\extracted-sdk"
$env:PATH = "$env:NEUG_C_API_DIR\bin;$env:PATH"
```

When deploying an application, ship the matching shared library and configure the loader to find it. On Windows, you can place `neug.dll` beside the executable.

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
| Cargo cannot find the SDK header or manifest | Point `NEUG_C_API_DIR` at the extracted SDK root. |
| Cargo rejects the SDK version or C API | Use the same release as the resolved crate version and keep the archive's header and library together. |
| An executable reports a missing NeuG shared library | Check the runtime search path or, on Windows, the DLL next to the executable. |

`neug::version()` returns the version reported by the loaded library. For a repository checkout before its matching SDK release is available, see the [crate development instructions](https://github.com/alibaba/neug/tree/main/tools/rust_bind#development).

## API reference

| Reference | What it covers |
| --- | --- |
| [Database](database.md) | Open, configure, and close an embedded database. |
| [Connection](connection.md) | Parameterized queries, transactions, and named Cypher projections. |
| [Query results](query_result.md) | Typed and nullable values, borrowed data, result formatting, and errors. |

The [crate API documentation](https://docs.rs/neug) lists the public types and method signatures for published versions.
