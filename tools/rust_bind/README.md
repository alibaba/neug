# NeuG for Rust

`neug` provides a synchronous, safe Rust API for the embedded NeuG database.
It links to the prebuilt NeuG Lite C SDK of the same version (C ABI 1) and
requires Rust 1.85 or newer.

The [Rust API guide](https://neug.io/docs/reference/rust_api/) covers SDK setup,
database configuration, transactions, named graph projections, and result types.

## Install

Run `cargo add neug` and `cargo build`. The default `download-lib` feature
downloads the matching Lite C SDK for the target, verifies its SHA-256 and
required files, and caches it in Cargo's build outputs. `cargo run` and
`cargo test` find the downloaded library automatically. The NeuG engine
comes from the prebuilt SDK.

### Use a local SDK

Download the archive and matching SHA-256 file from the
[NeuG release](https://github.com/alibaba/neug/releases) matching the crate version.
Verify the checksum and extract the archive. Set `NEUG_C_API_DIR` to the
extracted directory containing `manifest.json`, `include` and `lib`. A local
SDK takes precedence over the automatic download.
For an unreleased repository checkout, use a current Lite build as described
under Development.

| Rust target | SDK archive suffix | Runtime library |
| --- | --- | --- |
| `x86_64-unknown-linux-gnu` | `linux-x86_64` | `lib/libneug.so` |
| `aarch64-unknown-linux-gnu` | `linux-arm64` | `lib/libneug.so` |
| `aarch64-apple-darwin` | `osx-arm64` | `lib/libneug.dylib` |
| `x86_64-pc-windows-msvc` | `windows-x86_64` | `bin/neug.dll` |
| `aarch64-pc-windows-msvc` | `windows-arm64` | `bin/neug.dll` |

In a development shell, add the SDK's runtime directory to the platform's
library search path when using a local SDK. To disable network downloads
while keeping cache reuse, set `NEUG_DOWNLOAD_LIB=0` or `CARGO_NET_OFFLINE=true`.
For local-only builds, `default-features = false` also removes the download
dependencies. When distributing an application, deploy the matching library
with it and configure its runtime search path.

**Linux**

```sh
export NEUG_C_API_DIR="/absolute/path/to/extracted-sdk"
export LD_LIBRARY_PATH="$NEUG_C_API_DIR/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
```

**macOS**

```sh
export NEUG_C_API_DIR="/absolute/path/to/extracted-sdk"
export DYLD_LIBRARY_PATH="$NEUG_C_API_DIR/lib${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"
```

**Windows PowerShell**

```powershell
$env:NEUG_C_API_DIR = "C:\sdk\extracted-sdk"
$env:PATH = "$env:NEUG_C_API_DIR\bin;$env:PATH"
```

## Query a database

To use the published crate in an application, run `cargo add neug`.
In a repository checkout, run the
[transaction example](https://github.com/alibaba/neug/blob/main/tools/rust_bind/neug/examples/basic.rs)
from the root.

```sh
cargo run --manifest-path tools/rust_bind/Cargo.toml --example basic
```

```rust
use neug::{Database, Params, Result};

fn main() -> Result<()> {
    let mut db = Database::temporary()?;
    {
        let mut connection = db.connect()?;
        let mut params = Params::new();
        params.insert("answer", 42_i64);
        let result = connection.query_with("RETURN CAST($answer, 'INT64')", &params)?;
        assert_eq!(result.row(0)?.get::<i64>(0)?, 42);
    }
    db.close()
}
```

- `Database::open` opens a persistent database. Use `open_read_only` with
  an existing checkpoint. A read-write database allows one live connection.
- `Database::open_with_config` and `temporary_with_config` expose the planner,
  threads, storage buffers and durability settings. Use `init_logging`
  to configure process-wide NeuG logging before opening a database.
- `query_with_mode` selects an explicit read, insert, update or schema mode
  and accepts non-finite floating-point parameters. `schema_json` returns
  the schema visible to the connection or active transaction.
- Native handles are thread-confined. A query result owns its native data
  and can outlive the connection and database. Borrowed rows and values
  remain valid while that result lives.
- Use one database at a time for named projection operations.
  Opening another database can replace the catalog used by those operations.
- Use `Option<T>` when reading nullable cells. Signed and unsigned integers
  have separate readers. Use `ValueRef::to_owned` to keep a value after
  dropping the result.
- `QueryResult::from_bytes` decodes a NeuG `QueryResponse` protobuf.
  Results expose Bolt JSON and profiling metrics. `ValueRef::graph_json`
  borrows graph JSON from the result, and `format_date` returns a date string.
- `Connection::transaction` commits on success and attempts rollback on
  callback or commit failure. Call `Database::close` to observe checkpoint
  errors and check `is_closed` to determine whether close can be retried.
- `Connection::project_graph` defines a named Cypher projection. Query it
  with `USE NAMESPACE`.

## Development

The Lite CI builds and tests the engine, then links the Rust tests to the same
CMake build. To test against an existing Lite build, set `NEUG_BUILD_DIR` to
its current build directory, leave `NEUG_C_API_DIR` unset, and add the directory
containing its shared library to the runtime library search path.

```sh
cargo test --manifest-path tools/rust_bind/Cargo.toml -- --test-threads=1
```

The crate includes private, pregenerated FFI declarations. To regenerate
them, use bindgen-cli 0.72.1, libclang and rustfmt.

```sh
bindgen include/neug/c/neug.h \
  --allowlist-function 'neug_.*' --allowlist-type 'neug_.*' \
  --allowlist-var 'NEUG_.*' --no-prepend-enum-name --with-derive-default \
  --rust-target 1.85 --rust-edition 2024 \
  --output tools/rust_bind/neug/src/sys.rs \
  -- -x c --target=aarch64-apple-darwin -ffreestanding
```

## Release

The repository's version bump script updates the crate version alongside
NeuG. After publishing the C SDK assets, the release workflow runs the Rust
tests and checks the package using the same automatic download as crate
users before publishing `neug` to crates.io. Release verification then checks
the published version in the public index and verifies the downloaded crate
against its registry checksum. Configure the
`CARGO_REGISTRY_TOKEN` GitHub Actions secret in `alibaba/neug` for the upload.
