# NeuG for Rust

`neug` provides a synchronous, safe Rust API for the embedded NeuG database.
Version 0.4.0 links to the prebuilt NeuG Lite C SDK v0.4.0 (C ABI 1).
This crate requires Rust 1.85 or newer.

## Install the C SDK

Download the archive and matching SHA256 file from the
[NeuG v0.4.0 release](https://github.com/alibaba/neug/releases/tag/v0.4.0).
Verify the checksum and extract the archive. Set `NEUG_C_API_DIR` to the
extracted directory containing `manifest.json`, `include` and `lib`.
Cargo links to the SDK's prebuilt library. It compiles only Rust code.

| Rust target | SDK archive suffix | Runtime library |
| --- | --- | --- |
| `x86_64-unknown-linux-gnu` | `linux-x86_64` | `lib/libneug.so` |
| `aarch64-unknown-linux-gnu` | `linux-arm64` | `lib/libneug.so` |
| `aarch64-apple-darwin` | `osx-arm64` | `lib/libneug.dylib` |
| `x86_64-pc-windows-msvc` | `windows-x86_64` | `bin/neug.dll` |
| `aarch64-pc-windows-msvc` | `windows-arm64` | `bin/neug.dll` |

In a development shell, add the SDK's runtime directory to the platform's
library search path. When distributing an application, deploy the matching
library with it and configure its runtime search path.

**Linux**

```sh
export NEUG_C_API_DIR="/absolute/path/to/neug-c-api-0.4.0-lite-linux-x86_64"
export LD_LIBRARY_PATH="$NEUG_C_API_DIR/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
```

**macOS**

```sh
export NEUG_C_API_DIR="/absolute/path/to/neug-c-api-0.4.0-lite-osx-arm64"
export DYLD_LIBRARY_PATH="$NEUG_C_API_DIR/lib${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}"
```

**Windows PowerShell**

```powershell
$env:NEUG_C_API_DIR = "C:\sdk\neug-c-api-0.4.0-lite-windows-x86_64"
$env:PATH = "$env:NEUG_C_API_DIR\bin;$env:PATH"
```

## Query a database

In an application using the published crate, add `neug = "0.4.0"` to
`[dependencies]`. In a repository checkout, run the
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
- Native handles are thread-confined. A query result owns its native data
  and can outlive the connection and database. Borrowed rows and values
  remain valid while that result lives.
- With SDK v0.4.0, use one database at a time for named projection operations.
  Opening another database can replace the catalog used by those operations.
- Use `Option<T>` when reading nullable cells. Signed and unsigned integers
  have separate readers. Use `ValueRef::to_owned` to keep a value after
  dropping the result.
- `Connection::transaction` commits on success and attempts rollback on
  callback or commit failure. Call `Database::close` to observe checkpoint
  errors and check `is_closed` to determine whether close can be retried.
- `Connection::project_graph` defines a named Cypher projection. Query it
  with `USE NAMESPACE`.

## Development

The Lite CI builds and tests the engine, then links the Rust tests to the same
CMake build. To test against an existing Lite build, set `NEUG_BUILD_DIR` to
its build directory, leave `NEUG_C_API_DIR` unset, and add the directory
containing its shared library to the runtime library search path.

```sh
cargo test --manifest-path tools/rust_bind/Cargo.toml -- --test-threads=1
```

The crate includes private, pregenerated FFI declarations. To regenerate
them, use bindgen-cli 0.72.1, libclang and rustfmt.

```sh
bindgen "$NEUG_C_API_DIR/include/neug/c/neug.h" \
  --allowlist-function 'neug_.*' --allowlist-type 'neug_.*' \
  --allowlist-var 'NEUG_.*' --no-prepend-enum-name --with-derive-default \
  --rust-target 1.85 --rust-edition 2024 \
  --output tools/rust_bind/neug/src/sys.rs \
  -- -x c --target=aarch64-apple-darwin -ffreestanding
```
