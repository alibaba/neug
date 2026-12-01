# Use NeuG Lite from C

NeuG Lite packages the embedded Cypher engine, graph storage, and transactions as a C header and native shared library. It omits the HTTP server, language bindings, and optional extensions. Required third-party code such as protobuf is linked into the library. Choose **C / FFI** on the [installation page](../../installation/installation/) to download and extract the package for your application's architecture.

## Verify the archive

Download the matching `.tar.gz.sha256` file from the same [GitHub release](https://github.com/alibaba/neug/releases). On Linux, run `sha256sum -c "$archive.sha256"` using the archive filename. On macOS, run `shasum -a 256 -c "$archive.sha256"`.

In PowerShell, set `$archive` to the downloaded filename and compare the checksum.

```powershell
$expected = ((Get-Content -Raw "$archive.sha256").Trim() -split '\s+')[0]
if ((Get-FileHash $archive -Algorithm SHA256).Hash -ne $expected) {
    throw "SHA-256 mismatch for $archive"
}
```

The extracted `manifest.json` records system dependencies and the minimum glibc version or macOS deployment target where applicable.

## Run the bundled example

Use CMake 3.16 or later and a C compiler. On Linux and macOS, run these commands inside the extracted package directory.

```sh
cmake -S examples -B example-build -DCMAKE_PREFIX_PATH="$PWD" -DCMAKE_BUILD_TYPE=Release
cmake --build example-build --config Release
./example-build/neug_c_example
```

On Windows, use a Visual Studio developer PowerShell with CMake 3.21 or later and Visual Studio 2022. Pass `-A ARM64` for an ARM64 package.

```powershell
cmake -S examples -B example-build -G 'Visual Studio 17 2022' -A x64 -DCMAKE_PREFIX_PATH="$PWD"
cmake --build example-build --config Release
.\example-build\Release\neug_c_example.exe
```

The example opens a temporary database and prints `1 | O'Connor`. On Windows, CMake also copies `neug.dll` beside the executable.

## Link your application

Add the package's `include/` directory to your header search path and include `<neug/c/neug.h>`. Use the header and libraries from the same release.

| Platform | Link against | Runtime setup |
| --- | --- | --- |
| Linux | `lib/libneug.so` | Set the runtime search path to the deployed library directory. Use `$ORIGIN` if the library is beside the executable. |
| macOS | `lib/libneug.dylib` | Add the deployed directory to the runtime search path for `@rpath/libneug.dylib`. Use `@loader_path` if the library is beside the executable. |
| Windows | `lib/neug.lib` (MSVC import library) | Place `bin/neug.dll` beside the executable. |

To run the [C API quick start](../../reference/c_api/), put its sample in the extracted package's `examples/basic.c` and rebuild with the same commands.
