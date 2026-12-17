# NeuG C API Reference

The C API embeds NeuG in a C or C++ process. Other languages can use the same shared library through a foreign function interface (FFI). Open a local database, run Cypher, manage transactions, and read query results through `<neug/c/neug.h>`.

For Rust, the [NeuG crate](../rust_api/index.md)
provides safe embedded bindings to the prebuilt Lite C SDK.

For Flutter apps on Android and iOS, follow the [Dart SDK mobile quickstart](../dart_api/index.md).

| Reference | What it covers |
| --- | --- |
| [Database](database.md) | Open and configure a temporary or persistent database, create a connection, and close the database. |
| [Connection](connection.md) | Run Cypher with an inferred or explicit access mode, read the schema, and manage transactions. |
| [Query Result](query_result.md) | Read rows, graph values, Bolt-style output, and execution metrics. |

## Quick start

Download the package for your operating system and CPU architecture from [Installation](https://neug.io/docs/installation/installation/). NeuG Lite includes the embedded engine, C header, and shared library. The [package README](https://github.com/alibaba/neug/blob/main/examples/c/README.md) covers archive checksums and system requirements.

### Link NeuG Lite

Add the package's `include/` directory to your compiler's header search path and use `#include <neug/c/neug.h>`. Keep the header and shared library from the same release.

| Platform | Link against | Runtime setup |
| --- | --- | --- |
| Linux | `lib/libneug.so` | Add the deployed library directory to the executable's runtime search path. Use `$ORIGIN` if the library is beside the executable. |
| macOS | `lib/libneug.dylib` | Add the deployed directory to the executable's runtime search path for `@rpath/libneug.dylib`. Use `@loader_path` if the library is beside the executable. |
| Windows | `lib/neug.lib` (MSVC import library) | Place `bin/neug.dll` beside the executable. |

### Run a query

Save the following as `app.c`. It runs one parameterized query against a temporary database and prints `42`.

```c
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <neug/c/neug.h>

static neug_string_view text(const char *s) {
    neug_string_view view = {s, strlen(s)};
    return view;
}

static int check(neug_status status, neug_error **error) {
    if (status == NEUG_OK) {
        return 1;
    }
    fprintf(stderr, "NeuG error %" PRId32, status);
    if (*error) {
        neug_string_view message = neug_error_message(*error);
        fputs(": ", stderr);
        fwrite(message.data, 1, message.size, stderr);
    }
    fputc('\n', stderr);
    neug_error_destroy(error);
    return 0;
}

int main(void) {
    neug_db_options options;
    neug_database *db = NULL;
    neug_connection *conn = NULL;
    neug_result *result = NULL;
    neug_error *error = NULL;
    neug_value_view value = {0};
    int64_t answer = 0;
    int exit_code = EXIT_FAILURE;

    neug_db_options_init(&options);  /* Empty path opens a temporary database. */
    if (check(neug_db_open(&options, &db, &error), &error)
        && check(neug_db_connect(db, &conn, &error), &error)
        && check(neug_query(conn, text("RETURN CAST($n, 'INT64') AS answer"),
                            text("{\"n\":42}"), &result, &error), &error)
        && check(neug_result_get_value(result, 0, 0, &value, &error), &error)
        && check(neug_value_get_int64(&value, &answer, &error), &error)) {
        printf("%" PRId64 "\n", answer);
        exit_code = EXIT_SUCCESS;
    }

    neug_result_destroy(&result);
    if (conn && !check(neug_connection_destroy(&conn, &error), &error)) {
        exit_code = EXIT_FAILURE;
    }
    if (db) {
        uint8_t closed = 0;
        if (!check(neug_db_close(db, &error), &error)) {
            exit_code = EXIT_FAILURE;
        }
        if (!check(neug_db_is_closed(db, &closed, &error), &error)
            || !closed || !check(neug_db_destroy(&db, &error), &error)) {
            exit_code = EXIT_FAILURE;
        }
    }
    return exit_code;
}
```

To build this sample using the package's CMake project, replace `examples/basic.c` in the extracted archive with your `app.c` and run the following from the extracted directory.

```sh
cmake -S examples -B example-build -DCMAKE_PREFIX_PATH="$PWD"
cmake --build example-build --config Release
./example-build/neug_c_example
```

On Windows, run CMake from a Visual Studio developer PowerShell. With a Visual Studio generator, pass `-A ARM64` when using the ARM64 package or `-A x64` for the x86_64 package. Run `.\example-build\Release\neug_c_example.exe`.

The original [bundled C example](https://github.com/alibaba/neug/blob/main/examples/c/basic.c) creates a node table, commits an explicit transaction, and reads a string result using its byte length. It prints `1 | O'Connor`.

## Status codes and ownership

- Every fallible call returns a `neug_status`. Check for `NEUG_OK` before using any output.
- To get error details, pass a `neug_error **` whose current value is `NULL`. An error status can be returned without an error object. `neug_error_message` borrows bytes from the error, so read or copy them before calling `neug_error_destroy`. Pass `NULL` for the error argument to request status only.
- Initialize database, connection, result, and owned string pointers to `NULL` before passing their addresses as outputs. Release any existing handle before reusing its output variable. Use the corresponding NeuG destroy function for each owned handle.
- A `neug_string_view` is a UTF-8 pointer and a byte count. Use the length when reading a returned string and copy the bytes if you need to keep them beyond the owning object. A `neug_value_view` borrows from its result.
- An owned `neug_string` can outlive the connection or result that produced it. Read its bytes with `neug_string_data(string)` and release the handle with `neug_string_destroy(&string)`. Read or copy its view before destroying the string.

## Logging

Call `neug_init_logging(verbose, &error)` before opening a database to configure process-wide logging. Pass `1` to enable informational logs on stderr, or `0` to use error-level logging. The first successful initialization applies the settings unless the host has already initialized logging.

## Version and ABI

`neug_version()` returns the product version of the loaded library as a NUL-terminated string. `NEUG_C_API_VERSION` in the header identifies the C ABI. Within an ABI version, existing signatures, constants, and public struct layouts remain stable. A newly added function still requires a library release that exports it. For FFI bindings, use the types and layouts in the [public header](https://github.com/alibaba/neug/blob/main/include/neug/c/neug.h) from the same release as the library.

The extended functions for configuration, logging, access modes, schema, and result formatting were added after v0.4.0. Use a source build or a later package that exports those functions.
