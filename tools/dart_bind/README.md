This directory contains the NeuG Dart SDK, the database interface for Dart and Flutter applications. Applications can open databases, execute queries, and read results without managing C pointers or native memory themselves.

The call path is **application → Dart SDK → C API → NeuG database engine**. Flutter handles the UI, NeuG handles queries and storage, and this package connects them.

The Dart SDK has been tested on macOS, on an Android ARM64 emulator, and on an iPhone simulator. The [Android build guide](../../scripts/README.android.md) covers cross-compilation and emulator testing. The [mobile quickstart](../../doc/source/reference/dart_api/index.md) shows how to build both platforms, create a standalone Flutter app, and verify transactional writes, Chinese full-text search, and breadth-first search after reopening the database. The iPhone device library has been built and checked for the expected platform and C API exports. Physical-device runtime testing is pending.

Add the SDK to the Flutter application's `pubspec.yaml`, adjusting the path to match your directory layout:

```yaml
dependencies:
  neug:
    path: ../neug/tools/dart_bind
```

Run `flutter pub get` in the application directory, then import `package:neug/neug.dart`. The SDK requires Dart 3.10 or later. Flutter applications require Flutter 3.38 or later for automatic native-library bundling.

Stage the native library for the app's target as described in the mobile quickstart. Flutter bundles the matching library from `native/` when it builds the app.

```dart
import 'package:neug/neug.dart';

Future<void> readExample(String appDatabaseDirectory) async {
  final db = await NeugDatabase.open(appDatabaseDirectory);
  try {
    final result = await db.query(
      r"RETURN CAST($id, 'INT64');",
      parameters: {'id': 42},
    );
    print(result.rows); // [[42]]
  } finally {
    await db.close();
  }
}
```

For persistent storage, pass a writable database directory to `open()`. Reads and writes both use `query()`. Use `db.transaction((tx) async { ... })` for grouped writes and call `tx.query()` inside the callback. The SDK commits when the callback succeeds and rolls back if it throws.

Database operations run in a background isolate. Failed queries throw `NeugException`, which carries the engine's error code and message.

The [runnable example](example/main.dart) creates a table, writes in a transaction, and reads the record back. The [development guide](DEVELOPMENT.md) covers parameter and result types, error handling, and binding maintenance.
