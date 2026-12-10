# NeuG mobile SDK for Flutter

Flutter apps use this Dart SDK to query NeuG through its public C API. The release archive includes native libraries for Android
ARM64 and x86_64 (API 24+), and for ARM64 iPhones and iOS simulators (iOS 15+). The Flutter build hook selects the matching library. The libraries
include full-text search (FTS) and graph algorithms (GDS).

## Run the example

**From source:** Follow the [mobile quickstart](https://github.com/alibaba/neug/blob/main/doc/source/reference/dart_api/index.md) to build and stage the library for your device. Then run the example commands below from `tools/dart_bind/`.

**From a release:** Download the mobile archive and its adjacent SHA256 file from the same NeuG
release. From the download directory, check the archive before extracting it:

```sh
shasum -a 256 -c neug-dart-sdk-*-mobile.tar.gz.sha256
```

After extracting the archive or staging a source build, start an Android emulator in Android Studio or an iPhone simulator in Xcode. From the SDK directory, run:

```sh
bash example/create_mobile_demo.sh ../neug_mobile_demo
cd ../neug_mobile_demo
flutter devices
```

Run `flutter run -d <device-id>` using the ID listed by `flutter devices`, for example `emulator-5554`. With Flutter 3.47.2, the example writes two photo descriptions, reopens the database and displays:

```text
灯塔: 海边有一座红色灯塔
BFS: 0, 1
```

## Use NeuG in your app

Use Dart 3.10+ and Flutter 3.38+ for automatic native-library bundling. Set the Android minimum SDK to 24 or the iOS deployment target to 15. Add the SDK directory as a path dependency in your app's `pubspec.yaml`:

```yaml
dependencies:
  neug:
    path: ../your-extracted-sdk-directory
```

Run `flutter pub get` in the app directory, then pass a writable directory to `NeugDatabase.open()`.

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

Use `query()` for reads and writes. A `transaction()` callback commits on success and rolls back if it throws. Database operations run in a background isolate. Failed queries throw a `NeugException` with the engine's error code and message. [Mobile example](example/mobile_smoke.dart)

For host testing, parameter and result types, or regenerating the C bindings, see the [development guide](https://github.com/alibaba/neug/blob/main/tools/dart_bind/DEVELOPMENT.md).
