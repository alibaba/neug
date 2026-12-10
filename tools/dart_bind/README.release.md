# NeuG mobile SDK for Flutter

This directory is a Dart package with prebuilt NeuG Lite libraries for Android
ARM64 and x86_64 (API 24+), iPhone ARM64, and the Apple Silicon iPhone simulator
(iOS 15+). The Flutter build hook selects the matching library. The libraries
include full-text search (FTS) and graph algorithms (GDS).

Download the mobile archive and its adjacent SHA256 file from the same NeuG
release. From the download directory, check the archive before extracting it:

```sh
shasum -a 256 -c neug-dart-sdk-*-mobile.tar.gz.sha256
```

Extract the archive, open a terminal
in the extracted SDK directory, and generate the sample app next to it:

```sh
bash example/create_mobile_demo.sh ../neug_mobile_demo
cd ../neug_mobile_demo
flutter devices
```

Use Flutter 3.47.2 to reproduce the example. Start an Android emulator in Android
Studio or an iPhone simulator in Xcode, then run `flutter devices` and copy its
device ID. For example, run `flutter run -d emulator-5554` if your Android emulator
has that ID. The app writes two photos, reopens the database and displays:

```text
灯塔: 海边有一座红色灯塔
BFS: 0, 1
```

To integrate the SDK into an existing Flutter project, keep the extracted SDK
directory and add a path dependency to the app's `pubspec.yaml`:

```yaml
dependencies:
  neug:
    path: ../your-extracted-sdk-directory
```

Run `flutter pub get`, import `package:neug/neug.dart`, and pass a writable app
directory to `NeugDatabase.open()`. See `example/mobile_smoke.dart` for queries,
transactions and cleanup. The Android app needs a minimum SDK of 24 and the iOS
app needs a deployment target of at least 15.
