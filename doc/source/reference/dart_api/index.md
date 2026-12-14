# Dart SDK for Android and iOS

The Dart SDK embeds NeuG Lite in a Flutter application. Open a database in a writable app directory and use the same Dart API on Android and iOS. The mobile builds include full-text search (FTS) and graph data science (GDS) extensions.

## Use a prebuilt SDK

For releases offering mobile support, download `neug-dart-sdk-<version>-mobile.tar.gz`
and the adjacent `.sha256` file from [GitHub Releases](https://github.com/alibaba/neug/releases).
One archive includes the Dart package and all four native libraries. Follow the
included README to verify the checksum, extract the SDK, and create the Flutter
example with `bash example/create_mobile_demo.sh ../neug_mobile_demo` from the
extracted directory. Run `cd ../neug_mobile_demo`, then continue below at **Start one virtual phone on your computer**.

## Build the native libraries from source

Install CMake, a C/C++ toolchain, Make, and Python 3. Initialize dependencies from the NeuG repository root with `git submodule update --init --recursive`. The example was tested with Flutter 3.47.2.

The [Dart SDK](https://github.com/neug-ai/neug-dart) is maintained separately. From the NeuG root, clone it once and select the exact revision tested with this checkout. Repeat the second command after updating NeuG.

```sh
git clone https://github.com/neug-ai/neug-dart.git dart-sdk
git -C dart-sdk checkout --detach "$(cat .github/dart-sdk-revision)"
```

For Android, install the Android SDK and NDK r28c. For the Flutter app build, also have a JDK available to Gradle. The example was tested with Android SDK Platform 36 and JDK 21. Run the native build command from the NeuG repository root. For an x86-64 emulator, set `ANDROID_ABI=x86_64`.

```sh
ANDROID_NDK_HOME=/absolute/path/to/ndk/28.2.13676358 bash scripts/build_android.sh
```

For iOS, use an Apple Silicon Mac with Xcode and the iOS simulator runtime installed. Run these commands from the NeuG repository root.

```sh
bash scripts/build_ios.sh simulator
bash scripts/build_ios.sh device
```

The iOS simulator and iPhone use separate ARM64 libraries. The build scripts stage each library under `dart-sdk/native/`. Android targets API 24 or later, and the iOS libraries target iOS 15 or later.

## Run the mobile example

This example stores two photo descriptions and a relationship in a transaction. It creates a Chinese full-text index, closes the database, and reopens it. Then it searches for `灯塔` and runs breadth-first search (BFS) to measure the distance from the first photo to the second.

From the NeuG repository root, generate a self-contained Flutter application next to the checkout. The command adds the local Dart SDK dependency, sets the mobile deployment targets, and copies in the example. It uses two sample captions defined in the repository.

```sh
bash dart-sdk/example/create_mobile_demo.sh ../neug_mobile_demo
cd ../neug_mobile_demo
```

### Start one virtual phone on your computer

A virtual phone runs a mobile operating system in a window on your computer. You start it using Android Studio or Xcode. If you already have one configured, reuse it. Choose the platform for which you built the NeuG library above.

- **Android.** Open Android Studio. From the welcome screen, choose **More Actions → Virtual Device Manager**. With a project open, choose **View → Tool Windows → Device Manager**. Click **▶** beside your virtual phone and wait for the Android home screen. If the list is empty, click **Create Virtual Device**, choose a phone such as a Pixel, then a system image with API level 24 or later. Match the image's CPU architecture to your NeuG build: `arm64-v8a` for the default build, or `x86_64` if you built that variant. [Android virtual device guide](https://developer.android.com/studio/run/managing-avds)
- **iPhone.** On an Apple Silicon Mac with the iOS simulator runtime installed, use the library built with `bash scripts/build_ios.sh simulator`. Open the simulator from a Mac terminal using `open -a DeviceHub` (Xcode 27) or `open -a Simulator` (Xcode 26 or earlier). Start an iPhone with iOS 15 or later and wait for its home screen. [Flutter iOS setup](https://docs.flutter.dev/platform-integration/ios/setup)

### Find the phone and run the app

Return to the terminal on your **computer** where you ran `cd ../neug_mobile_demo`. This directory contains the example app's `pubspec.yaml`. Run:

```sh
flutter devices
```

Flutter lists the places it can run an app. Each row shows a device name and an **ID**, the value Flutter uses to identify that destination. For example, an Android emulator row may look like this (abbreviated):

```text
sdk gphone64 arm64 (mobile) • emulator-5554 • android-arm64 • …
```

Here the ID is `emulator-5554`. To install and start the example on **that** phone, pass the ID after `-d` in the same terminal:

```sh
flutter run -d emulator-5554
```

Use the ID from your own output. For an iPhone simulator, copy the long ID on the row with your iPhone's name. If Flutter lists only desktop or browser targets, check that the virtual phone has finished starting, then run `flutter devices` again.

Flutter builds the app, bundles the matching NeuG library, and installs and launches the app on the selected phone. On launch, the app writes the two sample descriptions, reopens the database, and runs both queries automatically. Look **inside the virtual phone's window** for these two lines.

```text
灯塔: 海边有一座红色灯塔
BFS: 0, 1
```

The first line shows that the text index remains searchable after reopening the database. The second shows a distance of zero from photo 1 to itself and one from photo 1 to photo 2. The example uses a fresh temporary directory on each run. In your app, pass a stable path inside the app's storage directory to `NeugDatabase.open`, and call `close()` when finished.
