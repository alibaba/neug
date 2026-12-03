This guide describes building NeuG Lite for Android on macOS or Linux x86_64. The entry point is `scripts/build_android.sh`. It produces a native library and a device test executable, then automatically stages the library in the Dart SDK after validation. It does not build an APK, install tools, or modify Aves.

Prerequisites are CMake, a host C/C++ compiler, make, Python 3, the repository's third-party sources, and the Android NDK. Python runs only on the build host to stage artifacts; it is not bundled into the Android library. Use NDK r28c (28.2.13676358) to match Aves. Linux hosts also need `lscpu`. The NDK directory must contain `build/cmake/android.toolchain.cmake`.

From the NeuG root, run:

```bash
export ANDROID_NDK_HOME=/path/to/android-ndk-r28c
bash scripts/build_android.sh
```

The default target is Android ARM64 with minimum API level 24. Set `ANDROID_ABI=x86_64` to build an x86_64 library. Aves China currently packages only ARM64, so an x86_64 library is not a direct replacement.

Android 脚本保留查询编译器、C API、存储和事务，默认通过 `"-DBUILD_EXTENSIONS=gds;fts"` 把图算法 GDS 和全文检索 FTS 编入 `libneug.so`。打开数据库后可以直接调用图算法或创建全文索引，已有的 `LOAD gds` 和 `LOAD fts` 语句也可以继续使用。FTS 自带 SQLite FTS5 和结巴分词词典。中文字段可在建索引时选择 `WITH (tokenizer = 'jieba')`。桌面端仍按原方式构建动态扩展。Android 脚本关闭 Python 和 Node.js 绑定、HTTP 服务、mimalloc、示例和常规测试目标，保留 protobuf。

The Android build uses `ANDROID_STL=c++_static` and exports only the C API functions listed in `src/c_api/android.exports.map`. Update the manifest when those declarations change.

If a host protoc matching the repository's protobuf version is already available, skip the first step:

```bash
NEUG_HOST_PROTOC="$PWD/build/third_party/protobuf/protoc" \
  bash scripts/build_android.sh
```

`NEUG_HOST_PROTOC` must be an absolute path. CMake runs its `--version` and rejects tools that cannot execute on the host or have the wrong version. Custom cross-compilation commands can also pass `-DNEUG_HOST_PROTOC=/path/to/protoc` without using the script. Ordinary host builds without this option continue to use their own `protobuf::protoc` target.

The script defaults to two parallel build jobs. `BUILD_JOBS` can change this limit, capped at the host's physical core count. Repeated runs build incrementally. Do not share a CMake build directory between host and Android builds. Use a clean Android build directory when changing the NDK or minimum API level.

Main outputs are listed below. For x86_64, the Android build directory is `android-x64`:

```text
build/host-protoc/
  configure.log                 Host configuration log
  build.log                     Host protoc build log
  third_party/protobuf/protoc    Host tool; not bundled in the APK
build/android-arm64/
  configure.log                 Android configuration log
  build.log                     Android build log
  src/libneug.so                 Original library artifact
  dist/
    libneug.so                  Stripped Android library for applications
    c_api_smoke                 Pure C device test; not bundled in the APK
    dependencies.txt            ELF dynamic dependency list
    symbols.txt                 Exported symbol list
tools/dart_bind/native/android_arm64/
  libneug.so                    Automatically updated application library
  libraries.json                Packaging manifest containing only libneug.so
```

The script requires exports to match the C API manifest exactly and permits only Android system shared-library dependencies. A dependency on `libc++_shared.so` causes failure. Passing these checks and linking successfully does not prove Android runtime behavior. `src/libneug.so` retains debug information for diagnosis; `dist/libneug.so` strips debug information and symbols not required at runtime to reduce package size, without removing C API exports.

First, test the C API independently on an ARM64 Android device or emulator using `adb` from the Android SDK. Replace `<device-serial>` with a serial from `adb devices -l`. Use a new, test-only database directory for each run:

```bash
adb -s <device-serial> shell mkdir -p /data/local/tmp/neug-check
adb -s <device-serial> push build/android-arm64/dist/libneug.so /data/local/tmp/neug-check/
adb -s <device-serial> push build/android-arm64/dist/c_api_smoke /data/local/tmp/neug-check/
adb -s <device-serial> shell chmod 755 /data/local/tmp/neug-check/c_api_smoke
adb -s <device-serial> shell 'LD_LIBRARY_PATH=/data/local/tmp/neug-check /data/local/tmp/neug-check/c_api_smoke /data/local/tmp/neug-check/db-run-1'
```

Exit code 0 indicates success. The executable checks database opening, query-error recovery, JSON parameters, scalar result reading, and cleanup through the C API. It does not depend on Flutter. Writes, transactions, and persistence still require the application-level checks below.

Then build Aves and validate the full call path:

```bash
cd ../aves
./flutterw pub get
./flutterw build apk --debug --flavor china -t lib/main_china.dart --target-platform android-arm64
```

2026-11-24 已在 ARM64 Android 模拟器上运行纯 C 测试，并通过 Aves 的 Dart 查询接口验证 GDS。测试在独立数据库中创建 5 个节点，核对 BFS 的最短距离和 WCC 的连通分组，关闭再打开数据库后重复查询。在专用测试模拟器中可从 Aves 目录复跑这个用例。

```bash
./flutterw drive --flavor china -d <device-serial> --keep-app-running \
  --target=test_driver/neug_gds.dart --driver=test_driver/neug_gds_test.dart
```

FTS 用例通过 Aves 的 `NeugStore.query()` 在独立测试库中给照片描述字段建立中文索引，核对已有照片、新增照片、描述更新、删除以及数据库重开后的搜索结果，同时检查默认分词器能搜索英文标签。

```bash
./flutterw drive --flavor china -d <device-serial> --keep-app-running \
  --target=test_driver/neug_fts.dart --driver=test_driver/neug_fts_test.dart
```

这两个命令都会安装使用测试入口的 Aves China Debug 包。如需展示相册，请使用上方 `lib/main_china.dart` 入口构建的 APK。

The APK is written to `aves/build/app/outputs/flutter-apk/app-china-debug.apk`. On the device, also check:

- Native library and Dart FFI loading, and photo, person, and tag operations.
- Data recovery after normal close/reopen and forced process termination. Compatibility with prototype database files requires separate validation.
- Long-running queries, concurrent operations, and application backgrounding.
- Loading and storage behavior across supported Android versions and page sizes, including devices with 16 KB memory pages.

These commands are validation entry points, not substitutes for actual device test results. iOS builds are outside the scope of the Android script.
