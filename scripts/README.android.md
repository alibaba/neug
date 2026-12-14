This guide describes building NeuG Lite for Android on macOS or Linux x86_64. The entry point is `scripts/build_android.sh`. It produces a native library and a device test executable, then automatically stages the library in the Dart SDK after validation.

Prerequisites are CMake, a host C/C++ compiler, make, Python 3, the repository's third-party sources, and Android NDK r28c (28.2.13676358). Python runs only on the build host to stage artifacts. Linux hosts also need `lscpu`. The NDK directory must contain `build/cmake/android.toolchain.cmake`.

From the NeuG root, check out the pinned Dart SDK once, then build the library. If you already have a separate SDK checkout, set `NEUG_DART_SDK` to its absolute path instead of cloning it again.

```bash
git clone https://github.com/neug-ai/neug-dart.git dart-sdk
git -C dart-sdk checkout --detach "$(cat .github/dart-sdk-revision)"
export ANDROID_NDK_HOME=/path/to/android-ndk-r28c
bash scripts/build_android.sh
```

The default target is Android ARM64 with minimum API level 24. Set `ANDROID_ABI=x86_64` to build an x86_64 library, for example for an x86_64 emulator.

Android 脚本保留查询编译器、C API、存储和事务，默认通过 `"-DBUILD_EXTENSIONS=gds;fts"` 把图算法 GDS 和全文检索 FTS 编入 `libneug.so`。打开数据库后可以直接调用图算法或创建全文索引，已有的 `LOAD gds` 和 `LOAD fts` 语句也可以继续使用。FTS 自带 SQLite FTS5 和结巴分词词典。中文字段可在建索引时选择 `WITH (tokenizer = 'jieba')`。桌面端仍按原方式构建动态扩展。Android 脚本关闭 Python 和 Node.js 绑定、HTTP 服务、mimalloc、示例和常规测试目标，保留 protobuf。

The Android build uses `ANDROID_STL=c++_static` and exports only the functions declared in `include/neug/c/neug.h`. CMake regenerates the export list when the header changes.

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
dart-sdk/native/android_arm64/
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

Exit code 0 indicates success. The executable checks database opening, query-error recovery, JSON parameters, scalar result reading, and cleanup through the C API. It does not depend on Flutter.

Then run the [Dart SDK mobile quickstart](../doc/source/reference/dart_api/index.md) on the emulator. The example checks that Flutter bundles and loads `libneug.so`, commits a write, reopens the database, and runs Chinese full-text search and a graph query through the Dart SDK.
