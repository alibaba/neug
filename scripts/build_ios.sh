#!/usr/bin/env bash
# 在 Mac 上构建 NeuG Lite，并交给 Flutter 的原生库打包流程。
set -euo pipefail

fail() { echo "$*" >&2; exit 1; }
[[ $# -le 1 ]] || fail "用法：bash scripts/build_ios.sh [simulator|device]"
target="${1:-simulator}"
case "$target" in
  simulator) sdk=iphonesimulator; platform=IOSSIMULATOR ;;
  device) sdk=iphoneos; platform=IOS ;;
  --help|-h) echo "用法：bash scripts/build_ios.sh [simulator|device]（默认 ARM64 模拟器）。可设置 BUILD_JOBS 或 NEUG_HOST_PROTOC。"; exit 0 ;;
  *) fail "不支持的目标：$target。请使用 simulator 或 device。" ;;
esac
[[ "$(uname -s)" == Darwin ]] || fail "iOS 构建需要在安装了 Xcode 的 Mac 上运行。"
# DEVELOPER_DIR 只对本进程生效，无须改变整台 Mac 的默认工具链。
if [[ -z "${DEVELOPER_DIR:-}" && -d /Applications/Xcode.app/Contents/Developer ]]; then
  export DEVELOPER_DIR=/Applications/Xcode.app/Contents/Developer
fi
sdk_path="$(xcrun --sdk "$sdk" --show-sdk-path)" || fail "找不到 $sdk SDK。请安装完整 Xcode 和 iOS 平台，或设置 DEVELOPER_DIR。"
command -v cmake >/dev/null || fail "找不到 cmake，请激活开发环境或将 CMake 加入 PATH。"
repo="$(cd "$(dirname "$0")/.." && pwd)"
dart_sdk="${NEUG_DART_SDK:-$repo/dart-sdk}"
[[ -z "${NEUG_DART_SDK:-}" || -f "$dart_sdk/tool/stage_library.py" ]] || fail "Missing NeuG Dart SDK at $dart_sdk. See doc/source/reference/dart_api/index.md."
build="$repo/build/ios-arm64-$target"
jobs="${BUILD_JOBS:-2}"
[[ "$jobs" =~ ^[1-9][0-9]*$ ]] || fail "BUILD_JOBS 必须是正整数。"
cores="$(sysctl -n hw.physicalcpu)"
if (( jobs > cores )); then jobs="$cores"; fi
common=(-DCMAKE_BUILD_TYPE=Release -DNEUG_LITE=ON -DBUILD_COMPILER=ON
  -DBUILD_PYTHON=OFF -DBUILD_NODEJS=OFF -DBUILD_HTTP_SERVER=OFF -DBUILD_TEST=OFF
  -DBUILD_EXAMPLES=OFF -DBUILD_EXECUTABLES=OFF -DWITH_MIMALLOC=OFF -DNEUG_NATIVE_ARCH=OFF)
host_protoc="${NEUG_HOST_PROTOC:-}"
if [[ -z "$host_protoc" ]]; then
  host="$repo/build/host-protoc"
  env -u SDKROOT -u CC -u CXX -u CFLAGS -u CXXFLAGS -u LDFLAGS \
    cmake -S "$repo" -B "$host" "${common[@]}" -DCMAKE_TOOLCHAIN_FILE= -DNEUG_HOST_PROTOC= -DBUILD_EXTENSIONS=
  env -u SDKROOT cmake --build "$host" --target protoc --parallel "$jobs"
  host_protoc="$host/third_party/protobuf/protoc"
fi
[[ "$host_protoc" == /* && -x "$host_protoc" ]] || fail "NEUG_HOST_PROTOC 应指向可在本机运行的 protoc 的绝对路径。"

cmake -S "$repo" -B "$build" -G "Unix Makefiles" "${common[@]}" \
  -DCMAKE_SYSTEM_NAME=iOS -DCMAKE_OSX_SYSROOT="$sdk_path" -DCMAKE_OSX_ARCHITECTURES=arm64 \
  -DCMAKE_OSX_DEPLOYMENT_TARGET=15.0 -DCMAKE_BUILD_WITH_INSTALL_NAME_DIR=ON -DCMAKE_INSTALL_NAME_DIR=@rpath \
  "-DBUILD_EXTENSIONS=gds;fts" -DNEUG_HOST_PROTOC="$host_protoc"
cmake --build "$build" --target neug --parallel "$jobs"
library="$build/src/libneug.dylib"
xcrun lipo "$library" -verify_arch arm64
# 两个目标都使用 ARM64，还要核对 Mach-O 文件记录的平台。
xcrun vtool -show-build "$library" | awk -v p="$platform" '$1 == "platform" && $2 == p { ok = 1 } END { exit !ok }' ||
  fail "产物的平台与 $sdk 不符。"
xcrun nm -gjU "$library" > "$build/exported-symbols.txt"
while read -r symbol; do
  grep -Fxq "_$symbol" "$build/exported-symbols.txt" || fail "iOS 库缺少 C 接口：$symbol"
done < "$build/src/c_api.symbols"
xcrun otool -L "$library" > "$build/dependencies.txt"
awk 'NR > 2 && $1 !~ "^(/usr/lib/|/System/Library/)" { print "意外的动态库依赖：" $1; error = 1 } END { exit error }' "$build/dependencies.txt"
echo "iOS $target build completed: $library"
if [[ -f "$dart_sdk/tool/stage_library.py" ]]; then
  python3 "$dart_sdk/tool/stage_library.py" "ios_arm64_$target" "$library"
fi
