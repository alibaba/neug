#!/usr/bin/env bash
set -euo pipefail
if [[ $# != 1 ]]; then
  echo 'Usage: bash tests/mobile/prepare.sh <new project directory>' >&2
  exit 1
fi
tests="$(cd "$(dirname "$0")" && pwd)"
sdk="${NEUG_DART_SDK:-$tests/../../tools/dart_bind}"
bash "$sdk/example/create_mobile_demo.sh" "$1"
cd "$1"
mkdir -p integration_test
cp "$tests/neug_mobile_test.dart" integration_test/
flutter pub add 'dev:integration_test:{sdk: flutter}'
