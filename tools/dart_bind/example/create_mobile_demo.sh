#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 1 || -e "$1" || -L "$1" ]]; then
  echo 'Usage: bash create_mobile_demo.sh <new project directory>' >&2
  exit 1
fi

example_dir="$(cd "$(dirname "$0")" && pwd)"
sdk_dir="$(cd "$example_dir/.." && pwd)"
flutter create --empty --platforms=android,ios --no-pub \
  --project-name neug_mobile_demo "$1"
cd "$1"
cp "$example_dir/mobile_smoke.dart" lib/mobile_smoke.dart

python3 - "$sdk_dir" <<'PY'
import json
import re
import sys
from pathlib import Path

pubspec = Path('pubspec.yaml')
dependency = f'dependencies:\n  neug:\n    path: {json.dumps(sys.argv[1])}\n'
pubspec.write_text(pubspec.read_text().replace('dependencies:\n', dependency, 1))

android = Path('android/app/build.gradle.kts')
android.write_text(android.read_text().replace('minSdk = flutter.minSdkVersion', 'minSdk = 24'))

ios = Path('ios/Runner.xcodeproj/project.pbxproj')
ios.write_text(re.sub(r'IPHONEOS_DEPLOYMENT_TARGET = [\d.]+;', 'IPHONEOS_DEPLOYMENT_TARGET = 15.0;', ios.read_text()))
PY

cat > lib/main.dart <<'DART'
import 'package:flutter/material.dart';

import 'mobile_smoke.dart';

void main() {
  WidgetsFlutterBinding.ensureInitialized();
  final result = runMobileExample();
  runApp(
    MaterialApp(
      home: Scaffold(
        appBar: AppBar(title: const Text('NeuG Mobile Demo')),
        body: Center(
          child: FutureBuilder<List<String>>(
            future: result,
            builder: (context, snapshot) {
              if (snapshot.hasError) return Text('Failed: ${snapshot.error}');
              if (snapshot.hasData) return Text(snapshot.data!.join('\n'));
              return const CircularProgressIndicator();
            },
          ),
        ),
      ),
    ),
  );
}
DART
