import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:integration_test/integration_test.dart';
import 'package:neug/neug.dart';
import 'package:neug_mobile_demo/main.dart' as app;

void main() {
  IntegrationTestWidgetsFlutterBinding.ensureInitialized();

  testWidgets('reopened database returns the FTS and BFS results', (
    tester,
  ) async {
    app.main();
    await tester.pumpAndSettle(
      const Duration(milliseconds: 100),
      EnginePhase.sendSemanticsUpdate,
      const Duration(minutes: 1),
    );
    expect(find.text('灯塔: 海边有一座红色灯塔\nBFS: 0, 1'), findsOneWidget);
  });

  testWidgets('a failed transaction leaves only the committed record', (
    _,
  ) async {
    final directory = await Directory.systemTemp.createTemp('neug-rollback-');
    addTearDown(() => directory.delete(recursive: true));
    final db = await NeugDatabase.open(directory.path);
    try {
      await db.query('CREATE NODE TABLE Photo(id INT64, PRIMARY KEY(id));');
      await db.query('CREATE (:Photo {id: 1});');
      final failure = StateError('cancel the second write');
      await expectLater(
        db.transaction<void>((tx) async {
          await tx.query('CREATE (:Photo {id: 2});');
          throw failure;
        }),
        throwsA(same(failure)),
      );
      final result = await db.query('MATCH (p:Photo) RETURN p.id;');
      expect(result.rows, [
        [1],
      ]);
    } finally {
      await db.close();
    }
  });
}
