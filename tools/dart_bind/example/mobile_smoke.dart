import 'dart:io';

import 'package:neug/neug.dart';

/// Runs the mobile example in an isolated database and returns the result to
/// display in the Flutter app.
Future<List<String>> runMobileExample() async {
  final directory = await Directory.systemTemp.createTemp('neug-mobile-');
  try {
    final database = await NeugDatabase.open(directory.path);
    try {
      await database.query(
        'CREATE NODE TABLE Photo(id INT64, caption STRING, PRIMARY KEY(id));',
      );
      await database.query('CREATE REL TABLE NEXT(FROM Photo TO Photo);');

      // The two photos and the relationship are committed together.
      await database.transaction((transaction) async {
        for (final (id, caption) in [(1, '海边有一座红色灯塔'), (2, '绿树旁有一座石塔')]) {
          await transaction.query(
            r'CREATE (:Photo {id: $id, caption: $caption});',
            parameters: {'id': id, 'caption': caption},
          );
        }
        await transaction.query(
          'MATCH (a:Photo {id: 1}), (b:Photo {id: 2}) '
          'CREATE (a)-[:NEXT]->(b);',
        );
      });

      await database.query(
        "CREATE INDEX photo_fts ON Photo USING FTS (caption) "
        "WITH (tokenizer = 'jieba', stopwords = 'jieba');",
      );
      await database.query(
        "CALL project_graph('photos', ['Photo'], {'[Photo, NEXT, Photo]': ''});",
      );
    } finally {
      await database.close();
    }

    final reopened = await NeugDatabase.open(directory.path);
    try {
      final captions = await reopened.query(
        r'MATCH (p:Photo) RETURN p.caption, bm25(p.caption, $term) AS score '
        'ORDER BY score ASC;',
        parameters: {'term': '灯塔'},
      );
      final distances = await reopened.query(
        "CALL bfs('photos', {source: '1', directed: true, concurrency: 2}) "
        'YIELD node, distance RETURN distance ORDER BY node.id;',
      );
      return [
        '灯塔: ${captions.rows.single.first}',
        'BFS: ${distances.rows.map((row) => row.single).join(', ')}',
      ];
    } finally {
      await reopened.close();
    }
  } finally {
    await directory.delete(recursive: true);
  }
}
