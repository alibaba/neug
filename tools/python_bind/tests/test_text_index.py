#!/usr/bin/env python3
# Copyright 2020 Alibaba Group Holding Limited.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import pytest

from neug.database import Database


def query(conn, predicate, parameters=None, *, index="Text"):
    text = f"MATCH (n:Doc) WHERE {predicate} RETURN n.id ORDER BY n.id"
    result = conn.execute("PROFILE " + text, parameters=parameters)
    rows = list(result)
    profile = result.get_profile_text()
    assert ("RangeIndexScanOpr" in profile) == (index == "Range")
    assert ("TextIndexScanOpr" in profile) == (index == "Text")
    return rows


def test_text_index_routing_and_residuals(tmp_path):
    db = Database(str(tmp_path), mode="w")
    conn = db.connect()
    conn.execute("CREATE NODE TABLE Doc(id INT64, uri STRING, PRIMARY KEY(id))")
    paths = [
        "abcd",
        "abcXbcd",
        "xabcd",
        "abcdx",
        "",
        "ab",
        "aaaaa",
        "甲乙丙丁",
        "x\x00\x01y",
        "中a😀文b",
    ]
    for key, path in enumerate(paths):
        conn.execute(
            "CREATE (:Doc {id: $id, uri: $uri})", parameters={"id": key, "uri": path}
        )
    conn.execute("CREATE INDEX doc_text ON Doc USING TEXT (uri)")
    for both in [False, True]:
        if both:
            conn.execute("CREATE INDEX doc_range ON Doc USING RANGE (uri)")
        for predicate, expected in [
            ("'abcd' = n.uri", [[0]]),
            ("n.uri = ''", [[4]]),
            (
                "n.uri IN ['ab', 'abcd', CAST(NULL, 'STRING'), 'ab', 'aaaaa']",
                [[0], [5], [6]],
            ),
            ("n.uri STARTS WITH 'abcd'", [[0], [3]]),
            ("n.uri STARTS WITH 'ab'", [[0], [1], [3], [5]]),
        ]:
            assert query(conn, predicate, index="Range" if both else "Text") == expected
        for predicate, expected in [
            ("n.uri ENDS WITH 'abcd'", [[0], [2]]),
            ("n.uri CONTAINS 'abcd'", [[0], [2], [3]]),
            ("n.uri CONTAINS 'aaaa'", [[6]]),
            ("n.uri CONTAINS '乙丙丁'", [[7]]),
            ("n.uri CONTAINS 'a😀文'", [[9]]),
            ("n.uri CONTAINS '丙丁'", [[7]]),
            ("n.uri ENDS WITH '丙丁'", [[7]]),
            ("n.uri CONTAINS ''", [[i] for i in range(len(paths))]),
        ]:
            assert query(conn, predicate) == expected
    conn.execute("DROP INDEX doc_range")
    for op, matches in [
        ("CONTAINS", str.__contains__),
        ("STARTS WITH", str.startswith),
        ("ENDS WITH", str.endswith),
    ]:
        for value in ["abcd", "ab", "", "甲乙丙", "aaaa", "missing", "\x00\x01y"]:
            assert query(conn, f"n.uri {op} $v", {"v": value}) == [
                [i] for i, path in enumerate(paths) if matches(path, value)
            ]
    assert query(
        conn,
        "n.uri IN $items",
        {"items": ["ab", "ab", "abcd"]},
    ) == [[0], [5]]
    conn.execute("DROP INDEX doc_text")
    assert query(conn, "n.uri CONTAINS 'abcd'", index=None) == [[0], [2], [3]]
    conn.close()
    db.close()


@pytest.mark.parametrize(
    "checkpoint, threshold", [(True, 10000), (False, 10000), (False, 1)]
)
def test_text_index_mutation_and_reopen(tmp_path, checkpoint, threshold):
    db = Database(str(tmp_path), mode="w", checkpoint_on_close=checkpoint)
    conn = db.connect()
    conn.execute("CREATE NODE TABLE Doc(id INT64, uri STRING, PRIMARY KEY(id))")
    for spec in ["(id)", "(uri, id)", "(uri) WITH (ngram_size = 0)"]:
        with pytest.raises(RuntimeError, match="TEXT"):
            conn.execute(f"CREATE INDEX bad ON Doc USING TEXT {spec}")
    conn.execute(
        "CREATE INDEX doc_text ON Doc USING TEXT (uri) "
        f"WITH (ngram_size = 2, scan_threshold = {threshold})"
    )
    conn.execute("CREATE (:Doc {id: 0, uri: '甲乙'}), (:Doc {id: 1, uri: 'x甲乙'})")
    conn.begin_transaction()
    conn.execute("MATCH (n:Doc) WHERE n.id = 0 SET n.uri = 'ab'")
    conn.rollback()
    assert query(conn, "n.uri CONTAINS '甲乙'") == [
        [0],
        [1],
    ]
    conn.execute("MATCH (n:Doc) WHERE n.id = 0 SET n.uri = '甲乙丙'")
    conn.execute("MATCH (n:Doc) WHERE n.id = 1 DELETE n")
    conn.close()
    db.close()
    db = Database(str(tmp_path), mode="w")
    conn = db.connect()
    assert query(conn, "n.uri ENDS WITH '乙丙'") == [[0]]
    assert query(conn, "n.uri CONTAINS '甲乙'") == [[0]]
    conn.close()
    db.close()
