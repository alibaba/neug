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

import datetime
import json
import random

import pytest
from conftest import cypher_path

from neug.database import Database


def assert_query(conn, predicate, expected, *, parameters=None, indexed=True):
    query = f"MATCH (n:Person) WHERE {predicate} RETURN n.id ORDER BY n.id"
    assert list(conn.execute(query, parameters=parameters)) == expected
    plan = conn.execute("EXPLAIN " + query, parameters=parameters)
    list(plan)
    assert ("RangeIndexScanOpr" in plan.get_profile_text()) == indexed


@pytest.mark.parametrize("threshold", [None, 0, 2, 10000])
def test_in_bound_collections_preserve_values_and_parameter_rebinding(
    tmp_path, threshold
):
    db = Database(str(tmp_path), mode="w", checkpoint_on_close=False)
    conn = db.connect()
    conn.execute("CREATE NODE TABLE Person(id INT64, age INT64, PRIMARY KEY(id))")
    for key in range(8):
        conn.execute(f"CREATE (:Person {{id: {key}, age: {key % 4}}})")
    if threshold is not None:
        conn.execute(
            "CREATE INDEX person_age ON Person USING RANGE (age) "
            f"WITH (scan_threshold = {threshold})"
        )
    for value in [3, 1, 2, 3]:
        expected = [[key] for key in range(8) if key % 4 == value]
        assert (
            list(
                conn.execute(
                    "MATCH (n:Person) WHERE n.age IN "
                    "[CAST($key, 'INT64'), CAST($key, 'INT64'), NULL] "
                    "RETURN n.id ORDER BY n.id",
                    parameters={"key": value},
                )
            )
            == expected
        )
        assert (
            list(
                conn.execute(
                    "MATCH (n:Person) WHERE n.age IN $keys RETURN n.id ORDER BY n.id",
                    parameters={"keys": [value, value, None]},
                )
            )
            == expected
        )
    assert list(
        conn.execute(
            "MATCH (n:Person) WHERE n.age IN [n.id, 99] RETURN n.id ORDER BY n.id"
        )
    ) == [[0], [1], [2], [3]]
    assert list(
        conn.execute("RETURN 3 IN [3, NULL], 2 IN [3, NULL], NULL IN [3, NULL]")
    ) == [[True, None, None]]
    assert list(
        conn.execute(
            "MATCH (n:Person) WHERE n.age IN $keys RETURN count(n)",
            parameters={"keys": []},
        )
    ) == [[0]]
    conn.close()
    db.close()


@pytest.mark.parametrize("threshold", [0, 1023, 1024, 10000])
def test_large_candidates_match_scan_after_updates_and_deletes(tmp_path, threshold):
    db = Database(str(tmp_path), mode="w", checkpoint_on_close=False)
    conn = db.connect()
    conn.execute("CREATE NODE TABLE Person(id INT64, age INT64, PRIMARY KEY(id))")
    source = tmp_path / "person.csv"
    source.write_text("id,age\n" + "".join(f"{i},{1023 - i}\n" for i in range(1024)))
    conn.execute(f"COPY Person FROM {cypher_path(source)} (HEADER = true, DELIM = ',')")
    conn.execute(
        "CREATE INDEX person_age ON Person USING RANGE (age) "
        f"WITH (scan_threshold = {threshold})"
    )
    # Updates leave stale raw index IDs; deletes leave invisible candidates.
    conn.execute("MATCH (n:Person) WHERE n.id % 7 = 0 SET n.age = 512")
    conn.execute("MATCH (n:Person) WHERE n.id % 11 = 0 DELETE n")
    predicates = [
        "n.age >= 0",
        "n.age >= 256 AND n.age <= 768",
        "n.age = 512",
        "n.age IN [512, 512, 256, NULL, 768]",
        "n.age IN []",
    ]
    indexed = []
    for predicate in predicates:
        query = f"MATCH (n:Person) WHERE {predicate} RETURN n.id"
        values = list(conn.execute(query))
        assert len(values) == len({row[0] for row in values})
        indexed.append(sorted(values))
    conn.execute("DROP INDEX person_age")
    for predicate, expected in zip(predicates, indexed):
        assert (
            sorted(conn.execute(f"MATCH (n:Person) WHERE {predicate} RETURN n.id"))
            == expected
        )
    conn.close()
    db.close()


def test_range_index_queries_and_reopen(tmp_path):
    db = Database(db_path=str(tmp_path), mode="w")
    conn = db.connect()
    conn.execute("CREATE NODE TABLE Person(id INT64, age INT64, PRIMARY KEY(id))")
    conn.execute(
        "CREATE (:Person {id: 1, age: 30}), (:Person {id: 2, age: 20}), "
        "(:Person {id: 3, age: 25}), (:Person {id: 4, age: 25}), (:Person {id: 5})"
    )
    ddl = "CREATE INDEX person_age IF NOT EXISTS ON Person USING RANGE (age)"
    conn.execute(ddl)
    conn.execute(ddl)

    assert_query(conn, "25 = n.age", [[3], [4]])
    assert_query(conn, "n.age IN [25, NULL, 20, 25]", [[2], [3], [4]])
    assert_query(conn, "n.age IN $ages", [[1], [2]], parameters={"ages": [30, 20, 30]})
    assert_query(conn, "n.age > 20 AND (n.age >= 25 AND 30 > n.age)", [[3], [4]])
    assert_query(conn, "n.age >= 25 AND n.age > 25", [[1]])
    assert_query(conn, "n.age < 25 AND n.age >= 25", [])
    assert_query(conn, "n.age <= 20 OR n.age > 25", [[1], [2], [5]], indexed=False)
    assert_query(conn, "n.age >= 25 AND (n.id < 3 OR n.id > 3)", [[1], [4]])
    assert_query(
        conn,
        "n.age > $lower AND n.age <= $upper",
        [[3], [4]],
        parameters={"lower": 20, "upper": 25},
    )

    conn.execute("CREATE (:Person {id: 6, age: 35})")
    conn.execute("CREATE (:Person {id: 8})")
    conn.execute("MATCH (n:Person) WHERE n.id = 1 SET n.age = 10")
    conn.execute("MATCH (n:Person) WHERE n.id = 3 SET n.age = 20")
    conn.execute("MATCH (n:Person) WHERE n.id = 4 DELETE n")
    assert_query(conn, "n.age >= 25", [[6]])
    assert_query(conn, "n.age = 0", [[5], [8]])
    assert_query(conn, "n.age = 20", [[2], [3]])
    conn.close()
    db.close()

    db = Database(db_path=str(tmp_path), mode="w")
    conn = db.connect()
    assert_query(conn, "n.age >= 25", [[6]])
    conn.execute("CREATE (:Person {id: 7, age: 35})")
    assert_query(conn, "n.age >= 25", [[6], [7]])
    conn.execute("DROP INDEX person_age")
    assert_query(conn, "n.age >= 25", [[6], [7]], indexed=False)
    conn.close()
    db.close()


@pytest.mark.parametrize(
    "type_name", ["INT32", "INT64", "UINT32", "UINT64", "FLOAT", "DOUBLE"]
)
def test_range_index_numeric_properties(tmp_path, type_name):
    db = Database(db_path=str(tmp_path), mode="w")
    conn = db.connect()
    conn.execute(
        f"CREATE NODE TABLE Person(id INT64, age {type_name}, PRIMARY KEY(id))"
    )
    conn.execute(
        "CREATE (:Person {id: 1, age: 20}), (:Person {id: 2, age: 25}), "
        "(:Person {id: 3, age: 30})"
    )
    conn.execute(
        "CREATE INDEX person_age ON Person USING RANGE (age) "
        "WITH (scan_threshold = 2)"
    )
    assert_query(conn, "n.age >= 20", [[1], [2], [3]])
    assert_query(conn, "n.age > 20 AND n.age <= 25", [[2]])
    assert_query(conn, "n.age = 25", [[2]])
    assert_query(conn, f"n.age IN CAST([25, 30, 25], '{type_name}[]')", [[2], [3]])
    if type_name == "INT32":
        assert_query(conn, "n.age IN [25, 30, 4294967296]", [[2], [3]])
    if type_name == "FLOAT":
        assert_query(
            conn, "n.age IN CAST([25, 30], 'DOUBLE[]')", [[2], [3]], indexed=False
        )
    conn.close()
    db.close()

    db = Database(db_path=str(tmp_path), mode="w")
    conn = db.connect()
    assert_query(conn, "n.age >= 20", [[1], [2], [3]])
    assert_query(conn, "n.age > 20 AND n.age <= 25", [[2]])
    assert_query(conn, "n.age = 25", [[2]])
    assert_query(conn, f"n.age IN CAST([25, 30, 25], '{type_name}[]')", [[2], [3]])
    conn.close()
    db.close()


def test_range_index_widened_integer_bounds(tmp_path):
    db = Database(db_path=str(tmp_path), mode="w", checkpoint_on_close=False)
    conn = db.connect()
    conn.execute("CREATE NODE TABLE Person(id INT64, age INT32, PRIMARY KEY(id))")
    conn.execute(
        "CREATE (:Person {id: 1, age: -2147483648}), (:Person {id: 2, age: 25}), "
        "(:Person {id: 3, age: 2147483647})"
    )
    conn.execute("CREATE INDEX person_age ON Person USING RANGE (age)")
    for predicate, bound, expected in (
        ("n.age = CAST($bound, 'INT64')", 25, [[2]]),
        ("n.age = CAST($bound, 'INT64')", 2147483648, []),
        ("n.age > CAST($bound, 'INT64')", 2147483648, []),
        ("CAST($bound, 'INT64') > n.age", -2147483649, []),
    ):
        assert_query(conn, predicate, expected, parameters={"bound": bound})
    assert_query(
        conn,
        "n.age > CAST($lower, 'INT64') AND CAST($upper, 'INT64') > n.age",
        [[1], [2], [3]],
        parameters={"lower": -2147483649, "upper": 2147483648},
    )
    conn.close()
    db.close()


def test_range_index_rejects_invalid_schema_and_options(tmp_path):
    db = Database(db_path=str(tmp_path), mode="w", checkpoint_on_close=False)
    conn = db.connect()
    conn.execute(
        "CREATE NODE TABLE Person(id INT64, age INT64, flag BOOL, PRIMARY KEY(id))"
    )
    for suffix in ("(flag)", "(id, age)"):
        with pytest.raises(
            RuntimeError, match="one numeric, STRING, DATE, or DATETIME property"
        ):
            conn.execute(f"CREATE INDEX invalid ON Person USING RANGE {suffix}")
    for options in (
        "unknown = 'value'",
        "scan_threshold = -1",
        "scan_threshold = '1.5'",
        "scan_threshold = ''",
        "scan_threshold = '18446744073709551615'",
        "scan_threshold = '18446744073709551616'",
        "scan_threshold = '2junk'",
    ):
        with pytest.raises(RuntimeError, match="scan_threshold"):
            conn.execute(
                f"CREATE INDEX invalid ON Person USING RANGE (age) WITH ({options})"
            )
    conn.close()
    db.close()


@pytest.mark.parametrize("threshold", [0, 2, 3, 100])
def test_range_index_threshold_results_and_reopen(tmp_path, threshold):
    db = Database(db_path=str(tmp_path), mode="w")
    conn = db.connect()
    conn.execute("CREATE NODE TABLE Person(id INT64, age INT64, PRIMARY KEY(id))")
    conn.execute("UNWIND [0,1,2,3,4,5] AS i CREATE (:Person {id:i, age:i % 2})")
    predicates = [
        "n.age = 0",  # duplicate keys: exactly/over the threshold
        "n.age IN [0, 0, 1]",  # cumulative budget, duplicate IN keys
        "n.age IN $ages",
        "n.age >= 0",
        "n.age >= 0 AND n.age < 1",
        "n.age >= 0 AND n.id % 2 = 1",  # residual predicate on fallback
        "n.age > 5",  # empty result even with threshold=0
        "n.age < 0",
    ]
    parameters = {"ages": [0, 1]}
    expected = [
        list(
            conn.execute(
                f"MATCH (n:Person) WHERE {p} RETURN n.id ORDER BY n.id",
                parameters=parameters,
            )
        )
        for p in predicates
    ]
    conn.execute(
        "CREATE INDEX person_age ON Person USING RANGE (age) "
        f"WITH (scan_threshold = {threshold})"
    )
    for reopen in [False, True]:
        if reopen:
            conn.close()
            db.close()
            db = Database(db_path=str(tmp_path), mode="w")
            conn = db.connect()
        options = list(conn.execute("CALL show_indexes() RETURN options"))
        assert json.loads(options[0][0])["scan_threshold"] == str(threshold)
        for predicate, rows in zip(predicates, expected):
            assert_query(conn, predicate, rows, parameters=parameters)
    # Update-mode COW and a deletion preserve fallback results and metadata.
    conn.execute("MATCH (n:Person) WHERE n.id = 0 SET n.age = 1")
    conn.execute("MATCH (n:Person) WHERE n.id = 1 DELETE n")
    assert_query(conn, "n.age >= 0", [[0], [2], [3], [4], [5]])
    assert_query(conn, "n.age = 1", [[0], [3], [5]])
    conn.close()
    db.close()


@pytest.mark.parametrize("threshold", [0, 10000])
@pytest.mark.parametrize("checkpoint", [True, False])
@pytest.mark.parametrize(
    "type_name,early,middle,late",
    [
        (
            "DATETIME",
            "1969-12-31 23:59:59.999",
            "1970-01-01 00:00:00.000",
            "1970-01-01 00:00:00.001",
        ),
    ],
)
def test_range_index_temporal_properties(
    tmp_path, checkpoint, type_name, early, middle, late, threshold
):
    db = Database(str(tmp_path), mode="w", checkpoint_on_close=checkpoint)
    conn = db.connect()
    conn.execute(
        f"CREATE NODE TABLE Person(id INT64, age {type_name}, PRIMARY KEY(id))"
    )
    for key, value in enumerate([early, middle, late, middle]):
        conn.execute(
            f"CREATE (:Person {{id: $id, age: CAST($value, '{type_name}')}})",
            parameters={"id": key, "value": value},
        )
    checks = [
        (f"n.age = CAST($value, '{type_name}')", {"value": middle}, [[1], [3]]),
        (f"n.age = {type_name}('{middle}')", {}, [[1], [3]]),
        (f"{type_name}('{middle}') = n.age", {}, [[1], [3]]),
        (f"n.age < CAST($value, '{type_name}')", {"value": middle}, [[0]]),
        (f"n.age > CAST($value, '{type_name}')", {"value": middle}, [[2]]),
        (
            f"n.age >= CAST($lower, '{type_name}') AND n.age < CAST($upper, '{type_name}')",
            {"lower": early, "upper": late},
            [[0], [1], [3]],
        ),
        (
            f"n.age IN CAST($values, '{type_name}[]')",
            {"values": [early, late, early]},
            [[0], [2]],
        ),
    ]
    for predicate, parameters, expected in checks:
        assert_query(conn, predicate, expected, parameters=parameters, indexed=False)
    conn.execute(
        "CREATE INDEX person_time ON Person USING RANGE (age) "
        f"WITH (scan_threshold = {threshold})"
    )
    for predicate, parameters, expected in checks:
        assert_query(conn, predicate, expected, parameters=parameters)
    conn.begin_transaction()
    conn.execute(
        f"MATCH (n:Person) WHERE n.id = 0 SET n.age = CAST($value, '{type_name}')",
        parameters={"value": late},
    )
    assert_query(
        conn,
        f"n.age = CAST($value, '{type_name}')",
        [[0], [2]],
        parameters={"value": late},
    )
    conn.rollback()
    assert_query(
        conn, f"n.age = CAST($value, '{type_name}')", [[0]], parameters={"value": early}
    )
    conn.execute(
        f"MATCH (n:Person) WHERE n.id = 0 SET n.age = CAST($value, '{type_name}')",
        parameters={"value": late},
    )
    conn.execute("MATCH (n:Person) WHERE n.id = 3 DELETE n")
    conn.execute(
        f"CREATE (:Person {{id: 4, age: CAST($value, '{type_name}')}})",
        parameters={"value": late},
    )
    assert_query(
        conn,
        f"n.age = CAST($value, '{type_name}')",
        [[0], [2], [4]],
        parameters={"value": late},
    )
    conn.close()
    db.close()

    db = Database(str(tmp_path), mode="w")
    conn = db.connect()
    assert_query(
        conn,
        f"n.age = CAST($value, '{type_name}')",
        [[0], [2], [4]],
        parameters={"value": late},
    )
    assert_query(
        conn, f"n.age < CAST($value, '{type_name}')", [[1]], parameters={"value": late}
    )
    conn.execute(
        f"CREATE (:Person {{id: 5, age: CAST($value, '{type_name}')}})",
        parameters={"value": early},
    )
    assert_query(
        conn, f"n.age = CAST($value, '{type_name}')", [[5]], parameters={"value": early}
    )
    conn.close()
    db.close()


@pytest.mark.parametrize("checkpoint", [True, False])
@pytest.mark.parametrize("type_name", ["DATETIME"])
def test_temporal_range_index_matches_calendar_oracle(tmp_path, type_name, checkpoint):
    db = Database(str(tmp_path), mode="w", checkpoint_on_close=checkpoint)
    conn = db.connect()
    conn.execute(
        f"CREATE NODE TABLE Person(id INT64, age {type_name}, PRIMARY KEY(id))"
    )
    rng = random.Random(1060)
    epoch = datetime.datetime(1970, 1, 1)
    anchors = [
        datetime.datetime(1600, 2, 29, 13),
        epoch - datetime.timedelta(milliseconds=1),
        epoch,
        epoch + datetime.timedelta(hours=13),
        datetime.datetime(2000, 2, 29, 23, 59, 59, 999000),
        datetime.datetime(2999, 1, 1, 12),
    ]
    raw_values = anchors * 2 + [
        epoch
        + datetime.timedelta(
            days=rng.randrange(-100000, 100000), milliseconds=rng.randrange(86400000)
        )
        for _ in range(116)
    ]

    def sql_value(text):
        return f"CAST({text}, '{type_name}')"

    def text(value):
        return value.isoformat(sep=" ", timespec="milliseconds")

    def calendar(value):
        return value

    values = {key: calendar(value) for key, value in enumerate(raw_values)}
    zero = sql_value(f"'{text(anchors[2])}'")
    assert list(conn.execute(f"RETURN CAST({zero} - {zero}, 'INT64')")) == [[0]]
    for key, value in enumerate(raw_values):
        conn.execute(
            f"CREATE (:Person {{id: $id, age: {sql_value('$value')}}})",
            parameters={"id": key, "value": text(value)},
        )

    def check(indexed):
        for anchor in anchors:
            expected_value = calendar(anchor)
            parameter = sql_value("$value")
            literal = sql_value(f"'{text(anchor)}'")
            for bound in (literal, parameter):
                for operator, condition in (
                    ("=", lambda value: value == expected_value),
                    (">", lambda value: value > expected_value),
                    ("<=", lambda value: value <= expected_value),
                ):
                    expected = [
                        [key]
                        for key, value in sorted(values.items())
                        if condition(value)
                    ]
                    assert_query(
                        conn,
                        f"n.age {operator} {bound}",
                        expected,
                        parameters={"value": text(anchor)},
                        indexed=indexed,
                    )
            assert_query(
                conn,
                f"{parameter} < n.age",
                [
                    [key]
                    for key, value in sorted(values.items())
                    if value > expected_value
                ],
                parameters={"value": text(anchor)},
                indexed=indexed,
            )
        lower, upper = calendar(anchors[1]), calendar(anchors[4])
        assert_query(
            conn,
            f"n.age >= {sql_value('$lower')} AND n.age < {sql_value('$upper')}",
            [[key] for key, value in sorted(values.items()) if lower <= value < upper],
            parameters={"lower": text(anchors[1]), "upper": text(anchors[4])},
            indexed=indexed,
        )
        members = {calendar(anchors[2]), calendar(anchors[4])}
        assert_query(
            conn,
            f"n.age IN [{sql_value('$a')}, {sql_value('$b')}, {sql_value('$a')}, "
            f"CAST(NULL, '{type_name}')]",
            [[key] for key, value in sorted(values.items()) if value in members],
            parameters={"a": text(anchors[2]), "b": text(anchors[4])},
            indexed=indexed,
        )

    check(indexed=False)
    conn.execute("CREATE INDEX temporal_age ON Person USING RANGE (age)")
    check(indexed=True)
    changed = datetime.datetime(2000, 3, 1, 13)
    conn.begin_transaction()
    conn.execute(
        f"MATCH (n:Person) WHERE n.id = 0 SET n.age = {sql_value('$value')}",
        parameters={"value": text(changed)},
    )
    conn.rollback()
    check(indexed=True)
    conn.execute(
        f"MATCH (n:Person) WHERE n.id = 0 SET n.age = {sql_value('$value')}",
        parameters={"value": text(changed)},
    )
    values[0] = calendar(changed)
    conn.execute("MATCH (n:Person) WHERE n.id = 1 DELETE n")
    del values[1]
    check(indexed=True)
    conn.close()
    db.close()
    db = Database(str(tmp_path), mode="w", checkpoint_on_close=checkpoint)
    conn = db.connect()
    check(indexed=True)
    conn.execute("DROP INDEX temporal_age")
    check(indexed=False)
    conn.close()
    db.close()


def query(conn, predicate, parameters=None, *, indexed=True):
    text = f"MATCH (n:Doc) WHERE {predicate} RETURN n.id ORDER BY n.id"
    result = conn.execute("PROFILE " + text, parameters=parameters)
    rows = list(result)
    assert ("RangeIndexScanOpr" in result.get_profile_text()) == indexed
    return rows


@pytest.mark.parametrize("threshold", [0, 10000])
@pytest.mark.parametrize("checkpoint", [True, False])
def test_string_index_lifecycle(tmp_path, checkpoint, threshold):
    db = Database(str(tmp_path), mode="w", checkpoint_on_close=checkpoint)
    conn = db.connect()
    conn.execute("CREATE NODE TABLE Doc(id INT64, uri STRING, PRIMARY KEY(id))")
    paths = ["", "/path/a", "/path/a/file", "/path/a/file", "/path/b", "/路径/文档"]
    for key, path in enumerate(paths):
        conn.execute(
            "CREATE (:Doc {id: $id, uri: $uri})",
            parameters={"id": key, "uri": path},
        )
    cases = [
        ("n.uri = $value", "/path/a/file", [[2], [3]]),
        ("$value = n.uri", "/path/a", [[1]]),
        ("n.uri STARTS WITH $value", "/path/a", [[1], [2], [3]]),
        ("n.uri STARTS WITH $value", "", [[i] for i in range(6)]),
        ("n.uri STARTS WITH $value", "/missing", []),
        ("n.uri STARTS WITH $value", "/路径/", [[5]]),
        ("n.uri >= $value AND n.uri < '/path/b'", "/path/a", [[1], [2], [3]]),
    ]
    for predicate, value, expected in cases:
        assert query(conn, predicate, {"value": value}, indexed=False) == expected
    conn.execute(
        "CREATE INDEX doc_uri ON Doc USING RANGE (uri) "
        f"WITH (scan_threshold = {threshold})"
    )
    for predicate, value, expected in cases:
        assert (
            query(
                conn,
                predicate,
                {"value": value},
                indexed=True,
            )
            == expected
        )
    assert query(conn, "n.uri STARTS WITH '/path/a' AND n.id <> 2") == [[1], [3]]
    assert query(
        conn, "n.uri STARTS WITH '/path/a' OR n.uri = '/path/b'", indexed=False
    ) == [[1], [2], [3], [4]]
    assert query(conn, "n.uri ENDS WITH '/file'", indexed=False) == [[2], [3]]
    assert query(conn, "n.uri CONTAINS 'path'", indexed=False) == [[1], [2], [3], [4]]
    assert query(
        conn,
        "n.uri >= '/path/a' AND n.uri < '/path/b' AND n.uri STARTS WITH '/path/a/'",
        indexed=True,
    ) == [[2], [3]]

    conn.begin_transaction()
    conn.execute("MATCH (n:Doc) WHERE n.id = 1 SET n.uri = '/aborted'")
    conn.execute("MATCH (n:Doc) WHERE n.id = 2 DELETE n")
    conn.execute("CREATE (:Doc {id: 6, uri: '/aborted/new'})")
    assert query(conn, "n.uri STARTS WITH $prefix", {"prefix": "/aborted"}) == [
        [1],
        [6],
    ]
    conn.rollback()
    assert query(conn, "n.uri = '/aborted'") == []
    assert query(conn, "n.uri = '/aborted/new'") == []
    assert query(conn, "n.uri = '/path/a/file'") == [[2], [3]]
    assert query(conn, "n.uri STARTS WITH $prefix", {"prefix": "/aborted"}) == []
    assert query(conn, "n.uri STARTS WITH '/path/a'") == [[1], [2], [3]]

    conn.execute("MATCH (n:Doc) WHERE n.id = 1 SET n.uri = '/path/b/moved'")
    conn.execute("MATCH (n:Doc) WHERE n.id = 2 DELETE n")
    conn.execute("CREATE (:Doc {id: 6, uri: '/path/a/new'})")
    assert query(conn, "n.uri STARTS WITH $prefix", {"prefix": "/path/a"}) == [[3], [6]]
    assert query(conn, "n.uri = '/path/a/file'") == [[3]]
    assert query(conn, "n.uri = '/path/a/new'") == [[6]]
    conn.close()
    db.close()

    db = Database(str(tmp_path), mode="w")
    conn = db.connect()
    assert query(conn, "n.uri STARTS WITH $prefix", {"prefix": "/path/a"}) == [[3], [6]]
    assert query(conn, "n.uri = '/path/a/file'") == [[3]]
    assert query(conn, "n.uri = '/path/b/moved'") == [[1]]
    conn.execute("CREATE (:Doc {id: 7, uri: '/path/a/reopened'})")
    assert query(conn, "n.uri = '/path/a/reopened'") == [[7]]
    assert query(conn, "n.uri STARTS WITH $prefix", {"prefix": "/path/a"}) == [
        [3],
        [6],
        [7],
    ]
    conn.execute("DROP INDEX doc_uri")
    assert query(
        conn, "n.uri STARTS WITH $prefix", {"prefix": "/path/a"}, indexed=False
    ) == [[3], [6], [7]]
    conn.close()
    db.close()


def test_string_bytes_and_parameter_prefix_bounds(tmp_path):
    db = Database(str(tmp_path), mode="w")
    conn = db.connect()
    conn.execute("CREATE NODE TABLE Doc(id INT64, uri STRING, PRIMARY KEY(id))")
    paths = ["", "a", "a\x00", "a\x00b", "a\x01b", "a.*[x]/file", "é/文档", "z"]
    for key, path in enumerate(paths):
        conn.execute(
            "CREATE (:Doc {id: $id, uri: $uri})",
            parameters={"id": key, "uri": path},
        )
    predicates = ["n.uri STARTS WITH $value", "n.uri = $value"]
    probes = ["", "a", "a\x00", "a\x01", "a.*[x]/", "é/", "missing"]
    baseline = {
        (predicate, probe): query(conn, predicate, {"value": probe}, indexed=False)
        for predicate in predicates
        for probe in probes
    }
    for (predicate, probe), actual in baseline.items():
        expected = [
            [key]
            for key, path in enumerate(paths)
            if (path.startswith(probe) if "STARTS WITH" in predicate else path == probe)
        ]
        assert actual == expected
    conn.execute("CREATE INDEX doc_uri ON Doc USING RANGE (uri)")
    for (predicate, probe), expected in baseline.items():
        assert (
            query(
                conn,
                predicate,
                {"value": probe},
                indexed=True,
            )
            == expected
        )
    # Explicit EXPLAIN coverage supplements PROFILE assertions in query().
    plan = conn.execute("EXPLAIN MATCH (n:Doc) WHERE n.uri STARTS WITH 'a' RETURN n")
    list(plan)
    assert "RangeIndexScanOpr" in plan.get_profile_text()
    conn.close()
    db.close()


def test_string_index_default_and_parameter_list(tmp_path):
    db = Database(str(tmp_path), mode="w")
    writer = db.connect()
    writer.execute("CREATE NODE TABLE Doc(id INT64, uri STRING, PRIMARY KEY(id))")
    writer.execute("CREATE (:Doc {id: 0}), (:Doc {id: 1, uri: '/before'})")
    values = {"values": ["", "/before", "/before"]}
    assert query(writer, "n.uri IN $values", values, indexed=False) == [[0], [1]]
    writer.execute("CREATE INDEX doc_uri ON Doc USING RANGE (uri)")
    assert query(writer, "n.uri = ''") == [[0]]
    assert query(writer, "n.uri IN $values", values) == [[0], [1]]
    writer.close()
    db.close()


@pytest.mark.parametrize("threshold", [0, 2, 3, 10000])
def test_dynamic_prefix_cached_bounds_and_residuals(tmp_path, threshold):
    db = Database(str(tmp_path), mode="w")
    conn = db.connect()
    conn.execute("CREATE NODE TABLE Doc(id INT64, uri STRING, PRIMARY KEY(id))")
    paths = [
        "",
        "abc",
        "abc/file",
        "abc/file",
        "abd",
        "ABC",
        "a\x00b",
        "a\x01b",
        "a.*[x]/file",
        "文/档",
        "é/file",
        "\x7f/file",
        "\u07ff/file",
        "\ud7ff/file",
        "\uffff/file",
        "\U0010ffff/file",
        "a\U0010ffff/file",
    ]
    for key, path in enumerate(paths):
        conn.execute(
            "CREATE (:Doc {id: $id, uri: $uri})", parameters={"id": key, "uri": path}
        )
    probes = [
        "abc",
        "abd",
        "",
        "missing",
        "a\x00",
        "a\x01",
        "a.*[x]/",
        "文",
        "é",
        "\x7f",
        "\u07ff",
        "\ud7ff",
        "\uffff",
        "\U0010ffff",
        "a\U0010ffff",
        "abc",
    ]
    predicates = [
        "n.uri STARTS WITH $prefix",
        "starts_with(n.uri, $prefix)",
        "n.uri STARTS WITH CAST($prefix, 'STRING')",
        "n.uri STARTS WITH $prefix AND n.id <> 2",
    ]
    baseline = {}
    for predicate in predicates:
        for prefix in probes:
            expected = [
                [key]
                for key, path in enumerate(paths)
                if path.startswith(prefix) and ("<> 2" not in predicate or key != 2)
            ]
            baseline[predicate, prefix] = expected
            assert query(conn, predicate, {"prefix": prefix}, indexed=False) == expected
    conn.execute(
        "CREATE INDEX doc_uri ON Doc USING RANGE (uri) "
        f"WITH (scan_threshold = {threshold})"
    )
    for predicate in predicates:
        for prefix in probes:
            assert (
                query(conn, predicate, {"prefix": prefix})
                == baseline[predicate, prefix]
            )
    assert (
        query(conn, "n.uri STARTS WITH CAST($prefix, 'STRING')", {"prefix": None}) == []
    )
    assert query(
        conn, "n.uri STARTS WITH $prefix OR n.id = 4", {"prefix": "abc"}, indexed=False
    ) == [[1], [2], [3], [4]]
    # A row-dependent prefix must remain a scan.
    assert query(conn, "n.uri STARTS WITH n.uri", indexed=False) == [
        [key] for key in range(len(paths))
    ]
    conn.close()
    db.close()


def test_dynamic_prefix_wide_varchar(tmp_path):
    db = Database(str(tmp_path), mode="w")
    conn = db.connect()
    conn.execute("CREATE NODE TABLE Doc(id INT64, uri VARCHAR(2048), PRIMARY KEY(id))")
    paths = ["a" * 1023 + "/one", "a" * 512 + "b/two", "a" * 1023 + "/three"]
    for key, path in enumerate(paths):
        conn.execute(
            "CREATE (:Doc {id: $id, uri: $uri})", parameters={"id": key, "uri": path}
        )
    assert list(conn.execute("MATCH (n:Doc) RETURN n.uri ORDER BY n.id")) == [
        [path] for path in paths
    ]
    for indexed in [False, True]:
        if indexed:
            conn.execute("CREATE INDEX doc_uri ON Doc USING RANGE (uri)")
        for prefix in ["a" * size for size in [255, 256, 257, 512, 513, 1023, 1024]]:
            assert query(
                conn, "n.uri STARTS WITH $prefix", {"prefix": prefix}, indexed=indexed
            ) == [[key] for key, path in enumerate(paths) if path.startswith(prefix)]
    conn.close()
    db.close()


def test_literal_prefix_range_bounds(tmp_path):
    db = Database(str(tmp_path), mode="w")
    conn = db.connect()
    conn.execute("CREATE NODE TABLE Doc(id INT64, uri STRING, PRIMARY KEY(id))")
    probes = [
        "abc",
        "",
        "missing",
        "a\x00",
        "a\x01",
        "a.*[x]/",
        "文",
        "é",
        "\x7f",
        "\u07ff",
        "\ud7ff",
        "\uffff",
        "\U0010ffff",
        "a\U0010ffff",
    ]
    paths = ["abb", "abd", "ABC", "ab", "z"]
    for prefix in probes:
        paths.extend([prefix, prefix + "file", prefix + "\x00", prefix + "文"])
    for key, path in enumerate(paths):
        conn.execute(
            "CREATE (:Doc {id: $id, uri: $uri})", parameters={"id": key, "uri": path}
        )

    def predicate(prefix):
        literal = prefix.replace("\\", "\\\\").replace("'", "\\'")
        return f"n.uri STARTS WITH '{literal}'"

    for prefix in probes:
        expected = [[i] for i, path in enumerate(paths) if path.startswith(prefix)]
        assert query(conn, predicate(prefix), indexed=False) == expected
    conn.execute("CREATE INDEX doc_uri ON Doc USING RANGE (uri)")
    for prefix in probes:
        expected = [[i] for i, path in enumerate(paths) if path.startswith(prefix)]
        assert query(conn, predicate(prefix)) == expected
    assert query(conn, "starts_with(n.uri, 'abc')") == [
        [i] for i, path in enumerate(paths) if path.startswith("abc")
    ]
    assert query(conn, "n.uri STARTS WITH NULL") == []
    # Dynamic prefixes must not freeze the first parameter in the cached plan.
    for prefix in ["abc", "abd", "文", "", "missing"]:
        expected = [[i] for i, path in enumerate(paths) if path.startswith(prefix)]
        assert (
            query(conn, "n.uri STARTS WITH $prefix", {"prefix": prefix}, indexed=True)
            == expected
        )
    assert query(conn, "n.uri STARTS WITH 'abc' AND n.uri < 'abcfile'") == [
        [i]
        for i, path in enumerate(paths)
        if path.startswith("abc") and path < "abcfile"
    ]
    conn.close()
    db.close()
