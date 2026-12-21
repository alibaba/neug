#!/usr/bin/env python3
# -*- coding: utf-8 -*-
#
# Copyright 2020 Alibaba Group Holding Limited. All Rights Reserved.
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
#

import datetime
import logging
import shutil

import pytest
from conftest import HAS_LDBC
from conftest import LDBC_DIR
from conftest import ensure_result_cnt_gt_zero
from conftest import submit_cypher_query

from neug.database import Database
from neug.proto.error_pb2 import ERR_COMPILATION
from neug.proto.error_pb2 import ERR_INVALID_SCHEMA
from neug.proto.error_pb2 import ERR_NOT_SUPPORTED
from neug.proto.error_pb2 import ERR_QUERY_SYNTAX

logger = logging.getLogger(__name__)


@pytest.mark.parametrize("checkpoint", [True, False])
def test_date_normalization_is_idempotent(tmp_path, checkpoint):
    db = Database(str(tmp_path), mode="w", checkpoint_on_close=checkpoint)
    conn = db.connect()
    conn.execute(
        "CREATE NODE TABLE Event(id INT64 PRIMARY KEY, raw DATETIME, day DATE)"
    )
    inputs = [
        ("1970-01-01 12:00:00", datetime.datetime(1970, 1, 1)),
        ("1970-01-01 13:00:00", datetime.datetime(1970, 1, 1)),
        ("1969-12-31 23:59:59.999", datetime.datetime(1969, 12, 31)),
        ("1970-01-01 07:59:59.999+08:00", datetime.datetime(1969, 12, 31)),
        ("1600-02-29 13:00:00", datetime.datetime(1600, 2, 29)),
        ("2999-01-01 13:00:00", datetime.datetime(2999, 1, 1)),
    ]
    parameter = "CAST(CAST($value, 'DATETIME'), 'DATE')"
    for key, (raw, expected) in enumerate(inputs):
        literal = f"CAST(CAST('{raw}', 'DATETIME'), 'DATE')"
        assert list(
            conn.execute(
                f"RETURN {literal} = {parameter}, "
                f"CAST({literal}, 'DATETIME'), CAST({parameter}, 'DATETIME'), "
                f"CAST({literal} - {parameter}, 'INT64')",
                parameters={"value": raw},
            )
        ) == [[True, expected, expected, 0]]
        conn.execute(
            f"CREATE (:Event {{id: $id, raw: CAST($value, 'DATETIME'), day: {parameter}}})",
            parameters={"id": key, "value": raw},
        )
    assert list(
        conn.execute(
            "RETURN CAST(CAST('1970-01-01 13:00:00', 'DATETIME'), 'DATE') > "
            "CAST(CAST('1970-01-01 12:00:00', 'DATETIME'), 'DATE')"
        )
    ) == [[False]]
    assert list(
        conn.execute(
            "RETURN CAST(CAST(CAST('1970-01-02 13:00:00', 'DATETIME'), 'DATE') - "
            "CAST(CAST('1970-01-01 12:00:00', 'DATETIME'), 'DATE'), 'INT64')"
        )
    ) == [[86400000]]

    def check():
        assert list(
            conn.execute(
                "MATCH (n:Event) RETURN n.id, CAST(n.day, 'DATETIME') ORDER BY n.id"
            )
        ) == [[key, expected] for key, (_, expected) in enumerate(inputs)]

    check()
    for _ in range(2):
        conn.execute("MATCH (n:Event) SET n.day = CAST(n.raw, 'DATE')")
        check()
        conn.execute(
            "MATCH (n:Event) SET n.day = CAST(CAST(n.day, 'DATETIME'), 'DATE')"
        )
        check()
    conn.close()
    db.close()
    db = Database(str(tmp_path), mode="w", checkpoint_on_close=checkpoint)
    conn = db.connect()
    check()
    conn.close()
    db.close()


def test_property_scans_preserve_label_ids(empty_db, check_label_hole_property_scans):
    _, conn = empty_db
    check_label_hole_property_scans(conn)


@pytest.fixture
def vertex_scan_items(empty_db):
    _, conn = empty_db
    conn.execute("CREATE NODE TABLE Item(id INT64 PRIMARY KEY, uri STRING)")
    conn.execute(
        "CREATE (:Item {id: 1, uri: ''}), (:Item {id: 2, uri: 'a猫'}), "
        "(:Item {id: 3, uri: 'a猫b'}), (:Item {id: 4, uri: '猫a'})"
    )
    return conn


@pytest.mark.parametrize(
    "predicate,value,expected",
    [
        ("n.uri = $v", "a猫", [[2]]),
        ("$v = n.uri", "a猫", [[2]]),
        ("n.uri <> $v", "a猫", [[1], [3], [4]]),
        ("$v <> n.uri", "a猫", [[1], [3], [4]]),
        ("n.uri < $v", "a猫", [[1]]),
        ("$v > n.uri", "a猫", [[1]]),
        ("n.uri <= $v", "a猫", [[1], [2]]),
        ("$v >= n.uri", "a猫", [[1], [2]]),
        ("n.uri > $v", "a猫", [[3], [4]]),
        ("$v < n.uri", "a猫", [[3], [4]]),
        ("n.uri >= $v", "a猫", [[2], [3], [4]]),
        ("$v <= n.uri", "a猫", [[2], [3], [4]]),
        ("n.uri >= $lo AND n.uri < $hi", {"lo": "a猫", "hi": "猫a"}, [[2], [3]]),
        ("n.uri < $hi AND n.uri >= $lo", {"lo": "a猫", "hi": "猫a"}, [[2], [3]]),
        ("n.uri STARTS WITH $v", "猫", [[4]]),
        ("n.uri ENDS WITH $v", "猫", [[2]]),
        ("n.uri CONTAINS $v", "猫", [[2], [3], [4]]),
        ("n.uri STARTS WITH $v", "", [[1], [2], [3], [4]]),
        ("n.uri ENDS WITH $v", "", [[1], [2], [3], [4]]),
        ("n.uri CONTAINS $v", "", [[1], [2], [3], [4]]),
        ("n.uri STARTS WITH $v", "missing", []),
        ("n.uri ENDS WITH $v", "missing", []),
        ("n.uri CONTAINS $v", "missing", []),
        ("n.uri = 'a猫'", {}, [[2]]),
        ("'a猫' = n.uri", {}, [[2]]),
        ("n.uri STARTS WITH '猫'", {}, [[4]]),
        ("n.uri ENDS WITH '猫'", {}, [[2]]),
        ("n.uri CONTAINS '猫'", {}, [[2], [3], [4]]),
        ("n.uri CONTAINS ''", {}, [[1], [2], [3], [4]]),
    ],
)
def test_vertex_scan_special_predicates(vertex_scan_items, predicate, value, expected):
    query = f"MATCH (n:Item) WHERE {predicate} RETURN n.id ORDER BY n.id"
    params = value if isinstance(value, dict) else {"v": value}
    plan = vertex_scan_items.execute("PROFILE " + query, parameters=params)
    assert list(plan) == expected
    assert "ScanWithSPredOpr" in plan.get_profile_text()


@pytest.mark.parametrize(
    "predicate", ["$v STARTS WITH n.uri", "$v ENDS WITH n.uri", "$v CONTAINS n.uri"]
)
def test_vertex_scan_reversed_string_predicates(vertex_scan_items, predicate):
    query = f"MATCH (n:Item) WHERE {predicate} RETURN n.id"
    plan = vertex_scan_items.execute("PROFILE " + query, parameters={"v": "猫"})
    assert list(plan) == [[1]]
    assert "ScanWithGPredOpr" in plan.get_profile_text()


@pytest.mark.parametrize(
    "predicate,value,expected",
    [
        ("n.rank32 = $v", 2, [[2]]),
        ("n.rank64 > $v", 3, [[4]]),
        ("n.cost >= $v", 2.5, [[2], [3], [4]]),
        ("$v > n.score", 2.25, [[1]]),
        ("n.cost >= $v", float("nan"), []),
        ("n.score <= $v", float("nan"), []),
        ("n.cost >= $lo AND n.cost < $hi", {"lo": 2.5, "hi": 4.5}, [[2], [3]]),
        ("n.cost >= $lo AND n.cost < $hi", {"lo": float("nan"), "hi": 4.5}, []),
        ("n.active = $v", True, [[2], [4]]),
        ("n.qty <= $v", 2, [[1], [2]]),
        ("n.size64 = $v", 4294967299, [[3]]),
        ("n.day < $v", datetime.date(2024, 1, 3), [[1], [2]]),
        ("n.day <= $v", datetime.date(2024, 1, 2), [[1], [2]]),
        ("n.day >= $v", datetime.date(2024, 1, 3), [[3], [4]]),
        ("n.duration > $v", "2 days", [[3], [4]]),
        ("n.stamp <= $v", datetime.datetime(2024, 1, 2), [[1], [2]]),
        ("n.stamp >= $v", datetime.datetime(2024, 1, 4), [[4]]),
        ("n.rank64 = 2", {}, [[2]]),
        ("3 > n.rank64", {}, [[1], [2]]),
        ("n.cost >= 2.5", {}, [[2], [3], [4]]),
        ("n.active = true", {}, [[2], [4]]),
        ("n.day <= date('2024-01-02')", {}, [[1], [2]]),
        ("n.stamp >= datetime('2024-01-04')", {}, [[4]]),
        ("n.duration > interval('2 days')", {}, [[3], [4]]),
    ],
)
def test_vertex_scan_special_predicate_types(empty_db, predicate, value, expected):
    _, conn = empty_db
    conn.execute(
        "CREATE NODE TABLE Item(id INT64 PRIMARY KEY, rank32 INT32, rank64 INT64, "
        "cost DOUBLE, score FLOAT, active BOOLEAN, qty UINT32, size64 UINT64, "
        "day DATE, duration INTERVAL, stamp DATETIME)"
    )
    for key in range(1, 5):
        conn.execute(
            f"CREATE (:Item {{id: {key}, rank32: {key}, rank64: {key}, "
            f"cost: {key}.5, score: {key}.25, active: {key % 2 == 0}, "
            f"qty: {key}, size64: {4294967296 + key}, day: date('2024-01-0{key}'), "
            f"duration: interval('{key} days'), stamp: datetime('2024-01-0{key}')}})"
        )
    query = f"MATCH (n:Item) WHERE {predicate} RETURN n.id ORDER BY n.id"
    params = value if isinstance(value, dict) else {"v": value}
    plan = conn.execute("PROFILE " + query, parameters=params)
    assert list(plan) == expected
    assert "ScanWithSPredOpr" in plan.get_profile_text()


def test_datetime_public_type_returns_python_datetime(empty_db):
    _, conn = empty_db
    conn.execute(
        "CREATE NODE TABLE Event(id INT64 PRIMARY KEY, raw STRING, "
        "at DATETIME DEFAULT DATETIME('1969-12-31 23:59:59.123'));"
    )
    conn.execute("CREATE (:Event {id: 1, raw: '1969-12-31 23:59:59.123'});")
    result = conn.execute(
        "MATCH (event:Event) RETURN event.at, datetime(event.raw), "
        "CAST(event.raw, 'DATETIME'), "
        "TIMESTAMP('1969-12-31 23:59:59.123'), DATETIME(NULL);"
    )
    expected = datetime.datetime(1969, 12, 31, 23, 59, 59, 123000)
    assert list(result) == [[expected, expected, expected, expected, None]]


@pytest.mark.parametrize(
    "text, interval, expected",
    [
        (
            "2024-01-31 23:59:59.123",
            "1 second",
            datetime.datetime(2024, 2, 1, 0, 0, 0, 123000),
        ),
        (
            "2024-01-31 23:59:59.123",
            "1 month",
            datetime.datetime(2024, 2, 29, 23, 59, 59, 123000),
        ),
        ("1969-12-31 12:00:00", "1 month", datetime.datetime(1970, 1, 31, 12)),
    ],
)
def test_datetime_arithmetic_matches_property_evaluation(
    empty_db, text, interval, expected
):
    _, conn = empty_db
    conn.execute("CREATE NODE TABLE Event(id INT64 PRIMARY KEY, at DATETIME);")
    conn.execute(f"CREATE (:Event {{id: 1, at: DATETIME('{text}')}});")
    result = conn.execute(
        f"MATCH (event:Event) RETURN DATETIME('{text}') + CAST('{interval}', 'INTERVAL'), "
        f"event.at + CAST('{interval}', 'INTERVAL'), "
        f"CAST('{interval}', 'INTERVAL') + DATETIME('{text}');"
    )
    assert list(result) == [[expected, expected, expected]]
    difference = conn.execute(
        "RETURN CAST(DATETIME('2024-01-01 00:00:01') - "
        "DATETIME('2024-01-01 00:00:00'), 'INT64'), "
        "DATETIME('2024-01-01 00:00:01') - CAST('1 second', 'INTERVAL');"
    )
    assert list(difference) == [[1000, datetime.datetime(2024, 1, 1)]]


def test_temporal_parsing_matches_constants_defaults_and_properties(empty_db):
    _, conn = empty_db
    conn.execute(
        "CREATE NODE TABLE Event(id INT64 PRIMARY KEY, raw STRING, "
        "at DATETIME DEFAULT DATETIME('2024-01-01 08:00:00+08:00'));"
    )
    conn.execute("CREATE (:Event {id: 1, raw: '2024-01-01 08:00:00+08:00'});")
    result = conn.execute(
        "MATCH (event:Event) RETURN event.at, DATETIME(event.raw), "
        "DATETIME('2024-01-01 08:00:00+08:00'), CAST(event.raw, 'DATETIME'), "
        "CAST('2024-01-01 08:00:00+08:00', 'DATETIME');"
    )
    assert list(result) == [[datetime.datetime(2024, 1, 1)] * 5]
    conn.execute("MATCH (event:Event) SET event.raw = '2024-01-01 08:00:00junk';")
    for query in (
        "RETURN DATETIME('2024-01-01 08:00:00junk');",
        "MATCH (event:Event) RETURN DATETIME(event.raw);",
        "MATCH (event:Event) RETURN CAST(event.raw, 'DATETIME');",
    ):
        with pytest.raises(RuntimeError):
            conn.execute(query)
    conn.execute("MATCH (event:Event) SET event.raw = '12:34:56';")
    result = conn.execute(
        "MATCH (event:Event) RETURN CAST(CAST('12:34:56', 'INTERVAL'), 'INT64'), "
        "CAST(CAST(event.raw, 'INTERVAL'), 'INT64');"
    )
    assert list(result) == [[45296000, 45296000]]
    conn.execute("MATCH (event:Event) SET event.raw = '';")
    for query in (
        "RETURN CAST('', 'INTERVAL');",
        "RETURN INTERVAL('');",
        "MATCH (event:Event) RETURN CAST(event.raw, 'INTERVAL');",
    ):
        with pytest.raises(RuntimeError):
            conn.execute(query)


@pytest.mark.parametrize("fraction", ["123", "123456", "1234567", "123456789"])
@pytest.mark.parametrize("before_epoch", [False, True])
@pytest.mark.parametrize("with_offset", [False, True])
def test_timestamp_precision_matches_scalar_and_nested_paths(
    empty_db, fraction, before_epoch, with_offset
):
    _, conn = empty_db
    base = (
        datetime.datetime(1969, 12, 31, 23, 59, 59)
        if before_epoch
        else datetime.datetime(1970, 1, 1)
    )
    wall_time = base + datetime.timedelta(hours=8 if with_offset else 0)
    text = wall_time.strftime("%Y-%m-%d %H:%M:%S") + "." + fraction
    if with_offset:
        text += "+08:00"
    expected = base + datetime.timedelta(milliseconds=123)
    conn.execute(
        "CREATE NODE TABLE Event(id INT64 PRIMARY KEY, raw STRING, "
        f"at DATETIME DEFAULT DATETIME('{text}'));"
    )
    conn.execute(f"CREATE (:Event {{id: 1, raw: '{text}'}});")
    result = conn.execute(
        "MATCH (event:Event) RETURN event.at, DATETIME(event.raw), "
        f"CAST('{text}', 'DATETIME'), CAST('[{text}]', 'DATETIME[]'), "
        f"CAST('[{text}]', 'DATETIME[1]'), CAST('{{at:{text}}}', 'STRUCT(at DATETIME)');"
    )
    assert list(result) == [
        [expected, expected, expected, [expected], [expected], {"at": expected}]
    ]


def test_nested_pre_epoch_timestamp_rounding_and_trailing_junk(empty_db):
    _, conn = empty_db
    text = "1969-12-31 23:59:59.999999"
    expected = datetime.datetime(1969, 12, 31, 23, 59, 59, 999000)
    result = conn.execute(
        f"RETURN CAST('{text}', 'DATETIME'), CAST('[{text}]', 'DATETIME[]'), "
        f"CAST('[{text}]', 'DATETIME[1]'), CAST('{{at:{text}}}', 'STRUCT(at DATETIME)');"
    )
    assert list(result) == [[expected, [expected], [expected], {"at": expected}]]
    for target, value in (
        ("DATETIME", "1970-01-01 00:00:00.123456789junk"),
        ("DATETIME[]", "[1970-01-01 00:00:00.123456789junk]"),
        ("DATETIME[1]", "[1970-01-01 00:00:00.123456789junk]"),
        ("STRUCT(at DATETIME)", "{at:1970-01-01 00:00:00.123456789junk}"),
    ):
        with pytest.raises(RuntimeError):
            conn.execute(f"RETURN CAST('{value}', '{target}');")


def _profile_operator_names(result):
    return [
        operator["operator_name"]
        for operator in result.get_profile_metrics()["operators"]
    ]


# DB-003-12
def test_query_sync(modern_graph):
    conn = modern_graph
    result = conn.execute("MATCH (n) RETURN n;")
    assert len(result) == 6


@pytest.mark.asyncio
async def test_query_async(tmp_path):
    db = Database(db_path=str(tmp_path / "modern_graph"), mode="w")
    db.load_builtin_dataset("modern_graph")
    conn = db.async_connect()
    result = await conn.execute("MATCH (n) RETURN n;")
    assert len(result) == 6
    conn.close()
    db.close()


# DB-003-24
def test_query_on_empty_graph(empty_db):
    db, conn = empty_db
    res = conn.execute("MATCH (n) RETURN n;")
    assert res is not None and len(res) == 0


def test_empty_grouped_aggregate(empty_db):
    _, conn = empty_db
    conn.execute("CREATE NODE TABLE person(id INT64, PRIMARY KEY(id));")

    result = conn.execute(
        "MATCH (person:person) "
        "RETURN person.id AS person_id, count(person) AS person_count;"
    )

    assert len(result) == 0
    assert list(result) == []
    assert result.column_names() == ["person_id", "person_count"]


def test_empty_ungrouped_count(empty_db):
    _, conn = empty_db
    conn.execute("CREATE NODE TABLE person(id INT64, PRIMARY KEY(id));")

    result = conn.execute("MATCH (person:person) RETURN count(person);")

    assert list(result) == [[0]]


def test_group_by_preserves_null_keys(empty_db):
    _, conn = empty_db
    conn.execute("CREATE NODE TABLE source(id INT64, bucket INT32, PRIMARY KEY(id));")
    conn.execute("CREATE NODE TABLE target(id INT32, group_id INT32, PRIMARY KEY(id));")
    conn.execute("CREATE REL TABLE links(FROM source TO target);")
    conn.execute(
        "CREATE (:source {id: 1, bucket: 7}), "
        "(:source {id: 2, bucket: 7}), "
        "(:source {id: 3, bucket: 7}), "
        "(:target {id: -1, group_id: 0});"
    )
    conn.execute(
        "MATCH (source:source), (target:target) "
        "WHERE source.id = 1 AND target.id = -1 "
        "CREATE (source)-[:links]->(target);"
    )

    result = conn.execute(
        "MATCH (source:source) "
        "OPTIONAL MATCH (source)-[:links]->(target:target) "
        "RETURN target.group_id, COUNT(*);"
    )
    assert list(result) == [[0, 1], [None, 2]]

    result = conn.execute(
        "MATCH (source:source) "
        "OPTIONAL MATCH (source)-[:links]->(target:target) "
        "RETURN target.id, source.bucket, COUNT(*);"
    )
    assert list(result) == [[-1, 7, 1], [None, 7, 2]]


def test_aggregate_over_empty_input(empty_db):
    _, conn = empty_db
    conn.execute("CREATE NODE TABLE person(id INT64, score INT64, PRIMARY KEY(id));")

    result = conn.execute(
        "MATCH (person:person) "
        "RETURN avg(person.score), min(person.score), max(person.score), "
        "sum(person.score), collect(person.score);"
    )

    assert list(result) == [[None, None, None, 0, []]]


def test_aggregate_over_all_null_input(empty_db):
    _, conn = empty_db
    conn.execute("CREATE NODE TABLE source(id INT64, PRIMARY KEY(id));")
    conn.execute("CREATE NODE TABLE target(id INT64, score INT64, PRIMARY KEY(id));")
    conn.execute("CREATE REL TABLE links(FROM source TO target);")
    conn.execute("CREATE (:source {id: 1}), (:source {id: 2});")

    result = conn.execute(
        "MATCH (source:source) "
        "OPTIONAL MATCH (source)-[:links]->(target:target) "
        "RETURN avg(target.score), min(target.score), max(target.score), "
        "sum(target.score), collect(target.score);"
    )

    assert list(result) == [[None, None, None, 0, []]]


def test_aggregation_function(empty_db):
    _, conn = empty_db

    # Normal input: count(*) and count(value) both count every row.
    result = conn.execute(
        "UNWIND [1, 1, 2] AS value "
        "RETURN count(*), count(value), avg(value), max(value), min(value), "
        "sum(value), collect(value);"
    )
    assert list(result)[0] == [3, 3, pytest.approx(4 / 3), 2, 1, 4, [1, 1, 2]]

    # Empty input: both counts are 0; sum and collect return their identity values.
    result = conn.execute(
        "UNWIND CAST([], 'INT64[]') AS value "
        "RETURN count(*), count(value), avg(value), max(value), min(value), "
        "sum(value), collect(value);"
    )
    assert list(result) == [[0, 0, None, None, None, 0, []]]

    # Input containing NULL: count(*) counts every row; other aggregates ignore NULL.
    result = conn.execute(
        "UNWIND [CAST(NULL, 'INT64'), -1, -1, 1, 2] AS value "
        "RETURN count(*), count(value), avg(value), max(value), min(value), "
        "sum(value), collect(value);"
    )
    assert list(result)[0] == [5, 4, pytest.approx(1 / 4), 2, -1, 1, [-1, -1, 1, 2]]

    # All-NULL input: count(*) counts every row; count(value) and others see no values.
    result = conn.execute(
        "UNWIND [CAST(NULL, 'INT64'), CAST(NULL, 'INT64')] AS value "
        "RETURN count(*), count(value), avg(value), max(value), min(value), "
        "sum(value), collect(value);"
    )
    assert list(result) == [[2, 0, None, None, None, 0, []]]


def test_aggregation_function_distinct(empty_db):
    _, conn = empty_db

    # Normal input: DISTINCT aggregates remove duplicate values.
    result = conn.execute(
        "UNWIND [1, 1, 2] AS value "
        "RETURN count(DISTINCT value), max(DISTINCT value), "
        "min(DISTINCT value), collect(DISTINCT value);"
    )
    assert list(result) == [[2, 2, 1, [1, 2]]]

    # Empty input: count is 0; max, min, and collect return their empty values.
    result = conn.execute(
        "UNWIND CAST([], 'INT64[]') AS value "
        "RETURN count(DISTINCT value), max(DISTINCT value), "
        "min(DISTINCT value), collect(DISTINCT value);"
    )
    assert list(result) == [[0, None, None, []]]

    # Input containing NULL: DISTINCT aggregates ignore NULL and remove duplicates.
    result = conn.execute(
        "UNWIND [CAST(NULL, 'INT64'), CAST(NULL, 'INT64'), -1, -1, 1, 2] "
        "AS value "
        "RETURN count(DISTINCT value), max(DISTINCT value), "
        "min(DISTINCT value), collect(DISTINCT value);"
    )
    assert list(result) == [[3, 2, -1, [-1, 1, 2]]]

    # RETURN DISTINCT preserves NULL as a separate single-column or multi-column row.
    rows = list(
        conn.execute(
            "UNWIND [CAST(NULL, 'INT64'), CAST(NULL, 'INT64'), -1, -1, 1, 2] "
            "AS value RETURN DISTINCT value;"
        )
    )
    assert len(rows) == 4
    assert {row[0] for row in rows} == {None, -1, 1, 2}

    rows = list(
        conn.execute(
            "UNWIND [CAST(NULL, 'INT64'), CAST(NULL, 'INT64'), -1, -1, 1, 2] "
            "AS value RETURN DISTINCT value, 5;"
        )
    )
    assert len(rows) == 4
    assert {tuple(row) for row in rows} == {(None, 5), (-1, 5), (1, 5), (2, 5)}

    # All-NULL input: DISTINCT aggregates see no non-NULL values.
    result = conn.execute(
        "UNWIND [CAST(NULL, 'INT64'), CAST(NULL, 'INT64')] AS value "
        "RETURN count(DISTINCT value), max(DISTINCT value), "
        "min(DISTINCT value), collect(DISTINCT value);"
    )
    assert list(result) == [[0, None, None, []]]

    # SUM(DISTINCT ...) and AVG(DISTINCT ...) are not supported.
    with pytest.raises(RuntimeError) as excinfo:
        conn.execute("UNWIND [1, 1, 2] AS value RETURN sum(DISTINCT value);")
    message = str(excinfo.value)
    assert str(ERR_NOT_SUPPORTED) in message
    assert "SUM(DISTINCT ...) is not supported" in message

    with pytest.raises(RuntimeError) as excinfo:
        conn.execute("UNWIND [1, 1, 2] AS value RETURN avg(DISTINCT value);")
    message = str(excinfo.value)
    assert str(ERR_NOT_SUPPORTED) in message
    assert "AVG(DISTINCT ...) is not supported" in message


def test_order_by_null_placement(empty_db):
    """Null sorts last for ASC and first for DESC."""
    _, conn = empty_db
    asc_result = conn.execute(
        "UNWIND CAST([3, 1, CAST(null, 'INT64'), 4, 2], 'INT64[]') AS value "
        "RETURN value ORDER BY value ASC;"
    )
    assert list(asc_result) == [[1], [2], [3], [4], [None]]

    desc_result = conn.execute(
        "UNWIND CAST([3, 1, CAST(null, 'INT64'), 4, 2], 'INT64[]') AS value "
        "RETURN value ORDER BY value DESC;"
    )
    assert list(desc_result) == [[None], [4], [3], [2], [1]]


def test_result_getitem(modern_graph):
    conn = modern_graph
    res = conn.execute("MATCH (n) RETURN count(n);")
    assert res is not None
    assert len(res) == 1
    assert res[0][0] == 6  # Assuming there are 6 nodes
    assert res[-1][0] == 6  # Testing negative indexing


def test_count(tinysnb):
    conn = tinysnb
    res = conn.execute("MATCH (n) RETURN count(n)")
    assert res is not None
    assert len(res) == 1
    assert res[0][0] == 14

    # test count edges
    res = conn.execute("MATCH ()-[e]->() RETURN count(e)")
    assert res is not None
    assert len(res) == 1
    assert res[0][0] == 30

    res = conn.execute("MATCH ()-[e]-() RETURN count(e)")
    assert res is not None
    assert len(res) == 1
    assert res[0][0] == 60

    res = conn.execute("""MATCH ()-[e]-()-[]-()-[]-() RETURN COUNT(*)""")
    assert res is not None
    assert len(res) == 1
    assert res[0][0] == 4120

    res = conn.execute("""MATCH (a)-[]->(b) return count(*)""")
    assert res is not None
    assert len(res) == 1
    assert res[0][0] == 30

    res = conn.execute("""MATCH (a)<-[]-(b)-[]->() return count(*)""")
    assert res is not None
    assert len(res) == 1
    assert res[0][0] == 144


def test_distinct(tinysnb):
    conn = tinysnb
    result = conn.execute(
        "MATCH (a:person)-[:knows]->(c:person) Return distinct a.fName;"
    )
    records = list(result)
    print(records)
    assert records == [["Alice"], ["Bob"], ["Carol"], ["Dan"], ["Elizabeth"]]


def test_filtering(tinysnb):
    conn = tinysnb
    result = conn.execute(
        "MATCH (a:person)-[e1:knows]->(b:person) WHERE a.age > 35 RETURN b.fName"
    )
    records = list(result)
    assert records == [["Alice"], ["Bob"], ["Dan"]]


@pytest.mark.parametrize(
    "predicate, expected_types",
    [
        ("r0.id = b", "STRING and NODE"),
        ("b = r0.id", "NODE and STRING"),
    ],
)
def test_string_property_cannot_be_compared_with_node(
    empty_db, predicate, expected_types
):
    _, conn = empty_db
    conn.execute(
        "CREATE NODE TABLE L2(id STRING, PRIMARY KEY(id));",
        access_mode="schema",
    )
    conn.execute(
        "CREATE REL TABLE T0(FROM L2 TO L2, id STRING);",
        access_mode="schema",
    )

    query = (
        "MATCH (a:L2)-[r0:T0]->(b:L2) "
        f"WHERE {predicate} "
        "RETURN toString('x') AS value"
    )
    with pytest.raises(Exception) as excinfo:
        conn.execute(query, access_mode="read")

    message = str(excinfo.value)
    assert str(ERR_COMPILATION) in message
    assert f"Type Mismatch: Cannot compare types {expected_types}" in message
    assert str(ERR_INVALID_SCHEMA) not in message
    assert "Catalog exception" not in message
    assert "LABELS(" not in message


def test_single_argument_properties_raises_clean_error(empty_db):
    # Regression test for #1100: the single-argument form properties(n) is
    # unsupported (PROPERTIES is a two-argument path function). It used to
    # segfault the whole process while rendering the "supported inputs" binder
    # error, because the function's bare LIST parameter type has no child type
    # info. It must instead raise a clean, catchable compilation error,
    # consistent with other unsupported functions such as keys(n) / type(r).
    _, conn = empty_db
    conn.execute(
        "CREATE NODE TABLE N(id STRING PRIMARY KEY, name STRING);",
        access_mode="schema",
    )

    with pytest.raises(Exception) as excinfo:
        conn.execute("MATCH (n:N) RETURN properties(n)", access_mode="read")

    message = str(excinfo.value)
    assert str(ERR_COMPILATION) in message
    assert "Cannot match a built-in function" in message
    assert "PROPERTIES" in message


def test_cross_match_where_followed_by_unwind(empty_db):
    _, conn = empty_db
    conn.execute(
        "CREATE NODE TABLE L0(id STRING, PRIMARY KEY(id));",
        access_mode="schema",
    )
    conn.execute(
        "CREATE REL TABLE T0(FROM L0 TO L0, id STRING);",
        access_mode="schema",
    )

    query = (
        "MATCH (a:L0)-[r0:T0]->(b:L0) "
        "MATCH (a0:L0)-[r1:T0]->(b0:L0) "
        "WHERE b.id STARTS WITH 'a' "
        "UNWIND [1, 2] AS u "
        "RETURN 'x' AS value"
    )

    result = conn.execute(query, access_mode="read")
    assert result.column_names() == ["value"]
    assert list(result) == []

    conn.execute(
        "CREATE (:L0 {id: 'source'}), (:L0 {id: 'alpha'}), " "(:L0 {id: 'beta'});"
    )
    conn.execute(
        "MATCH (source:L0 {id: 'source'}), (target:L0 {id: 'alpha'}) "
        "CREATE (source)-[:T0 {id: 'to-alpha'}]->(target);"
    )
    conn.execute(
        "MATCH (source:L0 {id: 'source'}), (target:L0 {id: 'beta'}) "
        "CREATE (source)-[:T0 {id: 'to-beta'}]->(target);"
    )

    assert list(conn.execute(query, access_mode="read")) == [["x"]] * 4


# DB-003-03
def test_return_expression(modern_graph):
    conn = modern_graph
    result = conn.execute(
        "Match (n) RETURN 1+2, date('2023-01-01'), interval('1 year 2 days') limit 1;"
    )
    assert result is not None
    print(result)
    assert len(result) == 1
    row = result.__next__()
    assert row[0] == 3  # 1 + 2
    assert str(row[1]) == "2023-01-01"  # Date
    assert row[2] == "1 year 2 days"  # Interval


def test_return_literal(tinysnb):
    conn = tinysnb
    res = conn.execute("MATCH (a:person) RETURN 1 + 1, label(a) LIMIT 2")
    assert res is not None
    assert len(res) == 2
    assert res[0] == [2, "person"]
    assert res[1] == [2, "person"]  # Assuming there are at


def _create_dynamic_parameter_read_fixture(conn):
    conn.execute(
        "CREATE NODE TABLE DynamicParam("
        "id STRING PRIMARY KEY, name STRING, score INT64);"
    )
    conn.execute(
        "CREATE REL TABLE DynamicParamRel("
        "FROM DynamicParam TO DynamicParam, kind STRING);"
    )
    conn.execute(
        "CREATE (:DynamicParam {id: 'a', name: 'AlphaBeta', score: 10}), "
        "(:DynamicParam {id: 'b', name: 'Beta', score: 20}), "
        "(:DynamicParam {id: 'c', name: 'Gamma', score: 30});"
    )
    conn.execute(
        "MATCH (a:DynamicParam {id: 'a'}), (b:DynamicParam {id: 'b'}) "
        "CREATE (a)-[:DynamicParamRel {kind: 'linked'}]->(b);"
    )


def test_dynamic_parameter_in_general_projection_and_predicate(empty_db):
    _, conn = empty_db
    _create_dynamic_parameter_read_fixture(conn)

    result = conn.execute(
        "MATCH (a:DynamicParam)-[r:DynamicParamRel]->(b:DynamicParam) "
        "WHERE a.score >= $minimum AND r.kind = $kind "
        "RETURN a.name = $projected_name, b.name;",
        parameters={
            "minimum": 10,
            "kind": "linked",
            "projected_name": "AlphaBeta",
        },
    )
    assert list(result) == [[True, "Beta"]]


def test_dynamic_parameters_in_arithmetic_comparison_boolean_and_case(empty_db):
    _, conn = empty_db
    _create_dynamic_parameter_read_fixture(conn)

    result = conn.execute(
        "MATCH (n:DynamicParam) "
        "WHERE n.score >= $minimum AND n.id <> $excluded "
        "RETURN n.id, n.score + $increment, "
        "CASE WHEN n.name = $name THEN $matched ELSE n.name END "
        "ORDER BY n.id;",
        parameters={
            "minimum": 10,
            "excluded": "b",
            "increment": 5,
            "name": "AlphaBeta",
            "matched": "matched",
        },
    )
    assert list(result) == [["a", 15, "matched"], ["c", 35, "Gamma"]]


def test_dynamic_parameter_in_neug_scalar_function(empty_db):
    _, conn = empty_db
    result = conn.execute(
        "RETURN lower($value);", parameters={"value": "NeuG"}, access_mode="read"
    )
    assert list(result) == [["neug"]]


def test_dynamic_parameters_in_string_predicates(empty_db):
    _, conn = empty_db
    _create_dynamic_parameter_read_fixture(conn)

    result = conn.execute(
        "MATCH (n:DynamicParam {id: 'a'}) RETURN "
        "n.name STARTS WITH $prefix, "
        "n.name ENDS WITH $suffix, "
        "n.name CONTAINS $substring;",
        parameters={
            "prefix": "Alpha",
            "suffix": "Beta",
            "substring": "haBe",
        },
    )
    assert list(result) == [[True, True, True]]

    metacharacter_result = conn.execute(
        "RETURN $value STARTS WITH $prefix, "
        "$value ENDS WITH $suffix, "
        "$value CONTAINS $substring;",
        parameters={
            "value": "a[b.c*",
            "prefix": "a[",
            "suffix": ".c*",
            "substring": "[b.",
        },
    )
    assert list(metacharacter_result) == [[True, True, True]]


def test_dynamic_parameter_in_list_membership(empty_db):
    _, conn = empty_db
    _create_dynamic_parameter_read_fixture(conn)

    primary_key_result = conn.execute(
        "MATCH (n:DynamicParam) WHERE n.id IN $ids RETURN n.id ORDER BY n.id;",
        parameters={"ids": ["b", "a"]},
    )
    assert list(primary_key_result) == [["a"], ["b"]]

    filter_result = conn.execute(
        "MATCH (n:DynamicParam) WHERE n.name IN $names RETURN n.id ORDER BY n.id;",
        parameters={"names": ["Beta", "Gamma"]},
    )
    assert list(filter_result) == [["b"], ["c"]]


def test_dynamic_parameter_in_primary_key_equality(empty_db):
    _, conn = empty_db
    _create_dynamic_parameter_read_fixture(conn)

    result = conn.execute(
        "MATCH (n:DynamicParam {id: $id}) RETURN n.name;",
        parameters={"id": "a"},
    )
    assert list(result) == [["AlphaBeta"]]


def test_dynamic_parameters_in_write_property_values(empty_db):
    _, conn = empty_db
    conn.execute(
        "CREATE NODE TABLE DynamicParam("
        "id STRING PRIMARY KEY, name STRING, score INT64);"
    )
    conn.execute(
        "CREATE (:DynamicParam {id: $id, name: $name, score: $score});",
        parameters={"id": "a", "name": "Alpha", "score": 10},
    )
    conn.execute(
        "CREATE (:DynamicParam {id: $id, name: $name, score: $score});",
        parameters={"id": "b", "name": "Beta", "score": 20},
    )

    conn.execute(
        "MATCH (n:DynamicParam {id: $id}) SET n.score = $score;",
        parameters={"id": "a", "score": 30},
    )
    on_match = conn.execute(
        "MERGE (n:DynamicParam {id: $id}) "
        "ON MATCH SET n.score = $score RETURN n.score;",
        parameters={"id": "b", "score": 40},
    )
    assert list(on_match) == [[40]]

    on_create = conn.execute(
        "MERGE (n:DynamicParam {id: $id}) "
        "ON CREATE SET n.name = $name, n.score = $score "
        "RETURN n.name, n.score;",
        parameters={"id": "c", "name": "Gamma", "score": 50},
    )
    assert list(on_create) == [["Gamma", 50]]

    final_scores = conn.execute(
        "MATCH (n:DynamicParam) RETURN n.id, n.score ORDER BY n.id;"
    )
    assert list(final_scores) == [["a", 30], ["b", 40], ["c", 50]]


def test_dynamic_limit_without_order_by(modern_graph):
    query = "MATCH (n) RETURN n.id AS id LIMIT $k"

    assert len(modern_graph.execute(query, parameters={"k": 2})) == 2
    # Exercise the same cached plan with a different runtime value.
    assert len(modern_graph.execute(query, parameters={"k": 4})) == 4


def test_dynamic_limit_without_match(modern_graph):
    assert list(
        modern_graph.execute("RETURN 1 AS value LIMIT $k", parameters={"k": 1})
    ) == [[1]]
    assert (
        list(modern_graph.execute("RETURN 1 AS value LIMIT $k", parameters={"k": 0}))
        == []
    )


def test_dynamic_skip_without_order_by(modern_graph):
    result = modern_graph.execute(
        "MATCH (n) RETURN n.id AS id SKIP $offset",
        parameters={"offset": 2},
    )

    assert len(result) == 4


def test_dynamic_skip_and_limit_without_order_by(modern_graph):
    exhaustive = list(modern_graph.execute("MATCH (n) RETURN n.id AS id"))
    result = modern_graph.execute(
        "MATCH (n) RETURN n.id AS id SKIP $offset LIMIT $k",
        parameters={"offset": 1, "k": 3},
    )

    assert list(result) == exhaustive[1:4]


def test_dynamic_order_by_limit_applies_project_order_by_fusion(modern_graph):
    result = modern_graph.execute(
        "PROFILE MATCH (n) RETURN n.id AS id ORDER BY id LIMIT $k",
        parameters={"k": 3},
    )

    assert list(result) == [[1], [2], [3]]
    assert "ProjectOrderByOprBeta" in _profile_operator_names(result)


def test_dynamic_order_by_skip_uses_unbounded_fallback(modern_graph):
    result = modern_graph.execute(
        "PROFILE MATCH (n) RETURN n.id AS id ORDER BY id SKIP $offset",
        parameters={"offset": 2},
    )

    assert list(result) == [[3], [4], [5], [6]]
    operator_names = _profile_operator_names(result)
    assert "ProjectOrderByOprBeta" not in operator_names
    assert "OrderByOpr" in operator_names


def test_dynamic_order_by_skip_and_limit(modern_graph):
    query = "PROFILE MATCH (n) RETURN n.id AS id " "ORDER BY id SKIP $offset LIMIT $k"

    result = modern_graph.execute(query, parameters={"offset": 1, "k": 3})
    assert list(result) == [
        [2],
        [3],
        [4],
    ]
    assert "ProjectOrderByOprBeta" in _profile_operator_names(result)

    result = modern_graph.execute(query, parameters={"offset": 3, "k": 2})
    assert list(result) == [
        [4],
        [5],
    ]
    assert "ProjectOrderByOprBeta" in _profile_operator_names(result)


@pytest.mark.parametrize(
    ("suffix", "parameters", "expected"),
    [
        ("LIMIT $k", {"k": 1}, [[2, 1]]),
        ("SKIP $offset LIMIT $k", {"offset": 1, "k": 1}, [[4, 1]]),
    ],
)
def test_dynamic_shortest_path_limit_rule(modern_graph, suffix, parameters, expected):
    result = modern_graph.execute(
        "PROFILE MATCH (v:person {id: 1})"
        "-[e:knows*SHORTEST 1..]-(v2:person) "
        "WHERE v <> v2 "
        "WITH v2, length(e) AS distance "
        "RETURN v2.id, distance ORDER BY distance ASC " + suffix,
        parameters=parameters,
    )

    assert list(result) == expected
    operator_names = _profile_operator_names(result)
    assert "SPOrderByLimitWithGPredOpr" in operator_names
    assert "ProjectOrderByOprBeta" in operator_names


@pytest.mark.parametrize("suffix", ["LIMIT $value", "SKIP $value"])
@pytest.mark.parametrize("value", [-1, 1.5, "2", True, None])
def test_dynamic_limit_and_skip_reject_invalid_values(modern_graph, suffix, value):
    with pytest.raises(Exception):
        modern_graph.execute(
            f"MATCH (n) RETURN n.id AS id {suffix}",
            parameters={"value": value},
        )


@pytest.mark.parametrize(
    ("suffix", "parameter_name"),
    [("LIMIT $k", "k"), ("SKIP $offset", "offset")],
)
def test_dynamic_limit_and_skip_report_missing_parameter(
    modern_graph, suffix, parameter_name
):
    with pytest.raises(
        Exception, match=rf"Missing query parameter: \${parameter_name}"
    ):
        modern_graph.execute(f"MATCH (n) RETURN n.id AS id {suffix}")


def test_dynamic_skip_and_limit_clamp_combined_upper_bound(modern_graph):
    result = modern_graph.execute(
        "MATCH (n) RETURN n.id AS id ORDER BY id SKIP $offset LIMIT $k",
        parameters={"offset": 1, "k": 2**32 - 1},
    )

    assert list(result) == [[2], [3], [4], [5], [6]]


def test_literal_integer_expression_for_limit_and_skip(modern_graph):
    result = modern_graph.execute(
        "MATCH (n) RETURN n.id AS id ORDER BY id SKIP 1 + 1 LIMIT 1 + 1"
    )

    assert list(result) == [[3], [4]]


def test_skip_may_be_greater_than_limit(modern_graph):
    result = modern_graph.execute(
        "MATCH (n) RETURN n.id AS id ORDER BY id SKIP 4 LIMIT 1"
    )

    assert list(result) == [[5]]


def test_dynamic_skip_rejects_value_above_upper_bound(modern_graph):
    with pytest.raises(Exception, match="exceeds maximum allowed value: 4294967295"):
        modern_graph.execute(
            "MATCH (n) RETURN n.id AS id SKIP $offset",
            parameters={"offset": 2**32},
        )


@pytest.mark.parametrize(
    ("suffix", "parameters"),
    [
        ("SKIP 4294967296", None),
        ("SKIP $value", {"value": 2**32}),
        ("LIMIT 4294967296", None),
        ("LIMIT $value", {"value": 2**32}),
    ],
)
def test_skip_and_limit_reject_out_of_range_values(modern_graph, suffix, parameters):
    with pytest.raises(Exception):
        modern_graph.execute(
            f"MATCH (n) RETURN n.id AS id {suffix}",
            parameters=parameters,
        )


@pytest.mark.parametrize(
    ("suffix", "parameters"),
    [
        ("SKIP 4294967295", None),
        ("SKIP $value", {"value": 2**32 - 1}),
        ("LIMIT 4294967295", None),
        ("LIMIT $value", {"value": 2**32 - 1}),
    ],
)
def test_skip_and_limit_accept_upper_bound(modern_graph, suffix, parameters):
    result = list(
        modern_graph.execute(
            f"MATCH (n) RETURN n.id AS id {suffix}",
            parameters=parameters,
        )
    )

    if suffix.startswith("SKIP"):
        assert result == []
    else:
        assert len(result) == 6


@pytest.mark.parametrize(
    "suffix",
    [
        "SKIP 10",
        "SKIP $value",
        "SKIP 10 LIMIT 1",
        "SKIP $value LIMIT $limit",
    ],
)
def test_skip_beyond_result_cardinality_returns_empty(modern_graph, suffix):
    assert (
        list(
            modern_graph.execute(
                f"MATCH (n) RETURN n.id AS id {suffix}",
                parameters={"value": 10, "limit": 1},
            )
        )
        == []
    )


@pytest.mark.parametrize("suffix", ["LIMIT -1", "SKIP -1", "LIMIT 1.5"])
def test_literal_limit_and_skip_reject_invalid_values(modern_graph, suffix):
    with pytest.raises(Exception):
        modern_graph.execute(f"MATCH (n) RETURN n.id AS id {suffix}")


@pytest.mark.parametrize(
    "expression, expected",
    [
        ("true AND true", True),
        ("true AND false", False),
        ("true AND null", None),
        ("false AND true", False),
        ("false AND false", False),
        ("false AND null", False),
        ("null AND true", None),
        ("null AND false", False),
        ("null AND null", None),
        ("true OR true", True),
        ("true OR false", True),
        ("true OR null", True),
        ("false OR true", True),
        ("false OR false", False),
        ("false OR null", None),
        ("null OR true", True),
        ("null OR false", None),
        ("null OR null", None),
        ("NOT false", True),
        ("NOT true", False),
        ("NOT null", None),
        ("NULL IS NULL", True),
        ("1 IS NULL", False),
        ("NULL IS NOT NULL", False),
        ("1 IS NOT NULL", True),
    ],
)
def test_constant_boolean_expressions(empty_db, expression, expected):
    _, conn = empty_db
    rows = list(conn.execute(f"RETURN {expression}", access_mode="read"))
    assert rows == [[expected]]


def test_no_existing_property(tinysnb):
    conn = tinysnb
    res = conn.execute(
        """
        MATCH (a:person)-[e1:knows|:studyAt|:workAt]->(b:person:organisation) WHERE a.age > 35 RETURN b.fName, b.name;
        """
    )
    for record in res:
        print(record)


def test_return_date(tinysnb):
    conn = tinysnb
    query = "MATCH (n) return n.birthdate limit 1"

    expected = [[datetime.date(1900, 1, 1)]]
    result = conn.execute(query)
    records = list(result)
    assert records == expected, f"Expected {expected}, got {records}"


def test_query_cyclic(modern_graph):
    conn = modern_graph
    res = conn.execute(
        """Match (a:person)-[:created]->(b:software), (c:person)-[:created]->(b:software),
           (a:person)-[:knows]->(c:person) Where a.name <> b.name AND b.name <> c.name
           Return count(*);
        """
    )
    assert res.__next__()[0] == 1


# DB-003-20
def test_query_syntax_error(tmp_path):
    db_dir = tmp_path / "syntax_error"
    db_dir.mkdir()
    db = Database(db_path=str(db_dir), mode="w")
    conn = db.connect()
    with pytest.raises(Exception) as excinfo:
        conn.execute("MATCH (n RETURN n;")
    assert str(ERR_QUERY_SYNTAX) in str(excinfo.value)
    conn.close()
    db.close()


@pytest.mark.parametrize(
    "query",
    [
        "RETURN 1 AS value UNION RETURN 2 AS value",
        "WITH 1 AS seed "
        "CALL (seed) { RETURN 1 AS value UNION RETURN 2 AS value } "
        "RETURN value",
    ],
)
def test_union_without_all_is_not_supported(empty_db, query):
    _, conn = empty_db

    with pytest.raises(Exception) as excinfo:
        conn.execute(query, access_mode="read")

    message = str(excinfo.value)
    assert str(ERR_NOT_SUPPORTED) in message
    assert "UNION without ALL is not supported" in message


def test_union_all_remains_supported(empty_db):
    _, conn = empty_db
    conn.execute(
        "CREATE NODE TABLE Person(" "id STRING, name STRING, PRIMARY KEY(id));",
        access_mode="schema",
    )
    conn.execute("CREATE (p:Person {id:'p1', name:'Alice'});", access_mode="update")
    conn.execute("CREATE (p:Person {id:'p2', name:'Bob'});", access_mode="update")

    result = conn.execute(
        "MATCH (a:Person) RETURN a.name " "UNION ALL " "MATCH (b:Person) RETURN b.name",
        access_mode="read",
    )

    assert len(result) == 4
    assert len(result.column_names()) == 1
    assert sorted(row[0] for row in result) == ["Alice", "Alice", "Bob", "Bob"]


def _create_union_all_limit_data(conn):
    conn.execute(
        "CREATE NODE TABLE Person(id INT64, name STRING, PRIMARY KEY(id));",
        access_mode="schema",
    )
    conn.execute(
        "CREATE NODE TABLE Animal(id INT64, name STRING, PRIMARY KEY(id));",
        access_mode="schema",
    )
    for person_id, name in ((1, "Alice"), (2, "Bob")):
        conn.execute(
            f"CREATE (:Person {{id: {person_id}, name: '{name}'}});",
            access_mode="update",
        )
    for animal_id, name in ((10, "Cat"), (20, "Dog")):
        conn.execute(
            f"CREATE (:Animal {{id: {animal_id}, name: '{name}'}});",
            access_mode="update",
        )


@pytest.mark.parametrize(
    "person_suffix, animal_suffix, expected_persons, expected_animals",
    [
        (" LIMIT 1", " LIMIT 1", 1, 1),
        (" LIMIT 1", "", 1, 2),
        ("", " LIMIT 1", 2, 1),
        (" SKIP 1", "", 1, 2),
    ],
)
def test_union_all_with_branch_local_skip_or_limit(
    empty_db, person_suffix, animal_suffix, expected_persons, expected_animals
):
    _, conn = empty_db
    _create_union_all_limit_data(conn)

    result = conn.execute(
        "MATCH (p:Person) RETURN p.id AS id"
        + person_suffix
        + " UNION ALL MATCH (a:Animal) RETURN a.id AS id"
        + animal_suffix,
        access_mode="read",
    )

    assert result.column_names() == ["id"]
    values = [row[0] for row in result]
    assert sum(value < 10 for value in values) == expected_persons
    assert sum(value >= 10 for value in values) == expected_animals


def test_union_all_with_branch_local_limit_preserves_column_order(empty_db):
    _, conn = empty_db
    _create_union_all_limit_data(conn)

    result = conn.execute(
        "MATCH (p:Person) RETURN p.id AS id, p.name AS name LIMIT 1 "
        "UNION ALL "
        "MATCH (a:Animal) RETURN a.id AS id, a.name AS name LIMIT 1",
        access_mode="read",
    )

    assert result.column_names() == ["id", "name"]
    rows = list(result)
    assert len(rows) == 2
    expected_rows = {(1, "Alice"), (2, "Bob"), (10, "Cat"), (20, "Dog")}
    assert all(tuple(row) in expected_rows for row in rows)
    assert sum(row[0] < 10 for row in rows) == 1
    assert sum(row[0] >= 10 for row in rows) == 1


def test_union_all_with_branch_local_limit_validates_logical_types(empty_db):
    _, conn = empty_db
    conn.execute(
        "CREATE NODE TABLE Person(id INT64, PRIMARY KEY(id));",
        access_mode="schema",
    )
    conn.execute(
        "CREATE NODE TABLE Animal(id STRING, PRIMARY KEY(id));",
        access_mode="schema",
    )

    with pytest.raises(Exception) as excinfo:
        conn.execute(
            "MATCH (p:Person) RETURN p.id AS id LIMIT 1 "
            "UNION ALL "
            "MATCH (a:Animal) RETURN a.id AS id LIMIT 1",
            access_mode="read",
        )

    message = str(excinfo.value)
    assert str(ERR_COMPILATION) in message
    assert "id has data type VARCHAR but INT64 was expected" in message


def test_result(modern_graph):
    conn = modern_graph
    result = conn.execute("Match (n: person) return n")
    logger.info(list(result))
    logger.info(result.column_names())


def test_list_return_basic(tmp_path):
    """Test basic list return functionality: RETURN [p.name, p.value]"""
    db_dir = tmp_path / "list_return_basic"
    shutil.rmtree(db_dir, ignore_errors=True)
    db_dir.mkdir()
    db = Database(db_path=str(db_dir), mode="w")
    conn = db.connect()

    # Create schema with list property
    conn.execute(
        "CREATE NODE TABLE Person ("
        "id INT32 PRIMARY KEY, "
        "name STRING, "
        "value FLOAT"
        ");"
    )

    # Insert test data
    conn.execute("CREATE (p:Person {id: 1, name: 'Alice', value: 1.11});")
    conn.execute("CREATE (p:Person {id: 2, name: 'Bob', value: 2.22});")
    conn.execute("CREATE (p:Person {id: 3, name: 'Charlie', value: 3.33});")

    # Test basic list return
    result = conn.execute("MATCH (p:Person) RETURN [p.name, p.value] ORDER BY p.id;")

    records = list(result)
    assert len(records) == 3
    assert records[0][0][0] == "Alice"
    assert records[1][0][0] == "Bob"
    assert records[2][0][0] == "Charlie"
    assert abs(records[0][0][1] - 1.11) < 1e-5
    assert abs(records[1][0][1] - 2.22) < 1e-5
    assert abs(records[2][0][1] - 3.33) < 1e-5
    conn.close()
    db.close()


def test_nested_tuple(modern_graph):
    conn = modern_graph
    result = conn.execute("Match (n {name: 'marko'}) Return [[n.name, n.age], n.id]")
    for record in result:
        assert record[0] == [
            ["marko", 29],
            1,
        ], f"Expected value '[['marko', 29], 1]', got {record[0]}"


def test_null_value_tuple(modern_graph):
    conn = modern_graph
    result = conn.execute("Match (n {name: 'lop'}) Return [n.name, n.age]")
    for record in result:
        assert record[0] == [
            "lop",
            None,
        ], f"Expected value '['lop', None]', got {record[0]}"


# test dummy scan before projection
@pytest.mark.skipif(not HAS_LDBC, reason="LDBC data not found")
def test_dummy_scan():
    db = Database(db_path=LDBC_DIR, mode="r")
    conn = db.connect()
    result = conn.execute("Return 1002")
    for record in result:
        assert record[0] == 1002, f"Expected value 1002, got {record[0]}"
    conn.close()
    db.close()


def test_simple_case_when_null(empty_db):
    _, conn = empty_db
    result = conn.execute(
        "RETURN CASE null WHEN null THEN 'null value' "
        "ELSE 'not matched' END, "
        "CASE 1 WHEN null THEN 'null value' ELSE 'not matched' END;"
    )
    assert list(result) == [["null value", "not matched"]]


def test_searched_case_null_condition(empty_db):
    _, conn = empty_db
    result = conn.execute(
        "RETURN CASE WHEN null = null THEN 'matched' "
        "ELSE 'not matched' END, "
        "CASE WHEN 1 = null THEN 'matched' ELSE 'not matched' END, "
        "CASE WHEN null IS NULL THEN 'matched' ELSE 'not matched' END, "
        "CASE WHEN null = null THEN 'matched' END;"
    )
    assert list(result) == [["not matched", "not matched", "matched", None]]


@pytest.mark.skipif(not HAS_LDBC, reason="LDBC data not found")
def test_case_expression():
    db = Database(db_path=LDBC_DIR, mode="r")
    conn = db.connect()
    result = conn.execute(
        "Match (n:PERSON {id: 933}) Return CASE WHEN n.id > 0 THEN n.id ELSE 0 END"
    )
    for record in result:
        assert record[0] == 933, f"Expected value 933, got {record[0]}"
    conn.close()
    db.close()


# test to_tuple function
# todo(engine): VariableKeys is deprecated by ToTuple in PB.
@pytest.mark.skipif(not HAS_LDBC, reason="LDBC data not found")
def test_to_tuple():
    db = Database(db_path=LDBC_DIR, mode="r")
    conn = db.connect()
    submit_cypher_query(
        conn=conn,
        query="Match (n:PERSON {id: 933})"
        " Return [n.firstName, n.gender, n.birthday] as n2 LIMIT 1;",
        lambda_func=ensure_result_cnt_gt_zero,
    )
    conn.close()
    db.close()


@pytest.mark.skipif(not HAS_LDBC, reason="LDBC data not found")
def test_date_time_to_string():
    db = Database(db_path=LDBC_DIR, mode="r")
    conn = db.connect()
    result = conn.execute(
        """
    MATCH (m:POST:COMMENT {id: 1030792332314})
    RETURN
        CASE
            WHEN m.content = ""
                THEN m.imageFile
            ELSE m.content END as messageContent,
        m.creationDate as messageCreationDate
    """
    )
    result = list(result)
    from datetime import datetime

    datetime_obj = datetime.strptime("2012-07-23 02:25:02.068", "%Y-%m-%d %H:%M:%S.%f")
    assert result == [["photo1030792332314.jpg", datetime_obj]]


def test_parameterized_query(modern_graph):
    conn = modern_graph
    params = {"person_id": 1}
    res = conn.execute(
        """
        MATCH (n:PERSON {id: $person_id})-[:KNOWS]->(m:PERSON)
        RETURN m.name;
        """,
        parameters=params,
    )
    records = list(res)
    assert records == [
        ["vadas"],
        ["josh"],
    ], f"Expected value [['vadas'], ['josh']], got {records}"


def test_parameterized_list_membership(empty_db):
    _, conn = empty_db
    conn.execute("CREATE NODE TABLE T(id STRING, PRIMARY KEY(id));")
    conn.execute("CREATE (:T {id: 'n0'}), (:T {id: 'n1'}), (:T {id: 'n2'});")

    result = conn.execute(
        "MATCH (n:T) WHERE n.id IN $ids RETURN n.id;",
        parameters={"ids": ["n0", "n1"]},
    )

    assert sorted(row[0] for row in result) == ["n0", "n1"]


def test_parameterized_where_on_edge_string_property():
    """Test that parameterized WHERE on edge STRING property works (not just literals)."""
    db = Database(db_path=":memory", mode="w")
    conn = db.connect()

    conn.execute("CREATE NODE TABLE IF NOT EXISTS A(id STRING PRIMARY KEY)")
    conn.execute("CREATE REL TABLE IF NOT EXISTS R(FROM A TO A, tag STRING)")

    conn.execute("CREATE (a:A {id: 'n1'})")
    conn.execute("CREATE (a:A {id: 'n2'})")
    conn.execute(
        "MATCH (a:A), (b:A) WHERE a.id = 'n1' AND b.id = 'n2' CREATE (a)-[:R {tag: 'hello'}]->(b)"
    )

    # Literal string should work
    res_literal = conn.execute(
        "MATCH (a:A)-[e:R]->(b:A) WHERE e.tag = 'hello' RETURN e.tag"
    )
    assert list(res_literal) == [["hello"]]

    # Parameterized string should also work
    res_param = conn.execute(
        "MATCH (a:A)-[e:R]->(b:A) WHERE e.tag = $t RETURN e.tag",
        parameters={"t": "hello"},
    )
    assert list(res_param) == [["hello"]]

    conn.close()
    db.close()


def test_duplicate_project_column(tmp_path):
    """Duplicate `RETURN` of the same property, including ORDER BY output alias cases."""

    # ORDER BY output alias with duplicate project columns and parameters
    db_dir_l0 = tmp_path / "order_alias_dup_project"
    shutil.rmtree(db_dir_l0, ignore_errors=True)
    db_dir_l0.mkdir()
    db_l0 = Database(db_path=str(db_dir_l0), mode="w")
    conn_l0 = db_l0.connect()
    conn_l0.execute("CREATE NODE TABLE L0(id INT64, p0_2 INT64, PRIMARY KEY(id))")
    conn_l0.execute("CREATE (:L0 {id: 1, p0_2: 643})")
    parameters = {"v": 643}
    failing_query = (
        "MATCH (n:L0) "
        "WHERE n.p0_2 = $v "
        "RETURN n.id AS node_id, n.id AS selected_id "
        "ORDER BY node_id LIMIT 100"
    )
    assert list(conn_l0.execute(failing_query, parameters=parameters)) == [[1, 1]]


def test_not_list_contains(tmp_path):
    db_dir = tmp_path / "test_not_list_contains"
    shutil.rmtree(db_dir, ignore_errors=True)
    db_dir.mkdir()
    db = Database(db_path=str(db_dir), mode="w")
    conn = db.connect()

    conn.execute("CREATE NODE TABLE L1(id STRING, p0 STRING, PRIMARY KEY(id));")
    conn.execute("CREATE (:L1 {id: 'n1', p0: 's3836'});")
    conn.execute("CREATE (:L1 {id: 'n2', p0: 'x'});")
    conn.execute("CREATE (:L1 {id: 'n3', p0: 'y'});")

    result = conn.execute("MATCH (n:L1) RETURN count(n) AS pair_count;")
    records = list(result)
    assert records == [[3]]
    result = conn.execute(
        "MATCH (n:L1) WHERE (n.p0 IN ['s3836', 'L1']) RETURN count(n) AS pair_count;"
    )
    records = list(result)
    assert records == [[1]]
    result = conn.execute(
        "MATCH (n:L1) WHERE NOT (n.p0 IN ['s3836', 'L1']) RETURN count(n) AS pair_count;"
    )
    records = list(result)
    assert records == [[2]]
    result = conn.execute(
        "MATCH (n:L1) WHERE ((n.p0 IN ['s3836', 'L1'])) IS NULL RETURN count(n) AS pair_count;"
    )
    records = list(result)
    assert records == [[0]]
    conn.close()
    db.close()


def test_unsupported_operator_error_message(modern_graph):
    """Test that unsupported operators produce readable error messages."""
    conn = modern_graph
    query = "CREATE MACRO f(x) AS x + 1"
    with pytest.raises(Exception, match="Unsupported operator type: CREATE_MACRO"):
        conn.execute(query)


def test_aggregate_dependent_key_1(tinysnb):
    conn = tinysnb

    result = conn.execute(
        """
        MATCH (a:person)-[:knows]->(b:person)
        RETURN a.ID, a.gender, b.gender, sum(b.age)
        ORDER BY a.ID, a.gender, b.gender
    """
    )

    records = list(result)
    assert records == [
        [0, 1, 1, 45],
        [0, 1, 2, 50],
        [2, 2, 1, 80],
        [2, 2, 2, 20],
        [3, 1, 1, 35],
        [3, 1, 2, 50],
        [5, 2, 1, 80],
        [5, 2, 2, 30],
        [7, 1, 2, 65],
    ]


def test_aggregate_dependent_key_2(tinysnb):
    conn = tinysnb

    result = conn.execute(
        """
        MATCH (a:person)
        WHERE a.ID > 4 WITH a, a.age AS foo
        MATCH (a)-[:knows]->(b:person)
        RETURN a.ID, foo, COUNT(*)
    """
    )

    records = list(result)
    assert records == [[5, 20, 3], [7, 20, 2]]


def test_list_extract_function(modern_graph):
    conn = modern_graph
    res = conn.execute(
        """
        Match (a)
        WITH a ORDER BY a.name
        RETURN labels(a) as label, collect(a.name)[0];
    """
    )
    records = list(res)
    assert records == [["person", "josh"], ["software", "lop"]]


def test_unwind_t1_l3_l4_read_from_explicit_schema(tmp_path):
    """Minimal graph for the read query taken from tools/python_bind/batch_log (lines 49, 125, 136, 272).

    Schema and values are hand-written. ``(n2 :L3 :L4)`` is modelled with ``id = 120`` in both
    ``L3`` and ``L4`` (same property map as line 125). T1(120->44) matches line 136.

    With the fixture data, ``UNWIND`` expands ``a1`` to ``{n2.k20, -986093799, n1.k20}``; with
    ``n2.k20=512128668`` and ``n1.k20=1400705806`` (n1 id 44) and ``r1.k43`` true, ``DISTINCT a1, a2``
    yields three rows (order not guaranteed), all with ``a2 == true``.
    """
    _cols = (
        "id INT64, k19 BOOL, k18 BOOL, k20 INT64, k22 BOOL, k21 INT64, k24 STRING, k23 BOOL, "
        "k30 BOOL, k25 STRING, k26 BOOL, k28 INT64, k27 INT64, k29 INT64, PRIMARY KEY (id)"
    )
    ddl = (
        f"CREATE NODE TABLE L3 ({_cols});",
        f"CREATE NODE TABLE L4 ({_cols});",
        "CREATE REL TABLE T1 ("
        "FROM L3 TO L3, k39 STRING, k38 BOOL, k40 BOOL, k42 INT64, k41 STRING, id INT64, k43 BOOL"
        ");",
    )
    # batch_log: line 49 (L3 id 44), line 125 (L3:L4 id 120) — duplicated into L3 and L4 for 120
    dml = (
        "CREATE (n0 :L3 {k19 : false, k18 : true, k20 : 1400705806, k22 : true, id : 44, k21 : 685854768, k23 : false});",
        'CREATE (n0 :L3 {k20 : 512128668, k30 : true, k22 : true, k21 : -1607710882, k24 : "ct", '
        'k23 : false, k26 : false, k25 : "0", k28 : -1022812775, k27 : 1963567328, k19 : false, '
        "k29 : 787123989, k18 : true, id : 120});",
        'CREATE (n0 :L4 {k20 : 512128668, k30 : true, k22 : true, k21 : -1607710882, k24 : "ct", '
        'k23 : false, k26 : false, k25 : "0", k28 : -1022812775, k27 : 1963567328, k19 : false, '
        "k29 : 787123989, k18 : true, id : 120});",
        "MATCH (n0 :L3 {id : 120}), (n1 :L3 {id : 44}) "
        'CREATE (n0)-[r :T1{k39 : "Q", k38 : false, k40 : false, k42 : 1062135372, k41 : "g", '
        "id : 131, k43 : true}]->(n1);",
    )
    read_q = (
        "MATCH (n1 :L3)<-[r1 :T1]-(n2 :L3 :L4) "
        "WHERE ((r1.id) > -1) "
        "UNWIND [(n2.k28), -1206557154, (n2.k28)] AS a0 "
        "UNWIND [(n2.k20), -986093799, (n1.k20)] AS a1 "
        "RETURN DISTINCT a1, (r1.k43) AS a2;"
    )

    db_dir = tmp_path / "unwind_t1_l3_l4"
    db = Database(db_path=str(db_dir), mode="w", checkpoint_on_close=False)
    conn = db.connect()
    try:
        for s in ddl:
            conn.execute(s, access_mode="schema")
        for s in dml:
            conn.execute(s, access_mode="update")
        res = conn.execute(read_q, access_mode="read", parameters=None)
        rows = list(res)
        # n2=120: k20=512128668; n1=44: k20=1400705806; r1.k43 from edge = true; literal -986093799
        expected_a1 = {-986093799, 512128668, 1400705806}
        assert len(rows) == 3
        assert {r[0] for r in rows} == expected_a1
        for r in rows:
            assert r[1] is True or r[1] == 1
    finally:
        conn.close()
        db.close()


# ---------------------------------------------------------------------------
# String Functions tests (merged from test_string_functions.py)
# ---------------------------------------------------------------------------


def test_upper(modern_graph):
    conn = modern_graph
    result = conn.execute("MATCH (n:person) RETURN UPPER(n.name)")
    expected = {"MARKO", "VADAS", "JOSH", "PETER"}
    actual = {record[0] for record in result}
    assert actual == expected, f"Expected {expected}, got {actual}"


def test_lower(modern_graph):
    """Test the LOWER() function on constant strings."""
    conn = modern_graph
    result = conn.execute(
        "RETURN LOWER('MARKO'), LOWER('VaDaS'), LOWER('Josh'), LOWER('PETER')"
    )
    row = next(iter(result))
    expected = ("marko", "vadas", "josh", "peter")
    assert tuple(row) == expected, f"Expected {expected}, got {row}"


def test_reverse(modern_graph):
    """Test the REVERSE() function on Person names."""
    conn = modern_graph
    result = conn.execute("MATCH (n:person) RETURN n.name, REVERSE(n.name)")
    expected_map = {
        "marko": "okram",
        "vadas": "sadav",
        "josh": "hsoj",
        "peter": "retep",
    }
    for record in result:
        original, reversed_str = record
        expected = expected_map[original]
        assert (
            reversed_str == expected
        ), f"Expected {expected} for {original}, got {reversed_str}"


def test_string_functions_with_null(empty_db):
    _, conn = empty_db
    assert list(conn.execute("RETURN UPPER(null), LOWER(null), REVERSE(null);")) == [
        [None, None, None]
    ]


def test_starts_with_null_right_operand(empty_db):
    _, conn = empty_db
    assert list(conn.execute("RETURN 'Alice' STARTS WITH null;")) == [[None]]


def test_ends_with_null_right_operand(empty_db):
    _, conn = empty_db
    assert list(conn.execute("RETURN 'Alice' ENDS WITH null;")) == [[None]]


def test_contains_null_right_operand(empty_db):
    _, conn = empty_db
    assert list(conn.execute("RETURN 'Alice' CONTAINS null;")) == [[None]]


def test_starts_with(modern_graph):
    conn = modern_graph
    # todo: property value of `age` is null, engine will fail if the tuple contains null value
    result = conn.execute("Match (n) Where n.name starts with 'mar' Return n.name")
    assert len(result) == 1, f"Expected 1 row, got {len(result)}"
    assert result[0][0] == "marko", f"Expected value 'marko', got {result[0][0]}"


def test_ends_with(modern_graph):
    conn = modern_graph
    # todo: property value of `age` is null, engine will fail if the tuple contains null value
    result = conn.execute("Match (n) Where n.name ends with 'rko' Return n.name")
    assert len(result) == 1, f"Expected 1 row, got {len(result)}"
    assert result[0][0] == "marko", f"Expected value 'marko', got {result[0][0]}"


def test_contains(modern_graph):
    conn = modern_graph
    # todo: property value of `age` is null, engine will fail if the tuple contains null value
    result = conn.execute("Match (n) Where n.name contains 'ark' Return n.name")
    assert len(result) == 1, f"Expected 1 row, got {len(result)}"
    assert result[0][0] == "marko", f"Expected value 'marko', got {result[0][0]}"


def test_ends_with_and_contains_with_slash_in_string(tmp_path):
    """Test that ends with and contains work correctly with strings containing '/'."""
    db_dir = str(tmp_path / "ends_with_contains_slash_db")
    shutil.rmtree(db_dir, ignore_errors=True)
    db = Database(db_path=db_dir, mode="w")
    conn = db.connect()

    conn.execute("CREATE NODE TABLE path_node(path STRING, PRIMARY KEY(path));")
    conn.execute("CREATE (n:path_node {path: 'path/to/file'});")
    conn.execute("CREATE (n:path_node {path: 'a/b/c'});")
    conn.execute("CREATE (n:path_node {path: 'no_slash_here'});")
    conn.execute("CREATE (n:path_node {path: 'trailing/'});")

    # Test ends with: should match only 'path/to/file'
    result = conn.execute(
        "MATCH (n:path_node) WHERE n.path ends with '/file' RETURN n.path ORDER BY n.path"
    )
    rows = list(result)
    assert len(rows) == 1, f"Expected 1 row for ends with '/file', got {len(rows)}"
    assert rows[0][0] == "path/to/file", f"Expected 'path/to/file', got {rows[0][0]}"

    result = conn.execute(
        "MATCH (n:path_node) WHERE n.path ends with '/' RETURN n.path ORDER BY n.path"
    )
    rows = list(result)
    assert len(rows) == 1, f"Expected 1 row for ends with '/', got {len(rows)}"
    assert rows[0][0] == "trailing/", f"Expected 'trailing/', got {rows[0][0]}"

    # Test contains: should match all paths that have '/' in them
    result = conn.execute(
        "MATCH (n:path_node) WHERE n.path contains '/' RETURN n.path ORDER BY n.path"
    )
    rows = list(result)
    assert len(rows) == 3, f"Expected 3 rows for contains '/', got {len(rows)}: {rows}"
    assert rows[0][0] == "a/b/c"
    assert rows[1][0] == "path/to/file"
    assert rows[2][0] == "trailing/"

    # contains '/to/' should match only 'path/to/file'
    result = conn.execute(
        "MATCH (n:path_node) WHERE n.path contains '/to/' RETURN n.path"
    )
    rows = list(result)
    assert len(rows) == 1 and rows[0][0] == "path/to/file"

    conn.close()
    db.close()
    shutil.rmtree(db_dir, ignore_errors=True)


def test_not_starts_with(tmp_path):
    db_dir = tmp_path / "test_not_starts_with"
    shutil.rmtree(db_dir, ignore_errors=True)
    db_dir.mkdir()
    db = Database(db_path=str(db_dir), mode="w")
    conn = db.connect()

    conn.execute("CREATE NODE TABLE Person(id STRING, PRIMARY KEY(id));")
    conn.execute("CREATE REL TABLE Knows(FROM Person TO Person, id STRING);")
    conn.execute("CREATE (:Person {id: 'n4'});")
    conn.execute("CREATE (:Person {id: 'n8'});")
    conn.execute(
        "MATCH (a:Person {id: 'n4'}), (b:Person {id: 'n8'}) CREATE (a)-[:Knows {id: 'e19'}]->(b);"
    )

    result = conn.execute(
        """
        MATCH (a:Person {id: 'n4'})-[r0:Knows {id: 'e19'}]->(b:Person {id: 'n8'})
        WHERE NOT ('a' STARTS WITH 'a') OR (r0.id IN [a.id])
        RETURN a.id AS source_id, b.id AS target_id;
    """
    )

    records = list(result)
    assert records == []
    conn.close()
    db.close()


def test_create_interval(modern_graph):
    conn = modern_graph
    res = conn.execute("RETURN INTERVAL('5 DAY')")
    for record in res:
        assert record[0] == "5 days", f"Expected value '5 days', got {record[0]}"


@pytest.mark.parametrize(
    "left, right",
    [
        ("1 year", "12 months"),
        ("1 month", "30 days"),
        ("1 day", "24 hours"),
        ("1 hour", "60 minutes"),
        ("1 minute", "60 seconds"),
        ("1 second", "1000 milliseconds"),
        ("1 millisecond", "1000 us"),
        ("1 year", "8640 hours"),
    ],
)
def test_interval_fixed_base_unit_conversion(empty_db, left, right):
    _, conn = empty_db

    result = conn.execute(
        f"RETURN interval('{left}') = interval('{right}');",
        access_mode="read",
    )

    assert list(result) == [[True]]


@pytest.mark.parametrize(
    "expression, expected",
    [
        ("interval('1 year') = interval('8640 hours')", True),
        ("interval('1 year') > interval('8639 hours')", True),
        ("interval('1 year') < interval('8641 hours')", True),
        ("interval('1 month') > interval('29 days 23 hours')", True),
        ("interval('1 day') < interval('1441 minutes')", True),
    ],
)
def test_interval_comparison_uses_fixed_base_normalization(
    empty_db, expression, expected
):
    _, conn = empty_db

    result = conn.execute(f"RETURN {expression};", access_mode="read")

    assert list(result) == [[expected]]


def test_date_interval_arithmetic_uses_calendar_months(empty_db):
    _, conn = empty_db

    result = conn.execute(
        "RETURN date('2024-02-01') + interval('1 month'), "
        "date('2024-02-01') + interval('30 days'), "
        "date('2024-03-31') - interval('1 month'), "
        "date('2024-03-31') - interval('30 days');",
        access_mode="read",
    )

    assert list(result) == [
        [
            datetime.date(2024, 3, 1),
            datetime.date(2024, 3, 2),
            datetime.date(2024, 2, 29),
            datetime.date(2024, 3, 1),
        ]
    ]


# ---------------------------------------------------------------------------
# Intersect tests (merged from test_intersect.py)
# ---------------------------------------------------------------------------


def test_intersect_predicate(tmp_path):
    db_dir = tmp_path / "test_intersect_predicate"
    db = Database(db_path=str(db_dir), mode="w")
    conn = db.connect()
    conn.execute("CREATE NODE TABLE address(id INT32, name STRING, PRIMARY KEY(id))")
    conn.execute("CREATE REL TABLE structure(FROM address TO address, weight DOUBLE)")
    conn.execute("CREATE REL TABLE belong(FROM address TO address, weight DOUBLE)")

    conn.execute("CREATE (u: address {id: 1, name: 'address1' } )")
    conn.execute("CREATE (v: address {id: 2, name: 'address2' } )")
    conn.execute("CREATE (w: address {id: 3, name: 'address3' } )")
    conn.execute("CREATE (x: address {id: 4, name: 'address4' } )")
    conn.execute("CREATE (y: address {id: 5, name: 'address5' } )")
    conn.execute("CREATE (z: address {id: 6, name: 'address6' } )")

    conn.execute(
        "MATCH (a: address), (b: address) WHERE a.id = 1 AND b.id = 2 CREATE (a)-[:structure {weight: 1.0}]->(b)"
    )
    conn.execute(
        "MATCH (a: address), (b: address) WHERE a.id = 1 AND b.id = 3 CREATE (a)-[:structure {weight: 2.2}]->(b)"
    )
    conn.execute(
        "MATCH (a: address), (b: address) WHERE a.id = 1 AND b.id = 6 CREATE (a)-[:structure {weight: 2.3}]->(b)"
    )
    conn.execute(
        "MATCH (a: address), (b: address) WHERE a.id = 2 AND b.id = 4 CREATE (a)-[:structure {weight: 1.3}]->(b)"
    )
    conn.execute(
        "MATCH (a: address), (b: address) WHERE a.id = 2 AND b.id = 5 CREATE (a)-[:structure {weight: 1.4}]->(b)"
    )
    conn.execute(
        "MATCH (a: address), (b: address) WHERE a.id = 3 AND b.id = 6 CREATE (a)-[:structure {weight: 1.5}]->(b)"
    )

    conn.execute(
        "MATCH (a: address), (b: address) WHERE a.id = 3 AND b.id = 6 CREATE (a)-[:belong {weight: 2.0}]->(b)"
    )
    conn.execute(
        "MATCH (a: address), (b: address) WHERE a.id = 4 AND b.id = 5 CREATE (a)-[:belong {weight: 2.1}]->(b)"
    )

    res = conn.execute(
        """
        MATCH(n1: address)-[e1: structure]->(m1: address),
              (n1: address)-[e2: structure]->(m2: address),
              (m1)-[e3: belong]->(m2)
        WHERE n1.id = 1 AND e1.weight > 2.0 AND e2.weight > 2.0 AND e3.weight > 1.9
        RETURN e1.weight, e2.weight, e3.weight
    """
    )
    assert res.__next__() == [2.2, 2.3, 2.0]


def test_intersect_predicate_ml(tinysnb):
    conn = tinysnb
    res = conn.execute(
        """
            MATCH(p1)<-[e1:studyAt]-(t2), (p1)<-[e2:studyAt]-(t1),  (t1)-[e3]-(t2)
            WHERE e1.year > 2020
            RETURN e1.year,e2.year
                       """
    )
    assert list(res) == [[2021, 2020], [2021, 2020], [2021, 2020], [2021, 2020]]


def test_multi_intersect_preserves_all_edge_aliases(tmp_path):
    db_dir = tmp_path / "multi_intersect_edge_aliases"
    db = Database(db_path=str(db_dir), mode="w")
    conn = db.connect()

    conn.execute("CREATE NODE TABLE FORUM(id INT64, PRIMARY KEY(id));")
    conn.execute("CREATE NODE TABLE PERSON(id INT64, PRIMARY KEY(id));")
    conn.execute("CREATE NODE TABLE POST(id INT64, PRIMARY KEY(id));")
    conn.execute(
        "CREATE REL TABLE Forum_hasMember_Person("
        "FROM FORUM TO PERSON, edge_id INT64);"
    )
    conn.execute(
        "CREATE REL TABLE Forum_containerOf_Post(" "FROM FORUM TO POST, edge_id INT64);"
    )
    conn.execute(
        "CREATE REL TABLE Person_knows_Person(" "FROM PERSON TO PERSON, edge_id INT64);"
    )
    conn.execute(
        "CREATE REL TABLE Person_likes_Post(" "FROM PERSON TO POST, edge_id INT64);"
    )

    conn.execute("CREATE (:FORUM {id: 1});")
    conn.execute("CREATE (:PERSON {id: 10});")
    conn.execute("CREATE (:PERSON {id: 20});")
    conn.execute("CREATE (:POST {id: 100});")
    conn.execute(
        """
        MATCH (f:FORUM {id: 1}), (p1:PERSON {id: 10}),
              (p2:PERSON {id: 20}), (post:POST {id: 100})
        CREATE (f)-[:Forum_hasMember_Person {edge_id: 1}]->(p1),
               (f)-[:Forum_hasMember_Person {edge_id: 2}]->(p2),
               (f)-[:Forum_containerOf_Post {edge_id: 3}]->(post),
               (p1)-[:Person_knows_Person {edge_id: 4}]->(p2),
               (p1)-[:Person_likes_Post {edge_id: 5}]->(post),
               (p2)-[:Person_likes_Post {edge_id: 6}]->(post);
        """
    )

    result = conn.execute(
        """
        MATCH (f:FORUM)-[e1:Forum_hasMember_Person]->(p1:PERSON),
              (f)-[e2:Forum_hasMember_Person]->(p2:PERSON),
              (f)-[e3:Forum_containerOf_Post]->(post:POST),
              (p1)-[e4:Person_knows_Person]->(p2),
              (p1)-[e5:Person_likes_Post]->(post),
              (p2)-[e6:Person_likes_Post]->(post)
        RETURN e1.edge_id, e2.edge_id, e3.edge_id,
               e4.edge_id, e5.edge_id, e6.edge_id;
        """
    )
    assert list(result) == [[1, 2, 3, 4, 5, 6]]

    conn.close()
    db.close()


def test_where_not_subquery(modern_graph):
    conn = modern_graph
    res = conn.execute(
        """
        Match (a:person)-[:created]->(b)<-[:created]-(c:person)
        Where NOT (a)-[:knows]->(c) AND a <> c
        Return count(a);
    """
    )
    records = list(res)
    assert records == [[5]]


def test_where_subquery(modern_graph):
    conn = modern_graph
    res = conn.execute(
        """
        Match (a:person)-[:created]->(b)<-[:created]-(c:person)
        Where (a)-[:knows]->(c) AND a <> c
        Return count(a);
    """
    )
    records = list(res)
    assert records == [[1]]


@pytest.mark.parametrize("negated", [False, True])
@pytest.mark.parametrize(
    "prefix, inner, matched",
    [
        ("MATCH (m:Note)", "MATCH (n:Note) WHERE n.id = m.id", [0, 1, 2]),
        ("MATCH (m:Note)", "MATCH (n:Note) WHERE n.text = m.text", [0, 1, 2]),
        ("MATCH (m:Note)", "MATCH (t:Tag) WHERE t.note_id = m.id", [0]),
        (
            "MATCH (m:Note)",
            "MATCH (t:Tag) WHERE t.note_id = m.id AND t.text = m.text",
            [0],
        ),
        (
            "MATCH (m:Note) WITH m.id AS mid",
            "MATCH (t:Tag) WHERE t.note_id = mid",
            [0],
        ),
    ],
)
def test_exists_correlated_properties(empty_db, negated, prefix, inner, matched):
    _, conn = empty_db
    conn.execute("CREATE NODE TABLE Note(id INT64 PRIMARY KEY, text STRING);")
    conn.execute(
        "CREATE NODE TABLE Tag(id INT64 PRIMARY KEY, note_id INT64, text STRING);"
    )
    conn.execute(
        "CREATE (:Note {id: 0, text: 'a'}), (:Note {id: 1, text: 'b'}), "
        "(:Note {id: 2, text: 'c'});"
    )
    conn.execute(
        "CREATE (:Tag {id: 0, note_id: 0, text: 'a'}), "
        "(:Tag {id: 1, note_id: 0, text: 'a'}), "
        "(:Tag {id: 2, note_id: 99, text: 'unmatched'});"
    )
    key = "mid" if "WITH" in prefix else "m.id"
    expected = [i for i in range(3) if (i in matched) != negated]
    result = conn.execute(
        f"{prefix} WHERE {'NOT ' if negated else ''}EXISTS {{ {inner} }} "
        f"RETURN {key} ORDER BY {key};"
    )
    assert list(result) == [[i] for i in expected]

    # A separate outer predicate must still apply after MATCH or WITH.
    result = conn.execute(
        f"{prefix} WHERE {key} > 0 AND "
        f"{'NOT ' if negated else ''}EXISTS {{ {inner} }} "
        f"RETURN {key} ORDER BY {key};"
    )
    assert list(result) == [[i] for i in expected if i > 0]


@pytest.mark.parametrize("predicate", ["ok", "ok AND true"])
@pytest.mark.parametrize("node_count", [0, 1, 10])
def test_with_where_materialized_boolean_alias(empty_db, predicate, node_count):
    _, conn = empty_db
    conn.execute("CREATE NODE TABLE Note(id INT64 PRIMARY KEY);")
    for node_id in range(node_count):
        conn.execute(f"CREATE (:Note {{id: {node_id}}});")
    result = conn.execute(
        "MATCH (n:Note) WITH count(*) > 0 AND count(*) < 10 AS ok "
        f"WHERE {predicate} RETURN ok;"
    )
    assert list(result) == ([[True]] if 0 < node_count < 10 else [])


@pytest.mark.parametrize("negated", [False, True])
@pytest.mark.parametrize(
    "inner, matched",
    [
        ("MATCH (n:Note) WHERE n.id = mid", [1, 2]),
        ("MATCH (t:Tag) WHERE t.note_id = mid", [1]),
    ],
)
@pytest.mark.parametrize(
    "predicate",
    [
        "mid > 0 AND {exists} AND mid < 3",
        "{exists} AND (mid > 0 AND mid < 3)",
        "(mid > 0 AND mid < 3) AND {exists}",
    ],
)
def test_with_where_correlated_exists(empty_db, negated, inner, matched, predicate):
    _, conn = empty_db
    conn.execute("CREATE NODE TABLE Note(id INT64 PRIMARY KEY);")
    conn.execute("CREATE NODE TABLE Tag(id INT64 PRIMARY KEY, note_id INT64);")
    conn.execute(
        "CREATE (:Note {id: 0}), (:Note {id: 1}), (:Note {id: 2}), (:Note {id: 3});"
    )
    conn.execute(
        "CREATE (:Tag {id: 0, note_id: 1}), (:Tag {id: 1, note_id: 1}), "
        "(:Tag {id: 2, note_id: 3});"
    )
    subquery = f"EXISTS {{ {inner} }}"
    exists = f"NOT {subquery}" if negated else subquery
    result = conn.execute(
        "MATCH (m:Note) WITH m.id AS mid WHERE "
        f"{predicate.format(exists=exists)} RETURN mid ORDER BY mid;"
    )
    expected = [mid for mid in (1, 2) if (mid in matched) != negated]
    assert list(result) == [[mid] for mid in expected]


@pytest.mark.parametrize("negated", [False, True])
def test_exists_unsupported_correlation_returns_error(empty_db, negated):
    _, conn = empty_db
    conn.execute("CREATE NODE TABLE Note(id INT64 PRIMARY KEY);")
    conn.execute("CREATE (:Note {id: 0}), (:Note {id: 1});")
    with pytest.raises(RuntimeError):
        conn.execute(
            f"MATCH (m:Note) WHERE {'NOT ' if negated else ''}EXISTS {{ "
            "MATCH (n:Note) WHERE n.id = m.id + 0 } RETURN 1;"
        )

    # Planning failure must leave the connection usable for another query.
    result = conn.execute(
        "MATCH (m:Note) WHERE EXISTS { MATCH (n:Note) WHERE n.id > 0 } "
        "RETURN m.id ORDER BY m.id;"
    )
    assert list(result) == [[0], [1]]


def test_exists_correlated_pattern_order(tmp_path):
    """Correlated EXISTS: two comma-separated patterns, same semantics, different order.

    Both queries must compile and return the same start_id; covers NODE_LABEL_FILTER
    folded into GetV via FilterPushDownPattern.
    """
    db_dir = tmp_path / "exists_pattern_order"
    shutil.rmtree(db_dir, ignore_errors=True)
    db_dir.mkdir()
    db = Database(db_path=str(db_dir), mode="w")
    conn = db.connect()

    conn.execute("CREATE NODE TABLE L0 (id STRING PRIMARY KEY);")
    conn.execute("CREATE NODE TABLE L2 (id STRING PRIMARY KEY);")
    conn.execute("CREATE REL TABLE T2 (FROM L2 TO L0);")
    conn.execute("CREATE REL TABLE T0 (FROM L0 TO L2);")

    conn.execute("CREATE (n:L2 {id: 'a'});")
    conn.execute("CREATE (n:L0 {id: 'b'});")
    conn.execute("CREATE (n:L2 {id: 'c'});")
    conn.execute(
        "MATCH (n1:L2), (n2:L0) WHERE n1.id = 'a' AND n2.id = 'b' "
        "CREATE (n1)-[:T2]->(n2);"
    )
    conn.execute(
        "MATCH (n2:L0), (n3:L2) WHERE n2.id = 'b' AND n3.id = 'c' "
        "CREATE (n2)-[:T0]->(n3);"
    )

    q10 = (
        "MATCH (n1) WHERE EXISTS { MATCH (n1:L2)-[r1:T2]->(n2:L0), "
        "(n2:L0)-[r2:T0]->(n3:L2) } RETURN n1.id AS start_id"
    )
    q11 = (
        "MATCH (n1) WHERE EXISTS { MATCH (n2)-[r2:T0]->(n3:L2), "
        "(n1:L2)-[r1:T2]->(n2:L0) } RETURN n1.id AS start_id"
    )

    rows10 = list(conn.execute(q10))
    rows11 = list(conn.execute(q11))
    assert rows10 == [["a"]], f"STEP10 expected [['a']], got {rows10!r}"
    assert rows11 == [["a"]], f"STEP11 expected [['a']], got {rows11!r}"

    conn.close()
    db.close()


# ---------------------------------------------------------------------------
# Optional Match tests (merged from test_optional_match.py)
# ---------------------------------------------------------------------------

logger = logging.getLogger(__name__)


def test_leading_optional_false_preserves_following_match(empty_db):
    _, conn = empty_db
    conn.execute("CREATE NODE TABLE node(id INT64, PRIMARY KEY(id));")
    conn.execute("CREATE (:node {id: 1});")

    result = conn.execute(
        "OPTIONAL MATCH (unused) WHERE false "
        "MATCH (node:node) RETURN count(*) AS node_count;"
    )

    assert result.column_names() == ["node_count"]
    assert list(result) == [[1]]


@pytest.mark.skip(
    reason="TODO(zhanglei,lexiao): get prop from invalid vertex: column.h:570]"
    "Check failed: index < basic_size Index out of range: 4294967295 >= 4096"
)
def test_optional_match(modern_graph):
    conn = modern_graph

    conn.execute("CREATE NODE TABLE Person(id INT32, PRIMARY KEY(id));")
    conn.execute("CREATE (p: Person {id: 1});")
    conn.execute("CREATE (p: Person {id: 2});")
    conn.execute("CREATE NODE TABLE Company(id INT32, PRIMARY KEY(id));")
    conn.execute("CREATE (c: Company {id: 1001});")
    conn.execute("CREATE REL TABLE WorkAt(FROM Person TO Company);")
    conn.execute(
        "MATCH (p:Person) WHERE p.id = 1"
        "MATCH (c:Company) WHERE c.id = 1001"
        "CREATE (p)-[:WorkAt]->(c);"
    )

    # ok
    res = conn.execute(
        "MATCH (p:Person) OPTIONAL MATCH (p)-[:WorkAt]->(c:Company) RETURN p.id, c.id;"
    )
    res = list(res)
    assert len(res) == 2
    assert res[0] == [1, 1001]
    assert res[1] == [2, None]

    # return 1
    res = conn.execute(
        "MATCH (p:Person) OPTIONAL MATCH (p)-[:WorkAt]->(c:Company) RETURN COUNT(c);"
    )
    res = list(res)
    assert res[0] == [1]

    res = conn.execute(
        "MATCH (p:Person) OPTIONAL MATCH (p)-[:WorkAt]->(c:Company) RETURN COUNT(*);"
    )
    res = list(res)
    assert res[0] == [2]

    res = conn.execute(
        "MATCH (p:Person) OPTIONAL MATCH (p)-[:WorkAt]->(c:Company) RETURN COUNT(p);"
    )
    res = list(res)
    assert res[0] == [2]


def test_optional_match_on_edge(tmp_path):
    db_dir = str(tmp_path / "test_optional_match_on_edge")
    shutil.rmtree(db_dir, ignore_errors=True)
    db = Database(db_path=db_dir, mode="w")
    conn = db.connect()
    conn.execute("CREATE NODE TABLE SRC_INFRA(id STRING PRIMARY KEY, finder STRING);")
    conn.execute("CREATE NODE TABLE SRC_LOGGING(id STRING PRIMARY KEY, finder STRING);")
    conn.execute("CREATE REL TABLE CALLS_NEW (FROM SRC_INFRA TO SRC_INFRA);")

    conn.execute("CREATE (u: SRC_INFRA {id: '1', finder: 'finder'});")
    conn.execute("CREATE (u: SRC_INFRA {id: '2', finder: 'finder'});")
    conn.execute("CREATE (u: SRC_LOGGING {id: '1', finder: 'finder'});")

    result = conn.execute(
        """
    MATCH (u) WHERE u.finder = 'finder'
    OPTIONAL MATCH (u)-[e:CALLS_NEW]-(v)
    RETURN u, e, v;
    """
    )
    length = len(list(result))
    assert length == 3, f"Expected value 3, got {length}"
    conn.close()
    db.close()


def test_optional_match_person_software(modern_graph):
    """Test OPTIONAL MATCH with multi-label pattern on modern graph.

    Query: MATCH (p: PERSON) WHERE p.id=1
           OPTIONAL MATCH (p)-[]-(other:PERSON:SOFTWARE)
           WHERE other.id>0
           RETURN other;
    """
    conn = modern_graph
    res = conn.execute(
        """
        MATCH (p: PERSON) WHERE p.id=1
        OPTIONAL MATCH (p)-[]-(other:PERSON:SOFTWARE)
        WHERE other.id>0
        RETURN other;
        """
    )
    records = list(res)
    print(records)
    # TODO(zhanglei): fix the output format
    assert records == [
        [{"_ID": 1, "id": 2, "name": "vadas", "age": 27, "_LABEL": "person"}],
        [{"_ID": 2, "id": 4, "name": "josh", "age": 32, "_LABEL": "person"}],
        [
            {
                "_ID": 72057594037927936,
                "id": 3,
                "name": "lop",
                "lang": "java",
                "_LABEL": "software",
            }
        ],
    ]


def test_optional_match_person_software_with_edge_weight(modern_graph):
    """Test OPTIONAL MATCH with multi-label pattern and edge weight condition on modern graph.

    Query: MATCH (p: PERSON) WHERE p.id=1
           OPTIONAL MATCH (p)-[e]->(other:PERSON:Software)
           WHERE e.weight>10 and other.id>10
           RETURN other;
    """
    conn = modern_graph
    res = conn.execute(
        """
        MATCH (p: PERSON) WHERE p.id=1
        OPTIONAL MATCH (p)-[e]->(other:PERSON:Software)
        WHERE e.weight>10 and other.id>10
        RETURN other;
        """
    )
    records = list(res)
    assert records == [[None]]


def test_is_not_null_on_node_variable(tmp_path):
    db_dir = tmp_path / "is_not_null_node"
    db_dir.mkdir()
    db = Database(db_path=str(db_dir), mode="w")
    conn = db.connect()

    conn.execute("CREATE NODE TABLE Node(id INT64, PRIMARY KEY(id));")
    conn.execute("CREATE (a:Node {id: 1});")

    result = conn.execute(
        "MATCH (a:Node) WHERE a IS NOT NULL RETURN 1;",
        access_mode="read",
    )
    records = list(result)
    assert len(records) == 1
    assert records[0][0] == 1

    conn.execute("CREATE NODE TABLE person(id INT64 PRIMARY KEY);")
    conn.execute("CREATE REL TABLE knows(FROM person TO person);")
    conn.execute("CREATE (a:person {id: 1});")
    conn.execute("CREATE (a:person {id: 2});")
    conn.execute(
        "MATCH (a:person {id: 1}), (b:person {id: 2}) CREATE (a)-[:knows]->(b);"
    )
    result = conn.execute(
        "MATCH (a:person) OPTIONAL MATCH (a)-[:knows]->(b:person) "
        "WHERE b IS NULL RETURN a, b;",
        access_mode="read",
    )
    records = list(result)
    ids = sorted(row[0]["id"] for row in records)
    assert ids == [1, 2]

    conn.close()
    db.close()


def test_mixed_match(tinysnb):
    conn = tinysnb
    result = conn.execute(
        "MATCH (a:person) OPTIONAL MATCH (a)-[:knows]->(b:person) MATCH (b)-[:knows]->(c:person) RETURN a.id,b.id,c.id;"
    )
    records = list(result)
    assert len(records) == 36


def test_undir_multi_label(tinysnb):
    conn = tinysnb
    result = conn.execute(
        "MATCH (a:person:organisation)-[:meets|:marries|:workAt]-(b:person:organisation) RETURN COUNT(*);"
    )
    records = list(result)
    assert records == [[26]]


def test_multi_label2(tinysnb):
    conn = tinysnb
    result = conn.execute(
        "MATCH (a:person:organisation) OPTIONAL MATCH (a)-[:studyAt|:workAt]->(b:person:organisation) RETURN a.id,b.id;"
    )
    records = list(result)
    logger.info(f"records: {records}, len: {len(records)}")
    assert len(records) == 11


@pytest.mark.parametrize(
    "left,right,expected_and,expected_or",
    [
        ("true", "true", True, True),
        ("true", "false", False, True),
        ("true", "null", None, True),
        ("false", "true", False, True),
        ("false", "false", False, False),
        ("false", "null", False, None),
        ("null", "true", None, True),
        ("null", "false", False, None),
        ("null", "null", None, None),
    ],
)
def test_boolean_three_valued_logic(
    empty_db, tmp_path, left, right, expected_and, expected_or
):
    _, conn = empty_db
    path = tmp_path / "logic.jsonl"
    path.write_text(
        '{"id":0,"a":true,"b":true}\n' + f'{{"id":1,"a":{left},"b":{right}}}\n',
        encoding="utf-8",
    )
    assert list(
        conn.execute(
            f"LOAD FROM '{path.as_posix()}' WHERE id = 1 RETURN a AND b, a OR b;"
        )
    ) == [[expected_and, expected_or]]


@pytest.mark.parametrize("file_format", ["csv", "jsonl"])
@pytest.mark.parametrize(
    "predicate, expected",
    [
        ("id + 1 > 3", [3, 4]),
        ("CAST(id, 'DOUBLE') > 2", [3, 4]),
        ("CAST(id, 'STRING') = '3'", [3]),
        ("CAST(score, 'INT64') = 1", [1]),
        ("id >= 2 AND score * 2 > 3", [4]),
        ("score IS NULL", [3]),
        ("score IS NOT NULL", [1, 2, 4]),
        ("NOT (score * 2 > 3)", [1, 2]),
        ("NOT (score * 2 > 3 AND id > 999)", [1, 2, 3, 4]),
        ("NOT (score * 2 > 3 OR id > 999)", [1, 2]),
        ("CASE WHEN score IS NULL THEN 10 ELSE score END > 3", [3, 4]),
        ("CAST(CAST(id, 'STRING'), 'INT64') + 1 > 3", [3, 4]),
        ("upper(CAST(id, 'STRING')) = '3' AND score IS NULL", [3]),
    ],
)
def test_load_preserves_execution_filters(
    empty_db, tmp_path, file_format, predicate, expected
):
    _, conn = empty_db
    path = tmp_path / f"filter.{file_format}"
    content = (
        "id|score\n1|1.25\n2|-2.5\n3|\n4|4.5\n"
        if file_format == "csv"
        else '{"id":1,"score":1.25}\n{"id":2,"score":-2.5}\n'
        '{"id":3,"score":null}\n{"id":4,"score":4.5}\n'
    )
    path.write_text(content, encoding="utf-8")
    assert list(
        conn.execute(
            f"LOAD FROM '{path.as_posix()}' WHERE {predicate} RETURN id ORDER BY id;"
        )
    ) == [[value] for value in expected]


@pytest.mark.parametrize("with_clause", [False, True])
def test_load_preserves_parameterized_filters(empty_db, tmp_path, with_clause):
    _, conn = empty_db
    path = tmp_path / "parameter_filter.jsonl"
    path.write_text('{"id":1}\n{"id":2}\n{"id":3}\n', encoding="utf-8")
    source = f"LOAD FROM '{path.as_posix()}'" + (" WITH id" if with_clause else "")
    query = f"{source} WHERE id + 1 > $minimum RETURN id ORDER BY id;"
    for minimum, expected in [(3, [[3]]), (1, [[1], [2], [3]]), (4, [])]:
        assert list(conn.execute(query, parameters={"minimum": minimum})) == expected


@pytest.mark.parametrize("file_format", ["csv", "jsonl"])
@pytest.mark.parametrize("with_clause", [False, True])
@pytest.mark.parametrize("as_list", [False, True])
def test_load_reader_binds_parameters_inside_list(
    empty_db, tmp_path, file_format, with_clause, as_list
):
    _, conn = empty_db
    path = tmp_path / f"parameter_list.{file_format}"
    path.write_text(
        "id\n1\n2\n3\n" if file_format == "csv" else '{"id":1}\n{"id":2}\n{"id":3}\n',
        encoding="utf-8",
    )
    # Non-empty literals are fixed-size ARRAYs; also exercise a variable LIST.
    values = "[CAST($first, 'INT64'), CAST($last, 'INT64')]"
    if as_list:
        values = f"CAST({values}, 'INT64[]')"
    source = f"LOAD FROM '{path.as_posix()}'" + (" WITH id" if with_clause else "")
    query = f"{source} WHERE id IN {values} RETURN id ORDER BY id"
    for first, last, expected in [(1, 3, [[1], [3]]), (2, 4, [[2]])]:
        assert (
            list(conn.execute(query, parameters={"first": first, "last": last}))
            == expected
        )
