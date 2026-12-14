import pytest

from neug.database import Database


def assert_query(conn, predicate, expected, *, parameters=None, indexed=True):
    query = f"MATCH (n:Person) WHERE {predicate} RETURN n.id ORDER BY n.id"
    assert list(conn.execute(query, parameters=parameters)) == expected
    plan = conn.execute("EXPLAIN " + query, parameters=parameters)
    list(plan)
    assert ("RangeIndexScanOpr" in plan.get_profile_text()) == indexed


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
    conn.execute("CREATE INDEX person_age ON Person USING RANGE (age)")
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
    for suffix in ("(flag)", "(id, age)", "(age) WITH (unknown = 'value')"):
        with pytest.raises(
            RuntimeError,
            match="one numeric, STRING, DATE, or DATETIME property and no options",
        ):
            conn.execute(f"CREATE INDEX invalid ON Person USING RANGE {suffix}")
    conn.close()
    db.close()


@pytest.mark.parametrize("checkpoint", [True, False])
@pytest.mark.parametrize(
    "type_name,early,middle,late",
    [
        ("DATE", "1969-12-31", "1970-01-01", "1970-01-02"),
        ("DATE", "1600-01-01", "2999-01-01", "3000-01-01"),
        (
            "DATETIME",
            "1969-12-31 23:59:59.999",
            "1970-01-01 00:00:00.000",
            "1970-01-01 00:00:00.001",
        ),
    ],
)
def test_range_index_temporal_properties(
    tmp_path, checkpoint, type_name, early, middle, late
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
    conn.execute("CREATE INDEX person_time ON Person USING RANGE (age)")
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
def test_date_range_index_preserves_legacy_hour_order(tmp_path, checkpoint):
    db = Database(str(tmp_path), mode="w", checkpoint_on_close=checkpoint)
    conn = db.connect()
    conn.execute("CREATE NODE TABLE Person(id INT64, age DATE, PRIMARY KEY(id))")
    for key, hour in enumerate([0, 12, 13]):
        text = f"1970-01-01 {hour:02d}:00:00"
        conn.execute(
            "CREATE (:Person {id: $id, age: CAST(CAST($value, 'DATETIME'), 'DATE')})",
            parameters={"id": key, "value": text},
        )
        conn.execute(
            f"CREATE (:Person {{id: {key + 3}, "
            f"age: CAST(CAST('{text}', 'DATETIME'), 'DATE')}})"
        )

    literal = "CAST(CAST('1970-01-01 12:00:00', 'DATETIME'), 'DATE')"
    parameter = "CAST(CAST($value, 'DATETIME'), 'DATE')"
    parameters = {"value": "1970-01-01 12:00:00"}
    later = "CAST(CAST('1970-01-01 13:00:00', 'DATETIME'), 'DATE')"
    for bound in (literal, parameter):
        assert list(
            conn.execute(f"RETURN {later} > {bound}", parameters=parameters)
        ) == [[True]]

    def check_queries(indexed):
        for bound in (literal, parameter):
            for operator, expected in (
                (">", [[2], [5]]),
                ("=", [[1], [4]]),
                ("<", [[0], [3]]),
            ):
                assert_query(
                    conn,
                    f"n.age {operator} {bound}",
                    expected,
                    parameters=parameters,
                    indexed=indexed,
                )
            assert_query(
                conn,
                f"{bound} < n.age",
                [[2], [5]],
                parameters=parameters,
                indexed=indexed,
            )
            assert_query(
                conn,
                f"n.age IN [{bound}]",
                [[1], [4]],
                parameters=parameters,
                indexed=indexed,
            )
        assert_query(
            conn,
            f"n.age IN [{literal}, {parameter}, {later}, CAST(NULL, 'DATE'), {literal}]",
            [[1], [2], [4], [5]],
            parameters=parameters,
            indexed=indexed,
        )
        for hour, expected in ((13, [[2], [5]]), (0, [[0], [3]])):
            assert_query(
                conn,
                f"n.age IN [{parameter}]",
                expected,
                parameters={"value": f"1970-01-01 {hour:02d}:00:00"},
                indexed=indexed,
            )
        assert_query(conn, "n.age IN [n.age]", [[i] for i in range(6)], indexed=False)

    check_queries(indexed=False)
    conn.execute("CREATE INDEX person_time ON Person USING RANGE (age)")
    check_queries(indexed=True)
    conn.close()
    db.close()
    db = Database(str(tmp_path), mode="w", checkpoint_on_close=checkpoint)
    conn = db.connect()
    check_queries(indexed=True)
    conn.execute("DROP INDEX person_time")
    check_queries(indexed=False)
    conn.close()
    db.close()
