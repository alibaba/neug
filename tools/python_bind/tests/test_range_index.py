import json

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
        "CREATE NODE TABLE Person(id INT64, age INT64, name STRING, PRIMARY KEY(id))"
    )
    for suffix in ("(name)", "(id, age)"):
        with pytest.raises(RuntimeError, match="one numeric property"):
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
