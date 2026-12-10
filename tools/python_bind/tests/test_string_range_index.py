import pytest

from neug.database import Database


def query(conn, predicate, parameters=None, *, indexed=None):
    if indexed is None:
        indexed = "STARTS WITH" not in predicate or "$" not in predicate
    text = f"MATCH (n:Doc) WHERE {predicate} RETURN n.id ORDER BY n.id"
    result = conn.execute("PROFILE " + text, parameters=parameters)
    rows = list(result)
    assert ("RangeIndexScanOpr" in result.get_profile_text()) == indexed
    return rows


@pytest.mark.parametrize("checkpoint", [True, False])
def test_string_index_lifecycle(tmp_path, checkpoint):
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
    conn.execute("CREATE INDEX doc_uri ON Doc USING RANGE (uri)")
    for predicate, value, expected in cases:
        assert (
            query(
                conn,
                predicate,
                {"value": value},
                indexed="STARTS WITH" not in predicate,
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
    assert query(conn, "n.uri STARTS WITH '/aborted'") == [[1], [6]]
    conn.rollback()
    assert query(conn, "n.uri = '/aborted'") == []
    assert query(conn, "n.uri = '/aborted/new'") == []
    assert query(conn, "n.uri = '/path/a/file'") == [[2], [3]]
    assert query(conn, "n.uri STARTS WITH '/aborted'") == []
    assert query(conn, "n.uri STARTS WITH '/path/a'") == [[1], [2], [3]]

    conn.execute("MATCH (n:Doc) WHERE n.id = 1 SET n.uri = '/path/b/moved'")
    conn.execute("MATCH (n:Doc) WHERE n.id = 2 DELETE n")
    conn.execute("CREATE (:Doc {id: 6, uri: '/path/a/new'})")
    assert query(conn, "n.uri STARTS WITH '/path/a'") == [[3], [6]]
    assert query(conn, "n.uri = '/path/a/file'") == [[3]]
    assert query(conn, "n.uri = '/path/a/new'") == [[6]]
    conn.close()
    db.close()

    db = Database(str(tmp_path), mode="w")
    conn = db.connect()
    assert query(conn, "n.uri STARTS WITH '/path/a'") == [[3], [6]]
    assert query(conn, "n.uri = '/path/a/file'") == [[3]]
    assert query(conn, "n.uri = '/path/b/moved'") == [[1]]
    conn.execute("CREATE (:Doc {id: 7, uri: '/path/a/reopened'})")
    assert query(conn, "n.uri = '/path/a/reopened'") == [[7]]
    assert query(conn, "n.uri STARTS WITH '/path/a'") == [[3], [6], [7]]
    conn.execute("DROP INDEX doc_uri")
    assert query(conn, "n.uri STARTS WITH '/path/a'", indexed=False) == [[3], [6], [7]]
    conn.close()
    db.close()


def test_string_bytes_and_parameter_prefix_scan_fallback(tmp_path):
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
                indexed="STARTS WITH" not in predicate,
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
        assert query(conn, predicate(prefix), indexed=bool(prefix)) == expected
    assert query(conn, "starts_with(n.uri, 'abc')") == [
        [i] for i, path in enumerate(paths) if path.startswith("abc")
    ]
    assert query(conn, "n.uri STARTS WITH NULL", indexed=False) == []
    # Dynamic prefixes must not freeze the first parameter in the cached plan.
    for prefix in ["abc", "abd", "文", "", "missing"]:
        expected = [[i] for i, path in enumerate(paths) if path.startswith(prefix)]
        assert (
            query(conn, "n.uri STARTS WITH $prefix", {"prefix": prefix}, indexed=False)
            == expected
        )
    assert query(conn, "n.uri STARTS WITH 'abc' AND n.uri < 'abcfile'") == [
        [i]
        for i, path in enumerate(paths)
        if path.startswith("abc") and path < "abcfile"
    ]
    conn.close()
    db.close()
