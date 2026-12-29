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

import subprocess
import sys
from contextlib import closing
from contextlib import contextmanager

import pytest

from neug import Database


@contextmanager
def _edge_filtered_connection(db_path, edges):
    with closing(Database(str(db_path), mode="w")) as db:
        with db.connect() as conn:
            conn.execute("CREATE NODE TABLE V(id INT64, PRIMARY KEY(id))")
            conn.execute("CREATE REL TABLE E(FROM V TO V, weight DOUBLE)")
            for node in range(1 + max(max(src, dst) for src, dst, _ in edges)):
                conn.execute(f"CREATE (:V {{id: {node}}})")
            for src, dst, weight in edges:
                conn.execute(
                    f"MATCH (a:V {{id: {src}}}), (b:V {{id: {dst}}}) "
                    f"CREATE (a)-[:E {{weight: {weight}}}]->(b)"
                )
            conn.execute(
                "CALL project_graph('paths', ['V'], "
                "{'[V,E,V]': 'r.weight >= $min_weight'});",
                parameters={"min_weight": 0.0},
            )
            conn.execute("LOAD gds;")
            yield conn


def _check_zero_weight_paths(db_path, implicit):
    with _edge_filtered_connection(db_path, [(1, 0, 10.0), (2, 1, 0.0)]) as conn:
        query = _call(
            implicit,
            "sssp",
            "{source: '0', directed: false, weight: 'weight'}",
            "YIELD node, distance, path RETURN node.id, distance, path",
            graph_name="paths",
        )
        for threshold in [1.0, 0.0, 1.0, 0.0]:
            rows = {
                node: (distance, path)
                for node, distance, path in conn.execute(
                    query, parameters={"min_weight": threshold}
                )
            }
            assert rows[0][0] == 0
            assert rows[1][0] == 10
            distance, path = rows[2]
            if threshold == 1:
                assert distance == -1
                assert path is None
            else:
                assert distance == 10
                assert [node["id"] for node in path["nodes"]] == [0, 1, 2]
                assert [edge["weight"] for edge in path["rels"]] == [10.0, 0.0]
                # Both steps follow incoming edges, preserving stored direction.
                assert [(e["_SRC_ID"], e["_DST_ID"]) for e in path["rels"]] == [
                    (1, 0),
                    (2, 1),
                ]


@pytest.mark.parametrize("implicit", [False, True])
def test_zero_weight_sssp_paths_finish(tmp_path, implicit):
    # Isolate the query so a predecessor-cycle regression fails within a bound
    # instead of hanging the full suite or growing a path without limit.
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import runpy, sys; "
            "runpy.run_path(sys.argv[1])['_check_zero_weight_paths']"
            "(sys.argv[2], sys.argv[3] == 'True')",
            __file__,
            str(tmp_path / "zero_weight"),
            str(implicit),
        ],
        capture_output=True,
        text=True,
        errors="replace",
        timeout=10,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("implicit", [False, True])
@pytest.mark.parametrize("algorithm", ["bfs", "sssp"])
def test_paths_preserve_filtered_reciprocal_edge(tmp_path, implicit, algorithm):
    with _edge_filtered_connection(
        tmp_path / "reciprocal", [(0, 1, 1.0), (1, 0, 10.0)]
    ) as conn:
        options = "{source: '0', directed: false"
        if algorithm == "sssp":
            options += ", weight: 'weight'"
        query = _call(
            implicit,
            algorithm,
            options + "}",
            "YIELD node, distance, path RETURN node.id, distance, path",
            graph_name="paths",
        )
        for threshold in [5.0, 0.0, 11.0, 5.0]:
            rows = {
                node: (distance, path)
                for node, distance, path in conn.execute(
                    query, parameters={"min_weight": threshold}
                )
            }
            distance, path = rows[1]
            if threshold == 11:
                assert distance == -1
                assert path is None
            else:
                expected_weight = 10.0 if threshold == 5 else 1.0
                assert distance == (expected_weight if algorithm == "sssp" else 1)
                assert [node["id"] for node in path["nodes"]] == [0, 1]
                (edge,) = path["rels"]
                assert edge["weight"] == expected_weight
                assert (edge["_SRC_ID"], edge["_DST_ID"]) == (
                    (1, 0) if threshold == 5 else (0, 1)
                )


@pytest.fixture
def projected_connection(tmp_path):
    with closing(Database(str(tmp_path / "gds_params"), mode="w")) as db:
        with db.connect() as conn:
            conn.execute(
                "CREATE NODE TABLE Person(id INT64, age INT64, PRIMARY KEY(id))"
            )
            conn.execute("CREATE REL TABLE Knows(FROM Person TO Person, weight DOUBLE)")
            for node, age in enumerate([40, 30, 20, 10]):
                conn.execute(f"CREATE (:Person {{id: {node}, age: {age}}})")
            for src, dst, weight in [
                (0, 1, 10.0),
                (1, 2, 5.0),
                (0, 2, 1.0),
                (2, 3, 10.0),
            ]:
                conn.execute(
                    f"MATCH (a:Person {{id: {src}}}), (b:Person {{id: {dst}}}) "
                    f"CREATE (a)-[:Knows {{weight: {weight}}}]->(b)"
                )
            conn.execute(
                "CALL project_graph('filtered', {'Person': 'n.age >= $min_age'}, "
                "{'[Person,Knows,Person]': 'r.weight >= $min_weight'});",
                parameters={"min_age": 20, "min_weight": 0.0},
            )
            conn.execute("LOAD gds;")
            yield conn


def _call(implicit, algorithm, options, result, graph_name="filtered"):
    prefix = f"USE NAMESPACE {graph_name} " if implicit else ""
    graph = "" if implicit else f"'{graph_name}', "
    return f"{prefix}CALL {algorithm}({graph}{options}) {result}"


@pytest.mark.parametrize("implicit", [False, True])
@pytest.mark.parametrize("algorithm", ["bfs", "sssp"])
def test_traversal_projection_parameters(projected_connection, implicit, algorithm):
    conn = projected_connection
    query = _call(
        implicit,
        algorithm,
        "{source: '0', directed: true}",
        "YIELD node, distance, path " "RETURN node.id, distance, path ORDER BY node.id",
    )
    # Repeat the identical query, including returning to the initial values.
    # Returned paths must retain edges selected by the current predicate.
    for age, weight, expected in [
        (20, 0.0, [[0, 0, 0], [1, 1, 1], [2, 1, 1]]),
        (20, 2.0, [[0, 0, 0], [1, 1, 1], [2, 2, 2]]),
        (20, 6.0, [[0, 0, 0], [1, 1, 1], [2, -1, None]]),
        (30, 0.0, [[0, 0, 0], [1, 1, 1]]),
        (50, 0.0, []),
        (20, 0.0, [[0, 0, 0], [1, 1, 1], [2, 1, 1]]),
    ]:
        rows = list(
            conn.execute(query, parameters={"min_age": age, "min_weight": weight})
        )
        assert [
            [node, distance, path["length"] if path is not None else None]
            for node, distance, path in rows
        ] == expected
        for _, _, path in rows:
            if path is not None:
                assert all(node["age"] >= age for node in path["nodes"])
                assert all(edge["weight"] >= weight for edge in path["rels"])


@pytest.mark.parametrize("implicit", [False, True])
def test_pagerank_projection_parameters(projected_connection, implicit):
    query = _call(
        implicit,
        "page_rank",
        "{directed: true, max_iterations: 50}",
        "YIELD node, rank RETURN node.id, rank ORDER BY node.id",
    )
    for age, weight in [(20, 0.0), (20, 11.0), (30, 0.0), (50, 0.0), (20, 0.0)]:
        rows = list(
            projected_connection.execute(
                query, parameters={"min_age": age, "min_weight": weight}
            )
        )
        assert [row[0] for row in rows] == [
            i for i, a in enumerate([40, 30, 20, 10]) if a >= age
        ]
        ranks = dict(rows)
        if not rows:
            continue
        assert sum(ranks.values()) == pytest.approx(1.0)
        if weight > 10:
            assert list(ranks.values()) == pytest.approx([1 / len(rows)] * len(rows))
        else:
            assert ranks[max(ranks)] > ranks[0]


@pytest.mark.parametrize("implicit", [False, True])
@pytest.mark.parametrize("missing", ["min_age", "min_weight"])
def test_missing_projection_parameter(projected_connection, implicit, missing):
    query = _call(
        implicit,
        "page_rank",
        "{max_iterations: 20}",
        "YIELD node, rank RETURN node.id, rank",
    )
    params = {"min_age": 20, "min_weight": 0.0}
    assert len(list(projected_connection.execute(query, parameters=params))) == 3
    params.pop(missing)
    with pytest.raises(Exception, match=missing):
        list(projected_connection.execute(query, parameters=params))


@pytest.mark.parametrize("algorithm", ["louvain", "leiden"])
def test_index_projection_parameters(projected_connection, algorithm):
    query = _call(
        False,
        algorithm,
        "{concurrency: 1}",
        "YIELD node, community RETURN node.id, community ORDER BY node.id",
    )
    for age, weight in [(20, 0.0), (30, 0.0), (20, 11.0), (20, 0.0)]:
        rows = list(
            projected_connection.execute(
                query, parameters={"min_age": age, "min_weight": weight}
            )
        )
        assert [row[0] for row in rows] == ([0, 1] if age == 30 else [0, 1, 2])
        assert len({row[1] for row in rows}) == (len(rows) if weight > 10 else 1)


@pytest.mark.parametrize("implicit", [False, True])
def test_conflicting_projection_parameter_types(projected_connection, implicit):
    conn = projected_connection
    conn.execute(
        "CALL project_graph('shared_type', {'Person': 'n.age >= $x'}, "
        "{'[Person,Knows,Person]': 'r.weight >= $x'});",
        parameters={"x": 10},
    )
    query = _call(
        implicit,
        "page_rank",
        "{directed: true}",
        "YIELD node, rank RETURN node.id, rank",
        graph_name="shared_type",
    )
    with pytest.raises(Exception, match=r"Conflicting types.*\$x.*INT64.*DOUBLE"):
        list(conn.execute(query, parameters={"x": 10}))


@pytest.mark.parametrize("implicit", [False, True])
def test_shared_projection_parameter_same_type(projected_connection, implicit):
    conn = projected_connection
    conn.execute(
        "CALL project_graph('shared_type', "
        "{'Person': 'CAST(n.age, \"DOUBLE\") >= $x'}, "
        "{'[Person,Knows,Person]': 'r.weight >= $x'});",
        parameters={"x": 10.0},
    )
    query = _call(
        implicit,
        "page_rank",
        "{directed: true}",
        "YIELD node, rank RETURN node.id, rank ORDER BY node.id",
        graph_name="shared_type",
    )
    for threshold in [10.0, 30.0, 10.0]:
        rows = list(conn.execute(query, parameters={"x": threshold}))
        assert [row[0] for row in rows] == ([0, 1, 2, 3] if threshold == 10 else [0, 1])
        if threshold == 10:
            assert rows[1][1] > rows[0][1]
            assert rows[3][1] > rows[2][1]


@pytest.mark.parametrize("implicit", [False, True])
@pytest.mark.parametrize("conflicting", [True, False])
def test_projection_parameter_used_in_return(
    projected_connection, implicit, conflicting
):
    conn = projected_connection
    conn.execute(
        "CALL project_graph('outer_param', {'Person': 'n.age >= $x'}, "
        "{'[Person,Knows,Person]': ''});",
        parameters={"x": 0},
    )
    expression = "rank >= $x" if conflicting else "node.age >= $x"
    query = _call(
        implicit,
        "page_rank",
        "{max_iterations: 20}",
        f"YIELD node, rank RETURN {expression}",
        graph_name="outer_param",
    )
    if conflicting:
        with pytest.raises(
            Exception, match=r"Conflicting types.*\$x.*(INT64.*DOUBLE|DOUBLE.*INT64)"
        ):
            list(conn.execute(query, parameters={"x": 0}))
    else:
        for threshold, count in [(0, 4), (30, 2), (0, 4)]:
            assert (
                list(conn.execute(query, parameters={"x": threshold}))
                == [[True]] * count
            )


@pytest.mark.parametrize("implicit", [False, True])
@pytest.mark.parametrize("algorithm", ["bfs", "sssp"])
def test_path_backtracking_filters_equal_distance_predecessors(
    projected_connection, implicit, algorithm
):
    conn = projected_connection
    conn.execute(
        "MATCH (:Person {id: 0})-[r:Knows]->(:Person {id: 2}) SET r.weight = 10.0"
    )
    for node in [4, 5]:
        conn.execute(f"CREATE (:Person {{id: {node}, age: 20}})")
    # Each target has two predecessors at distance 1. Opposite filtered edges
    # ensure paths retain only permitted edges regardless of CSR order.
    for src, dst, weight in [(1, 4, 1.0), (2, 4, 10.0), (1, 5, 10.0), (2, 5, 1.0)]:
        conn.execute(
            f"MATCH (a:Person {{id: {src}}}), (b:Person {{id: {dst}}}) "
            f"CREATE (a)-[:Knows {{weight: {weight}}}]->(b)"
        )
    query = _call(
        implicit,
        algorithm,
        "{source: '0', directed: true}",
        "YIELD node, distance, path RETURN node.id, distance, path",
    )
    for threshold in [6.0, 11.0, 6.0]:
        paths = {
            node: (distance, path)
            for node, distance, path in conn.execute(
                query, parameters={"min_age": 20, "min_weight": threshold}
            )
        }
        for target, predecessor in [(4, 2), (5, 1)]:
            distance, path = paths[target]
            if threshold == 11:
                assert distance == -1
                assert path is None
            else:
                assert distance == 2
                assert [node["id"] for node in path["nodes"]] == [
                    0,
                    predecessor,
                    target,
                ]
                assert [edge["weight"] for edge in path["rels"]] == [10.0, 10.0]
