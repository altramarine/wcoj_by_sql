"""Validate pipeline-local rewrites using independent, small set-join oracles.

This script never opens a benchmark database.  Raw fixture tables deliberately
contain duplicates; the independent oracle applies the compiler's DISTINCT input
semantics.  Both shared-input graph fixtures and independent per-atom relations
are checked, so a mistaken substitution of two atom occurrences is observable.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from copy import deepcopy
import hashlib
import itertools
import json
from pathlib import Path
import random
import sys
import time

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline_split import planner


def own_variables(node):
    if node["op"] == "atom":
        return tuple(sorted(node["columns"]))
    if node["op"] == "join":
        return tuple(sorted(set(own_variables(node["left"])) |
                            set(own_variables(node["right"]))))
    if node["op"] == "split":
        return tuple(sorted(set().union(*(set(own_variables(node[key]))
                                        for key in ("pivot", "first", "second")))))
    raise AssertionError(node["op"])


def natural_join(left, right):
    """An independent natural set join; no planner join helpers are called."""
    left_vars, left_rows = left
    right_vars, right_rows = right
    common = tuple(sorted(set(left_vars) & set(right_vars)))
    output = tuple(sorted(set(left_vars) | set(right_vars)))
    left_positions = {name: index for index, name in enumerate(left_vars)}
    right_positions = {name: index for index, name in enumerate(right_vars)}
    index = defaultdict(list)
    for row in right_rows:
        index[tuple(row[right_positions[name]] for name in common)].append(row)
    rows = set()
    for left_row in left_rows:
        key = tuple(left_row[left_positions[name]] for name in common)
        for right_row in index.get(key, ()):
            rows.add(tuple(left_row[left_positions[name]] if name in left_positions
                           else right_row[right_positions[name]] for name in output))
    return output, rows


def matching_degree(pivot_vars, row, relation):
    variables, rows = relation
    common = tuple(sorted(set(pivot_vars) & set(variables)))
    pivot_positions = {name: index for index, name in enumerate(pivot_vars)}
    positions = {name: index for index, name in enumerate(variables)}
    return sum(all(candidate[positions[name]] == row[pivot_positions[name]]
                   for name in common) for candidate in rows)


def split_oracle(node, tables):
    pivot = evaluate(node["pivot"], tables)
    first = evaluate(node["first"], tables)
    second = evaluate(node["second"], tables)
    routed = [set(), set()]
    route = {}
    for row in pivot[1]:
        d_first = matching_degree(pivot[0], row, first)
        d_second = matching_degree(pivot[0], row, second)
        choose_first = d_first <= d_second
        route[row] = (d_first, d_second, choose_first)
        routed[0 if choose_first else 1].add(row)
    first_expansion = natural_join((pivot[0], routed[0]), first)
    alternative_expansion = natural_join((pivot[0], routed[1]), second)
    first_branch = natural_join(first_expansion, second)
    alternative_branch = natural_join(alternative_expansion, first)
    assert first_branch[0] == alternative_branch[0]
    assert not (first_branch[1] & alternative_branch[1])
    selected = len(first_expansion[1]) + len(alternative_expansion[1])
    minimum_sum = sum(min(first_degree, second_degree)
                      for first_degree, second_degree, _ in route.values())
    assert selected == minimum_sum
    fixed_first = sum(values[0] for values in route.values())
    fixed_second = sum(values[1] for values in route.values())
    assert selected <= fixed_first and selected <= fixed_second
    return {
        "pivot": pivot, "first": first, "second": second, "route": route,
        "first_expansion": first_expansion,
        "alternative_expansion": alternative_expansion,
        "first_branch": first_branch, "alternative_branch": alternative_branch,
        "output": (first_branch[0], first_branch[1] | alternative_branch[1]),
        "selected_first_extension_rows": selected,
        "fixed_first_extension_rows": fixed_first,
        "fixed_second_extension_rows": fixed_second,
    }


def evaluate(node, tables):
    if node["op"] == "atom":
        variables = own_variables(node)
        positions = [int(node["columns"][name].removeprefix("col"))
                     for name in variables]
        return variables, {tuple(row[index] for index in positions)
                           for row in tables[node["table"]]}
    if node["op"] == "join":
        return natural_join(evaluate(node["left"], tables),
                            evaluate(node["right"], tables))
    if node["op"] == "split":
        return split_oracle(node, tables)["output"]
    raise AssertionError(node["op"])


def atoms(node):
    if node["op"] == "atom":
        yield node
    else:
        keys = ("left", "right") if node["op"] == "join" else ("pivot", "first", "second")
        for key in keys:
            yield from atoms(node[key])


def flat_oracle(plan, tables):
    """Evaluate a conjunction of atom occurrences without the supplied join tree."""
    result = ((), {()})
    for atom in atoms(plan):
        result = natural_join(result, evaluate(atom, tables))
    return result


def find_splits(node):
    if node["op"] == "split":
        yield node
        for key in ("pivot", "first", "second"):
            yield from find_splits(node[key])
    elif node["op"] == "join":
        yield from find_splits(node["left"])
        yield from find_splits(node["right"])


def assert_connected(node):
    if node["op"] == "atom":
        return
    if node["op"] == "join":
        assert set(own_variables(node["left"])) & set(own_variables(node["right"])), node
        assert_connected(node["left"])
        assert_connected(node["right"])
        return
    pivot_vars = set(own_variables(node["pivot"]))
    first_vars = set(own_variables(node["first"]))
    second_vars = set(own_variables(node["second"]))
    assert pivot_vars & first_vars and pivot_vars & second_vars, node
    for key in ("pivot", "first", "second"):
        assert_connected(node[key])


def independent_tables(plan):
    result = deepcopy(plan)
    for atom in atoms(result):
        atom["table"] = atom["name"]
    return result


def renamed_variables(plan, replacements):
    result = deepcopy(plan)
    for atom in atoms(result):
        atom["columns"] = {replacements.get(variable, variable): column
                           for variable, column in atom["columns"].items()}
    return result


def shared_fixtures():
    fixed = [
        ("empty", []),
        ("sink", [(0, 1)]),
        ("loops_and_ties", [(0, 0), (1, 1), (2, 2)]),
        ("dense_ties", list(itertools.product(range(3), repeat=2))),
        ("duplicate_raw_edges", [(0, 0), (0, 0), (0, 1), (0, 1),
                                 (1, 0), (1, 1), (1, 2), (2, 0)]),
        ("skew_and_payload", [(0, i) for i in range(7)] +
                              [(i, 0) for i in range(7)] +
                              [(i, j) for i in range(1, 4) for j in range(1, 4)]),
        ("disconnected_components", [(0, 0), (0, 1), (1, 0),
                                      (8, 9), (9, 10), (10, 8)]),
        ("single_full_answer", [(0, 1), (1, 2), (2, 3), (3, 4),
                                 (4, 0), (0, 2), (2, 4)]),
    ]
    for name, rows in fixed:
        yield "shared_" + name, {"R": rows}
    rng = random.Random(790331)
    for index in range(24):
        size = 3 + index % 4
        density = rng.uniform(0.15, 0.85)
        rows = [row for row in itertools.product(range(size), repeat=2)
                if rng.random() < density]
        if rows and index % 3 == 0:
            rows += [rng.choice(rows) for _ in range(3)]
        yield f"shared_random_{index:02d}", {"R": rows}


def asymmetric_fixtures():
    empty = {f"R{index}": [] for index in range(1, 8)}
    yield "asymmetric_empty", empty
    yield "asymmetric_loops", {name: [(0, 0), (0, 0), (1, 1)] for name in empty}
    # Both positive-output branches for every eligible window.  The first a/c
    # group has ACE degree 3 and CDE degree 1; the second has degrees 1 and 2.
    engineered = {
        "R1": [(0, 10), (0, 12), (1, 11)],
        "R2": [(10, 20), (10, 22), (10, 23), (12, 20), (11, 21)],
        "R3": [(20, 40), (21, 41), (21, 42)],
        "R4": [(40, 30), (41, 33), (41, 36), (41, 37), (42, 33)],
        "R5": [(30, 0), (31, 0), (32, 0), (33, 1), (35, 1)],
        "R6": [(0, 20), (1, 21), (1, 24)],
        "R7": [(20, 30), (20, 31), (20, 32), (20, 34), (21, 33)],
    }
    yield "asymmetric_both_branches_and_payload", engineered
    yield "asymmetric_duplicate_raw_rows", {
        name: rows + rows[:2] for name, rows in engineered.items()}
    rng = random.Random(790337)
    for index in range(28):
        size = 3 + index % 4
        tables = {}
        for name in empty:
            density = rng.uniform(0.15, 0.90)
            rows = [row for row in itertools.product(range(size), repeat=2)
                    if rng.random() < density]
            if rows and index % 4 == 0:
                rows += [rng.choice(rows), rng.choice(rows)]
            tables[name] = rows
        yield f"asymmetric_random_{index:02d}", tables


def sql_rows(connection, sql):
    result = None
    # DuckDB's parser handles comments and statement boundaries, including the
    # compiler's final optimizer reset, without splitting SQL text by hand.
    for statement in connection.extract_statements(sql):
        cursor = connection.execute(statement)
        if cursor.description and statement.type.name == "SELECT":
            columns = tuple(item[0] for item in cursor.description)
            rows = cursor.fetchall()
            result = columns, rows
    assert result is not None, "compiled SQL did not produce a SELECT result"
    return result


def normalize(actual, expected_vars):
    columns, rows = actual
    assert len(columns) == len(expected_vars) and set(columns) == set(expected_vars), (
        "output schema", columns, expected_vars)
    positions = [columns.index(name) for name in expected_vars]
    return Counter(tuple(row[index] for index in positions) for row in rows)


def load_tables(connection, tables):
    for name, rows in tables.items():
        connection.execute(f'DROP TABLE IF EXISTS "{name}"')
        connection.execute(f'CREATE TABLE "{name}"(col0 BIGINT,col1 BIGINT)')
        if rows:
            connection.executemany(f'INSERT INTO "{name}" VALUES (?,?)', rows)


def rejected_cartesian_rewrite():
    def atom(name, *variables):
        return {"op": "atom", "name": name, "table": name,
                "columns": {var: f"col{index}" for index, var in enumerate(variables)}}
    chain = {"op": "join", "left": {"op": "join",
             "left": atom("A", "a", "b"), "right": atom("B", "b", "c")},
             "right": atom("C", "c", "d")}
    windows = planner.enumerate_windows(chain)
    root = next(window for window in windows if tuple(window["path"]) == ())
    assert not root["eligible"], root
    try:
        planner.rewrite(chain, {()})
    except ValueError:
        pass
    else:
        raise AssertionError("Cartesian-producing root split was accepted")
    planner.compile_sql(chain, count=False)
    return {"status": "passed", "reason": root["reason"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path,
                        default=Path(__file__).parent / "examples" / "fivecycle3.json")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    import duckdb

    started = time.monotonic()
    loaded = json.loads(args.plan.read_text())
    plan = loaded.get("plan", loaded)
    windows = planner.enumerate_windows(plan)
    eligible = [window for window in windows if window["eligible"]]
    local_paths = {tuple(window["path"]) for window in eligible
                   if all(window[key]["op"] == "atom"
                          for key in ("pivot", "first", "second"))}
    selections = {"original": set()}
    selections.update({"single_" + window["id"]: {tuple(window["path"])}
                       for window in eligible})
    selections["locals_combined"] = local_paths
    selections["all_combined"] = {tuple(window["path"]) for window in eligible}
    nested_build_path = next((path for path in local_paths if path[:2] == ("left", "right")), None)
    if nested_build_path is not None:
        selections["root_and_ace_pair"] = {(), nested_build_path}
    assert len(eligible) == 4, [(window["id"], window["reason"]) for window in windows]
    assert len(local_paths) == 3, local_paths
    report = {
        "status": "running", "duckdb_version": duckdb.__version__,
        "threads": 1, "opens_benchmark_database": False,
        "plan_path": str(args.plan.resolve()),
        "plan_sha256": hashlib.sha256(args.plan.read_bytes()).hexdigest(),
        "validator_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "planner_sha256": hashlib.sha256(Path(planner.__file__).read_bytes()).hexdigest(),
        "fixture_seeds": [790331, 790337],
        "semantics": "DISTINCT raw inputs; natural full-variable set joins",
        "oracle": "Independent Python set joins; flat atom conjunction ignores binary tree",
        "cartesian_negative_check": rejected_cartesian_rewrite(),
        "candidate_windows": [{"id": window["id"], "eligible": window["eligible"],
                                "reason": window["reason"]} for window in windows],
        "plans": {name: {"full_tuple_checks": 0, "route_checks": 0,
                          "branch_checks": 0, "expansion_checks": 0}
                  for name in selections},
        "routing_coverage": {}, "fixtures": [],
    }
    connection = duckdb.connect()
    connection.execute("SET threads=1")
    connection.execute("SET memory_limit='1GB'")
    try:
        aliases = {"a": "choose_first", "b": "degree_first", "c": "degree_second",
                   "d": "degree", "e": "__pipeline_route"}
        collision_shared = [("collision_" + name, tables)
                            for name, tables in shared_fixtures()
                            if name in ("shared_dense_ties", "shared_skew_and_payload",
                                        "shared_duplicate_raw_edges")]
        collision_asymmetric = [("collision_" + name, tables)
                                for name, tables in asymmetric_fixtures()
                                if name == "asymmetric_both_branches_and_payload"]
        uppercase_asymmetric = [("uppercase_" + name, tables)
                                for name, tables in collision_asymmetric]
        groups = [
            (plan, shared_fixtures()),
            (independent_tables(plan), asymmetric_fixtures()),
            (renamed_variables(plan, aliases), collision_shared),
            (renamed_variables(independent_tables(plan), aliases), collision_asymmetric),
            (renamed_variables(independent_tables(plan),
                               {key: value.upper() for key, value in aliases.items()}),
             uppercase_asymmetric),
        ]
        for source, fixtures in groups:
            candidates = {name: planner.rewrite(source, paths)
                          for name, paths in selections.items()}
            bundles = {name: planner.compile_bundle(candidate, count=False)
                       for name, candidate in candidates.items()}
            for candidate in candidates.values():
                assert_connected(candidate)
            for fixture_name, tables in fixtures:
                load_tables(connection, tables)
                expected_vars, expected_rows = flat_oracle(source, tables)
                expected = Counter(expected_rows)
                fixture = {"name": fixture_name, "input_rows": sum(map(len, tables.values())),
                           "answer_rows": len(expected_rows), "plans": {}}
                for name, candidate in candidates.items():
                    sql, metadata = bundles[name]
                    actual = normalize(sql_rows(connection, sql), expected_vars)
                    assert actual == expected, (fixture_name, name, "full tuple mismatch",
                                                list((actual - expected).items())[:3],
                                                list((expected - actual).items())[:3])
                    independent_result = evaluate(candidate, tables)
                    assert independent_result == (expected_vars, expected_rows)
                    counters = report["plans"][name]
                    counters["full_tuple_checks"] += 1
                    nodes = {node["window_id"]: node for node in find_splits(candidate)}
                    details = []
                    for entry in metadata["routes"]:
                        window_id = entry["window_id"]
                        node = nodes[window_id]
                        expected_split = split_oracle(node, tables)
                        route_columns, route_rows = sql_rows(connection, planner.compile_sql(
                            candidate, count=False, select_cte=entry["route"]))
                        positions = [route_columns.index(var) for var in expected_split["pivot"][0]]
                        choose_index = route_columns.index(entry.get("choose_column", "choose_first"))
                        actual_route = {}
                        for row in route_rows:
                            key = tuple(row[index] for index in positions)
                            assert key not in actual_route, (fixture_name, name, window_id, "duplicate pivot")
                            actual_route[key] = bool(row[choose_index])
                        expected_route = {row: degrees[2] for row, degrees
                                          in expected_split["route"].items()}
                        assert actual_route == expected_route, (fixture_name, name, window_id,
                                                                "routing mismatch")
                        for degree_key, expected_position in (("first_degree_column", 0),
                                                              ("second_degree_column", 1)):
                            column_name = entry.get(degree_key, "degree_first" if expected_position == 0
                                                    else "degree_second")
                            if column_name is not None:
                                degree_index = route_columns.index(column_name)
                                for row in route_rows:
                                    key = tuple(row[index] for index in positions)
                                    assert row[degree_index] == expected_split["route"][key][expected_position]
                        counters["route_checks"] += 1
                        for relation in ("first_branch", "alternative_branch",
                                         "first_expansion", "alternative_expansion"):
                            relation_vars, relation_rows = expected_split[relation]
                            got = normalize(sql_rows(connection, planner.compile_sql(
                                candidate, count=False, select_cte=entry[relation])), relation_vars)
                            assert got == Counter(relation_rows), (
                                fixture_name, name, window_id, relation,
                                list((got - Counter(relation_rows)).items())[:3])
                            counters["branch_checks" if relation.endswith("branch")
                                     else "expansion_checks"] += 1
                        coverage = report["routing_coverage"].setdefault(window_id, {
                            "first_pivots": 0, "alternative_pivots": 0,
                            "first_positive_output_checks": 0,
                            "alternative_positive_output_checks": 0,
                            "zero_degree_pivots": 0, "tie_pivots": 0})
                        for degree_first, degree_second, choose in expected_split["route"].values():
                            coverage["first_pivots" if choose else "alternative_pivots"] += 1
                            coverage["zero_degree_pivots"] += int(not degree_first or not degree_second)
                            coverage["tie_pivots"] += int(degree_first == degree_second)
                        coverage["first_positive_output_checks"] += bool(expected_split["first_branch"][1])
                        coverage["alternative_positive_output_checks"] += bool(expected_split["alternative_branch"][1])
                        details.append({"window_id": window_id, **{
                            key: expected_split[key] for key in (
                                "selected_first_extension_rows", "fixed_first_extension_rows",
                                "fixed_second_extension_rows")}})
                    fixture["plans"][name] = details
                report["fixtures"].append(fixture)
        for window_id, coverage in report["routing_coverage"].items():
            assert coverage["first_positive_output_checks"] > 0, (window_id, coverage)
            assert coverage["alternative_positive_output_checks"] > 0, (window_id, coverage)
        report["status"] = "passed"
        report["totals"] = {key: sum(counters[key] for counters in report["plans"].values())
                            for key in ("full_tuple_checks", "route_checks", "branch_checks",
                                        "expansion_checks")}
    except BaseException as error:
        report["status"] = "failed"
        report["error"] = {"type": type(error).__name__, "message": str(error)}
        raise
    finally:
        connection.close()
        report["elapsed_seconds"] = time.monotonic() - started
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"status": report["status"], "fixtures": len(report["fixtures"]),
                      "totals": report.get("totals"), "output": str(args.output)}, indent=2))


if __name__ == "__main__":
    main()
