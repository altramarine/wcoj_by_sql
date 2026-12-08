"""Hand-built planner structures, independent oracles, and DuckDB fixture support."""

from collections import Counter
import os
from pathlib import Path
import unittest

import duckdb

from cardinality.lpbound.bounds import DEFAULT_LPBOUND_SOURCE
from planners.binary_joins.sql import compile_plan


def require_lpbound():
    source = Path(os.environ.get("LPBOUND_SOURCE", DEFAULT_LPBOUND_SOURCE))
    if not source.is_dir():
        raise unittest.SkipTest(f"Official LpBound source not found at {source}")


def atom(index, relation, *variables):
    return {"op": "atom", "id": index, "relation": relation,
            "variables": list(variables)}


def join(left, right):
    return {"op": "join", "left": left, "right": right}


def project(child, *variables):
    return {"op": "project", "child": child, "variables": list(variables)}


def semi(left, right, *keys):
    return {"op": "semi", "left": left, "right": right, "keys": list(keys)}


def leaves(node):
    if node["op"] == "atom":
        yield node
    elif node["op"] == "project":
        yield from leaves(node["child"])
    else:
        yield from leaves(node["left"])
        yield from leaves(node["right"])


def source_oracle(atoms, tables, output):
    """Evaluate a conjunction using bindings, independently of any plan tree."""
    environments = [{}]
    for relation in atoms:
        next_environments = []
        for environment in environments:
            for row in set(tables[relation["relation"]]):
                assignment = dict(zip(relation["variables"], row))
                if all(environment[key] == assignment[key]
                       for key in environment.keys() & assignment.keys()):
                    next_environments.append({**environment, **assignment})
        environments = next_environments
    return Counter({tuple(environment[v] for v in output): 1
                    for environment in environments})


def norms(variables, rows, max_p=5):
    """Exact set-degree norms, computed without the planner's collector."""
    rows = set(rows)
    result = {}
    for index, variable in enumerate(variables):
        degrees = Counter(row[index] for row in rows).values()
        degrees = list(degrees)
        result[variable] = [len(degrees)] + [
            sum(degree ** p for degree in degrees) ** (1.0 / p)
            for p in range(1, max_p + 1)
        ] + [max(degrees, default=0)]
    return result


def bound_statistics(atoms, tables):
    return {(alias, variable): values
            for alias, variables in atoms.items()
            for variable, values in norms(variables, tables[alias]).items()}


class SQLPlanTestCase(unittest.TestCase):
    def execute(self, plan, tables, output, *, count=False, table_names=None):
        mapping = table_names or {name: name for name in tables}
        arities = {}
        for leaf in leaves(plan):
            table = mapping[leaf["relation"]]
            arity = len(leaf["variables"])
            self.assertEqual(arities.setdefault(table, arity), arity)
        with duckdb.connect(":memory:", config={"threads": 1}) as connection:
            for name, arity in arities.items():
                quoted = '"' + name.replace('"', '""') + '"'
                columns = ",".join(f"col{i} BIGINT" for i in range(arity))
                connection.execute(f"CREATE TABLE {quoted}({columns})")
                if tables[name]:
                    connection.executemany(
                        f"INSERT INTO {quoted} VALUES ({','.join('?' for _ in range(arity))})",
                        tables[name],
                    )
            sql = compile_plan(plan, count=count, output_vars=tuple(output),
                               table_names=mapping)
            result = None
            for statement in connection.extract_statements(sql):
                cursor = connection.execute(statement)
                if statement.type.name == "SELECT":
                    result = tuple(column[0] for column in cursor.description), cursor.fetchall()
            self.assertIsNotNone(result)
            self.assertEqual(connection.execute(
                "SELECT current_setting('disabled_optimizers')").fetchone()[0], "")
            if count:
                return result[1][0][0]
            self.assertEqual(result[0], tuple(output))
            return Counter(result[1])
