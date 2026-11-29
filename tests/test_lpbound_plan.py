"""Independent set-CQ and projected-semijoin regressions on small inputs."""
from collections import Counter
import contextlib
from copy import deepcopy
import io
from itertools import product
import math
import random
import re
import unittest

import duckdb

from lpbound_plan.bounds import BoundOracle, EntropyConstraint
from lpbound_plan.sql import compile_plan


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


class SQLSemijoinTests(unittest.TestCase):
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

    def test_two_filters_have_independent_existential_witnesses(self):
        a = atom(0, "A", "a", "c")
        s = atom(1, "S", "a", "b")
        t = atom(2, "T", "b", "c")
        tables = {"A": [(0, 9)], "S": [(0, 1)], "T": [(2, 9)]}
        filtered = semi(semi(a, project(s, "a"), "a"), project(t, "c"), "c")
        # The two filters have b=1 and b=2 witnesses respectively. Combining
        # them into one S join T helper would incorrectly empty this stage.
        self.assertEqual(self.execute(filtered, tables, ("a", "c")), Counter({(0, 9): 1}))
        incompatible_helper = project(join(s, t), "a", "c")
        self.assertEqual(self.execute(incompatible_helper, tables, ("a", "c")), Counter())
        final = join(join(filtered, s), t)
        self.assertEqual(self.execute(final, tables, ("a", "b", "c")),
                         source_oracle([a, s, t], tables, ("a", "b", "c")))

    def test_old_filter_keys_do_not_expand_when_new_variables_become_bound(self):
        r = atom(0, "R0", "a")
        s = atom(1, "S", "a", "b")
        v = atom(2, "V", "a", "b")
        tables = {"R0": [(0,)], "S": [(0, 1)], "V": [(0, 2)]}
        old_filter = semi(r, project(s, "a"), "a")
        later = join(old_filter, v)
        self.assertEqual(self.execute(later, tables, ("a", "b")), Counter({(0, 2): 1}))
        # This is a separately requested stronger filter, not a reinterpretation
        # of the earlier projection onto a.
        strengthened = semi(later, project(s, "a", "b"), "a", "b")
        self.assertEqual(self.execute(strengthened, tables, ("a", "b")), Counter())

    def test_support_projection_collapses_private_and_duplicate_witnesses(self):
        a = atom(0, "A", "a", "payload")
        s = atom(1, "S", "a", "private")
        tables = {"A": [(0, 10), (0, 11), (0, 11), (1, 12)],
                  "S": [(0, 1), (0, 2), (0, 2)]}
        helper = project(s, "a")
        self.assertEqual(self.execute(helper, tables, ("a",)), Counter({(0,): 1}))
        plan = semi(a, helper, "a")
        expected = Counter({(0, 10): 1, (0, 11): 1})
        self.assertEqual(self.execute(plan, tables, ("a", "payload")), expected)
        self.assertEqual(self.execute(plan, tables, ("a", "payload"), count=True), 2)

    def test_all_bound_future_filter_does_not_consume_the_original_atom(self):
        a, b = atom(0, "A", "a", "b"), atom(1, "B", "b", "c")
        c, d = atom(2, "C", "c", "a"), atom(3, "D", "c", "d")
        tables = {"A": [(0, 1), (0, 2), (1, 3)],
                  "B": [(1, 5), (2, 5), (3, 6)],
                  "C": [(5, 0), (5, 0)], "D": [(5, 9), (6, 8)]}
        filtered = semi(join(a, b), c, "a", "c")
        self.assertEqual(self.execute(filtered, tables, ("a", "b", "c")),
                         Counter({(0, 1, 5): 1, (0, 2, 5): 1}))
        # The original C occurrence remains in the other branch. The redundant
        # filter is an independently recomputed necessary condition.
        tree = join(filtered, join(c, d))
        self.assertEqual(self.execute(tree, tables, ("a", "b", "c", "d")),
                         source_oracle([a, b, c, d], tables, ("a", "b", "c", "d")))
        sql = compile_plan(tree, table_names={name: name for name in tables})
        self.assertEqual(sql.count('FROM "C"'), 2)

    def test_natural_join_and_closure_check_every_common_key(self):
        a = atom(0, "A", "a", "b")
        b = atom(1, "B", "a", "b", "c")
        tables = {"A": [(0, 0)], "B": [(0, 1, 2)]}
        self.assertEqual(self.execute(join(a, b), tables, ("a", "b", "c")), Counter())
        self.assertEqual(self.execute(join(b, a), tables, ("a", "b", "c")), Counter())

    def test_cyclic_queries_with_future_projected_helpers_match_flat_oracle(self):
        atoms = [atom(0, "A", "a", "b"), atom(1, "B", "b", "c"),
                 atom(2, "C", "c", "d"), atom(3, "D", "d", "a")]
        a, b, c, d = atoms
        helper = project(join(c, d), "a", "c")
        prefix = semi(join(a, b), helper, "a", "c")
        rewritten = join(join(prefix, c), d)
        rng = random.Random(39179)
        fixtures = [{name: [] for name in "ABCD"},
                    {name: [(0, 0), (0, 0)] for name in "ABCD"},
                    {"A": [(0, 1), (0, 2), (1, 1)], "B": [(1, 2), (2, 0)],
                     "C": [(2, 1), (0, 0)], "D": [(1, 0), (0, 0)]}]
        for _ in range(10):
            tables = {}
            for name in "ABCD":
                probability = rng.uniform(.15, .85)
                rows = [row for row in product(range(3), repeat=2) if rng.random() < probability]
                tables[name] = rows + rows[:2]
            fixtures.append(tables)
        for tables in fixtures:
            with self.subTest(tables=tables):
                expected = source_oracle(atoms, tables, ("d", "b", "a", "c"))
                self.assertEqual(self.execute(rewritten, tables, ("d", "b", "a", "c")), expected)

    def test_occurrences_and_identical_helpers_are_not_shared(self):
        a = atom(0, "A", "a", "c")
        helper = project(atom(1, "S", "a", "b"), "a")
        tree = semi(semi(a, helper, "a"), deepcopy(helper), "a")
        sql = compile_plan(tree, table_names={"A": "A", "S": "S"})
        self.assertEqual(sql.count('FROM "S"'), 2)
        self.assertIsNone(re.search(r"AS\s+MATERIALIZED\b", sql))
        self.assertEqual(self.execute(tree, {"A": [(0, 9)], "S": [(0, 1)]}, ("a", "c")),
                         Counter({(0, 9): 1}))

    def test_no_cross_product_or_implicit_output_projection(self):
        a, b = atom(0, "A", "a", "b"), atom(1, "B", "c", "d")
        with self.assertRaisesRegex(ValueError, "Cartesian"):
            compile_plan(join(a, b))
        with self.assertRaisesRegex(ValueError, "both inputs"):
            compile_plan(semi(a, b, "a"))
        with self.assertRaisesRegex(ValueError, "explicit project"):
            compile_plan(a, output_vars=("a",))


class OfficialLpBoundTests(unittest.TestCase):
    def assert_upper(self, result, actual):
        self.assertIn(result.status, ("optimal", "empty"))
        self.assertGreaterEqual(result.cardinality + 1e-9 * max(1, actual), actual)
        self.assertTrue(result.source_files)
        self.assertTrue(any("statistics_inequalities.py" in name for name, _ in result.source_files))

    def test_complete_fourcycle_does_not_gain_a_false_three_halves_bound(self):
        atoms = {"A": ("a", "b"), "B": ("b", "c"),
                 "C": ("c", "d"), "D": ("d", "a")}
        tables = {alias: list(product(range(2), repeat=2)) for alias in atoms}
        result = BoundOracle(atoms, bound_statistics(atoms, tables)).bound(("a", "b", "c", "d"))
        self.assert_upper(result, 16)
        self.assertAlmostEqual(result.cardinality, 16, places=6)

    def test_projected_helper_norms_are_certified_from_original_relations(self):
        atoms = {"S": ("a", "b"), "T": ("b", "c")}
        tables = {"S": [(0, 0), (0, 1), (1, 1)],
                  "T": [(0, 2), (1, 2), (1, 3)]}
        helper = source_oracle([atom(0, "S", "a", "b"), atom(1, "T", "b", "c")],
                               tables, ("a", "c"))
        degrees = Counter(row[0] for row in helper)
        oracle = BoundOracle(atoms, bound_statistics(atoms, tables))
        for p in (1, 2, 5, math.inf):
            coefficient = 1 if math.isinf(p) else 1 - 1 / p
            actual = max(degrees.values()) if math.isinf(p) else sum(d ** p for d in degrees.values()) ** (1 / p)
            self.assert_upper(oracle.bound(("a", "c"), conditioning=("a",), coefficient=coefficient), actual)

    def test_valid_filter_constraints_tighten_prefix_without_losing_payload(self):
        prefix = {"R": ("a", "b"), "S": ("b", "c")}
        prefix_tables = {"R": [(0, 0), (1, 1)], "S": [(0, 0), (1, 1)]}
        helper = {"T": ("c", "d"), "U": ("d", "a")}
        helper_tables = {"T": [(0, 8)], "U": [(8, 0)]}
        helper_bound = BoundOracle(helper, bound_statistics(helper, helper_tables)).bound(("a", "c"))
        self.assert_upper(helper_bound, 1)
        statistics = bound_statistics(prefix, prefix_tables)
        before = BoundOracle(prefix, statistics).bound(("a", "b", "c"))
        cap = EntropyConstraint(("a", "c"), log2_bound=helper_bound.log2_bound,
                                label="independently built endpoint projection")
        after = BoundOracle(prefix, statistics, extra_constraints=[cap]).bound(("a", "b", "c"))
        self.assert_upper(after, 1)
        self.assertLess(after.cardinality, before.cardinality - 1e-7)
        self.assertAlmostEqual(after.cardinality, 1, places=6)

    def test_empty_base_and_additional_certified_constraints_are_monotone(self):
        atoms = {"A": ("a", "b")}
        tables = {"A": list(product(range(2), repeat=2))}
        statistics = bound_statistics(atoms, tables)
        unconstrained = BoundOracle(atoms, statistics).bound(("a", "b"))
        one_key = EntropyConstraint(("a",), log2_bound=0)
        one_pair = EntropyConstraint(("a", "b"), log2_bound=0)
        first = BoundOracle(atoms, statistics, extra_constraints=[one_key]).bound(("a", "b"))
        second = BoundOracle(atoms, statistics, extra_constraints=[one_key, one_pair]).bound(("a", "b"))
        self.assertGreaterEqual(unconstrained.cardinality + 1e-7, first.cardinality)
        self.assertGreaterEqual(first.cardinality + 1e-7, second.cardinality)
        self.assert_upper(second, 1)
        empty = BoundOracle(atoms, bound_statistics(atoms, {"A": []})).bound(("a", "b"))
        self.assertEqual(empty.status, "empty")
        self.assertEqual(empty.cardinality, 0)

    def test_certified_empty_helper_and_invalid_infinite_constraints(self):
        atoms = {"A": ("a", "b")}
        statistics = bound_statistics(atoms, {"A": [(0, 0)]})
        empty_helper = EntropyConstraint(("a",), log2_bound=-math.inf,
                                         label="empty projected support")
        result = BoundOracle(atoms, statistics, extra_constraints=[empty_helper]).bound(("a", "b"))
        self.assertEqual(result.status, "empty")
        self.assertEqual(result.cardinality, 0)
        for invalid in (math.inf, math.nan):
            with self.assertRaises(ValueError):
                BoundOracle(atoms, statistics, extra_constraints=[
                    EntropyConstraint(("a",), log2_bound=invalid)])


class PlannerIntegrationTests(unittest.TestCase):
    execute = SQLSemijoinTests.execute

    def planned(self, query, tables, **options):
        from lpbound_plan.planner import parse_query, plan_query
        with contextlib.redirect_stderr(io.StringIO()):
            atoms, output = parse_query(query)
            statistics = {"atoms": [
                {"id": a["id"], "relation": a["relation"], "variables": a["variables"],
                 "norms": norms(a["variables"], tables[a["relation"]])}
                for a in atoms
            ]}
            result = plan_query(query, statistics, max_states=3000,
                                max_pair_checks=2000000, max_lp_calls=3000, **options)
        return atoms, output, result

    @staticmethod
    def semijoins(node):
        from lpbound_plan.planner import variables
        if node["op"] == "semi":
            yield node
        elif (node["op"] == "join"
              and set(variables(node["right"])) <= set(variables(node["left"]))):
            # The SQL compiler emits SEMI JOIN for a natural join whose right
            # input contains only keys already visible in the left payload.
            yield {**node, "keys": list(variables(node["right"]))}
        if node["op"] == "project":
            yield from PlannerIntegrationTests.semijoins(node["child"])
        elif node["op"] in ("join", "semi"):
            yield from PlannerIntegrationTests.semijoins(node["left"])
            yield from PlannerIntegrationTests.semijoins(node["right"])

    def test_automatic_search_selects_a_useful_projected_future_filter(self):
        query = "q(a,b,x,y) :- A(a,b), S(a,x), T(b,y)"
        tables = {"A": list(product(range(10), repeat=2)),
                  "S": [(0, x) for x in range(100)],
                  "T": [(0, y) for y in range(100)]}
        atoms, output, result = self.planned(query, tables)
        filters = list(self.semijoins(result["plan"]))
        self.assertTrue(filters, "The fixture needs a projected semijoin, not only a bound-variable closure")
        for operation in filters:
            helper = operation["right"]
            if helper["op"] == "project":
                self.assertLess(set(helper["variables"]), set(helper["child"]["variables"]))
            else:
                # A raw helper SEMI JOIN on only b is the same existential
                # filter without first materializing a DISTINCT b relation.
                self.assertEqual(helper["op"], "atom")
                self.assertLess(set(operation["keys"]), set(helper["variables"]))
        self.assertLess(result["score"], result["binary_score"])
        expected = source_oracle(atoms, tables, output)
        self.assertEqual(sum(expected.values()), 10000)
        for plan in (result["plan"], result["binary_plan"]):
            self.assertEqual(self.execute(plan, tables, output), expected)
        self.assertGreaterEqual(result["bound"] + 1e-6, 10000)
        self.assertFalse(result["sharing"])
        sql = compile_plan(result["plan"], table_names={name: name for name in tables})
        self.assertIsNone(re.search(r"AS\s+MATERIALIZED\b", sql))

    def test_filter_build_overhead_prevents_free_semijoins_on_singletons(self):
        query = "q(a,b,x,y) :- A(a,b), S(a,x), T(b,y)"
        tables = {"A": [(0, 0)], "S": [(0, 1)], "T": [(0, 2)]}
        atoms, output, result = self.planned(query, tables)
        self.assertGreater(result["search"]["semijoin_candidates"], 0)
        self.assertEqual(list(self.semijoins(result["plan"])), [])
        self.assertAlmostEqual(result["score"], result["binary_score"], places=7)
        self.assertEqual(self.execute(result["plan"], tables, output),
                         source_oracle(atoms, tables, output))

    def test_automatic_projected_filter_also_improves_a_cyclic_plan(self):
        query = "q(a,b,x,y) :- A(a,b), S(a,x), T(b,y), U(x,y)"
        tables = {"A": list(product(range(5), repeat=2)),
                  "S": [(0, x) for x in range(30)],
                  "T": [(0, y) for y in range(30)],
                  "U": list(product(range(30), repeat=2))}
        atoms, output, result = self.planned(query, tables)
        self.assertTrue(list(self.semijoins(result["plan"])))
        self.assertLess(result["score"], result["binary_score"])
        expected = source_oracle(atoms, tables, output)
        self.assertEqual(sum(expected.values()), 900)
        for plan in (result["plan"], result["binary_plan"]):
            self.assertEqual(self.execute(plan, tables, output), expected)

    def test_search_considers_all_bound_filters_from_future_atoms(self):
        query = "q(a,b,c) :- A(a,b), B(b,c), C(c,a)"
        tables = {name: list(product(range(2), repeat=2)) for name in "ABC"}
        atoms, output, result = self.planned(query, tables)
        self.assertGreater(result["search"]["all_bound_semijoin_candidates"], 0)
        self.assertEqual(self.execute(result["plan"], tables, output),
                         source_oracle(atoms, tables, output))

    def test_disabled_semijoins_and_empty_inputs_keep_exact_answers(self):
        query = "q(a,b,c) :- A(a,b), B(b,c), C(c,a)"
        for empty in (False, True):
            tables = {"A": [(0, 1), (0, 1), (1, 0)],
                      "B": [(1, 2), (0, 2)],
                      "C": [] if empty else [(2, 0), (2, 1)]}
            atoms, output, result = self.planned(query, tables, allow_semijoins=False)
            # Pure binary closure joins can compile to SEMI, but no extra
            # relation occurrence or projection is introduced in binary mode.
            self.assertEqual(Counter(leaf["id"] for leaf in leaves(result["plan"])),
                             Counter(a["id"] for a in atoms))
            self.assertEqual(result["plan"], result["binary_plan"])
            self.assertEqual(result["search"]["algorithm"], "Exact binary subset DP")
            self.assertEqual(self.execute(result["plan"], tables, output),
                             source_oracle(atoms, tables, output))
            if empty:
                self.assertEqual(result["bound"], 0)

    def test_statistics_collector_matches_independent_set_degrees_for_mixed_arity(self):
        from lpbound_plan.planner import collect_statistics, parse_query
        query = "q(a,b,c) :- U(a), B(a,b), T(a,b,c)"
        tables = {"U": [(0,), (0,), (1,)],
                  "B": [(0, 1), (0, 2), (0, 2), (1, 2)],
                  "T": [(0, 1, 2), (0, 1, 3), (1, 2, 3), (1, 2, 3)]}
        with duckdb.connect(":memory:", config={"threads": 1}) as connection:
            for name, rows in tables.items():
                arity = len(rows[0])
                connection.execute(f'CREATE TABLE "{name}"({",".join(f"col{i} BIGINT" for i in range(arity))})')
                connection.executemany(f'INSERT INTO "{name}" VALUES ({",".join("?" for _ in range(arity))})', rows)
            with contextlib.redirect_stderr(io.StringIO()):
                atoms, _ = parse_query(query)
                result = collect_statistics(connection, query,
                                            table_names={name: name for name in tables}, max_p=3)
            for actual, relation in zip(result["atoms"], atoms):
                expected = norms(relation["variables"], tables[relation["relation"]], max_p=3)
                self.assertEqual(actual["id"], relation["id"])
                self.assertEqual(set(actual["norms"]), set(expected))
                for variable, values in expected.items():
                    for observed, wanted in zip(actual["norms"][variable], values):
                        self.assertAlmostEqual(observed, wanted, places=9)
            connection.execute('DELETE FROM "U"')
            with contextlib.redirect_stderr(io.StringIO()):
                empty = collect_statistics(connection, query, max_p=3)
            self.assertEqual(empty["atoms"][0]["norms"]["a"], [0.0] * 5)
            connection.execute('INSERT INTO "U" VALUES (NULL)')
            with self.assertRaisesRegex(ValueError, "NULL"):
                with contextlib.redirect_stderr(io.StringIO()):
                    collect_statistics(connection, query, max_p=3)


if __name__ == "__main__":
    unittest.main()
