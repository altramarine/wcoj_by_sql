"""SQL semijoin and relation statistics regressions on local DuckDB inputs."""

from collections import Counter
import contextlib
from copy import deepcopy
import io
from itertools import product
import random
import re
import unittest

import duckdb

from planners.binary_joins.sql import compile_plan
from tests.fixtures.lpbound import SQLPlanTestCase, atom, join, norms, project, semi, source_oracle


class SQLSemijoinTests(SQLPlanTestCase):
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


class StatisticsCollectorTests(unittest.TestCase):
    def test_statistics_collector_matches_independent_set_degrees_for_mixed_arity(self):
        from cardinality.lpbound import collect_statistics
        from planners.binary_joins.planner import parse_query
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
