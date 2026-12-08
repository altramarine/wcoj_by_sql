"""Planner integration tests that execute the official LpBound solver."""

from collections import Counter
import contextlib
import io
from itertools import product
import math
import re
import unittest

from cardinality.lpbound import LpBoundBudgetExceeded, LpBoundEstimator
from cardinality.lpbound.bounds import BoundOracle, EntropyConstraint
from planners.binary_joins import binary_plan, semijoined_binary_plan
from planners.binary_joins.planner import variables
from planners.binary_joins.sql import compile_plan
from query_parser import Relation
from tests.fixtures.lpbound import (
    SQLPlanTestCase, atom, bound_statistics, leaves, norms, require_lpbound, source_oracle,
)


class OfficialLpBoundTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        require_lpbound()

    def assert_upper(self, result, actual):
        self.assertIn(result.status, ("optimal", "empty"))
        self.assertGreaterEqual(result.cardinality + 1e-9 * max(1, actual), actual)
        self.assertTrue(result.source_files)
        self.assertTrue(any("statistics_inequalities.py" in name for name, _ in result.source_files))

    def test_estimator_caches_canonical_heads_and_owns_the_lp_budget(self):
        relations = [Relation("S", ["a", "b"]), Relation("T", ["b", "c"])]
        rows = list(product(range(2), repeat=2))
        statistics = {"atoms": [
            {"id": index, "relation": relation.name, "variables": relation.var_list,
             "norms": norms(relation.var_list, rows)}
            for index, relation in enumerate(relations)
        ]}
        estimator = LpBoundEstimator(relations, statistics, max_lp_calls=1)

        first = estimator.estimate_log2(0b11, ("c", "a"))
        self.assertAlmostEqual(first, 2)
        self.assertEqual(estimator.estimate_log2(0b11, ("a", "c")), first)
        self.assertEqual(estimator.lp_calls, 1)
        self.assertTrue(estimator.lp_sources)
        self.assertGreaterEqual(estimator.max_dual_repair, 0)
        with self.assertRaises(LpBoundBudgetExceeded):
            estimator.estimate_log2(0b11, ("a",))
        self.assertEqual(estimator.lp_calls, 1)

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


class PlannerIntegrationTests(SQLPlanTestCase):
    @classmethod
    def setUpClass(cls):
        require_lpbound()

    def planned(self, query, tables, *, allow_semijoins=True):
        planner = semijoined_binary_plan if allow_semijoins else binary_plan
        with contextlib.redirect_stderr(io.StringIO()):
            atoms, output = planner.parse_query(query)
            statistics = {"atoms": [
                {"id": a["id"], "relation": a["relation"], "variables": a["variables"],
                 "norms": norms(a["variables"], tables[a["relation"]])}
                for a in atoms
            ]}
            result = planner.plan_query(query, statistics, max_states=3000,
                                        max_pair_checks=2000000, max_lp_calls=3000)
        return atoms, output, result

    @staticmethod
    def semijoins(node):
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
