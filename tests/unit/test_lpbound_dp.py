"""Independent finite-state and no-sharing checks for the integrated DP."""
from collections import Counter
from itertools import combinations, product
import math
import random
import unittest
from unittest.mock import patch

from cardinality.lpbound import LpBoundBudgetExceeded
from planners.binary_joins.context import SearchBudgetExceeded
from planners.binary_joins.equivalence import compatible
from planners.binary_joins.semijoined_binary_plan.dp import IntegratedDP
from planners.binary_joins.sql import compile_plan


def subsets(values):
    return [tuple(c) for n in range(1, len(values) + 1)
            for c in combinations(values, n)]


class FixedOracle:
    """A fixed nonnegative state profile, with no LP/search implementation."""
    def __init__(self, profile=None):
        self.profile = profile or {}
        self.lp_calls = 0
        self.lp_sources = {}
        self.max_dual_repair = 0.0

    def value(self, mask, head):
        return float(self.profile.get((mask, tuple(sorted(head))), 4))

    def estimate_log2(self, mask, head):
        self.lp_calls += 1
        value = self.value(mask, head)
        return -math.inf if value == 0 else math.log2(value)


def mask_variables(atoms, mask):
    return tuple(sorted({variable for index, fields in enumerate(atoms)
                         if mask & (1 << index) for variable in fields}))


def exhaustive_relaxation(atoms, oracle):
    """Solve every grammar edge by repeated relaxation, without a priority queue.

    This deliberately uses the independent public equivalence checker and
    includes both join orientations, semijoins and all nonempty projections.
    It is an exhaustive oracle for tiny state spaces, rather than another
    label-setting implementation.
    """
    states = [(mask, head) for mask in range(1, 1 << len(atoms))
              for head in subsets(mask_variables(atoms, mask))]
    costs = dict.fromkeys(states, math.inf)
    bounds = {state: oracle.value(*state) for state in states}
    for index, fields in enumerate(atoms):
        key = 1 << index, tuple(sorted(fields))
        costs[key] = bounds[key]
    edges = []
    for state in states:
        mask, head = state
        for projected in subsets(head):
            if projected != head:
                target = mask, projected
                edges.append(((state,), target, bounds[state] + bounds[target]))
    for left, right in product(states, repeat=2):
        lm, lh = left
        rm, rh = right
        if not set(lh) & set(rh):
            continue
        for output in {lh, tuple(sorted(set(lh) | set(rh)))}:
            if not compatible(atoms, lm, lh, rm, rh, output):
                continue
            target = lm | rm, output
            local = bounds[left] + 2 * bounds[right] + bounds[target]
            edges.append(((left, right), target, local))
    for _ in range(len(states) + 1):
        changed = False
        for children, target, local in edges:
            candidate = sum(costs[child] for child in children) + local
            if candidate < costs[target]:
                costs[target] = candidate
                changed = True
        if not changed:
            return costs
    raise AssertionError("Nonnegative finite-state relaxation did not converge")


def atom(i, *variables):
    return {"op": "atom", "id": i, "relation": f"R{i + 1}",
            "variables": list(variables)}


def plan_atoms(atoms):
    return [atom(index, *fields) for index, fields in enumerate(atoms)]


def join(left, right):
    return {"op": "join", "left": left, "right": right}


def leaves(plan):
    if plan["op"] == "atom":
        yield plan["id"]
    elif plan["op"] == "project":
        yield from leaves(plan["child"])
    else:
        yield from leaves(plan["left"])
        yield from leaves(plan["right"])


class IntegratedDPTests(unittest.TestCase):
    def test_dijkstra_matches_exhaustive_finite_hypergraph(self):
        atoms = (("x", "y"), ("y", "z"), ("z", "x"))
        full = (1 << len(atoms)) - 1
        states = [(mask, head) for mask in range(1, full + 1)
                  for head in subsets(mask_variables(atoms, mask))]
        rng = random.Random(25111)
        profiles = [
            {},
            dict.fromkeys(states, 0),
            {state: 0 if state[0] & 1 else 8 for state in states},
            *[{state: rng.choice((0, 1, 2, 4, 16, 64)) for state in states}
              for _ in range(6)],
        ]
        for profile in profiles:
            oracle = FixedOracle(profile)
            expected = exhaustive_relaxation(atoms, oracle)
            engine = IntegratedDP(plan_atoms(atoms), oracle)
            result = engine.optimize()
            goal = full, mask_variables(atoms, full)
            self.assertAlmostEqual(result["score"], expected[goal], places=9)
            self.assertTrue(result["search"]["goal_settled"])
            self.assertFalse(result["search"]["beam_pruning"])
            self.assertFalse(result["sharing"])
            # Every finalized label, not only the winning root, has its exact
            # exhaustive optimum.  This catches premature label settlement.
            for (mask, head_bits), label in engine.settled.items():
                state = mask, engine._head(head_bits)
                self.assertAlmostEqual(label.cost, expected[state], places=9)

    def test_b2_is_admissible_and_every_occurrence_is_independent(self):
        atoms = (("a", "b"), ("b", "c"), ("c", "d"),
                 ("d", "e"), ("e", "a"), ("a", "c"))
        engine = IntegratedDP(plan_atoms(atoms), FixedOracle())
        triangle = join(join(atom(0, "a", "b"), atom(1, "b", "c")),
                        atom(5, "a", "c"))
        path = join(join(atom(2, "c", "d"), atom(3, "d", "e")),
                    atom(4, "e", "a"))
        filtered = {"op": "semi", "left": path,
                    "right": {"op": "project", "variables": ["a", "c"],
                              "child": triangle},
                    "keys": ["a", "c"], "support_mask": 35}
        # Intentionally reuse the same Python object.  Neither the cost nor
        # compiler may turn that metadata reuse into an execution DAG.
        b2 = join(triangle, filtered)
        result = engine.validate_plan(b2)
        self.assertTrue(result["valid"])
        self.assertEqual(result["mask"], (1 << len(atoms)) - 1)
        self.assertEqual(result["variables"], list("abcde"))
        self.assertEqual(Counter(leaves(b2)), {0: 2, 1: 2, 2: 1, 3: 1, 4: 1, 5: 2})
        # Nine scans, eight binary operators and one projection, all B=4.
        self.assertEqual(result["cost"], 9 * 4 + 8 * 16 + 8)
        self.assertTrue(any(t["overlapping_atoms"] for t in result["transitions"]))
        mapping = {f"R{i + 1}": f"input_{i}" for i in range(len(atoms))}
        sql = compile_plan(b2, table_names=mapping)
        for i, count in Counter(leaves(b2)).items():
            self.assertEqual(sql.count(f'FROM "input_{i}"'), count)
        self.assertEqual(sql.count(" AS NOT MATERIALIZED ("), 18)
        self.assertNotIn(" AS MATERIALIZED (", sql)

    def test_budget_exhaustion_is_explicit_not_a_binary_fallback(self):
        atoms = plan_atoms((("x", "y"), ("y", "z"), ("z", "x")))
        with self.assertRaisesRegex(SearchBudgetExceeded, "max_states=1"):
            IntegratedDP(atoms, FixedOracle(), max_states=1).optimize()
        with self.assertRaisesRegex(SearchBudgetExceeded, "max_pair_checks=1"):
            IntegratedDP(atoms, FixedOracle(), max_pair_checks=1).optimize()
        oracle = FixedOracle()
        error = LpBoundBudgetExceeded("LpBound call budget exhausted (1)")
        with patch.object(oracle, "estimate_log2", side_effect=error):
            with self.assertRaisesRegex(SearchBudgetExceeded, "LpBound call budget exhausted") as raised:
                IntegratedDP(atoms, oracle).optimize()
        self.assertIs(raised.exception.__cause__, error)

    def test_zero_bounds_are_valid_and_search_is_single_use(self):
        atoms = (("x", "y"), ("y", "z"))
        profile = {(mask, head): 0 for mask in range(1, 4)
                   for head in subsets(mask_variables(atoms, mask))}
        engine = IntegratedDP(plan_atoms(atoms), FixedOracle(profile))
        result = engine.optimize()
        self.assertEqual(result["score"], 0)
        self.assertEqual(result["bound"], 0)
        with self.assertRaisesRegex(RuntimeError, "only once"):
            engine.optimize()

    def test_unsafe_private_witness_rebinding_is_rejected(self):
        engine = IntegratedDP(plan_atoms((("x", "y"), ("y", "z"))), FixedOracle())
        hidden_y = {"op": "project", "variables": ["x", "z"],
                    "child": join(atom(0, "x", "y"), atom(1, "y", "z"))}
        with self.assertRaisesRegex(ValueError, "not the canonical parent"):
            engine.validate_plan(join(atom(0, "x", "y"), hidden_y))

    def test_fast_component_check_matches_public_assignment_checked_api(self):
        atoms = (("a", "b", "c"), ("b", "d"), ("c", "d"), ("a",))
        engine = IntegratedDP(plan_atoms(atoms), FixedOracle())
        rng = random.Random(4701)
        for _ in range(2500):
            lm, rm = (rng.randrange(1, 16) for _ in range(2))
            lh = tuple(v for v in mask_variables(atoms, lm) if rng.randrange(2))
            rh = tuple(v for v in mask_variables(atoms, rm) if rng.randrange(2))
            output = tuple(v for v in sorted(set(lh) | set(rh)) if rng.randrange(2))
            expected = compatible(atoms, lm, lh, rm, rh, output)
            self.assertEqual(
                engine._compatible(lm, engine._bits(lh), rm,
                                   engine._bits(rh), engine._bits(output)), expected)


if __name__ == "__main__":
    unittest.main()
