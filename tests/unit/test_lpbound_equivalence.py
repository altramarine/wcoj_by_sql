"""Independent CQ-assignment checks for the projected-state DP recurrence."""
from itertools import combinations, product
import random
import unittest

from planners.binary_joins.equivalence import compatible


def variables(atoms, mask):
    return tuple(sorted({v for i, atom in enumerate(atoms)
                         if mask & (1 << i) for v in atom}))


def subsets(values):
    return [tuple(c) for size in range(len(values) + 1)
            for c in combinations(values, size)]


def evaluate(atoms, mask, head, tables):
    """Evaluate named atoms by explicit binding assignments, without the DP."""
    assignments = [{}]
    for i, atom in enumerate(atoms):
        if not mask & (1 << i):
            continue
        updated = []
        for old in assignments:
            for row in tables[i]:
                new = dict(zip(atom, row))
                if all(old[v] == new[v] for v in old.keys() & new.keys()):
                    updated.append({**old, **new})
        assignments = updated
    return {tuple(assignment[v] for v in head) for assignment in assignments}


def joined_projection(left_head, left_rows, right_head, right_rows, head):
    rows = set()
    for left_row in left_rows:
        left = dict(zip(left_head, left_row))
        for right_row in right_rows:
            right = dict(zip(right_head, right_row))
            if all(left[v] == right[v] for v in left.keys() & right.keys()):
                binding = {**left, **right}
                rows.add(tuple(binding[v] for v in head))
    return rows


def canonical_assignment_oracle(atoms, lm, lh, rm, rh, output):
    """Test CQ containment on the independent canonical database of children.

    Every visible variable gets a common symbolic value, and every hidden
    variable gets a side-specific value.  The child conjunction is true on
    this database.  Evaluating the original parent CQ determines whether it
    has the required output witness.  This is the canonical-database test,
    implemented using only row assignments rather than component connectivity.
    """
    tables = {i: set() for i in range(len(atoms))}
    for side, mask, head in ((0, lm, lh), (1, rm, rh)):
        for i, atom in enumerate(atoms):
            if mask & (1 << i):
                tables[i].add(tuple(("visible", v) if v in head
                                    else ("hidden", side, v) for v in atom))
    wanted = tuple(("visible", v) for v in output)
    return wanted in evaluate(atoms, lm | rm, output, tables)


class ProjectedStateEquivalenceTests(unittest.TestCase):
    def test_b2_independent_triangle_filter(self):
        atoms = (("a", "b"), ("b", "c"), ("c", "d"),
                 ("d", "e"), ("e", "a"), ("a", "c"))
        triangle = (1 << 0) | (1 << 1) | (1 << 5)
        other = (1 << 2) | (1 << 3) | (1 << 4)
        full = triangle | other
        self.assertTrue(compatible(atoms, other, tuple("acde"),
                                   triangle, tuple("ac"), tuple("acde")))
        self.assertTrue(compatible(atoms, triangle, tuple("abc"),
                                   full, tuple("acde"), tuple("abcde")))
        self.assertTrue(canonical_assignment_oracle(
            atoms, triangle, tuple("abc"), full, tuple("acde"), tuple("abcde")))

    def test_private_witness_cannot_be_rebound_as_payload(self):
        atoms = (("x", "y"), ("y", "z"))
        # R(x,y) JOIN project_xz(R(x,y') JOIN S(y',z)) does not enforce S(y,z).
        self.assertFalse(compatible(atoms, 1, tuple("xy"),
                                    3, tuple("xz"), tuple("xyz")))
        tables = {0: {(0, 1), (0, 2)}, 1: {(2, 3)}}
        actual = joined_projection(
            tuple("xy"), evaluate(atoms, 1, tuple("xy"), tables),
            tuple("xz"), evaluate(atoms, 3, tuple("xz"), tables), tuple("xyz"))
        expected = evaluate(atoms, 3, tuple("xyz"), tables)
        self.assertEqual(actual - expected, {(0, 1, 3)})
        # Keeping only x,z is safe: the unrelated extra R witness is redundant.
        self.assertTrue(compatible(atoms, 3, tuple("xz"),
                                   1, tuple("xy"), tuple("xz")))

    def test_occurrence_ids_remain_distinct_for_identical_columns(self):
        atoms = (("x", "y"), ("x", "y"))
        self.assertFalse(compatible(atoms, 1, tuple("xy"),
                                    2, tuple("x"), tuple("xy")))
        self.assertTrue(compatible(atoms, 1, tuple("xy"),
                                   2, tuple("xy"), tuple("xy")))
        # Two independent scans of the same atom identity are logically equal.
        self.assertTrue(compatible(atoms, 1, tuple("x"),
                                   1, tuple("x"), tuple("x")))

    def test_invalid_masks_and_heads(self):
        atoms = (("x", "y"), ("y", "z"))
        cases = [
            (0, ("x",), 2, ("y",), ("x",)),
            (4, ("x",), 2, ("y",), ("x",)),
            (-1, ("x",), 2, ("y",), ("x",)),
            (1, ("z",), 2, ("y",), ("z",)),
            (1, ("x", "x"), 2, ("y",), ("x",)),
            (1, ("x",), 2, ("y",), ("z",)),
            (1, ("x",), 2, ("y",), ("x", "x")),
        ]
        for case in cases:
            with self.subTest(case=case):
                self.assertFalse(compatible(atoms, *case))

    def test_exhaustive_triangle_masks_and_projection_heads(self):
        atoms = (("x", "y"), ("y", "z"), ("z", "x"))
        states = [(mask, head) for mask in range(1, 8)
                  for head in subsets(variables(atoms, mask))]
        count = accepted = rejected = 0
        for (lm, lh), (rm, rh) in product(states, repeat=2):
            for output in subsets(tuple(sorted(set(lh) | set(rh)))):
                actual = compatible(atoms, lm, lh, rm, rh, output)
                expected = canonical_assignment_oracle(atoms, lm, lh, rm, rh, output)
                self.assertEqual(actual, expected, (lm, lh, rm, rh, output))
                count += 1
                accepted += actual
                rejected += not actual
        self.assertEqual(count, 9541)
        self.assertGreater(accepted, 1000)
        self.assertGreater(rejected, 1000)

    def test_sampled_mixed_arity_cqs_against_assignment_oracle(self):
        rng = random.Random(41703)
        query_shapes = [
            (("a", "b", "c"), ("b", "d"), ("c", "d"), ("a",)),
            (("x", "y"), ("y", "z"), ("z", "u"), ("u", "x")),
            (("x", "y"), ("x", "y"), ("y",), ("z",)),
        ]
        for atoms in query_shapes:
            for _ in range(1500):
                lm, rm = (rng.randrange(1, 1 << len(atoms)) for _ in range(2))
                lh = tuple(v for v in variables(atoms, lm) if rng.randrange(2))
                rh = tuple(v for v in variables(atoms, rm) if rng.randrange(2))
                output = tuple(v for v in sorted(set(lh) | set(rh)) if rng.randrange(2))
                self.assertEqual(
                    compatible(atoms, lm, lh, rm, rh, output),
                    canonical_assignment_oracle(atoms, lm, lh, rm, rh, output),
                    (atoms, lm, lh, rm, rh, output))

    def test_exhaustive_two_element_input_tables_for_safe_transitions(self):
        atoms = (("x", "y"), ("y", "z"))
        tuples = list(product(range(2), repeat=2))
        tables = [set(row for i, row in enumerate(tuples) if mask & (1 << i))
                  for mask in range(1 << len(tuples))]
        states = [(mask, head) for mask in range(1, 4)
                  for head in subsets(variables(atoms, mask))]
        candidates = [(lm, lh, rm, rh, output)
                      for (lm, lh), (rm, rh) in product(states, repeat=2)
                      for output in {lh, tuple(sorted(set(lh) | set(rh)))}
                      if compatible(atoms, lm, lh, rm, rh, output)]
        random.Random(9001).shuffle(candidates)
        cases = candidates[:64]
        for r, s in product(tables, repeat=2):
            db = {0: r, 1: s}
            values = {(mask, head): evaluate(atoms, mask, head, db)
                      for mask, head in states}
            for lm, lh, rm, rh, output in cases:
                actual = joined_projection(lh, values[lm, lh], rh, values[rm, rh], output)
                expected = evaluate(atoms, lm | rm, output, db)
                self.assertEqual(actual, expected, (db, lm, lh, rm, rh, output))


if __name__ == "__main__":
    unittest.main()
