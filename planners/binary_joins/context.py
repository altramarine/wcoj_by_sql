"""Shared canonical states, LP work scores and plan validation.

The binary and semijoin-enabled packages own their respective search loops.
These helpers do not choose a search mode or consult intermediate row counts.
"""
from __future__ import annotations

from dataclasses import dataclass
import math
import time

from cardinality.lpbound import LpBoundBudgetExceeded

from .equivalence import compatible


class SearchBudgetExceeded(RuntimeError):
    """The exact search was interrupted; no optimality claim may be made."""

@dataclass(frozen=True)
class _Label:
    mask: int
    head: int
    cost: float
    bound: float
    log2_bound: float
    plan: dict
    trace: dict


class PlanContext:
    """Common state/evaluation machinery for independent plan occurrences."""

    def __init__(self, atoms, estimator, *, max_states=30000, max_pair_checks=20000000):
        if not isinstance(max_states, int) or max_states < 1:
            raise ValueError("max_states must be a positive integer")
        if not isinstance(max_pair_checks, int) or max_pair_checks < 1:
            raise ValueError("max_pair_checks must be a positive integer")
        self.estimator = estimator
        self.atoms = atoms
        self.full = (1 << len(atoms)) - 1
        self.max_states = max_states
        self.max_pair_checks = max_pair_checks
        self.atom_variables = tuple(tuple(atom["variables"]) for atom in atoms)
        self.names = tuple(sorted({name for names in self.atom_variables for name in names}))
        self.name_bit = {v: 1 << i for i, v in enumerate(self.names)}
        self.atom_heads = tuple(self._bits(names) for names in self.atom_variables)
        self.schemas = {}
        for mask in range(1, self.full + 1):
            atom_bit = mask & -mask
            atom_head = self.atom_heads[atom_bit.bit_length() - 1]
            self.schemas[mask] = atom_head | self.schemas.get(mask ^ atom_bit, 0)
        self._head_cache = {}
        self._bounds = {}
        self._components_cache = {}
        self.labels = {}
        self.settled = {}
        self._head_buckets = {}
        self._heap = []
        self._serial = 0
        self._started = None
        self._goal_key = self.full, self.schemas[self.full]
        self._goal_upper = math.inf
        self.counters = {
            "pair_enumerations": 0,
            "pair_checks": 0,
            "incumbent_pruned_pairs": 0,
            "projection_dominated_pairs": 0,
            "projection_candidates": 0,
            "join_candidates": 0,
            "overlap_candidates": 0,
            "semijoin_candidates": 0,
            "all_bound_semijoin_candidates": 0,
            "successful_relaxations": 0,
            "binary_partitions": 0,
        }

    def _bits(self, variables):
        result = 0
        for variable in variables:
            result |= self.name_bit[variable]
        return result

    def _head(self, bits):
        if bits not in self._head_cache:
            self._head_cache[bits] = tuple(
                name for i, name in enumerate(self.names) if bits & (1 << i)
            )
        return self._head_cache[bits]

    @staticmethod
    def _ids(mask):
        ids = []
        while mask:
            bit = mask & -mask
            ids.append(bit.bit_length() - 1)
            mask ^= bit
        return ids

    def _bound(self, mask, head):
        key = mask, head
        if key not in self._bounds:
            try:
                log = self.estimator.estimate_log2(mask, self._head(head))
            except LpBoundBudgetExceeded as error:
                raise SearchBudgetExceeded(str(error)) from error
            if math.isnan(log):
                raise RuntimeError("LpBound returned a NaN bound")
            n = (0.0 if log == -math.inf else math.inf
                 if log > 1023 or log == math.inf else 2.0 ** log)
            self._bounds[key] = log, n
        return self._bounds[key]

    def _trace(self, op, mask, head, bound, cost, **children):
        return {
            "op": op,
            "state_atoms": self._ids(mask),
            "variables": list(self._head(head)),
            "output_bound": bound,
            "cost": cost,
            **children,
        }

    def _atom(self, atom):
        mask = 1 << atom["id"]
        head = self.schemas[mask]
        log, n = self._bound(mask, head)
        plan = {"op": "atom", "id": atom["id"],
                "relation": atom["relation"],
                "variables": list(atom["variables"])}
        trace = self._trace("scan_distinct", mask, head, n, n,
                            atom=atom["id"], local_cost=n)
        return _Label(mask, head, n, n, log, plan, trace)

    def _combine(self, left, right, op, *, known_compatible=False):
        if not left.head & right.head:
            return None
        mask = left.mask | right.mask
        head = left.head | right.head if op == "join" else left.head
        if not known_compatible and not self._compatible(
                left.mask, left.head, right.mask, right.head, head):
            return None
        log, n = self._bound(mask, head)
        own = left.bound + 2 * right.bound + n
        cost = left.cost + right.cost + own
        plan = {"op": op, "left": left.plan, "right": right.plan}
        if op == "semi":
            plan["keys"] = list(self._head(left.head & right.head))
            plan["support_mask"] = right.mask
        trace = self._trace(
            "extra_semijoin" if op == "semi" else "join",
            mask, head, n, cost, local_cost=own,
            left=left.trace, right=right.trace,
            **({"keys": plan["keys"]} if op == "semi" else {}),
        )
        return _Label(mask, head, cost, n, log, plan, trace)

    def _project(self, child, head):
        log, n = self._bound(child.mask, head)
        own = child.bound + n
        cost = child.cost + own
        plan = {"op": "project", "variables": list(self._head(head)),
                "child": child.plan}
        trace = self._trace("distinct_projection", child.mask, head, n, cost,
                            local_cost=own, child=child.trace)
        return _Label(child.mask, head, cost, n, log, plan, trace)

    def _components(self, mask, common):
        """Cache components after deleting the shared visible variables."""
        key = mask, common
        if key in self._components_cache:
            return self._components_cache[key]
        remaining = mask
        components = []
        while remaining:
            atoms = remaining & -remaining
            variables = self.atom_heads[atoms.bit_length() - 1] & ~common
            remaining ^= atoms
            while True:
                added = 0
                todo = remaining
                while todo:
                    bit = todo & -todo
                    todo ^= bit
                    if self.atom_heads[bit.bit_length() - 1] & variables:
                        added |= bit
                if not added:
                    break
                atoms |= added
                remaining ^= added
                todo = added
                while todo:
                    bit = todo & -todo
                    todo ^= bit
                    variables |= self.atom_heads[bit.bit_length() - 1] & ~common
            components.append((atoms, variables))
        self._components_cache[key] = tuple(components)
        return tuple(components)

    def _compatible(self, left_mask, left_head, right_mask, right_head, output):
        """The bitmask form of :func:`equivalence.compatible`.

        The public checker is also used independently by ``validate_plan``;
        this hot path reuses component decompositions across all head pairs.
        """
        common = left_head & right_head
        force_left = output & left_head & ~common
        force_right = output & right_head & ~common
        for atoms, variables in self._components(left_mask | right_mask, common):
            left_ok = not atoms & ~left_mask
            right_ok = not atoms & ~right_mask
            if variables & force_left:
                right_ok = False
            if variables & force_right:
                left_ok = False
            if not (left_ok or right_ok):
                return False
        return True

    @staticmethod
    def _plain_binary(plan):
        counts = {}

        def visit(node):
            if node["op"] == "atom":
                counts[node["id"]] = counts.get(node["id"], 0) + 1
                return True
            return (node["op"] == "join" and visit(node["left"])
                    and visit(node["right"]))

        return visit(plan) and all(n == 1 for n in counts.values())

    def validate_plan(self, plan):
        """Validate/score a supplied derivation without injecting search seeds.

        This diagnostics API checks the public CQ-equivalence predicate at every
        binary node and records the canonical state of every node. It permits
        independently evaluating a known b2 derivation even if a cheaper goal
        makes the main search stop before all possible derivations are visited.
        """
        transitions = []

        def visit(node):
            op = node["op"]
            if op == "atom":
                i = node["id"]
                if (not isinstance(i, int) or not 0 <= i < len(self.atoms)
                        or node.get("relation") != self.atoms[i]["relation"]
                        or tuple(node.get("variables", ())) != self.atom_variables[i]):
                    raise ValueError("Atom does not match its original occurrence")
                result = self._atom(self.atoms[i])
            elif op == "project":
                child = visit(node["child"])
                names = tuple(node["variables"])
                if len(set(names)) != len(names) or not set(names) <= set(self._head(child.head)):
                    raise ValueError("Projection must be a subset of the child head")
                head = self._bits(names)
                if not head:
                    raise ValueError("Empty-head states are outside the search grammar")
                result = self._project(child, head)
            elif op in ("join", "semi"):
                left, right = visit(node["left"]), visit(node["right"])
                if not left.head & right.head:
                    raise ValueError("Cartesian joins are outside the search grammar")
                head = left.head | right.head if op == "join" else left.head
                if op == "semi" and set(node.get("keys", ())) != set(self._head(left.head & right.head)):
                    raise ValueError("Semijoin keys must equal the shared visible variables")
                ok = compatible(self.atom_variables, left.mask, self._head(left.head),
                                right.mask, self._head(right.head), self._head(head))
                if not ok:
                    raise ValueError("Projected-child transition is not the canonical parent CQ")
                result = self._combine(left, right, op, known_compatible=True)
                transitions.append({
                    "op": op,
                    "left_atoms": self._ids(left.mask),
                    "left_head": list(self._head(left.head)),
                    "right_atoms": self._ids(right.mask),
                    "right_head": list(self._head(right.head)),
                    "parent_atoms": self._ids(result.mask),
                    "parent_head": list(self._head(result.head)),
                    "overlapping_atoms": self._ids(left.mask & right.mask),
                    "equivalent": True,
                })
            else:
                raise ValueError(f"Unknown plan operator: {op}")
            return result

        result = visit(plan)
        return {
            "valid": True,
            "mask": result.mask,
            "atoms": self._ids(result.mask),
            "variables": list(self._head(result.head)),
            "cost": result.cost,
            "score": result.cost,
            "bound": result.bound,
            "log2_bound": result.log2_bound,
            "trace": result.trace,
            "transitions": transitions,
            "sharing": False,
        }

    def _start(self):
        if self._started is not None:
            raise RuntimeError("A DP instance can optimize only once")
        self._started = time.perf_counter()

    def _result(self, winner, baseline, binary_states, *, allow_semijoins):
        extra = not self._plain_binary(winner.plan)
        search = {
            "algorithm": ("Canonical projected-CQ generalized Dijkstra"
                          if allow_semijoins else "Exact binary subset DP"),
            "state_definition": "D[S,X] = DISTINCT projection_X(join original atoms S)",
            "states_discovered": len(self.labels) if allow_semijoins else len(binary_states),
            "states_settled": len(self.settled) if allow_semijoins else len(binary_states),
            "binary_states": len(binary_states),
            "max_states": self.max_states,
            "max_pair_checks": self.max_pair_checks,
            "budget_policy": (
                "Explicit exception on state or nontrivial pair-check exhaustion; "
                "pair_enumerations also records pairs removed by admissible cost dominance"
            ),
            "admissible_pruning": (
                "Discard non-goal labels unable to beat the valid goal incumbent; "
                "discard pairs whose child/local lower bound cannot beat it; "
                "discard combinations dominated by a direct projection"
            ),
            "goal_settled": True,
            "root_settled": True,
            "beam_pruning": False,
            "optimality_scope": (
                "Minimum fixed LpBound work score over non-Cartesian canonical-state "
                "JOIN, SEMI and DISTINCT-PROJECTION trees; independent occurrences, "
                "nonempty heads. This is not runtime optimality."
                if allow_semijoins else
                "Minimum fixed LpBound work score over non-Cartesian binary trees "
                "with each original atom used once and no projection."
            ),
            "seconds": time.perf_counter() - self._started,
            "lp_calls": self.estimator.lp_calls,
            **self.counters,
        }
        return {
            "plan": winner.plan,
            "binary_plan": baseline.plan,
            "best_extra_plan": winner.plan if extra else None,
            "best_extra_score": winner.cost if extra else None,
            "best_extra_scope": "Selected nonbinary plan only; no separate best-extra search",
            "score": winner.cost,
            "binary_score": baseline.cost,
            "bound": winner.bound,
            "binary_bound": baseline.bound,
            "trace": winner.trace,
            "binary_trace": baseline.trace,
            "search": search,
            "sharing": False,
            "lp_backend": {
                "source_files_sha256": dict(getattr(self.estimator, "lp_sources", {})),
                "max_dual_residual_repair": getattr(self.estimator, "max_dual_repair", 0.0),
                "numerics": "Canonical-state LpBound with guarded certified upper bounds",
            },
            "score_model": (
                "Independent scan B; JOIN/SEMI child costs + B_left + 2*B_right "
                "+ B_output; DISTINCT projection child cost + B_input + B_output. "
                "Every overlap is recomputed in full. Bound-work score, not runtime."
            ),
        }
