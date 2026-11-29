"""Integrated projected-CQ DP for joins, semijoins and projections."""
from __future__ import annotations

import heapq

from binary_plan.dp import BinaryDP
from lpbound_plan.context import SearchBudgetExceeded


class IntegratedDP(BinaryDP):
    """Search semijoin-enabled plans, seeded by the exact binary subset DP."""

    def _relax(self, label):
        key = label.mask, label.head
        if key != self._goal_key and label.cost >= self._goal_upper:
            return
        if key in self.settled:
            return
        previous = self.labels.get(key)
        if previous is not None and not label.cost < previous.cost:
            return
        if previous is None and len(self.labels) >= self.max_states:
            raise SearchBudgetExceeded(
                f"Integrated DP exceeded max_states={self.max_states}; "
                "the goal has not settled and no optimal result is returned"
            )
        self.labels[key] = label
        if key == self._goal_key:
            self._goal_upper = min(self._goal_upper, label.cost)
        self._serial += 1
        heapq.heappush(self._heap, (label.cost, self._serial, key, label))
        self.counters["successful_relaxations"] += 1

    def _pair(self, first, second):
        self.counters["pair_enumerations"] += 1
        # Every future operation is nonnegative. This lower bound omits even
        # the parent's output cost, so a pair unable to beat the incumbent
        # cannot be part of a cheaper goal derivation.
        lower = (first.cost + second.cost + first.bound + second.bound
                 + min(first.bound, second.bound))
        if lower >= self._goal_upper:
            self.counters["incumbent_pruned_pairs"] += 1
            return
        # If one child contains both the other's predicates and visible head,
        # all possible parents are that child or its projection. A direct
        # projection costs no more than constructing the second child too.
        if ((not second.mask & ~first.mask and not second.head & ~first.head)
                or (not first.mask & ~second.mask and not first.head & ~second.head)):
            self.counters["projection_dominated_pairs"] += 1
            return
        self.counters["pair_checks"] += 1
        if self.counters["pair_checks"] > self.max_pair_checks:
            raise SearchBudgetExceeded(
                f"Integrated DP exceeded max_pair_checks={self.max_pair_checks}; "
                "the goal has not settled and no optimal result is returned"
            )
        mask = first.mask | second.mask
        heads = first.head | second.head
        overlaps = bool(first.mask & second.mask)
        # There are at most three different semantic parents for a pair.
        candidates = {}
        if ((mask, heads) not in self.settled
                and (mask, heads) not in ((first.mask, first.head),
                                         (second.mask, second.head))):
            self.counters["join_candidates"] += 1
            if overlaps:
                self.counters["overlap_candidates"] += 1
            if self._compatible(first.mask, first.head, second.mask,
                                second.head, heads):
                left, right = first, second
                if left.bound < right.bound:
                    left, right = right, left
                candidates[heads] = (left, right, "join")
        for left, right in ((first, second), (second, first)):
            if (mask, left.head) in self.settled:
                continue
            if (mask, left.head) in ((first.mask, first.head),
                                     (second.mask, second.head)):
                continue
            self.counters["semijoin_candidates"] += 1
            if not right.head & ~left.head:
                self.counters["all_bound_semijoin_candidates"] += 1
            if overlaps:
                self.counters["overlap_candidates"] += 1
            if not self._compatible(left.mask, left.head, right.mask,
                                    right.head, left.head):
                continue
            prior = candidates.get(left.head)
            own_without_parent = left.bound + 2 * right.bound
            if (prior is None
                    or own_without_parent < prior[0].bound + 2 * prior[1].bound):
                candidates[left.head] = (left, right, "semi")
        for head, (left, right, op) in candidates.items():
            if (mask, head) in self.settled:
                continue
            self._relax(self._combine(left, right, op, known_compatible=True))

    def _search(self, binary):
        # All seeds are complete valid binary computations, not a beam gate.
        self._goal_upper = binary[self.full].cost
        for label in binary.values():
            self._relax(label)
        goal = self._goal_key
        while self._heap:
            _, _, key, label = heapq.heappop(self._heap)
            if key in self.settled or self.labels.get(key) is not label:
                continue
            if key != goal and label.cost >= self._goal_upper:
                continue
            self.settled[key] = label
            if key == goal:
                return label
            if label.cost + label.bound < self._goal_upper:
                sub = (label.head - 1) & label.head
                while sub:
                    self.counters["projection_candidates"] += 1
                    if (label.mask, sub) not in self.settled:
                        self._relax(self._project(label, sub))
                    sub = (sub - 1) & label.head
            for head, bucket in self._head_buckets.items():
                if head & label.head:
                    for other in bucket:
                        self._pair(label, other)
            self._head_buckets.setdefault(label.head, []).append(label)
        raise RuntimeError("Integrated DP exhausted its queue before the goal settled")

    def optimize(self, allow_semijoins=True):
        self._start()
        binary_states = self._binary_dp()
        baseline = binary_states[self.full]
        winner = self._search(binary_states) if allow_semijoins else baseline
        return self._result(winner, baseline, binary_states,
                            allow_semijoins=allow_semijoins)
