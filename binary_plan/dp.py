"""Exact subset DP for binary joins of original atom occurrences."""
from __future__ import annotations

from lpbound_plan.context import PlanContext


class BinaryDP(PlanContext):
    """Search ordinary join trees; each original atom occurs exactly once."""

    def _binary_dp(self):
        """Exact DP over disjoint original atom subsets and their full schema."""
        best = {1 << a["id"]: self._atom(a) for a in self.atoms}
        for size in range(2, len(self.atoms) + 1):
            for mask in range(1, self.full + 1):
                if mask.bit_count() != size:
                    continue
                first = mask & -mask
                sub = (mask - 1) & mask
                winner = None
                while sub:
                    other = mask ^ sub
                    # Visit each unordered partition only once.
                    if sub & first and sub in best and other in best:
                        left, right = best[sub], best[other]
                        if left.head & right.head:
                            self.counters["binary_partitions"] += 1
                            if left.bound < right.bound:
                                left, right = right, left
                            candidate = self._combine(left, right, "join",
                                                      known_compatible=True)
                            if winner is None or candidate.cost < winner.cost:
                                winner = candidate
                    sub = (sub - 1) & mask
                if winner is not None:
                    best[mask] = winner
        if self.full not in best:
            raise ValueError("Disconnected queries require Cartesian joins")
        return best

    def optimize(self):
        self._start()
        binary_states = self._binary_dp()
        winner = binary_states[self.full]
        return self._result(winner, winner, binary_states, allow_semijoins=False)
