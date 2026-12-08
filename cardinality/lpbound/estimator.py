"""Estimate projected cardinalities from ordered atoms and base statistics."""

from collections.abc import Mapping, Sequence

from query_parser import Relation

from .bounds import bound


class LpBoundBudgetExceeded(RuntimeError):
    """The estimator has reached its limit on uncached LP calls."""


class LpBoundEstimator:
    """Bound subsets of a parsed query using only original relation statistics."""

    def __init__(
        self, relations: Sequence[Relation], statistics: Mapping, *, max_lp_calls: int = 50000,
    ) -> None:
        rows = statistics['atoms']
        self._statistics = {row['id']: row for row in rows}
        if len(self._statistics) != len(rows):
            raise ValueError('Duplicate atom statistics IDs')
        if set(self._statistics) != set(range(len(relations))):
            raise ValueError('Statistics must cover every atom occurrence exactly once')
        for index, relation in enumerate(relations):
            row = self._statistics[index]
            if set(row['norms']) != set(relation.var_list):
                raise ValueError('Statistics variables do not match atom occurrence')
            if 'variables' in row and row['variables'] != relation.var_list:
                raise ValueError('Statistics column mapping does not match atom occurrence')
            if 'relation' in row and row['relation'] != relation.name:
                raise ValueError('Statistics relation does not match atom occurrence')

        self._atom_variables = tuple(tuple(relation.var_list) for relation in relations)
        self._full_mask = (1 << len(relations)) - 1
        self._max_lp_calls = max_lp_calls
        self._mask_variables: dict[int, frozenset[str]] = {}
        self._estimates: dict[tuple[int, tuple[str, ...]], float] = {}
        self.lp_calls = 0
        self.lp_sources: dict[str, str] = {}
        self.max_dual_repair = 0.0

    def estimate_log2(self, mask: int, output_vars: Sequence[str] | None = None) -> float:
        """Return the log2 bound for atoms selected by their input-order bits."""
        if not isinstance(mask, int) or not 0 < mask <= self._full_mask:
            raise KeyError(mask)
        if mask not in self._mask_variables:
            self._mask_variables[mask] = frozenset(
                variable for index, atom_variables in enumerate(self._atom_variables)
                if mask & (1 << index) for variable in atom_variables
            )
        visible_variables = self._mask_variables[mask]
        head = tuple(sorted(visible_variables if output_vars is None else output_vars))
        head_set = set(head)
        if not head or len(head_set) != len(head) or not head_set <= visible_variables:
            raise ValueError('LP head must be a nonempty subset of the state variables')
        key = mask, head
        if key in self._estimates:
            return self._estimates[key]
        if self.lp_calls >= self._max_lp_calls:
            raise LpBoundBudgetExceeded(f'LpBound call budget exhausted ({self._max_lp_calls})')

        atoms = {f'a{index}': variables for index, variables in enumerate(self._atom_variables)
                 if mask & (1 << index)}
        statistics = {(f'a{index}', variable): values
                      for index, row in self._statistics.items() if mask & (1 << index)
                      for variable, values in row['norms'].items()}
        result = bound(atoms, head, statistics)
        self.lp_calls += 1
        if result.status not in ('optimal', 'empty'):
            raise RuntimeError(f'LpBound failed: {result}')
        self.lp_sources.update(result.source_files)
        self.max_dual_repair = max(self.max_dual_repair, result.dual_residual_repair or 0.0)
        self._estimates[key] = result.log2_bound
        return result.log2_bound
