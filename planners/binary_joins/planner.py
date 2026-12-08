"""Shared query and search setup for the binary join planners."""
from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING

from query_parser import Relation
from query_parser import parse_query as parse_cq

if TYPE_CHECKING:
    from cardinality.lpbound import LpBoundEstimator

    from .context import PlanContext


def _query_atoms(relations: Sequence[Relation]) -> list[dict]:
    return [
        {
            'op': 'atom',
            'id': index,
            'relation': relation.name,
            'variables': relation.var_list,
        }
        for index, relation in enumerate(relations)
    ]


def parse_relations(source: str) -> tuple[list[Relation], tuple[str, ...]]:
    return parse_cq(source, require_head=True, allow_repeated_terminator=True)


def parse_query(source: str) -> tuple[list[dict], tuple[str, ...]]:
    relations, output = parse_relations(source)
    return _query_atoms(relations), output


def variables(node):
    if node['op'] in ('atom','project'):return tuple(sorted(node['variables']))
    if node['op']=='semi':return variables(node['left'])
    return tuple(sorted(set(variables(node['left']))|set(variables(node['right']))))


def atom_mask(node):
    if node['op']=='atom':return 1<<node['id']
    if node['op']=='project':return atom_mask(node['child'])
    return atom_mask(node['left'])|atom_mask(node['right'])


def tree_key(node):
    if node['op']=='atom':return ('atom',node['id'])
    if node['op']=='project':return ('project',tuple(node['variables']),tree_key(node['child']))
    return (node['op'],tuple(node.get('keys',[])),tree_key(node['left']),tree_key(node['right']))


def optimize_query(
    relations: Sequence[Relation],
    output: tuple[str, ...],
    statistics: dict,
    *,
    source: str,
    engine_factory: type[PlanContext],
    estimator_factory: type[LpBoundEstimator],
    max_states: int,
    max_pair_checks: int,
    max_lp_calls: int,
) -> dict:
    """Optimize a parsed full CQ with the selected search and estimator."""
    atoms = _query_atoms(relations)
    if not atoms or len(atoms) > 10:
        raise ValueError('Search supports 1–10 atoms')
    if any(not isinstance(value, int) or isinstance(value, bool) or value < 1
           for value in (max_states, max_pair_checks, max_lp_calls)):
        raise ValueError('Search budgets must be positive integers')
    estimator = estimator_factory(relations, statistics, max_lp_calls=max_lp_calls)
    engine = engine_factory(atoms, estimator, max_states=max_states, max_pair_checks=max_pair_checks)
    result = engine.optimize()
    result.update(query=source, output_vars=list(output), statistics=statistics)
    return result
