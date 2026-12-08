"""Binary join planning with independently computed semijoin helpers."""
from cardinality.lpbound import LpBoundEstimator, collect_statistics

from ..context import SearchBudgetExceeded
from ..planner import optimize_query, parse_query, parse_relations
from ..sql import compile_plan
from .dp import IntegratedDP


def plan_query(source, statistics, *, max_states=30000,
               max_pair_checks=20000000, max_lp_calls=50000):
    """Search joins, projections and semijoins together, without sharing."""
    relations, output = parse_relations(source)
    return plan_parsed_query(
        relations, output, statistics, source=source, max_states=max_states,
        max_pair_checks=max_pair_checks, max_lp_calls=max_lp_calls,
    )


def plan_parsed_query(relations, output, statistics, *, source, max_states=30000,
                      max_pair_checks=20000000, max_lp_calls=50000):
    """Search joins, projections and semijoins for an already parsed full CQ."""
    return optimize_query(
        relations, output, statistics, source=source, engine_factory=IntegratedDP,
        estimator_factory=LpBoundEstimator, max_states=max_states,
        max_pair_checks=max_pair_checks, max_lp_calls=max_lp_calls,
    )


__all__ = ['IntegratedDP', 'SearchBudgetExceeded', 'collect_statistics',
           'parse_query', 'plan_query', 'plan_parsed_query', 'compile_plan']
