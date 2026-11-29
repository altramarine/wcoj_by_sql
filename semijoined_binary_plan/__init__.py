"""Binary join planning with independently computed semijoin helpers."""
from lpbound_plan.context import SearchBudgetExceeded
from lpbound_plan.planner import collect_statistics, parse_query
from lpbound_plan.sql import compile_plan
from .dp import IntegratedDP


def plan_query(source, statistics, *, max_states=30000,
               max_pair_checks=20000000, max_lp_calls=50000):
    """Search joins, projections and semijoins together, without sharing."""
    from lpbound_plan.planner import plan_query as dispatch
    return dispatch(source, statistics, allow_semijoins=True,
                    max_states=max_states, max_pair_checks=max_pair_checks,
                    max_lp_calls=max_lp_calls)


__all__ = ['IntegratedDP', 'SearchBudgetExceeded', 'collect_statistics',
           'parse_query', 'plan_query', 'compile_plan']
