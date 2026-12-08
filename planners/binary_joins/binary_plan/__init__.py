"""Pure binary join planning from Datalog and original-table degree norms.

LP facilities are imported on demand so the existing random generator remains
usable without loading the LP planner or its database dependencies.
"""


def __getattr__(name):
    from importlib import import_module
    exports = {
        'BinaryDP': ('.dp', 'BinaryDP'),
        'SearchBudgetExceeded': ('..context', 'SearchBudgetExceeded'),
        'collect_statistics': ('cardinality.lpbound', 'collect_statistics'),
        'parse_query': ('..planner', 'parse_query'),
        'compile_plan': ('..sql', 'compile_plan'),
    }
    if name not in exports:
        raise AttributeError(f'module {__name__!r} has no attribute {name!r}')
    module, attribute = exports[name]
    value = getattr(import_module(module, __package__), attribute)
    globals()[name] = value
    return value


def plan_query(source, statistics, *, max_states=30000,
               max_pair_checks=20000000, max_lp_calls=50000):
    """Choose a join tree using each original atom occurrence exactly once."""
    from ..planner import parse_relations

    relations, output = parse_relations(source)
    return plan_parsed_query(
        relations, output, statistics, source=source, max_states=max_states,
        max_pair_checks=max_pair_checks, max_lp_calls=max_lp_calls,
    )


def plan_parsed_query(relations, output, statistics, *, source, max_states=30000,
                      max_pair_checks=20000000, max_lp_calls=50000):
    """Choose an ordinary binary join tree for an already parsed full CQ."""
    from cardinality.lpbound import LpBoundEstimator

    from ..planner import optimize_query
    from .dp import BinaryDP

    return optimize_query(
        relations, output, statistics, source=source, engine_factory=BinaryDP,
        estimator_factory=LpBoundEstimator, max_states=max_states,
        max_pair_checks=max_pair_checks, max_lp_calls=max_lp_calls,
    )


__all__ = ['BinaryDP', 'SearchBudgetExceeded', 'collect_statistics',
           'parse_query', 'plan_query', 'plan_parsed_query', 'compile_plan']
