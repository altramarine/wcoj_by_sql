"""Pure binary join planning from Datalog and original-table degree norms.

LP facilities are imported on demand so the existing random generator remains
usable without loading the LP planner or its database dependencies.
"""


def __getattr__(name):
    from importlib import import_module
    exports = {
        'BinaryDP': ('binary_plan.dp', 'BinaryDP'),
        'SearchBudgetExceeded': ('lpbound_plan.context', 'SearchBudgetExceeded'),
        'collect_statistics': ('lpbound_plan.planner', 'collect_statistics'),
        'parse_query': ('lpbound_plan.planner', 'parse_query'),
        'compile_plan': ('lpbound_plan.sql', 'compile_plan'),
    }
    if name not in exports:
        raise AttributeError(f'module {__name__!r} has no attribute {name!r}')
    module, attribute = exports[name]
    value = getattr(import_module(module), attribute)
    globals()[name] = value
    return value


def plan_query(source, statistics, *, max_states=30000,
               max_pair_checks=20000000, max_lp_calls=50000):
    """Choose a join tree using each original atom occurrence exactly once."""
    from lpbound_plan.planner import plan_query as dispatch
    return dispatch(source, statistics, allow_semijoins=False,
                    max_states=max_states, max_pair_checks=max_pair_checks,
                    max_lp_calls=max_lp_calls)


__all__ = ['BinaryDP', 'SearchBudgetExceeded', 'collect_statistics',
           'parse_query', 'plan_query', 'compile_plan']
