# LpBound cardinality

`collect_statistics` computes exact degree norms from base relations in DuckDB.
It records one statistics row per logical atom occurrence. Physical tables
use non-NULL columns named `col0`, `col1`, and so on. Pass `table_names` to map
query predicates to a physical table, including a common graph table for
multiple occurrences.

`LpBoundEstimator` takes ordered query relations and their base statistics.
It returns a log2 cardinality upper bound for the atom subset and projected
output variables. Bit `1 << i` identifies the atom at input position `i`, even
when several atoms use the same predicate. Each estimate uses the original
atoms' constraints, so a canonical subset and output can reuse an estimate
across different physical join trees.

```python
from cardinality.lpbound import LpBoundEstimator, collect_statistics
from query_parser import parse_query

query = "q(a,b,c) :- R(a,b), R(b,c)"
relations, _ = parse_query(query)
statistics = collect_statistics(connection, query)
estimator = LpBoundEstimator(relations, statistics)
log2_bound = estimator.estimate_log2(0b11, ("a", "c"))
```

Passing only the mask bounds the complete output of that subset.
The estimator records `lp_calls`, solver source hashes in `lp_sources`, and
the largest applied dual residual repair in `max_dual_repair`.
`max_lp_calls` caps uncached solves and raises `LpBoundBudgetExceeded` on
exhaustion. The [join planners](../../planners/binary_joins/README.md) report
that failure as a search budget error.

## Solver setup

[`bounds.py`](bounds.py) loads the upstream statistics and Shannon helpers
from `/data/wcoj_by_sql/LpBound/src`. It uses OR-Tools GLOP with projected
entropy objectives, valid L0 caps and complete monotonicity. The LP supports
up to nine logical variables.

Set `LPBOUND_SOURCE` to the checkout's `src` directory when it is stored
elsewhere. Install OR-Tools in the current Python environment or set
`LPBOUND_DEPENDENCY_PATH` to the `site-packages` directory of an environment
that has it. The solver can also use the workspace's official LpBound
environment when present.

Run the diagnostics with `python -m cardinality.lpbound.diagnostics` and the
complete LP example with `python -m cardinality.lpbound.print_lp`.
