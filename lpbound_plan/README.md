# Shared LpBound planning services

Plan generation lives in two separate packages:

- [Binary plans](../binary_plan/README.md): exact subset DP, using each original
  atom occurrence once, with no added helper queries or intermediate projections.
- [Semijoined binary plans](../semijoined_binary_plan/README.md): integrated
  JOIN, SEMI JOIN and DISTINCT projection search, including independently
  recomputed helper queries.

Both read a full positive Datalog CQ and base degree norms, and emit SQL
separately from execution. The existing split framework is unchanged.

## Shared implementation

- `planner.py` parses input and collects base statistics; `StatisticsOracle`
  supplies a fixed LpBound for each original-atom set and visible variable set.
- `context.py` supplies shared labels, work scores, equivalence checks and plan
  validation. The search loops live in the two plan packages.
- `bounds.py` integrates the upstream LpBound implementation.
- `equivalence.py` checks that projected-child transitions preserve the
  canonical parent conjunctive query.
- `sql.py` compiles the selected tree without loading or executing data.

Every relation occurrence is independent. Repeated predicates, identical
subtrees and helper subqueries are recomputed. There is no shared source CTE,
materialized-result cache or hash-table reuse. Generated CTEs are
`NOT MATERIALIZED` and individually referenced once.

The compiler disables both `join_order` and `build_side_probe_side`, preserving
the supplied tree and physical input directions. The planners put the child
with the smaller LpBound upper bound on the build side of an ordinary join.
Explicit semijoins retain their left payload and build their right support.
Directions use only supplied base-table norms and resulting LP bounds; neither
historical intermediate cardinalities, profiling results nor EXPLAIN estimates
participate in planning. An upper bound is not a cardinality estimate, so the
chosen build input may still be larger in practice. The work score does not
predict peak memory or guarantee that execution fits its memory limit.

## Actual LpBound integration

`bounds.py` imports the unmodified statistics and Shannon helpers from
`/data/wcoj_by_sql/LpBound/src`. It uses OR-Tools GLOP, projected entropy
objectives, valid L0 caps and complete monotonicity. Only base-table norms are
collected; intermediate joins are not executed to obtain statistics. Each
state uses fixed original-atom LP constraints. Solver source hashes and
numerical certification metadata are recorded.

Set `LPBOUND_SOURCE` to another checkout's `src` directory if necessary.
OR-Tools can be supplied through `LPBOUND_DEPENDENCY_PATH`; this workspace also
has an existing official-LpBound environment used as a fallback. No upstream
LpBound source is modified.

The compiler's default physical source is graph table `R`; pass an explicit
`table_names` mapping for independent physical relations. Reusing base metadata
for the same physical table does not share query execution results. Physical
columns must be non-NULL and named `col0`, `col1`, and so on.

The input must name every output variable; constants, NULLs, anonymous variables,
repeated variables within one atom and disconnected CQs are rejected. Search
supports up to ten atoms and the LP supports up to nine logical variables.

## Compatibility entry points

Existing imports continue to work. `lpbound_plan.plan_query` defaults to the
semijoined planner; `allow_semijoins=False` selects the binary planner:

```python
from lpbound_plan import collect_statistics, plan_query, compile_plan

result = plan_query(query, statistics, allow_semijoins=False)
sql = compile_plan(result['plan'])
```

The old CLI and its `--binary-only` option remain available:

```bash
.venv/bin/python -m lpbound_plan --statistics /data/example/statistics.json \
  --binary-only --explain /data/example/plan.json < query.dl > /data/example/plan.sql
```

Use `python -m binary_plan` or `python -m semijoined_binary_plan` for the
separate generation entry points. Run their output with `run_sql.py`.

The old `lpbound_plan.dp` imports of `IntegratedDP` and
`SearchBudgetExceeded` remain compatibility aliases.

```bash
.venv/bin/python -m unittest tests.test_lpbound_plan tests.test_lpbound_equivalence tests.test_lpbound_dp -v
```

## Legacy heuristic experiment

The earlier full Amazon/TopCats experiment is stored under
`/data/wcoj_by_sql/experiments/lpbound_semijoin_no_sharing_20261129_000145`.
It used a binary beam followed by greedy semijoin insertion. Its saved source
snapshots and measurements describe that legacy heuristic, not the integrated
DP in `semijoined_binary_plan/`.
