# Binary join planning

- [Binary plans](binary_plan/README.md) use exact subset DP and use each original
  atom occurrence once.
- [Semijoined binary plans](semijoined_binary_plan/README.md) search joins,
  semijoins and distinct projections, including independently recomputed helpers.

Both planners take a full positive Datalog query and base relation degree norms.
An input atom uses distinct named variables, and its columns must contain
non-NULL values. The query head names every body variable, and the query must
be connected. Planner searches support up to ten atoms and the LP supports up
to nine logical variables.

## Shared planning

[`planner.py`](planner.py) turns ordered query relations into planning atoms
and passes an [LpBound estimator](../../cardinality/lpbound/README.md) to the
selected search engine. [`context.py`](context.py) derives canonical state schemas
and owns cost accounting, bounds for plan states and plan validation.
[`equivalence.py`](equivalence.py) checks that a transition using projected
children preserves the canonical parent query. [`sql.py`](sql.py) compiles the
selected tree to SQL for [DuckDB execution](../../engine/run_sql.py).

A canonical state is a set of original atom occurrences and the variables
visible in its output. The estimator uses those two inputs to bound the number
of distinct output tuples. The planners use these bounds for the work score
and place the smaller bound on the right build side of an ordinary join.
Explicit semijoins retain the left payload and build the right support.
Actual intermediate sizes, execution time and peak memory depend on the data
and execution environment.

Each physical occurrence is charged and executed independently, including
repeated predicates, identical subtrees and helper queries. Generated CTEs
are `NOT MATERIALIZED` and individually referenced once. The compiler disables
`join_order` and `build_side_probe_side` to preserve the selected tree and
directions. By default each atom reads the graph table `R`. Pass a
`table_names` mapping to `compile_plan` for independent physical relations.

## Python API and CLI

```python
from planners.binary_joins.binary_plan import compile_plan, plan_query

result = plan_query(query, statistics)
sql = compile_plan(result["plan"], output_vars=tuple(result["output_vars"]))
```

The semijoined package exposes the same API. Both packages also accept already
parsed relations through `plan_parsed_query`. The lower-level search classes
take planning atoms and an estimator with `estimate_log2(mask, output_vars)`.
Search failures caused by the state, pair or LP budget raise
`SearchBudgetExceeded`.

```bash
.venv/bin/python main.py --planner binary --statistics /data/example/statistics.json \
  --explain /data/example/plan.json < query.dl > /data/example/plan.sql
```

Use `--planner semijoined-binary` for projected semijoin helpers. Run the tests
from the repository root with `.venv/bin/python -m unittest discover -s tests -t .`.

## Archived heuristic experiment

The earlier full Amazon/TopCats experiment in
`/data/wcoj_by_sql/experiments/lpbound_semijoin_no_sharing_20261129_000145`
used a binary beam followed by greedy semijoin insertion. Its archived source
and measurements describe that search.
