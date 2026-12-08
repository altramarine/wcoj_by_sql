# Datalog → binary join SQL

This package generates binary join plans using LpBound base degree norms.
Its exact subset DP uses each original atom occurrence once. It adds no helper
queries, repeated atom occurrences or intermediate projections.

Read a full positive Datalog CQ from stdin and write DuckDB SQL to stdout:

```bash
.venv/bin/python main.py --planner binary --statistics /data/example/statistics.json \
  --explain /data/example/binary.json < query.dl > /data/example/binary.sql
.venv/bin/python engine/run_sql.py /data/example/binary.sql --dataset amazon --timeout 180
```

Execution and timing belong to `engine/run_sql.py`; the generator does not run queries
or collect intermediate cardinalities.

## Planning

[`dp.py`](dp.py) implements exact DP over original atom subsets. For each
connected subset `S`, its state retains all variables of the atoms in `S`:

```text
D[S] = join original atom occurrences in S
```

For each state, enumerate disjoint nonempty partitions `S = L ∪ R`. A partition
is eligible when the children share at least one variable. Combine the cheapest
child plans, put the smaller LpBound upper bound on the right build side, and
retain the lowest-scoring plan. Cartesian joins are excluded.

With `B(S)` denoting the fixed LpBound for the state, the additive score is:

```text
scan:       B(S)
join(L,R):  cost(L) + cost(R) + B(L) + 2*B(R) + B(L ∪ R)
```

This finds the minimum fixed LP work score among the supported binary trees.
The score models neither execution time nor peak memory. An LP upper bound is
not an estimate of the actual intermediate size, so the smaller bound need not
identify the smaller actual build input.

All directions use supplied base norms and LP bounds. Profiling, historical
intermediate row counts and EXPLAIN estimates are not planning inputs.

Under set semantics, the SQL compiler can express an original atom's join as a
SEMI JOIN when that atom contributes no new variables. Such a membership test
still uses the original atom exactly once; it does not add the projected or
recomputed helper queries searched by
[`semijoined_binary_plan`](../semijoined_binary_plan/README.md).

## Python API

```python
from planners.binary_joins.binary_plan import collect_statistics, plan_query, compile_plan

query = 'q(a,b,c,d) :- R1(a,b), R2(b,c), R3(c,d), R4(d,a)'
statistics = collect_statistics(connection, query,
    table_names={f'R{i}': 'R' for i in range(1, 5)})
result = plan_query(query, statistics)
sql = compile_plan(result['plan'])
```

`plan_query` always selects binary-only planning. Its optional budgets are
`max_states=30000`, `max_pair_checks=20000000` and `max_lp_calls=50000`;
the generalized state/pair search is specific to the semijoined planner.
`BinaryDP` is the lower-level search engine for supplied planning atoms and a
cardinality estimator.

Both plan packages share [query parsing](../../../query_parser/__init__.py),
[LpBound cardinality](../../../cardinality/lpbound/README.md), and
[SQL compilation](../sql.py). Generated CTEs are independently
referenced `NOT MATERIALIZED` occurrences. SQL disables join reordering and
build/probe swapping to preserve the selected tree and directions.

## Existing random generator

[`random.py`](random.py) contains the
`binary_gen(relations, rng)` random-tree generator behind `--planner random-binary`.
It accepts relation objects and a
`random.Random`; it does not use LP statistics or search for a cheapest plan.
