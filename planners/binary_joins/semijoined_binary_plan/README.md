# Datalog → semijoined binary join SQL

This package searches joins, projections and semijoins together using LpBound
base degree norms. Its selected plan can contain additional projected helpers
and repeated original atom occurrences. Every occurrence is charged and
executed independently; there is no sharing.

Read a full positive Datalog CQ from stdin and write DuckDB SQL to stdout:

```bash
.venv/bin/python main.py --planner semijoined-binary --statistics /data/example/statistics.json \
  --explain /data/example/semijoined.json < query.dl > /data/example/semijoined.sql
.venv/bin/python engine/run_sql.py /data/example/semijoined.sql --dataset amazon --timeout 180
```

Execution and timing belong to `engine/run_sql.py`. Planning uses only supplied
base-table norms and LP bounds, without EXPLAIN estimates, profiling or
historical intermediate row counts.

## States and transitions

[`dp.py`](dp.py) implements a generalized Dijkstra search with semantic state:

```text
D[S, X] = DISTINCT projection_X(join original atom occurrences in S)
```

`X` is the visible variable set, so `D[S, abc]` and `D[S, ac]` are different
states. `S` records original atom identities to check query equivalence; it
does not require physical subtrees to use disjoint atom sets. One cheapest plan
is retained per state. The fixed cardinality bound `B(S,X)` depends only on
original input constraints in `S` and the projected LP objective `X`.

The search considers these transitions jointly:

- JOIN two children, retaining the union of their visible variables.
- SEMI JOIN on all shared visible variables, retaining the left child's output.
- DISTINCT PROJECT onto every nonempty proper subset of a child's output.

Cartesian joins and empty heads are excluded. Overlapping original atom sets
are allowed; each overlapping subtree is recomputed in full.

Combining projections is valid only when the result equals the canonical
parent CQ. The shared equivalence checker enforces this before admitting a
transition. A hidden variable is a private existential witness: projecting it
out and later exposing another variable with the same name does not identify
their witnesses. For example,
`R(x,y) JOIN projection_xz(R(x,y) JOIN S(y,z))` is generally not `R JOIN S`.

For the historical b2 shape, the search can construct:

```text
T = D[{R1(a,b), R2(b,c), R6(a,c)}, abc]
H = projection_ac(T)
P = D[{R3(c,d), R4(d,e), R5(e,a)}, acde]
U = P SEMI JOIN H
Q = T JOIN U
```

The two occurrences of `T` are independent computations. No b2 seed is
required, and sharing a Python plan object does not share its execution.

## Search and score

The additive work score charges:

```text
scan:          B
JOIN / SEMI:   cost(left) + cost(right) + B_left + 2*B_right + B_output
projection:    cost(child) + B_input + B_output
```

The score includes helper construction and execution. It does not predict
DuckDB runtime, memory, parallelism or cache locality. Ordinary joins put the
child with the smaller LP bound on the right build side; explicit semijoins
retain their left payload and build their right support. An upper bound is
not an actual cardinality estimate.

Exact [`binary_plan`](../binary_plan/README.md) subset DP supplies legal
initial upper bounds for every connected atom subset. These are neither a
beam nor a gate on semijoin candidates. The integrated search settles states
in increasing total cost and considers all legal pairs of settled states.
It finishes when the complete query state is settled.

Nonnegative operator costs make this optimal for the stated finite
canonical-state grammar and fixed LP work score, including independently
repeated atoms. This does not establish runtime optimality or completeness for
arbitrary noncanonical intermediate queries. The winner can still be binary
when no semijoined plan improves its score.

Default budgets are 30,000 discovered states, 20,000,000 state-pair checks and
50,000 LP calls. Exhaustion raises `SearchBudgetExceeded`; a partial heuristic
result is not returned with an optimality claim. Pair checks count candidates
remaining after admissible incumbent and projection-dominance pruning;
`pair_enumerations` also counts pairs discarded by those safe checks.

The result includes the selected plan, pure-binary baseline, work scores and
cost traces. `best_extra_plan`, when present, is the selected nonbinary plan.
There is no separate search for a nonbinary runner-up when the winner is
binary.

## Python API

```python
from planners.binary_joins.semijoined_binary_plan import collect_statistics, plan_query, compile_plan

query = 'q(a,b,c,d) :- R1(a,b), R2(b,c), R3(c,d), R4(d,a)'
statistics = collect_statistics(connection, query,
    table_names={f'R{i}': 'R' for i in range(1, 5)})
result = plan_query(query, statistics)
sql = compile_plan(result['plan'])
```

`plan_query` always enables integrated JOIN/SEMI/projection search. Optional
keywords are `max_states`, `max_pair_checks` and `max_lp_calls`.
`IntegratedDP` is the lower-level search engine for supplied planning atoms
and a cardinality estimator.

Both plan packages use [shared planning and SQL compilation](../README.md)
and [LpBound estimates](../../../cardinality/lpbound/README.md). Every
generated CTE is an independently referenced `NOT MATERIALIZED` occurrence. SQL disables join
reordering and build/probe swapping to preserve the selected tree and
directions. The existing split framework is unchanged.
