# SQL planners

From the repository root, run `python main.py --planner NAME` to generate a
plan. Add `--help` to see the selected planner's options. Most planners read
Datalog from stdin and write SQL to stdout.

```bash
uv run python main.py --planner freejoin < queries/3cycle.sql > /tmp/freejoin.sql
uv run python engine/run_sql.py /tmp/freejoin.sql --dataset amazon --timeout 60
```

## Planner choices

| `--planner` | Implementation | How it builds the plan |
| --- | --- | --- |
| `split` | [Split planner](split_plan/README.md) | Prompts for a starting relation and candidate extensions at each split. The generated SQL routes input tuples between branches using matching degrees. |
| `random-split` | [Random split generator](split_plan/README.md#random-split-plan-generator) | Chooses the split relations randomly and uses the same degree-based routing as `split`. Set `--seed` to reproduce the choices. |
| `random-binary` | [Random binary generator](binary_joins/binary_plan/random.py) | Shuffles the atoms and samples a binary join tree. Set `--seed` to reproduce the tree. |
| `freejoin` | [Free Join](freejoin/README.md) | Follows the query body order and factors lookups so it can test bound keys before expanding payload columns. |
| `leftdeep-semijoin` | [Left-deep semijoin](leftdeep_semijoin/README.md) | Follows the query body order and folds eligible relations into semijoin filters before the first join and after each extension. |
| `binary` | [Binary join search](binary_joins/binary_plan/README.md) | Uses subset dynamic programming to choose a binary join tree that uses each original atom occurrence once. Requires base degree norms JSON via `--statistics`. |
| `semijoined-binary` | [Semijoined binary search](binary_joins/semijoined_binary_plan/README.md) | Searches binary joins, distinct projections, and extra semijoin filters together. Requires the same `--statistics` input as `binary`. |
| `wcoj` | [Legacy WCOJ generator](wcoj/optimizer.py) | Writes a WCOJ rewrite and a plain-join baseline for the same query. The original experiment driver [`scripts/run.sh`](../scripts/run.sh) supplies both output paths. |

The [binary join planners](binary_joins/README.md) share search state, cost
accounting, and SQL generation. Both obtain cardinality bounds from
[`cardinality/lpbound`](../cardinality/lpbound/README.md). Use `--explain` to
save a selected plan and its cost trace as JSON.

## Other modes at the same entry point

- `pipeline-split` takes an [existing binary plan JSON](../rewrites/pipeline_split/README.md)
  and generates a rewrite for the selected split windows.
- `flowlog` takes an existing FlowLog `.dl` file or directory and
  [translates it into DuckDB SQL](../datalog_to_sql/).
