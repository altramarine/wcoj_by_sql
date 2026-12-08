# Pipeline-local degree splits

This experimental SQL generator takes an existing binary natural-join tree. It
enumerates adjacent two-input windows along each probe pipeline, including the
pipelines inside build subtrees. It preserves the current probe relation and
rejects alternative orders that introduce a Cartesian join. Ordinary joins
inline across producer boundaries; a completed split/UNION forms a boundary.

For a window `(P join S) join T`, let `KS = vars(P) intersect vars(S)` and
`KT = vars(P) intersect vars(T)`. Each complete P tuple chooses S first when
`deg_S(vars(S) | KS) <= deg_T(vars(T) | KT)`, otherwise T first. Missing degrees
are zero. Both branches apply every shared-variable equality and retain every
payload variable. They merge only at the complete window output, with the same
atom occurrences and checked conditions. Ties belong only to the original order.

The first expansion count is the sum of the smaller degree per probe tuple. This
does not guarantee lower runtime: statistics, routing, materialization and
additional hash tables are part of the execution cost. A window whose original
first step is already a SEMI membership check is reported and skipped; swapping
it can only help through earlier zero-degree pruning.

The input relations must contain non-NULL values. The compiler makes each source
a set with `DISTINCT`; all intermediate outputs retain their complete variable
assignments. Consequently a join whose right-hand variables are all bound can
use SEMI JOIN. A reversed membership check becomes an extending INNER JOIN when
it introduces a variable. Projected relations, bag semantics, non-equality
predicates and outer joins are outside this implementation.

```bash
.venv/bin/python main.py --planner pipeline-split rewrites/pipeline_split/examples/fivecycle3.json --list
.venv/bin/python main.py --planner pipeline-split rewrites/pipeline_split/examples/fivecycle3.json --split root
.venv/bin/python main.py --planner pipeline-split rewrites/pipeline_split/examples/fivecycle3.json \
  --split left.left --split left.right --split right
```

The JSON specifies the supplied tree and each atom's table/variable mapping; it
does not invoke DuckDB's optimizer to choose a tree. Generated SQL disables
`join_order` and `build_side_probe_side`. Degree and routing CTEs are materialized.
A complex build producer reused for statistics and both cases is materialized
once; only that exact complete producer is reused. Case-filtered results are
kept separate. Input source sets may be shared with explicit column mappings.

Execution and benchmark artifacts belong under `/data/wcoj_by_sql/experiments/`,
not this generator directory. The generator itself performs no benchmark or
database updates.

The example-specific regression suite compares full tuple multiplicities,
individual branches, exact degrees and first-expansion counts with an independent
Python oracle. It covers shared graph input, independent atom tables, duplicate
raw rows, skew, missing degree keys, ties, payloads and internal-alias collisions:

```bash
.venv/bin/python -m tests.validation.pipeline_split \
  --output /data/wcoj_by_sql/experiments/pipeline_split_validation.json
```

## Existing Datalog binary plans

`import_plan.py` uses the materialization manifest from the
[Datalog-to-SQL compiler](../../datalog_to_sql/) to import an ordered,
nonrecursive, atom-only Datalog program. It inlines complete
`NOT MATERIALIZED` producers and preserves native materialized producers and set
projections. Positional references rename a canonical producer without copying
or deduplicating it again. Each preserved producer has its own pipeline scope.
Rewriting that scope changes its complete definition once, including every
original renamed use; its split cases merge before the producer is consumed.

`search.py` proposes bounded compatible selections across these scopes. Adjacent
windows that consume the same join operator cannot be combined. A completed
window inside another window's pivot or build input can be combined with its
parent. Proposals include singles, compatible maximal selections and combinations
within and across pipelines, with a no-split fallback. This proposal generator does not
execute SQL or select the fastest candidate by itself.

```python
from datalog_to_sql import compile_cte_program, parse_program
from rewrites.pipeline_split.import_plan import import_program, compile_document
from rewrites.pipeline_split.search import candidate_selections, apply_selection

program = parse_program(datalog_text)
document = import_program(program, compile_cte_program(program).manifest)
for name, selection in candidate_selections(document, budget=16).items():
    sql, metadata = compile_document(apply_selection(document, selection))
```

The importer rejects unions, reachable aggregates, comparisons, constants and
repeated variables within a relation call. Native projections retain private
witness variables inside their producer, then apply `DISTINCT` at the original
head boundary. Different producer definitions or filtered cases are never merged
because their names, schemas or variable spellings happen to match.
