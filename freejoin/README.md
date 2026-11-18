# Datalog → Free Join SQL

Like `make_split_plan.py`, this generator reads a Datalog conjunctive query from stdin and writes DuckDB SQL to stdout. It uses the atom order in the input to build a left-deep plan, then applies lookup factoring.

```bash
.venv/bin/python make_freejoin_plan.py < queries/3cycle.sql > /tmp/freejoin.sql
.venv/bin/python run_sql.py /tmp/freejoin.sql --dataset amazon --timeout 60
```

You can also generate SQL with `python -m freejoin`.

Example input:

```prolog
q(x,y,z) :- R(x,y), R(y,z), R(z,x).
```

The plan follows the three atoms in their given order. The shared [Datalog parser](../datalog_query.py) reuses the self-join renaming rules in `split_plan.generator.Parse` while preserving the original atom order. All atoms read the table `R` supplied by `run_sql.py`; argument position `i` maps to column `col{i}`, starting at zero.

[generator.py](generator.py) handles Datalog input and SQL output. [rewrite.py](rewrite.py) validates plans, converts binary plans to Free Join, factors lookups, and generates SQL. The generator does not load data, execute queries, or save SQL files or experiment results automatically. Use `run_sql.py` to execute the output.

Supported input is a single positive full CQ: the head contains every body variable exactly once, and each atom uses distinct named variables. A body-only atom list is also accepted. Constants, anonymous variables, projected heads, multiple rules, and negation are rejected. The SQL uses set semantics, preserves each atom's cumulative conditional prefix, and disables join reordering and build/probe swapping.

This is a SQL rewrite of Free Join logical plans. DuckDB executes the resulting JOIN and SEMI JOIN operators; the implementation has no COLT or WCOJ runtime guarantee. [Earlier experiment results](../artifacts/freejoin/results/README.md) are retained as historical records and are separate from the generator's execution path.
