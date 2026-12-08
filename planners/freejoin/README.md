# Datalog → Free Join SQL

This generator reads a Datalog conjunctive query from stdin and writes DuckDB SQL to stdout. It uses the atom order in the input to build a left-deep plan, then applies lookup factoring.

```bash
.venv/bin/python main.py --planner freejoin < queries/3cycle.sql > /tmp/freejoin.sql
.venv/bin/python engine/run_sql.py /tmp/freejoin.sql --dataset amazon --timeout 60
```

You can also invoke the planner directly with `python -m planners.freejoin`.

Example input:

```prolog
q(x,y,z) :- R(x,y), R(y,z), R(z,x).
```

The shared [Datalog parser](../../query_parser/__init__.py) preserves the three atoms in their given order and assigns self-join aliases. All atoms read the table `R` supplied by `engine/run_sql.py`. Argument position `i` maps to column `col{i}`, starting at zero.

[generator.py](generator.py) handles Datalog input and SQL output. [rewrite.py](rewrite.py) validates plans, converts binary plans to Free Join, factors lookups, and generates SQL. The generator does not load data, execute queries, or save SQL files or experiment results automatically. Use `engine/run_sql.py` to execute the output.

Supported input is a single positive full CQ: the head contains every body variable exactly once, and each atom uses distinct named variables. A body-only atom list is also accepted. Constants, anonymous variables, projected heads, multiple rules, and negation are rejected. The SQL uses set semantics, preserves each atom's cumulative conditional prefix, and disables join reordering and build/probe swapping.

DuckDB executes the resulting JOIN and SEMI JOIN operators. [Earlier experiment results](../../artifacts/freejoin/results/README.md) document the historical implementation.
