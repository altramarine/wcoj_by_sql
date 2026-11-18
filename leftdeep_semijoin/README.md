# Datalog → left-deep semijoin SQL

Read a Datalog conjunctive query from stdin and write DuckDB SQL to stdout:

```bash
.venv/bin/python -m leftdeep_semijoin < queries/3cycle.sql > /tmp/leftdeep.sql
.venv/bin/python run_sql.py /tmp/leftdeep.sql --dataset amazon --timeout 60
```

The root-level `leftdeep_semijoin_plan.py` is a thin entry point for the same generator.
It accepts no additional arguments. Execution and timing belong to `run_sql.py`.

## Planning

[generator.py](generator.py) implements the positive full-CQ folding stage used
by FlowLog:

1. Before the first join, fold every available positive semijoin to a fixed point.
2. Join the first two remaining relations in body order.
3. Fold available semijoins again, then repeat until one relation remains.

An atom becomes a semijoin filter when all its variables are contained in another
relation. The first eligible filter is folded into the smallest-arity superset;
body order breaks ties. The result stays at the target's position. Atoms sharing
only some variables remain for later joins; no projected prefix probes are added.

For example, with body order:

```prolog
q(x,y,z,w) :- R(x,y), R(y,z), R(z,w), R(w,x), R(x,z).
```

The generator joins the first two atoms, applies `R(x,z)` as a semijoin, joins
`R(z,w)`, and applies `R(w,x)` as a semijoin.

## Input and SQL

Both this generator and [Free Join](../freejoin/README.md) use the shared
[Datalog parser](../datalog_query.py), which preserves the input atom order and
reuses self-join renaming from `split_plan.generator.Parse`.

Supported input is a single positive full CQ with distinct named variables in
each atom. The head must contain every body variable exactly once; a body-only
atom list is also accepted. All atoms read `R`, with argument position `i` mapped
to `col{i}` starting at zero, as in the existing generators.

The SQL uses set semantics, deduplicates source columns once per arity, emits an
ordered WITH closure, and disables join reordering and build/probe swapping.
The package only generates SQL; it does not load data, run queries, or write
SQL files or experiment output automatically.

## FlowLog source reference

The implementation was checked against FlowLog revision
`cee47e905d581095d9b168b737ba77abaf7a49ea`. Paths below are relative to
FlowLog's `flowlog-planner/src/` directory:

- `optimizer/core.rs` and `optimizer/plan_tree.rs` select the first two core atoms.
- `planner/rule_planner/prepare.rs`, `join.rs`, and `common.rs` fold semijoins to a fixed point.
- `catalog/rule/modify.rs` preserves the target's position when folding a filter.

FlowLog also has later pushdown and physical planning phases. This generator
implements its positive full-CQ folding stage.
