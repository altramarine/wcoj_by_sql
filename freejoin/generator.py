"""Read a full conjunctive Datalog query and generate ordered DuckDB SQL."""
from __future__ import annotations

import sys

from datalog_query import parse_datalog

from .rewrite import Atom, SQLPlan, binary_to_free_join, compile_sql, factor_lookups


def compile_datalog(source: str) -> SQLPlan:
    """Generate a plan without loading data, executing SQL, or writing files."""
    relations, output = parse_datalog(source)
    atoms = tuple(Atom(relation.name, 'R',
                       tuple(relation.var_list),
                       tuple(f'col{index}' for index in range(len(relation.var_list))))
                  for relation in relations)
    return compile_sql(factor_lookups(binary_to_free_join(atoms, output)))


def main():
    if len(sys.argv) != 1:
        raise SystemExit('Usage: python make_freejoin_plan.py < query.dl > plan.sql')
    try:
        compiled = compile_datalog(sys.stdin.read())
    except ValueError as error:
        print(f'Error: {error}', file=sys.stderr)
        raise SystemExit(2) from None
    sys.stdout.write(compiled.sql)
