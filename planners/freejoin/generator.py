"""Read a full conjunctive Datalog query and generate ordered DuckDB SQL."""
from __future__ import annotations

import argparse
from collections.abc import Sequence
import sys

from query_parser import Relation, parse_aliased_query

from .rewrite import Atom, SQLPlan, binary_to_free_join, compile_sql, factor_lookups


def compile_datalog(source: str) -> SQLPlan:
    """Generate a plan without loading data, executing SQL, or writing files."""
    return compile_query(*parse_aliased_query(source))


def compile_query(relations: Sequence[Relation], output: tuple[str, ...]) -> SQLPlan:
    """Generate Free Join SQL from the ordered, aliased atoms of a parsed full CQ."""
    atoms = tuple(Atom(relation.name, 'R',
                       tuple(relation.var_list),
                       tuple(f'col{index}' for index in range(len(relation.var_list))))
                  for relation in relations)
    return compile_sql(factor_lookups(binary_to_free_join(atoms, output)))


def main():
    argparse.ArgumentParser(
        description='Read Datalog on stdin and write Free Join SQL to stdout.',
    ).parse_args()
    try:
        compiled = compile_datalog(sys.stdin.read())
    except ValueError as error:
        print(f'Error: {error}', file=sys.stderr)
        raise SystemExit(2) from None
    sys.stdout.write(compiled.sql)
