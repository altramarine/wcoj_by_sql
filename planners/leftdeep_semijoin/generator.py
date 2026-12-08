"""Datalog to left-deep SQL with FlowLog-style positive semijoin folding.

Read one full CQ on stdin, preserve its body order, and write SQL to stdout.
Execute the output with engine/run_sql.py.
"""
import argparse
from collections.abc import Sequence
from dataclasses import dataclass
import sys

from query_parser import Relation, parse_aliased_query

from ..freejoin.rewrite import identifier


@dataclass(frozen=True)
class _Relation:
    name: str
    variables: tuple[str, ...]
    label: str


def compile_datalog(source: str) -> str:
    return compile_query(*parse_aliased_query(source))


def compile_query(relations: Sequence[Relation], output: tuple[str, ...]) -> str:
    """Generate left-deep SQL from the ordered, aliased atoms of a parsed full CQ."""
    definitions = []
    inputs = {}
    pending = []
    for index, relation in enumerate(relations):
        arity = len(relation.var_list)
        if arity not in inputs:
            name = f'ldsj_input_{arity}'
            columns = ', '.join(f'col{i}' for i in range(arity))
            definitions.append(f'  {identifier(name)} AS MATERIALIZED (SELECT DISTINCT {columns} FROM R)')
            inputs[arity] = name
        name = f'ldsj_atom_{index}'
        columns = ', '.join(f'col{i} AS {identifier(var)}' for i, var in enumerate(relation.var_list))
        definitions.append(f'  {identifier(name)} AS NOT MATERIALIZED (SELECT {columns} FROM {identifier(inputs[arity])})')
        label = f'{relation.name}({",".join(relation.var_list)})'
        pending.append(_Relation(name, tuple(relation.var_list), label))

    def join(left, right, *, semi=False):
        name = f'ldsj_step_{len(definitions)}'
        common = [var for var in right.variables if var in left.variables]
        condition = ' AND '.join(f'l.{identifier(var)} = r.{identifier(var)}' for var in common)
        variables = left.variables if semi else tuple(dict.fromkeys((*left.variables, *right.variables)))
        columns = ', '.join(f'{"l" if var in left.variables else "r"}.{identifier(var)} AS {identifier(var)}'
                            for var in variables)
        operator = 'SEMI JOIN' if semi else 'JOIN' if common else 'CROSS JOIN'
        suffix = f' ON {condition}' if common else ''
        definition = (f'  -- {left.label} {operator} {right.label}\n'
                      f'  {identifier(name)} AS NOT MATERIALIZED (\n'
                      f'    SELECT {columns} FROM ({identifier(left.name)} AS l\n'
                      f'      {operator} {identifier(right.name)} AS r{suffix})\n'
                      '  )')
        definitions.append(definition)
        return _Relation(name, variables, name)

    def fold_semijoins():
        # Match FlowLog's first subset / smallest-arity superset / body-order
        # policy for nonrecursive full CQs. Keep the result at the target's
        # position and remove the filter, as Catalog::join_modify does.
        while True:
            for index, relation in enumerate(pending):
                variables = set(relation.variables)
                supersets = [target for target, candidate in enumerate(pending)
                             if target != index and variables <= set(candidate.variables)]
                if supersets:
                    target = min(supersets, key=lambda item: (len(pending[item].variables), item))
                    pending[target] = join(pending[target], relation, semi=True)
                    del pending[index]
                    break
            else:
                return

    fold_semijoins()
    while len(pending) > 1:
        pending[:2] = [join(pending[0], pending[1])]
        fold_semijoins()

    columns = ', '.join(identifier(var) for var in output)
    query = ('WITH\n' + ',\n'.join(definitions) + '\n'
             + f'SELECT {columns} FROM {identifier(pending[0].name)}')
    return ("-- Left-deep joins with positive semijoin folding.\n"
            "SET disabled_optimizers='join_order,build_side_probe_side';\n\n"
            'SELECT COUNT(*) FROM (\n' + query + '\n) AS answers;\n\n'
            "SET disabled_optimizers='';\n")


def main():
    argparse.ArgumentParser(
        description='Read Datalog on stdin and write left-deep semijoin SQL to stdout.',
    ).parse_args()
    try:
        sql = compile_datalog(sys.stdin.read())
    except ValueError as error:
        print(f'Error: {error}', file=sys.stderr)
        raise SystemExit(2) from None
    sys.stdout.write(sql)


if __name__ == '__main__':
    main()
