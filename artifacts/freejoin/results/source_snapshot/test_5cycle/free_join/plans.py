"""Handwritten covers and variable blocks for the eight upstream graph CQs."""
import argparse
import json
from pathlib import Path

from .rewrite import Atom, Plan, Subatom, binary_to_free_join, compile_sql, factor_lookups, validate


CYCLE = ('ab', 'bc', 'cd', 'de', 'ea')
QUERIES = {
    '5cycle': CYCLE,
    '5cycle_1': (*CYCLE, 'ac'),
    '5cycle_2': (*CYCLE, 'ac', 'bd'),
    '5cycle_3': (*CYCLE, 'ac', 'ce'),
    '5cycle_4': (*CYCLE, 'ac', 'bd', 'ce'),
    '5cycle_5': (*CYCLE, 'ac', 'bd', 'ce', 'da'),
    '5clique': (*CYCLE, 'ac', 'bd', 'ce', 'da', 'eb'),
    '5starfish': (*CYCLE, 'af', 'bf', 'cf', 'df', 'ef'),
}


def atoms_for(query):
    return tuple(Atom(edge, 'R', tuple(edge), ('col0', 'col1')) for edge in QUERIES[query])


def blocked_plan(atoms, blocks, covers):
    """Assign every variable of every occurrence to its introduction block."""
    nodes = []
    for block, cover in zip(blocks, covers, strict=True):
        parts = [Subatom(atom.name, tuple(v for v in atom.variables if v in block)) for atom in atoms]
        parts = [part for part in parts if part.variables]
        if cover not in {part.atom for part in parts}:
            raise ValueError('Cover is absent from its block')
        # Close complete atoms before the remaining existential prefix probes.
        prior = {v for node in nodes for part in node for v in part.variables}
        known = prior | set(block)
        atom_map = {atom.name: atom for atom in atoms}
        parts.sort(key=lambda p: (p.atom != cover,
                                  not set(atom_map[p.atom].variables) <= known))
        nodes.append(tuple(parts))
    output = tuple(sorted({v for atom in atoms for v in atom.variables}))
    plan = Plan(atoms, tuple(nodes), output)
    validate(plan)
    return plan


def handwritten(query, *, d_cover='cd'):
    atoms = atoms_for(query)
    blocks, covers = [('a', 'b'), ('c',), ('d',), ('e',)], ['ab', 'bc', d_cover, 'de']
    if query == '5starfish':
        blocks.append(('f',))
        covers.append('af')
    return blocked_plan(atoms, blocks, covers)


def variants(query):
    atoms = atoms_for(query)
    output = tuple(sorted({v for atom in atoms for v in atom.variables}))
    # Hand ordering closes each newly available chord before further fanout.
    order = [edge for edge in ('ab', 'bc', 'ac', 'bd', 'cd', 'da', 'de', 'ce',
                              'ea', 'eb', 'af', 'bf', 'cf', 'df', 'ef') if edge in QUERIES[query]]
    by_name = {atom.name: atom for atom in atoms}
    binary = binary_to_free_join(tuple(by_name[name] for name in order), output)
    result = {'hand_cd': handwritten(query), 'from_binary': binary,
              'factored_binary': factor_lookups(binary)}
    if 'bd' in QUERIES[query]:
        result['hand_bd'] = handwritten(query, d_cover='bd')
    return result


def compiled_variants(query, *, materialization='inline'):
    result = {name: compile_sql(plan, materialization=materialization)
              for name, plan in variants(query).items()}
    if query == '5cycle_2' and materialization == 'inline':
        from .blocked import triangle_path_plan
        result['hand_triangle_path'] = triangle_path_plan()
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--queries', nargs='+', choices=QUERIES, default=list(QUERIES))
    parser.add_argument('--output', type=Path, default=Path(__file__).parent / 'sql')
    parser.add_argument('--materialization', choices=('inline', 'all'), default='inline')
    args = parser.parse_args()
    for query in args.queries:
        for name, compiled in compiled_variants(query, materialization=args.materialization).items():
            path = args.output / query / f'{name}.sql'
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(compiled.sql)
            path.with_suffix('.json').write_text(json.dumps(compiled.manifest, indent=2) + '\n')
            print(path)


if __name__ == '__main__':
    main()
