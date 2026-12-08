"""Semantic regressions for conditional prefixes and safe Free Join rewrites."""
from itertools import product
from pathlib import Path
import contextlib
import io
import os
import re
import subprocess
import sys
import tempfile
import unittest

import duckdb

from planners.freejoin.generator import compile_datalog
from planners.freejoin.rewrite import Atom, Plan, Subatom, binary_to_free_join, compile_sql, factor_lookups, validate


def oracle(atoms, output, data):
    domain = sorted({value for rows in data.values() for row in rows for value in row})
    variables = sorted({v for atom in atoms for v in atom.variables})
    result = set()
    for assignment in product(domain, repeat=len(variables)):
        env = dict(zip(variables, assignment))
        if all(tuple(env[v] for v in atom.variables) in set(data[atom.table]) for atom in atoms):
            result.add(tuple(env[v] for v in output))
    return result


class RewriteTests(unittest.TestCase):
    def execute(self, plan, data, **options):
        compiled = compile_sql(plan, **options)
        with duckdb.connect(config={'threads': 1}) as con:
            sources = {}
            for atom in plan.atoms:
                if atom.table in sources:
                    self.assertEqual(sources[atom.table], atom.columns)
                    continue
                sources[atom.table] = atom.columns
                fields = ','.join('"' + c + '" BIGINT' for c in atom.columns)
                con.execute(f'CREATE TABLE "{atom.table}"({fields})')
                if data[atom.table]:
                    marks = ','.join('?' for _ in atom.columns)
                    con.executemany(f'INSERT INTO "{atom.table}" VALUES ({marks})', data[atom.table])
            for statement in compiled.statements:
                rows = con.execute(statement).fetchall()
                if statement.startswith('SELECT'):
                    count = rows[0][0]
            rows = con.execute(compiled.relation_query()).fetchall()
            self.assertEqual(len(rows), len(set(rows)))
            self.assertEqual(count, len(rows))
            self.assertEqual(con.execute("SELECT current_setting('disabled_optimizers')").fetchone()[0], '')
            self.assertEqual(len(con.execute('SHOW TABLES').fetchall()), len(sources))
        return set(rows), compiled

    def test_conditional_prefix_keeps_earlier_key(self):
        atoms = (Atom('r', 'R', ('x', 'y'), ('c0', 'c1')),
                 Atom('s', 'S', ('y', 'z'), ('c0', 'c1')),
                 Atom('t', 'T', ('x', 'z'), ('c0', 'c1')))
        plan = Plan(atoms, ((Subatom('r', ('x', 'y')), Subatom('s', ('y',)), Subatom('t', ('x',))),
                            (Subatom('s', ('z',)), Subatom('t', ('z',)))), ('x', 'y', 'z'))
        # z=9 exists in T, but under x=2, so (1,3,9) is not an answer.
        data = {'R': [(1, 3), (2, 4)], 'S': [(3, 9), (4, 8)], 'T': [(1, 8), (2, 9)]}
        for policy in ('inline', 'all'):
            actual, _ = self.execute(plan, data, materialization=policy)
            self.assertEqual(actual, oracle(atoms, plan.output, data))
            self.assertEqual(actual, set())

    def test_prefix_projection_does_not_multiply_hidden_witnesses(self):
        atoms = (Atom('r', 'R', ('x', 'a'), ('c0', 'c1')),
                 Atom('s', 'S', ('x', 'b'), ('c0', 'c1')))
        plan = binary_to_free_join(atoms, ('x', 'a', 'b'))
        data = {'R': [(1, 2), (1, 2)], 'S': [(1, 3), (1, 4), (1, 4), (1, 5)]}
        actual, _ = self.execute(plan, data)
        self.assertEqual(actual, {(1, 2, 3), (1, 2, 4), (1, 2, 5)})

    def test_clover_factoring_prunes_before_payload_fanout(self):
        atoms = tuple(Atom(name, name, ('x', var), ('c0', 'c1'))
                      for name, var in [('R', 'a'), ('S', 'b'), ('T', 'c')])
        binary = binary_to_free_join(atoms, ('x', 'a', 'b', 'c'))
        factored = factor_lookups(binary)
        self.assertEqual(factored.nodes[0], (*binary.nodes[0], Subatom('T', ('x',))))
        data = {'R': [(0, 0)] + [(2, i) for i in range(12)],
                'S': [(0, 0)] + [(2, i) for i in range(12)], 'T': [(0, 0)]}
        rows, compiled = self.execute(factored, data, materialization='all')
        self.assertEqual(rows, {(0, 0, 0, 0)})
        with duckdb.connect() as con:
            for name, values in data.items():
                con.execute(f'CREATE TABLE "{name}"(c0 BIGINT,c1 BIGINT)')
                con.executemany(f'INSERT INTO "{name}" VALUES (?,?)', values)
            first = con.execute(compiled.relation_query(0)).fetchall()
            self.assertEqual(first, [(0, 0)])

    def test_factoring_stops_at_blocked_probe(self):
        atoms = (Atom('r', 'R', ('x', 'a'), ('c0', 'c1')),
                 Atom('s', 'S', ('x', 'b'), ('c0', 'c1')),
                 Atom('t', 'T', ('b', 'c'), ('c0', 'c1')),
                 Atom('u', 'U', ('x', 'd'), ('c0', 'c1')))
        plan = binary_to_free_join(atoms, ('x', 'a', 'b', 'c', 'd'))
        # T(b) cannot cross S(b), so U(x) cannot skip ahead of T(b).
        manual = Plan(atoms, ((Subatom('r', ('x', 'a')), Subatom('s', ('x',))),
                              (Subatom('s', ('b',)), Subatom('t', ('b',)), Subatom('u', ('x',))),
                              (Subatom('t', ('c',)),), (Subatom('u', ('d',)),)), plan.output)
        self.assertEqual(factor_lookups(manual), manual)

    def test_equal_schemas_keep_different_producers_separate(self):
        atoms = (Atom('r', 'R', ('x', 'y'), ('c0', 'c1')),
                 Atom('s', 'S', ('x', 'y'), ('c0', 'c1')))
        plan = binary_to_free_join(atoms, ('x', 'y'))
        rows, compiled = self.execute(plan, {'R': [(1, 2)], 'S': [(1, 3)]})
        self.assertEqual(rows, set())
        self.assertEqual(len({p['producer'] for p in compiled.manifest['prefixes']}), 2)

    def test_permuted_columns_are_different_producers(self):
        atoms = (Atom('r', 'R', ('x', 'y'), ('c0', 'c1')),
                 Atom('s', 'R', ('x', 'y'), ('c1', 'c0')))
        plan = binary_to_free_join(atoms, ('x', 'y'))
        compiled = compile_sql(plan)
        self.assertEqual(len({p['producer'] for p in compiled.manifest['prefixes']}), 2)
        with duckdb.connect() as con:
            con.execute('CREATE TABLE R AS SELECT 1 AS c0,2 AS c1')
            self.assertEqual(con.execute(compiled.statements[1]).fetchone()[0], 0)

    def test_empty_relation_and_empty_prefix(self):
        atoms = (Atom('r', 'R', ('x',), ('c0',)), Atom('s', 'S', ('y',), ('c0',)))
        plan = binary_to_free_join(atoms, ('x', 'y'))
        for right in ([], [(2,), (3,), (3,)]):
            actual, _ = self.execute(plan, {'R': [(1,)], 'S': right})
            self.assertEqual(actual, {(1, value[0]) for value in right})

    def test_invalid_subatoms_and_covers_rejected(self):
        atoms = (Atom('r', 'R', ('x', 'y'), ('c0', 'c1')),
                 Atom('s', 'S', ('y', 'z'), ('c0', 'c1')))
        invalid = [
            ((Subatom('r', ('x', 'y')), Subatom('s', ('y', 'z'))),),  # no cover
            ((Subatom('r', ('x', 'y')), Subatom('r', ('x',))),),  # same occurrence
            ((Subatom('r', ('x',)),), (Subatom('r', ('x', 'y')), Subatom('s', ('y',))),
             (Subatom('s', ('z',)),)),  # repeated x in an atom partition
        ]
        for nodes in invalid:
            with self.subTest(nodes=nodes), self.assertRaises(ValueError):
                validate(Plan(atoms, nodes, ('x', 'y', 'z')))

    def test_case_only_variables_are_rejected_for_duckdb(self):
        atom = Atom('r', 'R', ('x', 'X'), ('c0', 'c1'))
        with self.assertRaisesRegex(ValueError, 'case'):
            validate(Plan((atom,), ((Subatom('r', ('x', 'X')),),), ('x', 'X')))

    def test_self_loops_duplicate_edges_and_prefix_sharing(self):
        plan = compile_datalog('q(a,b,c,d,e) :- R(a,b), R(b,c), R(c,d), R(d,e), R(e,a), R(a,c), R(b,d)').plan
        data = {'R': [(0, 0), (0, 1), (1, 0), (1, 1), (0, 1), (1, 8)]}
        expected = oracle(plan.atoms, plan.output, data)
        for share in (True, False):
            for policy in ('inline', 'all'):
                actual, _ = self.execute(plan, data, share_prefixes=share, materialization=policy)
                self.assertEqual(actual, expected)


class DatalogGeneratorTests(unittest.TestCase):
    def compile(self, source):
        with contextlib.redirect_stderr(io.StringIO()):
            return compile_datalog(source)

    def test_given_body_order_and_head_order_are_preserved(self):
        compiled = self.compile('q(z,x,y) :- Z(x,y), A(y,z), Z(z,x).')
        self.assertEqual([atom.name for atom in compiled.plan.atoms], ['Z1', 'A', 'Z2'])
        self.assertEqual(compiled.plan.output, ('z', 'x', 'y'))
        self.assertEqual([atom.variables for atom in compiled.plan.atoms], [('x', 'y'), ('y', 'z'), ('z', 'x')])

    def test_more_than_nine_self_joins_keep_numeric_occurrence_order(self):
        compiled = self.compile('q(x) :- ' + ', '.join(['R(x)'] * 12))
        self.assertEqual([atom.name for atom in compiled.plan.atoms], [f'R{i}' for i in range(1, 13)])

    def test_multiline_comments_and_body_only_input(self):
        query = '''# input query
q(x,y,z) :- R(x,y), // first atom
            R(y,z), -- second atom
            R(z,x).
'''
        self.assertEqual(self.compile(query).sql, self.compile('R(x,y), R(y,z), R(z,x)').sql)

    def test_unsupported_or_ambiguous_queries_are_rejected(self):
        invalid = ('', 'q(x) :- R(x,y)', 'q(x) :- R(x), not S(x)',
                   'q(x) :- R(x), x > 0', 'q(x) :- R(x,1)', 'q(x) :- R(x,_)',
                   'q(x) :- R(x,x)', ':- R(x)', 'q(x) :- R(x). q(x) :- S(x).',
                   'q(x) :- R(x), R(x), R1(x)', 'q(x) :- R(x), r(x)',
                   'q(x,X) :- R(x,X)')
        for source in invalid:
            with self.subTest(source=source), self.assertRaises(ValueError):
                self.compile(source)

    def test_stdin_stdout_entry_and_existing_run_sql(self):
        root = Path(__file__).resolve().parents[2]
        source = 'q(x,y,z) :- R(x,y), R(y,z), R(z,x).'
        edges = [(0, 0), (0, 1), (1, 0), (1, 1), (0, 1), (1, 2)]
        compiled = self.compile(source)
        expected = len(oracle(compiled.plan.atoms, compiled.plan.output, {'R': edges}))
        command = [sys.executable, str(root / 'main.py'), '--planner', 'freejoin']
        with tempfile.TemporaryDirectory() as directory:
            run = subprocess.run(command,
                                 input=source, text=True, capture_output=True,
                                 cwd=directory, check=True)
            self.assertEqual(run.stdout, compiled.sql)
            self.assertEqual(list(Path(directory).iterdir()), [])
            plan = Path(directory) / 'plan.sql'
            plan.write_text(run.stdout)
            (Path(directory) / 'amazon0601.csv').write_text(''.join(f'{x},{y}\n' for x, y in edges))
            env = {**os.environ, 'DATASET_DIR': directory}
            executed = subprocess.run([sys.executable, str(root / 'engine' / 'run_sql.py'), str(plan),
                                       '--dataset', 'amazon', '--timeout', '10'],
                                      text=True, capture_output=True, env=env, check=True)
            self.assertIn('STATUS: NORMAL', executed.stdout)
            match = re.search(r'count_star\(\)\s*\n-+\s*\n(\d+)\s*\n\(1 rows\)', executed.stdout)
            self.assertIsNotNone(match, executed.stdout)
            self.assertEqual(int(match[1]), expected)
            bad = subprocess.run(command,
                                 input='q(x) :- R(x,y)', text=True, capture_output=True,
                                 cwd=directory)
            self.assertEqual(bad.returncode, 2)
            self.assertEqual(bad.stdout, '')


if __name__ == '__main__':
    unittest.main()
