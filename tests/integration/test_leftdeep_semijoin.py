"""Positive-CQ folding regressions executed by the existing SQL runner."""
import contextlib
import io
from itertools import product
from pathlib import Path
import random
import re
import subprocess
import sys
import tempfile
import unittest

import duckdb

from planners.leftdeep_semijoin.generator import compile_datalog
from engine.run_sql import run_sql_file


def oracle(atoms, rows):
    variables = tuple(dict.fromkeys(var for atom in atoms for var in atom))
    domain = {value for row in rows for value in row}
    relations = {len(atom): {row[:len(atom)] for row in rows} for atom in atoms}
    result = set()
    for values in product(domain, repeat=len(variables)):
        binding = dict(zip(variables, values))
        if all(tuple(binding[var] for var in atom) in relations[len(atom)] for atom in atoms):
            result.add(values)
    return len(result)


class LeftDeepSemijoinTests(unittest.TestCase):
    def compile(self, source):
        with contextlib.redirect_stderr(io.StringIO()):
            return compile_datalog(source)

    def execute(self, query, rows, *, arity=2):
        sql = self.compile(query)
        with tempfile.TemporaryDirectory() as directory, duckdb.connect(config={'threads': 1}) as con:
            columns = ', '.join(f'col{i} BIGINT' for i in range(arity))
            con.execute(f'CREATE TABLE R({columns})')
            if rows:
                marks = ','.join('?' for _ in range(arity))
                con.executemany(f'INSERT INTO R VALUES ({marks})', rows)
            path = Path(directory) / 'plan.sql'
            path.write_text(sql)
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                run_sql_file(str(path), con, timeout=10)
            match = re.search(r'count_star\(\)\s*\n-+\s*\n(\d+)\s*\n\(1 rows\)', output.getvalue())
            self.assertIsNotNone(match, output.getvalue())
            self.assertEqual(con.execute("SELECT current_setting('disabled_optimizers')").fetchone()[0], '')
            self.assertEqual(con.execute('SHOW TABLES').fetchall(), [('R',)])
            return int(match[1])

    def test_late_chord_is_applied_before_next_extension(self):
        query = 'q(x,y,z,w) :- R(x,y), R(y,z), R(z,w), R(w,x), R(x,z)'
        sql = self.compile(query)
        positions = [sql.index(fragment) for fragment in (
            'R1(x,y) JOIN R2(y,z)', 'SEMI JOIN R5(x,z)', 'JOIN R3(z,w)', 'SEMI JOIN R4(w,x)')]
        self.assertEqual(positions, sorted(positions))
        self.assertIn('l."x" = r."x" AND l."z" = r."z"', sql)
        rows = [(0, 0), (0, 1), (1, 0), (1, 1), (1, 2)]
        atoms = [('x', 'y'), ('y', 'z'), ('z', 'w'), ('w', 'x'), ('x', 'z')]
        self.assertEqual(self.execute(query, rows), oracle(atoms, rows))

    def test_prepare_chooses_smallest_superset_then_folds_to_fixpoint(self):
        query = 'q(x,y,z) :- A(x), B(x,y,z), C(x,y), D(y,z)'
        sql = self.compile(query)
        self.assertIn('C(x,y) SEMI JOIN A(x)', sql)
        operators = re.findall(r'\n\s+(SEMI JOIN|CROSS JOIN|JOIN)\s+', sql)
        self.assertEqual(operators, ['SEMI JOIN'] * 3)
        self.assertNotIn(' CROSS JOIN ', sql)
        rows = [(0, 1, 0), (1, 0, 1), (1, 2, 0), (2, 1, 2), (0, 1, 0)]
        atoms = [('x',), ('x', 'y', 'z'), ('x', 'y'), ('y', 'z')]
        self.assertEqual(self.execute(query, rows, arity=3), oracle(atoms, rows))

    def test_superset_tie_uses_body_order_and_retains_target_position(self):
        query = 'q(x,y,z) :- F(x), Z(x,z), A(x,y), E(z,y)'
        sql = self.compile(query)
        self.assertIn('Z(x,z) SEMI JOIN F(x)', sql)
        self.assertLess(sql.index('JOIN A(x,y)'), sql.index('SEMI JOIN E(z,y)'))
        rows = [(0, 1), (1, 0), (1, 1), (2, 1)]
        atoms = [('x',), ('x', 'z'), ('x', 'y'), ('z', 'y')]
        self.assertEqual(self.execute(query, rows), oracle(atoms, rows))

    def test_equal_variable_sets_keep_column_mapping_and_set_semantics(self):
        query = 'q(y,x) :- R(x,y), R(y,x)'
        rows = [(1, 2), (2, 1), (1, 3), (1, 2)]
        self.assertEqual(self.execute(query, rows), 2)
        self.assertEqual(self.execute(query, []), 0)

    def test_single_atom_and_disconnected_cross_product(self):
        rows = [(0, 1), (0, 1), (1, 2)]
        self.assertEqual(self.execute('q(x,y) :- R(x,y)', rows), 2)
        query = 'q(x,y,z,w) :- R(x,y), R(z,w)'
        self.assertIn('CROSS JOIN', self.compile(query))
        self.assertEqual(self.execute(query, rows), 4)
        self.assertEqual(self.execute(query, []), 0)

    def test_cyclic_queries_match_independent_oracle_on_small_graphs(self):
        queries = [
            ('q(x,y,z) :- R(x,y), R(y,z), R(z,x)', [('x', 'y'), ('y', 'z'), ('z', 'x')]),
            ('q(x,y,z,w) :- R(x,y), R(y,z), R(z,w), R(w,x), R(x,z)',
             [('x', 'y'), ('y', 'z'), ('z', 'w'), ('w', 'x'), ('x', 'z')]),
            ('q(x,y,z,w) :- R(w,x), R(x,z), R(x,y), R(y,z), R(z,w)',
             [('w', 'x'), ('x', 'z'), ('x', 'y'), ('y', 'z'), ('z', 'w')]),
        ]
        rng = random.Random(42)
        fixtures = [[], [(0, 0)], [(0, 1), (1, 2), (2, 0)]]
        fixtures.extend([[(x, y) for x in range(3) for y in range(3) if rng.random() < .45]
                         for _ in range(4)])
        for query, atoms in queries:
            for rows in fixtures:
                with self.subTest(query=query, rows=rows):
                    self.assertEqual(self.execute(query, rows), oracle(atoms, rows))

    def test_cli_only_writes_sql_to_stdout(self):
        root = Path(__file__).resolve().parents[2]
        query = 'q(x,y,z) :- R(x,y), R(y,z), R(z,x)'
        command = [sys.executable, str(root / 'main.py'), '--planner', 'leftdeep-semijoin']
        with tempfile.TemporaryDirectory() as directory:
            run = subprocess.run(command,
                                 input=query, text=True, capture_output=True, cwd=directory, check=True)
            self.assertEqual(run.stdout, self.compile(query))
            self.assertEqual(list(Path(directory).iterdir()), [])
            bad = subprocess.run(command,
                                 input='q(x) :- R(x,y)', text=True, capture_output=True, cwd=directory)
            self.assertEqual(bad.returncode, 2)
            self.assertEqual(bad.stdout, '')


if __name__ == '__main__':
    unittest.main()
