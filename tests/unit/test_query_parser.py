from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import unittest

from query_parser import Relation, parse_query


class QueryParserTests(unittest.TestCase):
    def test_returns_original_predicates_and_head_order_without_output(self):
        diagnostics = StringIO()
        source = "q(z,x,y) :- Z(x,y), // self join\n A(y,z), Z(z,x)."
        with redirect_stdout(diagnostics), redirect_stderr(diagnostics):
            relations, output = parse_query(source)

        self.assertEqual(relations, [
            Relation("Z", ["x", "y"]),
            Relation("A", ["y", "z"]),
            Relation("Z", ["z", "x"]),
        ])
        self.assertNotEqual(relations[0], relations[2])
        self.assertEqual(("z", "x", "y"), output)
        self.assertEqual("", diagnostics.getvalue())

    def test_head_is_optional_unless_required_by_the_caller(self):
        relations, output = parse_query("R(x,y), S(y,z)")
        self.assertEqual(["R", "S"], [relation.name for relation in relations])
        self.assertEqual(("x", "y", "z"), output)
        with self.assertRaisesRegex(ValueError, "must contain"):
            parse_query("R(x,y), S(y,z)", require_head=True)
