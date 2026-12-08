"""Public package boundaries and command output for the two LP planners."""
from collections import Counter
import contextlib
from copy import deepcopy
import importlib
import io
from itertools import permutations, product
import json
from pathlib import Path
import random
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest

from cardinality.lpbound import collect_statistics
from planners.binary_joins.context import SearchBudgetExceeded
from planners.binary_joins.sql import compile_plan
from query_parser import parse_query
from tests.fixtures.lpbound import leaves, norms, require_lpbound


ROOT = Path(__file__).resolve().parents[2]


def stable_result(result):
    """Planning time is the only intentionally nondeterministic result field."""
    result = deepcopy(result)
    result["search"].pop("seconds", None)
    return result


class PlanPackageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        require_lpbound()
        cls.binary = importlib.import_module("planners.binary_joins.binary_plan")
        cls.semijoined = importlib.import_module("planners.binary_joins.semijoined_binary_plan")
        # The independently restricted S/T keys make a projected future filter
        # useful, while all four variables must remain in the final output.
        cls.query = "q(a,b,x,y) :- A(a,b), S(a,x), T(b,y)"
        tables = {"A": list(product(range(10), repeat=2)),
                  "S": [(0, x) for x in range(100)],
                  "T": [(0, y) for y in range(100)]}
        with contextlib.redirect_stderr(io.StringIO()):
            cls.relations, cls.output = parse_query(cls.query, require_head=True)
            cls.atoms = [{"op": "atom", "id": index, "relation": relation.name,
                          "variables": relation.var_list}
                         for index, relation in enumerate(cls.relations)]
            cls.statistics = {"atoms": [
                {"id": atom["id"], "relation": atom["relation"],
                 "variables": atom["variables"],
                 "norms": norms(atom["variables"], tables[atom["relation"]])}
                for atom in cls.atoms
            ]}
            cls.options = {"max_states": 30000, "max_pair_checks": 20000000,
                           "max_lp_calls": 50000}
            cls.results = {
                "binary_plan": cls.binary.plan_query(
                    cls.query, cls.statistics, **cls.options),
                "semijoined_binary_plan": cls.semijoined.plan_query(
                    cls.query, cls.statistics, **cls.options),
                "parsed_binary": cls.binary.plan_parsed_query(
                    cls.relations, cls.output, cls.statistics, source=cls.query, **cls.options),
                "parsed_semijoined": cls.semijoined.plan_parsed_query(
                    cls.relations, cls.output, cls.statistics, source=cls.query, **cls.options),
            }

    def test_public_apis_preserve_complete_results_and_compilation(self):
        cases = ((self.binary, "binary_plan", "parsed_binary"),
                 (self.semijoined, "semijoined_binary_plan", "parsed_semijoined"))
        for module, key, parsed_key in cases:
            with self.subTest(module=module.__name__):
                result = self.results[key]
                parsed = self.results[parsed_key]
                self.assertEqual(stable_result(result), stable_result(parsed))
                self.assertEqual(module.parse_query(self.query),
                                 (self.atoms, self.output))
                self.assertIs(module.collect_statistics, collect_statistics)
                self.assertIs(module.SearchBudgetExceeded, SearchBudgetExceeded)
                self.assertEqual(
                    module.compile_plan(result["plan"], output_vars=self.output),
                    compile_plan(parsed["plan"], output_vars=self.output))
        self.assertTrue(hasattr(self.binary, "BinaryDP"))
        self.assertTrue(hasattr(self.semijoined, "IntegratedDP"))

    def test_binary_uses_every_original_atom_once_and_extra_mode_is_useful(self):
        binary = self.results["binary_plan"]
        semijoined = self.results["semijoined_binary_plan"]
        self.assertEqual(Counter(atom["id"] for atom in leaves(binary["plan"])),
                         Counter(atom["id"] for atom in self.atoms))

        def operators(node):
            yield node["op"]
            if node["op"] == "project":
                yield from operators(node["child"])
            elif node["op"] != "atom":
                yield from operators(node["left"])
                yield from operators(node["right"])

        self.assertLessEqual(set(operators(binary["plan"])), {"atom", "join"})
        self.assertEqual(binary["plan"], binary["binary_plan"])
        self.assertEqual(binary["search"]["algorithm"], "Exact binary subset DP")
        self.assertLess(semijoined["score"], binary["score"])
        self.assertTrue(set(operators(semijoined["plan"])) & {"semi", "project"})
        self.assertTrue(any(count > 1 for count in Counter(
            atom["id"] for atom in leaves(semijoined["plan"])).values()))
        self.assertFalse(binary["sharing"])
        self.assertFalse(semijoined["sharing"])

    def test_planner_commands_emit_the_same_sql_and_metadata(self):
        cases = (
            (("-m", "planners.binary_joins.binary_plan"), "binary_plan"),
            (("-m", "planners.binary_joins.semijoined_binary_plan"), "semijoined_binary_plan"),
            (("-m", "planners", "--planner", "binary"), "binary_plan"),
            (("-m", "planners", "--planner", "semijoined-binary"), "semijoined_binary_plan"),
            (("main.py", "--planner", "binary"), "binary_plan"),
            (("main.py", "--planner", "semijoined-binary"), "semijoined_binary_plan"),
        )
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            statistics = directory / "statistics.json"
            statistics.write_text(json.dumps(self.statistics))
            for index, (command, expected_key) in enumerate(cases):
                with self.subTest(command=command):
                    explanation = directory / f"plan-{index}.json"
                    process = subprocess.run(
                        [sys.executable, *command, "--statistics", str(statistics),
                         "--explain", str(explanation)],
                        input=self.query, capture_output=True, text=True,
                        cwd=ROOT, timeout=60)
                    self.assertEqual(process.returncode, 0, process.stderr)
                    actual = json.loads(explanation.read_text())
                    expected = self.results[expected_key]
                    self.assertEqual(stable_result(actual), stable_result(expected))
                    self.assertEqual(process.stdout, compile_plan(
                        expected["plan"], output_vars=self.output))


class PlannerImportTests(unittest.TestCase):
    def test_random_generator_preserves_fixed_seed_output(self):
        from planners.binary_joins.binary_plan.random import binary_gen
        from planners.split_plan.random_generator import generate

        relations = [SimpleNamespace(name=name, var_list=list(variables))
                     for name, variables in (("R1", "ab"), ("R2", "bc"),
                                             ("R3", "ca"))]
        expected = ("SELECT COUNT(*) FROM ((R2 t2 JOIN R1 t1 ON t2.b = t1.b) "
                    "JOIN R3 t3 ON t2.c = t3.c AND t1.a = t3.a);")
        self.assertEqual(binary_gen(relations, random.Random(719)), expected)
        generated = generate("q(a,b,c) :- R(a,b), R(b,c), R(c,a)", None,
                             random.Random(719), "binary", 719)
        self.assertTrue(generated.endswith(expected + "\n"), generated)

    def test_packages_import_in_every_order_without_a_cycle(self):
        for order in permutations(("planners.binary_joins.binary_plan",
                                   "planners.binary_joins.semijoined_binary_plan",
                                   "planners.binary_joins.planner")):
            with self.subTest(order=order):
                script = (
                    "import importlib\n"
                    f"for name in {order!r}:\n"
                    "    importlib.import_module(name)\n"
                    "from planners.binary_joins.binary_plan import BinaryDP, SearchBudgetExceeded as binary_error\n"
                    "from planners.binary_joins.semijoined_binary_plan import IntegratedDP, SearchBudgetExceeded as semi_error\n"
                    "from planners.binary_joins.context import SearchBudgetExceeded as shared_error\n"
                    "from planners.binary_joins.binary_plan.dp import BinaryDP as CoreBinaryDP\n"
                    "from planners.binary_joins.semijoined_binary_plan.dp import IntegratedDP as CoreIntegratedDP\n"
                    "assert BinaryDP is CoreBinaryDP and IntegratedDP is CoreIntegratedDP\n"
                    "assert binary_error is semi_error is shared_error\n"
                )
                process = subprocess.run([sys.executable, "-c", script],
                                         capture_output=True, text=True,
                                         cwd=ROOT, timeout=60)
                self.assertEqual(process.returncode, 0, process.stderr)

    def test_random_generator_keeps_its_lightweight_imports(self):
        script = (
            "import random\n"
            "import sys\n"
            "from planners.binary_joins.binary_plan.random import binary_gen\n"
            "from planners.split_plan.random_generator import generate\n"
            "sql = generate('q(a,b,c) :- R(a,b), R(b,c), R(c,a)', None,\n"
            "               random.Random(719), 'binary', 719)\n"
            "assert callable(binary_gen) and 'SELECT COUNT(*)' in sql\n"
            "assert not any(name == prefix or name.startswith(prefix + '.')\n"
            "               for name in sys.modules\n"
            "               for prefix in ('planners.binary_joins.planner',\n"
            "                              'planners.binary_joins.binary_plan.dp',\n"
            "                              'planners.binary_joins.semijoined_binary_plan', 'cardinality.lpbound',\n"
            "                              'duckdb', 'ortools', 'lpbound'))\n"
        )
        process = subprocess.run([sys.executable, "-c", script],
                                 capture_output=True, text=True,
                                 cwd=ROOT, timeout=60)
        self.assertEqual(process.returncode, 0, process.stderr)

    def test_cardinality_estimator_imports_without_planners(self):
        script = (
            "import sys\n"
            "from cardinality.lpbound import LpBoundEstimator\n"
            "from query_parser import Relation\n"
            "relations = [Relation('R', ['a'])]\n"
            "statistics = {'atoms': [{'id': 0, 'norms': {'a': [1] * 7}}]}\n"
            "estimator = LpBoundEstimator(relations, statistics)\n"
            "assert estimator.lp_calls == 0\n"
            "assert not any(name == 'planners' or name.startswith('planners.') for name in sys.modules)\n"
        )
        process = subprocess.run([sys.executable, "-c", script],
                                 capture_output=True, text=True,
                                 cwd=ROOT, timeout=60)
        self.assertEqual(process.returncode, 0, process.stderr)


if __name__ == "__main__":
    unittest.main()
