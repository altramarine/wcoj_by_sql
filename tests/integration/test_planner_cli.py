"""Exercise the shared command through the same entry points users run."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import main as planner_cli
from planners.freejoin import generator as freejoin
from tests.fixtures.flowlog import INPUT


ROOT = Path(__file__).resolve().parents[2]
TRIANGLE = "q(x,y,z) :- R(x,y), R(y,z), R(z,x)\n"


class PlannerCliTests(unittest.TestCase):
    def run_command(self, *arguments, source=TRIANGLE, check=True):
        return subprocess.run(
            [sys.executable, *arguments],
            input=source, capture_output=True, text=True, check=check,
            cwd=ROOT, timeout=30,
        )

    def test_datalog_planners_match_their_individual_commands(self):
        cases = (
            ("freejoin", (), ("-m", "planners.freejoin"), TRIANGLE),
            ("leftdeep-semijoin", (), ("-m", "planners.leftdeep_semijoin"), TRIANGLE),
            ("split", (), ("-m", "planners.split_plan"), TRIANGLE + "R1 R2 R3\n"),
            ("random-split", ("--seed", "719"),
             ("-m", "planners.split_plan.random_generator", "--seed", "719"), TRIANGLE),
            ("random-binary", ("--seed", "719"),
             ("-m", "planners.split_plan.random_generator", "--mode", "binary", "--seed", "719"),
             TRIANGLE),
        )
        for name, options, individual, source in cases:
            with self.subTest(planner=name):
                unified = self.run_command("main.py", "--planner", name, *options, source=source)
                direct = self.run_command(*individual, source=source)
                self.assertIn("select count(*)", unified.stdout.lower())
                self.assertEqual(direct.stdout, unified.stdout)

    def test_main_matches_planners_module_dispatch(self):
        options = ("--planner", "freejoin")
        self.assertEqual(self.run_command("main.py", *options).stdout,
                         self.run_command("-m", "planners", *options).stdout)

    def test_main_parses_before_invoking_the_planner(self):
        source = "q(z,x,y) :- R(x,y), R(y,z), R(z,x)."
        with (
            patch("sys.stdin", StringIO(source)),
            redirect_stdout(StringIO()),
            redirect_stderr(StringIO()),
            patch.object(planner_cli, "parse_aliased_query", wraps=planner_cli.parse_aliased_query) as parse,
            patch.object(freejoin, "compile_query", wraps=freejoin.compile_query) as compile_query,
        ):
            planner_cli.main(["--planner", "freejoin"])

        parse.assert_called_once_with(source)
        compile_query.assert_called_once()
        relations, output = compile_query.call_args.args
        self.assertEqual(["R1", "R2", "R3"], [relation.name for relation in relations])
        self.assertEqual(("z", "x", "y"), output)

    def test_random_split_reuses_the_parsed_query_without_a_child_process(self):
        outputs = []
        with patch("planners.split_plan.random_generator.subprocess.Popen") as popen:
            for _ in range(2):
                output, diagnostics = StringIO(), StringIO()
                with (patch("sys.stdin", StringIO(TRIANGLE)),
                      redirect_stdout(output), redirect_stderr(diagnostics)):
                    planner_cli.main(["--planner", "random-split", "--seed", "719"])
                outputs.append((output.getvalue(), diagnostics.getvalue()))

        popen.assert_not_called()
        self.assertIn("SELECT COUNT(*)", outputs[0][0])
        self.assertEqual(outputs[0], outputs[1])

    def test_pipeline_split_takes_a_plan_path(self):
        options = ("rewrites/pipeline_split/examples/fivecycle3.json", "--split", "root")
        unified = self.run_command("-m", "planners", "--planner", "pipeline-split", *options)
        direct = self.run_command("-m", "rewrites.pipeline_split.planner", *options)
        self.assertIn("UNION ALL", unified.stdout)
        self.assertEqual(direct.stdout, unified.stdout)

    def test_wcoj_writes_both_plan_files(self):
        with TemporaryDirectory() as temporary:
            wcoj_path = Path(temporary) / "wcoj.sql"
            baseline_path = Path(temporary) / "baseline.sql"
            self.run_command("main.py", "--planner", "wcoj", str(wcoj_path), str(baseline_path))
            self.assertIn("CREATE VIEW R_1", wcoj_path.read_text())
            self.assertIn("SELECT COUNT(*)", baseline_path.read_text())

    def test_flowlog_compiles_parsed_files_from_main(self):
        with TemporaryDirectory() as temporary:
            directory = Path(temporary)
            source = directory / "plan.dl"
            source.write_text(INPUT + "\n.decl Result(x:int32,y:int32)\n"
                              "Result(x,y) :- Arc(x,y).\n.printsize Result\n")
            through_main = directory / "main" / "plan.sql"
            direct = directory / "direct" / "plan.sql"
            self.run_command("main.py", "--planner", "flowlog", str(source), str(through_main))
            self.run_command("-m", "datalog_to_sql", str(source), str(direct))
            self.assertEqual(through_main.read_bytes(), direct.read_bytes())
            self.assertEqual(through_main.with_suffix(".json").read_bytes(),
                             direct.with_suffix(".json").read_bytes())

    def test_help_reaches_the_selected_planner(self):
        for planner in ("binary", "semijoined-binary"):
            with self.subTest(planner=planner):
                process = self.run_command("main.py", "--planner", planner, "--help")
                self.assertIn("--statistics", process.stdout)
        process = self.run_command("main.py", "--planner", "flowlog", "--help")
        self.assertIn("--layout", process.stdout)

    def test_interactive_split_rejects_binary_mode(self):
        process = self.run_command("main.py", "--planner", "split", "--binary", check=False)
        self.assertEqual(2, process.returncode)
        self.assertEqual("", process.stdout)


if __name__ == "__main__":
    unittest.main()
