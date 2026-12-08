"""Read base norms, run an LpBound planner, and write its plan."""

import argparse
from collections.abc import Callable
import json
from pathlib import Path
import sys

from .sql import compile_plan


def add_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--statistics", required=True, type=Path,
                        help="Base L0,L1,...,Lp,Linf norms JSON")
    parser.add_argument("--explain", type=Path,
                        help="Write the selected tree, LP work score and cost trace")


def write_plan(result: dict, explain: Path | None = None) -> None:
    if explain:
        explain.write_text(json.dumps(result, indent=2) + "\n")
    sys.stdout.write(compile_plan(result["plan"], output_vars=tuple(result["output_vars"])))


def run(description: str, plan_query: Callable[[str, dict], dict]) -> None:
    parser = argparse.ArgumentParser(description=description)
    add_arguments(parser)
    args = parser.parse_args()

    statistics = json.loads(args.statistics.read_text())
    result = plan_query(sys.stdin.read(), statistics)
    write_plan(result, args.explain)
