"""Read Datalog and base degree norms, then emit a pure binary join plan."""
import argparse
import json
from pathlib import Path
import sys

from . import compile_plan, plan_query


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--statistics', required=True, type=Path,
                        help='Base L0,L1,...,Lp,Linf norms JSON')
    parser.add_argument('--explain', type=Path,
                        help='Write the selected tree, LP work score and cost trace')
    args = parser.parse_args()
    result = plan_query(sys.stdin.read(), json.loads(args.statistics.read_text()))
    if args.explain:
        args.explain.write_text(json.dumps(result, indent=2) + '\n')
    sys.stdout.write(compile_plan(result['plan'], output_vars=tuple(result['output_vars'])))


if __name__ == '__main__':
    main()
