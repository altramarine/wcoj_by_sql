"""Read a full Datalog CQ, plan from supplied base norms, emit SQL."""
import argparse
import json
from pathlib import Path
import sys

from . import compile_plan, plan_query


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--statistics',required=True,type=Path,help='Base L0,L1,...,Lp,Linf norms JSON')
    p.add_argument('--explain',type=Path,help='Write selected tree, LP work score and cost trace')
    p.add_argument('--binary-only',action='store_true',help='Disable additional projected semijoin helpers')
    args=p.parse_args()
    result=plan_query(sys.stdin.read(),json.loads(args.statistics.read_text()),allow_semijoins=not args.binary_only)
    if args.explain:args.explain.write_text(json.dumps(result,indent=2)+'\n')
    sys.stdout.write(compile_plan(result['plan'],output_vars=tuple(result['output_vars'])))


if __name__=='__main__':main()
