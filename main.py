"""Read query input, parse it, and run the selected SQL planner."""

import argparse
from functools import partial
from importlib import import_module
import json
import random
import sys

from query_parser import parse_aliased_query, parse_legacy_body, parse_query


def _ordered_sql(parser, options, compile_query):
    parser.parse_args(options)
    try:
        relations, output = parse_aliased_query(sys.stdin.read())
        sql = compile_query(relations, output)
    except ValueError as error:
        print(f"Error: {error}", file=sys.stderr)
        raise SystemExit(2) from None
    sys.stdout.write(sql)


def _freejoin(parser, options):
    from planners.freejoin.generator import compile_query

    parser.description = "Compile an ordered Datalog query with Free Join."
    _ordered_sql(parser, options, lambda relations, output: compile_query(relations, output).sql)


def _leftdeep_semijoin(parser, options):
    from planners.leftdeep_semijoin.generator import compile_query

    parser.description = "Compile an ordered Datalog query with left-deep semijoins."
    _ordered_sql(parser, options, compile_query)


def _binary_join(parser, options, *, planner_module):
    from planners.binary_joins.cli import add_arguments, write_plan

    parser.description = "Plan a Datalog query using supplied base degree norms."
    add_arguments(parser)
    args = parser.parse_args(options)
    source = sys.stdin.read()
    relations, output = parse_query(source, require_head=True, allow_repeated_terminator=True)
    statistics = json.loads(args.statistics.read_text())
    planner = import_module(planner_module)
    plan = planner.plan_parsed_query(relations, output, statistics, source=source)
    write_plan(plan, args.explain)


def _split(parser, options):
    from planners.split_plan.generator import add_arguments, write_plan

    parser.description = "Generate an interactive split plan."
    add_arguments(parser)
    args = parser.parse_args(options)
    write_plan(parse_legacy_body(input()), args.relation_tables)


def _random_plan(parser, options, *, mode):
    from planners.split_plan import random_generator

    random_generator.add_arguments(parser, mode)
    args = parser.parse_args(options)
    if args.query is not None and args.query_file is not None:
        parser.error("query and --query-file cannot be used together")
    source = random_generator.read_query(args)
    rng = random.Random(args.seed)
    if mode == "wcoj" and args.make_split_plan is not None:
        sql = random_generator.generate(source, args.make_split_plan, rng, mode,
                                        args.seed, args.relation_tables)
    else:
        relations = parse_legacy_body(source.partition("\n")[0])
        sql = random_generator.generate_parsed(relations, rng, mode,
                                               args.seed, args.relation_tables)
    sys.stdout.write(sql)


def _wcoj(parser, options):
    from planners.wcoj import optimizer

    parser.description = "Generate WCOJ and baseline SQL from Datalog."
    optimizer.add_arguments(parser)
    args = parser.parse_args(options)
    optimizer.validate_arguments(parser, args)
    source = input()
    print(source)
    optimizer.write_plan(optimizer.parse_CQ(source), args.wcoj_path, args.baseline_path)


def _pipeline_split(parser, options):
    from rewrites.pipeline_split import planner

    parser.description = planner.__doc__
    planner.add_arguments(parser)
    args = parser.parse_args(options)
    plan = json.loads(args.plan.read_text())
    sys.stdout.write(planner.render_plan(plan, splits=args.split, show_windows=args.list))


def _flowlog(parser, options):
    from datalog_to_sql import translate

    parser.description = translate.__doc__
    translate.add_arguments(parser)
    args = parser.parse_args(options)
    paths = translate.source_files(parser, args)
    programs = ((path, translate.parse_program(path.read_text())) for path in paths)
    translate.write_plans(args, programs)


PLANNERS = {
    "split": _split,
    "random-split": partial(_random_plan, mode="wcoj"),
    "random-binary": partial(_random_plan, mode="binary"),
    "freejoin": _freejoin,
    "leftdeep-semijoin": _leftdeep_semijoin,
    "binary": partial(_binary_join, planner_module="planners.binary_joins.binary_plan"),
    "semijoined-binary": partial(_binary_join, planner_module="planners.binary_joins.semijoined_binary_plan"),
    "wcoj": _wcoj,
    "pipeline-split": _pipeline_split,
    "flowlog": _flowlog,
}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Generate SQL with a selected planner. Each planner has its own options.",
        usage="%(prog)s --planner NAME [options]",
        add_help=False,
        allow_abbrev=False,
    )
    parser.add_argument("--planner", choices=PLANNERS, help="planner to run")
    parser.add_argument("-h", "--help", action="store_true", help="show planner or command help")
    args, options = parser.parse_known_args(argv)
    if args.planner is None:
        if args.help:
            parser.print_help()
            return
        parser.error("the following argument is required: --planner")

    planner_parser = argparse.ArgumentParser(prog=f"{parser.prog} --planner {args.planner}")
    if args.help:
        options.append("--help")
    PLANNERS[args.planner](planner_parser, options)


if __name__ == "__main__":
    main()
