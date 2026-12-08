"""Generate finite Lp and L-infinity statistics for every atom column in a CQ.

The public API accepts input such as
``q(x, y, z) :- R(x, y), R(y, z), R(z, x)`` and uses DuckDB to compute the
statistics of every column of every relation occurrence.
"""

from __future__ import annotations

import argparse
import math
from pathlib import Path
from typing import Sequence

import duckdb

from engine.run_sql import DATASETS

from .entropy_lp import LinearProgramResult, format_result, solve
from .statistics import LPStatistic, _number, _quote_identifier, compute_lp_statistics


def load_graph(
    con: duckdb.DuckDBPyConnection, dataset_path: str | Path, table: str = "R"
) -> None:
    """Load a two-column CSV using the SQL runner's input layout."""
    table_sql = _quote_identifier(table)
    con.execute(
        f"""
        CREATE TABLE {table_sql} AS
        SELECT col0, col1
        FROM read_csv(
            ?,
            names = ['col0', 'col1'],
            header = false
        )
        """,
        [str(dataset_path)],
    )


def inequalities_text(statistics: Sequence[LPStatistic]) -> str:
    return "\n".join(statistic.inequality for statistic in statistics)


def solve_lp_bound(
    query_file: str | Path,
    statistics: Sequence[LPStatistic],
    lp_file: str | Path,
    h_empty: float = 0.0,
) -> LinearProgramResult:
    """Solve a query using the explicitly provided LP template."""
    query_path = Path(query_file)
    boundary_path = Path(lp_file)
    if not boundary_path.is_file():
        raise FileNotFoundError(
            f"LP boundary file not found for {query_path}: {boundary_path}"
        )
    return solve(
        {
            "input": boundary_path.read_text(),
            "parameters": {
                "lp_statistics": inequalities_text(statistics),
                "h_empty": h_empty,
            },
        }
    )


def format_lp_result(result: LinearProgramResult) -> str:
    output = format_result(result)
    if result.objective_value is not None:
        try:
            cardinality_bound = math.exp(result.objective_value)
        except OverflowError:
            cardinality_bound = math.inf
        output += f"\nexp(objective): {_number(cardinality_bound)}"
    return output


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dataset",
        "-d",
        default="skitters",
        choices=sorted(DATASETS),
    )
    parser.add_argument("--output", "-o", type=Path)
    parser.add_argument(
        "--max-p",
        type=int,
        default=5,
        help="generate L0 through this Lp, plus L-infinity (default: 5)",
    )
    parser.add_argument(
        "--query",
        "-q",
        type=Path,
        default=Path("queries/1.sql"),
        help="conjunctive-query file (default: queries/1.sql)",
    )
    parser.add_argument(
        "--lp",
        type=Path,
        required=True,
        help="LP template file",
    )
    args = parser.parse_args()

    con = duckdb.connect(config={"temp_directory": "", "max_memory": "32GB"})
    con.execute("SET THREADS=32")
    load_graph(con, DATASETS[args.dataset])
    query = args.query.read_text().strip()
    statistics = compute_lp_statistics(
        con,
        query=query,
        max_p=args.max_p,
    )
    result = solve_lp_bound(
        args.query,
        statistics,
        lp_file=args.lp,
        h_empty=0,
    )
    output = format_lp_result(result)
    if args.output:
        args.output.write_text(output + "\n")
    else:
        print(output)


if __name__ == "__main__":
    main()
