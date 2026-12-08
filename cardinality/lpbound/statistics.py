"""Exact Lp degree statistics from base DuckDB relations."""
from __future__ import annotations

from dataclasses import dataclass
import math
import re
from typing import Mapping, Sequence

import duckdb

from query_parser import parse_query as parse_cq
from query_parser.legacy_statistics import parse_body


@dataclass(frozen=True)
class LPStatistic:
    relation: str
    atom_index: int
    column_index: int
    atom_variables: tuple[str, ...]
    conditioning_variables: tuple[str, ...]
    extension_variables: tuple[str, ...]
    p: int | float
    norm: float
    log_norm: float
    inequality: str


@dataclass(frozen=True)
class QueryAtom:
    relation: str
    variables: tuple[str, ...]


def _quote_identifier(identifier: str) -> str:
    if not re.fullmatch(r"[A-Za-z_]\w*", identifier):
        raise ValueError(f"invalid SQL identifier: {identifier!r}")
    return f'"{identifier}"'


def _entropy_name(variables: Sequence[str]) -> str:
    names = sorted(set(variables))
    if not names:
        return "{h_empty}"
    return "h_" + "".join(names)


def _number(value: float) -> str:
    return format(value, ".17g")


def _inequality(
    conditioning: Sequence[str],
    extension: Sequence[str],
    p: int | float,
    log_norm: float,
) -> str:
    h_u = _entropy_name(conditioning)
    if p == 0:
        return f"{h_u} <= {_number(log_norm)}"

    h_uv = _entropy_name([*conditioning, *extension])
    # (1/p)H(U) + H(V|U) = H(U,V) - (1 - 1/p)H(U).
    coefficient = 1.0 if math.isinf(p) else 1.0 - 1.0 / p
    if coefficient == 0:
        return f"{h_uv} <= {_number(log_norm)}"
    if coefficient == 1:
        return f"{h_uv} - {h_u} <= {_number(log_norm)}"
    return f"{h_uv} - {_number(coefficient)} {h_u} <= {_number(log_norm)}"


def parse_query(query: str) -> list[QueryAtom]:
    """Parse the body atoms for the legacy LP diagnostics API."""
    return [QueryAtom(atom.name, tuple(atom.var_list)) for atom in parse_body(query)]


def _degree_norms(
    con: duckdb.DuckDBPyConnection,
    table: str,
    arity: int,
    conditioning_column: int,
    p_values: Sequence[int | float],
) -> dict[int | float, tuple[float, float]]:
    """Return p -> (norm, log_norm) for one physical relation column."""
    table_sql = _quote_identifier(table)
    physical_columns = [f"col{index}" for index in range(arity)]
    distinct_columns = ", ".join(
        _quote_identifier(column) for column in physical_columns
    )
    conditioning_sql = _quote_identifier(physical_columns[conditioning_column])
    aggregate_columns = [
        "COUNT(*)::DOUBLE AS l0",
        "MAX(max_degree)::DOUBLE AS max_degree",
        *[
            f"SUM(POW(degree / max_degree, {p}))::DOUBLE AS scaled_{p}"
            for p in sorted(set(p_values))
            if p > 0 and not math.isinf(p)
        ],
    ]
    query = f"""
        WITH _lp_relation_set AS (
            SELECT DISTINCT {distinct_columns}
            FROM {table_sql}
        ),
        degrees AS (
            SELECT {conditioning_sql}, COUNT(*)::DOUBLE AS degree
            FROM _lp_relation_set
            GROUP BY {conditioning_sql}
        ),
        scaled AS (
            SELECT degree, MAX(degree) OVER () AS max_degree
            FROM degrees
        )
        SELECT {", ".join(aggregate_columns)}
        FROM scaled
    """
    row = con.execute(query).fetchone()
    if row is None or row[0] == 0:
        raise ValueError(f"relation {table!r} is empty")

    l0 = float(row[0])
    max_degree = float(row[1])
    positive_ps = [
        p for p in sorted(set(p_values)) if p > 0 and not math.isinf(p)
    ]
    scaled_sums = dict(zip(positive_ps, (float(value) for value in row[2:])))
    result = {0: (l0, math.log(l0))}
    for p in positive_ps:
        log_norm = math.log(max_degree) + math.log(scaled_sums[p]) / p
        result[p] = (math.exp(log_norm), log_norm)
    if math.inf in p_values:
        result[math.inf] = (max_degree, math.log(max_degree))
    return result


def compute_lp_statistics(
    con: duckdb.DuckDBPyConnection,
    query: str,
    table_names: Mapping[str, str] | None = None,
    max_p: int = 5,
    include_infinity: bool = True,
) -> list[LPStatistic]:
    """Compute Lp statistics for every column of every atom occurrence.

    Physical relation columns must be named ``col0``, ``col1``, etc.
    ``table_names`` optionally maps query relation names to DuckDB table names.
    Duplicate tuples are removed so the input is treated as a relation.
    """
    if not isinstance(max_p, int) or max_p < 0:
        raise ValueError("max_p must be a nonnegative integer")
    p_values: tuple[int | float, ...] = (
        *range(max_p + 1),
        *((math.inf,) if include_infinity else ()),
    )

    atoms = parse_query(query)
    table_names = table_names or {}
    statistics: list[LPStatistic] = []
    cache: dict[
        tuple[str, int, int, tuple[int | float, ...]],
        dict[int | float, tuple[float, float]],
    ] = {}

    for atom_index, atom in enumerate(atoms):
        physical_table = table_names.get(atom.relation, atom.relation)
        if len(atom.variables) < 2:
            raise ValueError(f"atom {atom.relation} must have at least two columns")
        for column_index, conditioning_variable in enumerate(atom.variables):
            cache_key = (
                physical_table,
                len(atom.variables),
                column_index,
                tuple(sorted(set(p_values))),
            )
            if cache_key not in cache:
                cache[cache_key] = _degree_norms(
                    con,
                    physical_table,
                    len(atom.variables),
                    column_index,
                    p_values,
                )
            extension_variables = tuple(
                variable
                for index, variable in enumerate(atom.variables)
                if index != column_index
            )
            for p in p_values:
                norm, log_norm = cache[cache_key][p]
                statistics.append(
                    LPStatistic(
                        relation=atom.relation,
                        atom_index=atom_index,
                        column_index=column_index,
                        atom_variables=atom.variables,
                        conditioning_variables=(conditioning_variable,),
                        extension_variables=extension_variables,
                        p=p,
                        norm=norm,
                        log_norm=log_norm,
                        inequality=_inequality(
                            (conditioning_variable,),
                            extension_variables,
                            p,
                            log_norm,
                        ),
                    )
                )

    return statistics


def _table_degree_norms(
    con: duckdb.DuckDBPyConnection, table: str, arity: int, max_p: int,
) -> list[list[float]]:
    table_sql = _quote_identifier(table)
    nulls = ' OR '.join(f'"col{index}" IS NULL' for index in range(arity))
    if con.execute(f'SELECT 1 FROM {table_sql} WHERE {nulls} LIMIT 1').fetchone():
        raise ValueError('NULL input is unsupported')
    if con.execute(f'SELECT 1 FROM {table_sql} LIMIT 1').fetchone() is None:
        return [[0.0] * (max_p + 2) for _ in range(arity)]
    if arity == 1:
        count = con.execute(
            f'SELECT COUNT(*) FROM (SELECT DISTINCT col0 FROM {table_sql})'
        ).fetchone()[0]
        return [[float(count), *(count ** (1 / p) for p in range(1, max_p + 1)), 1.0]]

    p_values = (*range(max_p + 1), math.inf)
    norms = [
        _degree_norms(con, table, arity, index, p_values)
        for index in range(arity)
    ]
    return [[column[p][0] for p in p_values] for column in norms]


def collect_statistics(
    con: duckdb.DuckDBPyConnection,
    source: str,
    table_names: Mapping[str, str] | None = None,
    max_p: int = 5,
) -> dict:
    """Collect exact base degree norms for each logical relation occurrence."""
    if not isinstance(max_p, int) or max_p < 1:
        raise ValueError('max_p must be a positive integer')
    atoms, _ = parse_cq(source, require_head=True, allow_repeated_terminator=True)
    table_names = table_names or {}
    cache = {}
    rows = []
    for atom_id, atom in enumerate(atoms):
        table = table_names.get(atom.name, atom.name)
        if not re.fullmatch(r'[A-Za-z_]\w*', table):
            raise ValueError('Expected a simple physical table identifier')
        arity = len(atom.var_list)
        key = table, arity
        if key not in cache:
            cache[key] = _table_degree_norms(con, table, arity, max_p)
        rows.append({
            'id': atom_id,
            'relation': atom.name,
            'variables': atom.var_list,
            'norms': dict(zip(atom.var_list, (column.copy() for column in cache[key]))),
        })
    return {
        'max_p': max_p,
        'atoms': rows,
        'source': 'Exact base relation degree norms; independent occurrence identities; '
                  'no EXPLAIN estimates or intermediate statistics',
    }
