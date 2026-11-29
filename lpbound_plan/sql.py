"""Compile independent occurrences of a set-valued join/semijoin plan to SQL.

Every visit emits a fresh NOT MATERIALIZED CTE, including visits to identical
atoms or helper trees. There is no producer cache, shared input CTE, or explicit
materialized relation. Sharing the physical input table does not share a plan
occurrence. Inputs must have non-NULL columns named col0, col1, and so on.
"""

from __future__ import annotations

from collections.abc import Mapping


def _quote(value: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("SQL identifiers must be nonempty strings")
    return '"' + value.replace('"', '""') + '"'


def _variable_list(values, context: str, *, allow_empty=False) -> tuple[str, ...]:
    if not isinstance(values, (list, tuple)):
        raise ValueError(f"{context} must be a list or tuple of variable names")
    result = tuple(values)
    if (not allow_empty and not result) or any(not isinstance(v, str) or not v for v in result):
        raise ValueError(f"{context} must contain nonempty variable names")
    if len({v.casefold() for v in result}) != len(result):
        raise ValueError(f"{context} has duplicate or case-colliding variables")
    return result


class _Compiler:
    def __init__(self, table_names):
        if table_names is not None and not isinstance(table_names, Mapping):
            raise ValueError("table_names must map relation names to physical table names")
        self.table_names = table_names
        self.ctes = []

    def emit(self, label, query):
        name = f"lp{len(self.ctes):04d}_{label}"
        self.ctes.append((name, query))
        return name

    def compile(self, node):
        if not isinstance(node, dict):
            raise ValueError("A plan node must be a dictionary")
        op = node.get("op")
        if op == "atom":
            relation = node.get("relation")
            if not isinstance(relation, str) or not relation:
                raise ValueError("An atom must name its logical relation")
            if not isinstance(node.get("id"), int) or isinstance(node["id"], bool):
                raise ValueError("An atom must have an integer occurrence id")
            vs = _variable_list(node.get("variables"), "Atom variables")
            if self.table_names is None:
                table = "R"
            elif relation not in self.table_names:
                raise ValueError(f"No physical table mapping for relation {relation!r}")
            else:
                table = self.table_names[relation]
            columns = ", ".join(f'{_quote("col" + str(i))} AS {_quote(v)}' for i, v in enumerate(vs))
            return self.emit("atom", f"SELECT DISTINCT {columns} FROM {_quote(table)}"), vs
        if op == "project":
            child, child_vars = self.compile(node["child"])
            vs = _variable_list(node.get("variables"), "Projection variables")
            if not set(vs) <= set(child_vars):
                raise ValueError("Projection variables must exist in the child payload")
            columns = ", ".join(_quote(v) for v in vs)
            return self.emit("project", f"SELECT DISTINCT {columns} FROM {_quote(child)}"), vs
        if op not in ("join", "semi"):
            raise ValueError(f"Unsupported plan operator: {op!r}")
        left, left_vars = self.compile(node["left"])
        right, right_vars = self.compile(node["right"])
        common = set(left_vars) & set(right_vars)
        if op == "semi":
            keys = _variable_list(node.get("keys"), "Semijoin keys")
            if not set(keys) <= common:
                raise ValueError("Every semijoin key must exist on both inputs")
            semi = True
        else:
            keys = tuple(v for v in left_vars if v in common)
            if not keys:
                raise ValueError("Cartesian joins are not allowed: no shared variable")
            semi = set(right_vars) <= set(left_vars)
        if not keys:
            raise ValueError("Every join or semijoin requires a nonempty equality key")
        output = left_vars if semi else (*left_vars, *(v for v in right_vars if v not in common))
        _variable_list(output, "Join output variables")
        columns = ", ".join(f'{"p" if v in left_vars else "s"}.{_quote(v)} AS {_quote(v)}' for v in output)
        predicates = " AND ".join(f"p.{_quote(v)} = s.{_quote(v)}" for v in keys)
        query = (f"SELECT {columns}\nFROM ({_quote(left)} AS p "
                 f"{'SEMI JOIN' if semi else 'JOIN'} {_quote(right)} AS s ON {predicates})")
        return self.emit("semi" if semi else "join", query), output


def compile_plan(plan: dict, *, count=True, output_vars: tuple | None = None,
                 table_names: dict[str, str] | None = None) -> str:
    """Return SQL for a supplied tree; never execute or share plan occurrences.

    ``table_names=None`` maps every atom occurrence to the graph table ``R``.
    An explicit mapping must cover every logical relation encountered. Atom
    variable positions map to the corresponding zero-based physical ``colN``.
    Natural joins check all shared variables; an already-bound right payload
    becomes a SEMI membership check. Explicit ``semi`` nodes check exactly their
    specified keys and retain only the complete left payload. ``project`` nodes
    enforce set semantics using DISTINCT at that explicit projection boundary.

    ``output_vars`` only orders final columns and must contain exactly the root
    output variables. Use an explicit ``project`` node to change output schema
    while preserving set semantics, including when the result is counted.

    Both join_order and build_side_probe_side are disabled, preserving the
    supplied tree and its build/probe directions. The planner puts the smaller
    LpBound upper bound on the right of ordinary joins; the compiler does not
    consult actual intermediate cardinalities or optimizer estimates.
    """
    compiler = _Compiler(table_names)
    root, variables = compiler.compile(plan)
    selected = variables if output_vars is None else _variable_list(output_vars, "Output variables")
    if set(selected) != set(variables):
        raise ValueError("output_vars only orders the root payload; use an explicit project node to change its schema")
    clauses = ",\n".join(f"{_quote(name)} AS NOT MATERIALIZED (\n{query}\n)" for name, query in compiler.ctes)
    if count:
        selection = "count(*) AS result_count"
    else:
        selection = ", ".join(_quote(v) for v in selected)
    return ("-- Every relation and helper occurrence is independent; no cached or shared producers.\n"
            "-- Non-NULL set inputs; physical atom columns are col0, col1, ... .\n"
            "SET disabled_optimizers = 'join_order,build_side_probe_side';\n"
            f"WITH\n{clauses}\nSELECT {selection} FROM {_quote(root)};\n"
            "SET disabled_optimizers = '';\n")
