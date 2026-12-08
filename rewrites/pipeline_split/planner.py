"""Generate SQL for connected adjacent windows of a supplied binary plan.

This experimental compiler accepts natural joins of non-NULL set relations.
It does not choose the original binary tree or use optimizer cardinalities.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable
from copy import deepcopy
import hashlib
import json
from pathlib import Path


def variables(node):
    op = node["op"]
    if op in ("atom", "ref"):
        return tuple(sorted(node["columns"]))
    children = (node["left"], node["right"]) if op == "join" else (
        node["pivot"], node["first"], node["second"]
    )
    return tuple(sorted({v for child in children for v in variables(child)}))


def provenance(node):
    if node["op"] in ("atom", "ref"):
        return (node["name"],)
    children = (node["left"], node["right"]) if node["op"] == "join" else (
        node["pivot"], node["first"], node["second"]
    )
    # Preserve repeated occurrences, including repeated membership constraints.
    return tuple(sorted(a for child in children for a in provenance(child)))


def identity(node):
    return hashlib.sha256(json.dumps(node, sort_keys=True).encode()).hexdigest()


def join_kind(left, right):
    lv, rv = set(variables(left)), set(variables(right))
    if not lv & rv:
        raise ValueError("Cartesian join: no common bound variable")
    return "SEMI" if rv <= lv else "INNER"


def _window_id(path):
    return ".".join(path) if path else "root"


def enumerate_windows(plan):
    """Visit every probe chain, including the probe chains of build subtrees.

    Nested ordinary joins inline into their parent pipeline. A split/UNION is
    a boundary: its producer is optimized before insertion, not traversed here.
    """
    result = []

    def visit(node, path, pipeline):
        if node["op"] != "join":
            return
        left, second = node["left"], node["right"]
        join_kind(left, second)  # Validate every original join as well.
        if left["op"] == "join":
            pivot, first = left["left"], left["right"]
            original_first = join_kind(pivot, first)
            entry = {
                "path": path, "id": _window_id(path), "pipeline": pipeline,
                "pivot": pivot, "first": first, "second": second,
                "pivot_vars": variables(pivot),
                "first_keys": tuple(sorted(set(variables(pivot)) & set(variables(first)))),
                "second_keys": tuple(sorted(set(variables(pivot)) & set(variables(second)))),
                "eligible": True, "reason": "two connected extension orders",
            }
            try:
                join_kind(pivot, second)
                join_kind({"op": "join", "left": pivot, "right": second}, first)
            except ValueError:
                entry.update(eligible=False, reason="alternative creates a Cartesian join")
            if entry["eligible"] and original_first == "SEMI":
                entry.update(eligible=False, reason="original first step is a 0/1 membership check; skip zero-degree-only pruning")
            result.append(entry)
        visit(left, path + ("left",), pipeline)
        visit(second, path + ("right",), _window_id(path + ("right",)))

    visit(plan, (), "main")
    return result


def rewrite(plan, selected_paths):
    """Insert complete two-case windows; reject overlapping operator windows.

    A nested selected window inside a pivot/build producer is allowed: it
    finishes and merges before its complete output is consumed by its parent.
    """
    selected = {tuple(path) for path in selected_paths}
    windows = {tuple(w["path"]): w for w in enumerate_windows(plan)}
    for path in selected:
        if path not in windows or not windows[path]["eligible"]:
            raise ValueError(f"Ineligible split window: {_window_id(path)}")
        if path + ("left",) in selected:
            raise ValueError("Selected windows overlap the same join operator")

    def go(node, path):
        if node["op"] != "join":
            return deepcopy(node)
        if path in selected:
            return {
                "op": "split", "window_id": _window_id(path),
                "pivot": go(node["left"]["left"], path + ("left", "left")),
                "first": go(node["left"]["right"], path + ("left", "right")),
                "second": go(node["right"], path + ("right",)),
            }
        return {**deepcopy(node), "left": go(node["left"], path + ("left",)),
                "right": go(node["right"], path + ("right",))}

    return go(plan, ())


def q(name):
    return '"' + str(name).replace('"', '""') + '"'


class Compiler:
    def __init__(self):
        self.ctes = []
        self.sources = {}
        self.routes = []

    def emit(self, label, query, materialized=False):
        name = f"p{len(self.ctes):03d}_{label}"
        self.ctes.append({"name": name, "query": query, "materialized": materialized})
        return name

    def materialize(self, name):
        for cte in self.ctes:
            if cte["name"] == name:
                cte["materialized"] = True
                return
        raise KeyError(name)

    def join(self, left_ref, left_vars, right_ref, right_vars, label):
        lv, rv = set(left_vars), set(right_vars)
        keys = sorted(lv & rv)
        if not keys:
            raise ValueError("Cartesian join in emitted branch")
        semi = rv <= lv
        output = tuple(sorted(lv | rv))
        columns = ", ".join(f'{"p" if v in lv else "s"}.{q(v)} AS {q(v)}' for v in output)
        predicates = " AND ".join(f"p.{q(v)} = s.{q(v)}" for v in keys)
        sql = f"SELECT {columns}\nFROM ({q(left_ref)} AS p {'SEMI JOIN' if semi else 'JOIN'} {q(right_ref)} AS s ON {predicates})"
        return self.emit(label, sql), output

    def compile(self, node):
        op = node["op"]
        vs = variables(node)
        if op == "atom":
            physical = tuple(sorted(node["columns"].values()))
            if len(set(physical)) != len(physical):
                raise ValueError("Atom column mapping must be injective")
            source_key = (node["table"], physical)
            if source_key not in self.sources:
                cols = ", ".join(q(c) for c in physical)
                self.sources[source_key] = self.emit("source", f"SELECT DISTINCT {cols} FROM {q(node['table'])}", True)
            columns = ", ".join(f"{q(node['columns'][v])} AS {q(v)}" for v in vs)
            return self.emit("atom_" + node["name"], f"SELECT {columns} FROM {q(self.sources[source_key])}"), vs
        if op == "join":
            left, lv = self.compile(node["left"])
            right, rv = self.compile(node["right"])
            return self.join(left, lv, right, rv, "join")
        if op != "split":
            raise ValueError(f"Unsupported operator: {op}")
        p, pv = self.compile(node["pivot"])
        s, sv = self.compile(node["first"])
        t, tv = self.compile(node["second"])
        sk, tk = tuple(sorted(set(pv) & set(sv))), tuple(sorted(set(pv) & set(tv)))
        if not sk or not tk:
            raise ValueError("Both split orders must join the original probe stream")
        # Reuse only each exact, complete unfiltered producer within this window.
        # Atom projections inline into the already materialized DISTINCT source.
        if node["first"]["op"] != "atom":
            self.materialize(s)
        if node["second"]["op"] != "atom":
            self.materialize(t)

        def internal_alias(base, occupied):
            # DuckDB identifiers are case-insensitive even when quoted.  Keep
            # payload names intact and move only generated bookkeeping names.
            used = {name.casefold() for name in occupied}
            alias, suffix = base, 1
            while alias.casefold() in used:
                alias = f"{base}_{suffix}"
                suffix += 1
            return alias

        def degree(ref, keys, label):
            cols = ", ".join(q(v) for v in keys)
            count_column = internal_alias("degree", keys)
            return (self.emit(label, f"SELECT {cols}, count(*) AS {count_column} FROM {q(ref)} GROUP BY {cols}", True),
                    count_column)

        ds, s_count = degree(s, sk, "degree_first")
        dt, t_count = degree(t, tk, "degree_second")
        first_degree = internal_alias("degree_first", pv)
        second_degree = internal_alias("degree_second", (*pv, first_degree))
        choice = internal_alias("choose_first", (*pv, first_degree, second_degree))
        pcols = ", ".join(f"p.{q(v)} AS {q(v)}" for v in pv)
        sp = " AND ".join(f"p.{q(v)} = s.{q(v)}" for v in sk)
        tp = " AND ".join(f"p.{q(v)} = t.{q(v)}" for v in tk)
        route = self.emit("route", f"SELECT {pcols},\n"
                          f" COALESCE(s.{s_count}, 0) AS {first_degree}, COALESCE(t.{t_count}, 0) AS {second_degree},\n"
                          f" COALESCE(s.{s_count}, 0) <= COALESCE(t.{t_count}, 0) AS {choice}\n"
                          f"FROM (({q(p)} AS p LEFT JOIN {q(ds)} AS s ON {sp}) LEFT JOIN {q(dt)} AS t ON {tp})", True)
        projected = ", ".join(q(v) for v in pv)
        ps = self.emit("first_pivot", f"SELECT {projected} FROM {q(route)} WHERE {choice}")
        pt = self.emit("second_pivot", f"SELECT {projected} FROM {q(route)} WHERE NOT {choice}")
        first_expansion, fv = self.join(ps, pv, s, sv, "first_expansion")
        first_branch, bv = self.join(first_expansion, fv, t, tv, "first_branch")
        alt_expansion, av = self.join(pt, pv, t, tv, "alternative_expansion")
        alt_branch, abv = self.join(alt_expansion, av, s, sv, "alternative_branch")
        assert bv == abv == vs
        columns = ", ".join(q(v) for v in vs)
        output = self.emit("merged", f"SELECT {columns} FROM {q(first_branch)}\nUNION ALL\nSELECT {columns} FROM {q(alt_branch)}")
        self.routes.append({
            "window_id": node["window_id"], "route": route, "output": output,
            "first_branch": first_branch, "alternative_branch": alt_branch,
            "first_expansion": first_expansion, "alternative_expansion": alt_expansion,
            "pivot_vars": pv, "output_vars": vs, "first_keys": sk, "second_keys": tk,
            "first_degree_column": first_degree, "second_degree_column": second_degree,
            "choice_column": choice, "choose_column": choice,
            "provenance": provenance(node), "producer_identity": identity(node),
        })
        return output, vs

    def sql(self, plan, count=True, select_cte=None):
        root, vs = self.compile(plan)
        target = select_cte or root
        if target not in {c["name"] for c in self.ctes}:
            raise ValueError("Unknown CTE inspection target")
        body = ",\n".join(f"{q(c['name'])} AS {'MATERIALIZED' if c['materialized'] else 'NOT MATERIALIZED'} (\n{c['query']}\n)" for c in self.ctes)
        selection = "count(*) AS result_count" if count else "*"
        return ("-- Natural joins over non-NULL set inputs; complete payload and route provenance retained.\n"
                "SET disabled_optimizers = 'join_order,build_side_probe_side';\n"
                f"WITH\n{body}\nSELECT {selection} FROM {q(target)};\n"
                "SET disabled_optimizers = '';\n")


def compile_bundle(plan, count=True, select_cte=None):
    compiler = Compiler()
    sql = compiler.sql(plan, count, select_cte)
    return sql, {"routes": compiler.routes, "output_vars": variables(plan),
                 "provenance": provenance(plan), "producer_identity": identity(plan),
                 "ctes": [{"name": c["name"], "materialized": c["materialized"]} for c in compiler.ctes]}


def compile_sql(plan, count=True, select_cte=None):
    return compile_bundle(plan, count, select_cte)[0]


def add_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("plan", type=Path)
    parser.add_argument("--split", action="append", default=[], help="Window path from --list, e.g. root or left.left")
    parser.add_argument("--list", action="store_true", help="List eligible and rejected pipeline windows")


def render_plan(plan: dict, *, splits: Iterable[str] = (), show_windows: bool = False) -> str:
    """Return the selected pipeline rewrite's SQL or the window list as JSON."""
    if show_windows:
        return json.dumps(enumerate_windows(plan), indent=2) + "\n"
    paths = {() if path == "root" else tuple(path.split(".")) for path in splits}
    return compile_sql(rewrite(plan, paths))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_arguments(parser)
    args = parser.parse_args()
    plan = json.loads(args.plan.read_text())
    print(render_plan(plan, splits=args.split, show_windows=args.list), end="")


if __name__ == "__main__":
    main()
