import argparse
from collections import deque
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from functools import total_ordering
from itertools import count
import json
import re
import sys
from typing import TextIO

from query_parser import Relation as QueryRelation
from query_parser import alias_relations, parse_legacy_body, relation_aliases


@total_ordering
class Relation(QueryRelation):
  """Split relations compare by alias, including after merging branches."""

  def __lt__(self, other: 'Relation') -> bool:
    return self.name < other.name

  def __eq__(self, other: object) -> bool:
    return isinstance(other, Relation) and self.name == other.name


def _prepare_relations(relations: list[QueryRelation], *, diagnostics: bool) -> list[Relation]:
  aliased = alias_relations(relations, relation_aliases(relations), diagnostics=diagnostics)
  return sorted(Relation(relation.name, relation.var_list) for relation in aliased)


def Parse(s: str, *, diagnostics=True) -> list[Relation]:
  return _prepare_relations(parse_legacy_body(s), diagnostics=diagnostics)


def table_name(rels: list[Relation]) -> str:
  parts = []
  for r in rels:
    parts.extend(r.name.split('__'))
  return '__'.join(sorted(set(parts)))


def merge(rels: list[Relation]) -> Relation:
  rels = sorted(rels)
  name = table_name(rels)
  seen: set[str] = set()
  var_list: list[str] = []
  for rel in rels:
    for v in rel.var_list:
      if v not in seen:
        var_list.append(v)
        seen.add(v)
  return Relation(name=name, var_list=var_list)


def GenViews(relations: list[Relation], base_table: str, relation_tables=None) -> str:
  lines = []
  for rel in relations:
    cols = ', '.join(f'col{j} AS {v}' for j, v in enumerate(rel.var_list))
    source = relation_tables[rel.name] if relation_tables is not None else base_table
    if not re.fullmatch(r'[A-Za-z_]\w*', source):
      raise ValueError(f'Invalid source table: {source}')
    lines.append(f'CREATE VIEW {rel.name} AS SELECT {cols} FROM {source};')
  lines.append('')
  return '\n'.join(lines)


def prepare_plan_input(
  relations: list[QueryRelation], relation_tables_path=None, *, diagnostics=True,
) -> tuple[list[Relation], str]:
  """Assign SQL aliases and render base views for parsed relations."""
  aliased = _prepare_relations(relations, diagnostics=diagnostics)
  relation_tables = None
  if relation_tables_path:
    with open(relation_tables_path) as mapping_file:
      relation_tables = json.load(mapping_file)
  views = GenViews(aliased, base_table='R', relation_tables=relation_tables)
  sql = views + "\nSET disabled_optimizers = 'join_order, build_side_probe_side';\n"
  return aliased, sql


def plan_input(source: str, relation_tables_path=None, *, diagnostics=True) -> tuple[list[Relation], str]:
  return prepare_plan_input(parse_legacy_body(source), relation_tables_path, diagnostics=diagnostics)


@dataclass
class TreeNode:
  id: int
  group: list[Relation]
  origin: dict[str, int] = field(default_factory=dict)  # relation.name -> node.id that produced it
  split_start: Relation | None = None
  split_candidates: list[Relation] = field(default_factory=list)
  children: list['TreeNode'] = field(default_factory=list)
  child_merged: list[Relation] = field(default_factory=list)
  acyclic: bool = False


def _read_split_choice() -> str:
  while True:
    raw = input().strip()
    # Strip the decoration from printed plans and skip child group lines.
    raw = re.sub(r'^(--\s*)(\|\s*)*', '', raw)
    if not re.match(r'\[\d+\]', raw):
      return raw


def ask_for_plan(
  group: list[Relation],
  origin: dict[str, int] | None = None,
  *,
  select_split: Callable[[list[Relation]], str] | None = None,
  diagnostics: bool = True,
) -> TreeNode:
  return _build_plan(group, origin or {}, count(), select_split, diagnostics)


def _build_plan(
  group: list[Relation],
  origin: dict[str, int],
  node_ids: Iterator[int],
  select_split: Callable[[list[Relation]], str] | None,
  diagnostics: bool,
  *,
  producer: str | None = None,
) -> TreeNode:
  node = TreeNode(id=next(node_ids), group=group, origin=dict(origin))
  if producer is not None:
    node.origin[producer] = node.id

  if len(group) <= 1 or gyo(group):
    node.acyclic = True
    return node

  rel_map = {r.name: r for r in group}
  if diagnostics:
    summary = ', '.join(f'{r.name}({", ".join(r.var_list)})' for r in group)
    print(f'-- [{node.id}] group: {summary}', file=sys.stderr)
    print(f'-- [{node.id}] enter split (e.g. "R1 R2 R3"): ', end='', file=sys.stderr)

  raw = _read_split_choice() if select_split is None else select_split(group)
  # normalize "R3 [R2, R1__R4]" -> "R3 R2 R1__R4"
  raw = re.sub(r'[\[\],]', ' ', raw)

  parts = raw.split()
  start_rel  = rel_map[parts[0]]
  split_rels = [rel_map[p] for p in parts[1:]]

  node.split_start      = start_rel
  node.split_candidates = split_rels

  if diagnostics:
    print(f'-- [{node.id}] start: {start_rel.name}  split: {" vs ".join(r.name for r in split_rels)}', file=sys.stderr)

  seen_branches: dict[tuple, tuple[TreeNode, Relation]] = {}  # branch key -> (child, merged)

  for s in split_rels:
    merged = merge([start_rel, s])
    remaining = [r for r in group if r is not start_rel and r is not s]

    changed = True
    while changed:
      changed = False
      still_out = []
      for r in remaining:
        if set(r.var_list).issubset(set(merged.var_list)):
          merged = merge([merged, r])
          changed = True
        else:
          still_out.append(r)
      remaining = still_out

    branch = sorted([merged] + remaining)
    if diagnostics:
      branch_summary = ', '.join(f'{r.name}({", ".join(r.var_list)})' for r in branch)
      print(f'-- [{node.id}] {start_rel.name} join w/ {s.name}: {branch_summary}', file=sys.stderr)

    branch_key = tuple(r.name for r in branch)
    if branch_key in seen_branches:
      if diagnostics:
        print(f'-- [{node.id}] branch identical to a previous split, reusing child', file=sys.stderr)
      child, merged = seen_branches[branch_key]
    else:
      child = _build_plan(branch, node.origin, node_ids, select_split, diagnostics, producer=merged.name)
      seen_branches[branch_key] = (child, merged)

    node.children.append(child)
    node.child_merged.append(merged)

  return node


def print_tree(root: TreeNode, *, output: TextIO | None = None) -> None:
  def _print(node: TreeNode, indent: int) -> None:
    prefix = '-- ' + '| ' * indent
    if node.split_start is None:
      return
    splits = ', '.join(r.name for r in node.split_candidates)
    print(f'{prefix}{node.split_start.name} [{splits}]', file=output)
    seen: set[int] = set()
    for child in node.children:
      if child.id in seen:
        continue
      seen.add(child.id)
      group_str = ', '.join(f'{r.name}({", ".join(r.var_list)})' for r in child.group)
      tag = ' [acyclic]' if child.acyclic else ''
      print(f'{prefix}[{child.id}] {group_str}{tag}', file=output)
      _print(child, indent + 1)
  _print(root, 0)


def gyo(group: list[Relation]) -> bool:
  """Return True if the group is acyclic (GYO reduction succeeds).
  R is an ear if its shared vars (vars appearing in other relations) are all
  covered by some single other relation S."""
  rels = list(group)
  changed = True
  while changed and len(rels) > 1:
    changed = False
    ears = []
    for r in rels:
      others = [o for o in rels if o is not r]
      all_other_vars = set(v for o in others for v in o.var_list)
      shared = set(r.var_list) & all_other_vars
      if not shared or any(shared.issubset(set(o.var_list)) for o in others):
        ears.append(r)
    if ears:
      rels = [r for r in rels if r is not ears[0]]
      changed = True
  return len(rels) <= 1

# def semi_join(a: Relation, b: Relation)->str:
#   s = f"SEMI JOIN {b.name} ON"
#   equi = []
#   for var in b.var_lists:
#     if var in a.var_list:
#       equi.append(f"{a.name}.{var} = {b.name}.{var}")
#   return (s + " AND ".join(equi)) if len(equi) != 0 else ""

def rel_table(node: TreeNode, rel: Relation) -> str:
  if '__' not in rel.name:
    return rel.name
  origin_id = node.origin[rel.name]
  return f"node{origin_id}_{rel.name}"

def sql_gen(node: TreeNode, leaf_queries: list[str]) -> str:
  node_name = f"node{node.id}_"
  R: Relation = node.split_start
  if R is None:
    return ""
  cmds = []
  # if '__' not in R.name:
  #   cols = ', '.join(f"{R.name}.{var} as {var}" for var in R.var_list)
  #   s = f"SELECT {cols} FROM {rel_table(node, R)}"
  #   for U in node.group:
  #     if U != R:
  #       s = s + ' ' + semi_join(R, U)

  #   cmds.append(f'CREATE TEMP TABLE {node_name}{R.name} AS' + s + ';')

  b = f"CREATE TEMP TABLE {node_name}best AS WITH"
  last_best = ""
  for idx, U in enumerate(node.split_candidates):
    s = f"SELECT {','.join(var for var in U.var_list if var in R.var_list)}, COUNT(*) as cnt FROM {rel_table(node, U)} GROUP BY {','.join(var for var in U.var_list if var in R.var_list)}"
    s = f"cnt_{U.name} as (" + s + "),"
    b = b + '\n  ' + s
    if last_best == "":
      equi = ' AND '.join(f"cnt_{U.name}.{var} = {rel_table(node, R)}.{var}" for var in U.var_list if var in R.var_list)
      s = (
        f"SELECT {", ".join(f"{rel_table(node, R)}.{var} as {var}"for var in R.var_list)}, {idx} as tag, cnt_{U.name}.cnt as cnt"
        + f" FROM {rel_table(node, R)}, cnt_{U.name}"
        + f" WHERE {equi}" if equi != "" else ""
      )
    else:
      equi = ' AND '.join(f"cnt_{U.name}.{var} = {last_best}.{var}" for var in U.var_list if var in R.var_list)
      s = (
        f"SELECT {", ".join(f"{last_best}.{var} as {var}"for var in R.var_list)}, "
        + f"CASE WHEN {last_best}.cnt < cnt_{U.name}.cnt THEN {last_best}.tag ELSE {idx} END as tag,"
        + f"CASE WHEN {last_best}.cnt < cnt_{U.name}.cnt THEN {last_best}.cnt ELSE cnt_{U.name}.cnt END as cnt"
        + f" FROM {last_best}, cnt_{U.name}"
        + f" WHERE {equi}" if equi != "" else ""
      )
    s = f"best_{U.name} as (" + s + "),"
    last_best = f"best_{U.name}"
    b = b + '\n  ' + s
  b = b.rstrip(',') + "\n" + f"SELECT {', '.join(R.var_list)}, tag FROM {last_best};"
  cmds.append(b)
  # table_name -> list of SELECT strings, for dedup when same child appears multiple times
  pending_tables: dict[str, list[str]] = {}

  for idx, child in enumerate(node.children):
    child_name = f"node{child.id}_"
    U = node.split_candidates[idx]
    select = []
    varmap = {}
    join_cond = " AND ".join(f"{node_name}best.{var} = {rel_table(node, U)}.{var}" for var in R.var_list if var in U.var_list)
    for var in node.child_merged[idx].var_list:
      if var in R.var_list:
        select.append(f"{node_name}best.{var} as {var}")
        varmap[var] = f"{node_name}best.{var}"
      else:
        select.append(f"{rel_table(node, U)}.{var} as {var}")
        varmap[var] = f"{rel_table(node, U)}.{var}"
    s = (
      f"SELECT {", ".join(select)} FROM"
      +f" {rel_table(node, U)} JOIN {node_name}best {f"ON {join_cond}" if join_cond != '' else ''}"
    )
    for V in node.group:
      if V != R and V != U:
        if set(V.var_list).issubset(set(node.child_merged[idx].var_list)):
          s = s + f" SEMI JOIN {rel_table(node, V)} ON {" AND ".join(f"{rel_table(node, V)}.{var} = {varmap[var]}" for var in V.var_list)}"
    s = s + f" WHERE {node_name}best.tag = {idx}"
    if child.acyclic:
      merged_alias = rel_table(child, node.child_merged[idx])
      others = [r for r in child.group if r != node.child_merged[idx]]
      from_part = f"({s}) {merged_alias}"
      outer_select = {var: f"{merged_alias}.{var}" for var in node.child_merged[idx].var_list}
      for V in others:
        join_vars = [var for var in V.var_list if var in outer_select]
        cond = " AND ".join(f"{rel_table(child, V)}.{var} = {outer_select[var]}" for var in join_vars)
        from_part = from_part + f" JOIN {rel_table(child, V)}" + (f" ON {cond}" if cond else "")
        for var in V.var_list:
          if var not in outer_select:
            outer_select[var] = f"{rel_table(child, V)}.{var}"
      s = f"SELECT {', '.join(f'{expr} as {var}' for var, expr in sorted(outer_select.items()))} FROM {from_part}"
      leaf_queries.append(s)
    else:
      tname = rel_table(child, node.child_merged[idx])
      pending_tables.setdefault(tname, []).append(s)

  for tname, selects in pending_tables.items():
    union = '\nUNION ALL\n'.join(selects)
    cmds.append(f"CREATE TEMP TABLE {tname} AS {union};")

  return '\n'.join(cmds)

def add_arguments(parser: argparse.ArgumentParser) -> None:
  parser.add_argument('--relation-tables', help='JSON file mapping atom names to source tables')


def write_plan(
  relations: list[QueryRelation],
  relation_tables_path=None,
  *,
  select_split: Callable[[list[Relation]], str] | None = None,
  output: TextIO | None = None,
  diagnostics: bool = True,
) -> None:
  """Write SQL for parsed relations, prompting for split choices by default."""
  aliased, sql = prepare_plan_input(relations, relation_tables_path, diagnostics=diagnostics)
  print(sql, end='', file=output, flush=True)
  root = ask_for_plan(aliased, select_split=select_split, diagnostics=diagnostics)

  print('-- tree:', file=output)
  group_str = ', '.join(f'{r.name}({", ".join(r.var_list)})' for r in root.group)
  print(f'-- {group_str}', file=output)
  print_tree(root, output=output)

  leaf_queries: list[str] = []
  queue: deque[TreeNode] = deque([root])
  while queue:
    node = queue.popleft()
    if not node.acyclic:
      sql = sql_gen(node, leaf_queries)
      if sql:
        print(sql, file=output)
    seen: set[int] = set()
    for child in node.children:
      if child.id in seen:
        continue
      seen.add(child.id)
      queue.append(child)

  if leaf_queries:
    print('SELECT COUNT(*) FROM (\n' + '\nUNION ALL\n'.join(leaf_queries) + '\n);', file=output)


def main():
  parser = argparse.ArgumentParser()
  add_arguments(parser)
  args = parser.parse_args()
  write_plan(parse_legacy_body(input()), args.relation_tables)


if __name__ == "__main__":
  main()
