"""Parse conjunctive Datalog queries in their input order."""

from collections import Counter
from dataclasses import dataclass
import re
import sys


@dataclass
class Relation:
    name: str
    var_list: list[str]


_NAME = r'[A-Za-z_][A-Za-z_0-9]*'
_ATOM = re.compile(rf'({_NAME})\s*\(\s*({_NAME}(?:\s*,\s*{_NAME})*)\s*\)')
_BODY = re.compile(rf'{_ATOM.pattern}(?:\s*,\s*{_ATOM.pattern})*')
_LEGACY_ATOM = re.compile(r'(\w+)\s*\(([^)]*)\)')


def _variables(source: str) -> list[str]:
    return [variable.strip() for variable in source.split(',')]


def _relations(body: str, pattern: re.Pattern) -> list[Relation]:
    return [Relation(name, _variables(variables)) for name, variables in pattern.findall(body)]


def parse_legacy_body(source: str) -> list[Relation]:
    """Read only the body using the interactive split planner's input syntax."""
    head, separator, body = source.partition(':-')
    return _relations(body if separator else head, _LEGACY_ATOM)


def relation_aliases(relations: list[Relation]) -> list[str]:
    counts = Counter(relation.name for relation in relations)
    seen = Counter()
    aliases = []
    for relation in relations:
        name = relation.name
        seen[name] += 1
        aliases.append(f'{name}{seen[name]}' if counts[name] > 1 else name)
    return aliases


def alias_relations(relations: list[Relation], aliases: list[str], *, diagnostics=False) -> list[Relation]:
    renamed = [Relation(alias, relation.var_list) for relation, alias in zip(relations, aliases, strict=True)]
    if diagnostics:
        for relation, alias in zip(relations, aliases, strict=True):
            if relation.name != alias:
                print(f'-- rename: {relation.name} -> {alias}', file=sys.stderr)
        sorted_relations = sorted(renamed, key=lambda relation: relation.name)
        summary = ', '.join(f'{relation.name}({", ".join(relation.var_list)})' for relation in sorted_relations)
        print(f'-- relations: {summary}', file=sys.stderr)
    return renamed


def _parse_full_query(
    source: str, *, require_head=False, allow_repeated_terminator=False,
) -> tuple[list[Relation], tuple[str, ...], list[str]]:
    source = '\n'.join(re.sub(r'(?:--|//|#).*', '', line) for line in source.splitlines()).strip()
    if source.endswith('.'):
        source = source.rstrip('.') if allow_repeated_terminator else source[:-1]
        source = source.rstrip()
    if not source:
        raise ValueError('Expected a Datalog query on stdin')
    head, separator, body = source.partition(':-')
    if not separator:
        head, body = '', source
    elif not head.strip():
        raise ValueError('Expected one named query head before :-')
    if not _BODY.fullmatch(body.strip()):
        raise ValueError('Expected one positive CQ with named variables, e.g. q(x,y,z) :- R(x,y), R(y,z), R(z,x)')

    relations = _relations(body, _ATOM)
    variables = tuple(dict.fromkeys(variable for relation in relations for variable in relation.var_list))
    if '_' in variables:
        raise ValueError('Anonymous variables are unsupported; name every variable')
    if head:
        match = _ATOM.fullmatch(head.strip())
        if match is None:
            raise ValueError('Expected one named query head')
        output = tuple(_variables(match[2]))
        if set(output) != set(variables) or len(output) != len(variables):
            raise ValueError('The query head must contain every body variable exactly once')
    else:
        output = variables
    for relation in relations:
        if len(set(relation.var_list)) != len(relation.var_list):
            raise ValueError('Each atom must use distinct named variables')
    if len({var.lower() for var in variables}) != len(variables):
        raise ValueError('Logical variables cannot differ only by case in DuckDB identifiers')
    aliases = relation_aliases(relations)
    if len({alias.lower() for alias in aliases}) != len(aliases):
        raise ValueError('Atom names collide after self-join renaming; use distinct predicate names')
    if require_head and not separator:
        raise ValueError("query must contain ':-'")
    return relations, output, aliases


def parse_query(
    source: str, *, require_head=False, allow_repeated_terminator=False,
) -> tuple[list[Relation], tuple[str, ...]]:
    """Return an ordered full CQ with original predicate names and no I/O."""
    relations, output, _ = _parse_full_query(
        source, require_head=require_head, allow_repeated_terminator=allow_repeated_terminator,
    )
    return relations, output


def parse_aliased_query(source: str) -> tuple[tuple[Relation, ...], tuple[str, ...]]:
    """Return ordered atoms with their historical SQL aliases and diagnostics."""
    relations, output, aliases = _parse_full_query(source)
    return tuple(alias_relations(relations, aliases, diagnostics=True)), output
