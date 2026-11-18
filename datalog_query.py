"""Shared full-CQ parsing with stable Datalog body order."""
from collections import Counter
import re

from split_plan.generator import Parse


_NAME = r'[A-Za-z_][A-Za-z_0-9]*'
_ATOM = re.compile(rf'({_NAME})\s*\(\s*({_NAME}(?:\s*,\s*{_NAME})*)\s*\)')


def parse_datalog(source: str):
    """Validate one positive full CQ, then reuse the existing atom parser.

    Parse renames self joins and sorts the resulting relations. Restore body
    order explicitly, since it is the default left-deep order for this entry.
    """
    source = '\n'.join(re.sub(r'(?:--|//|#).*', '', line) for line in source.splitlines()).strip()
    if source.endswith('.'):
        source = source[:-1].rstrip()
    if not source:
        raise ValueError('Expected a Datalog query on stdin')
    head, separator, body = source.partition(':-')
    if not separator:
        head, body = '', source
    elif not head.strip():
        raise ValueError('Expected one named query head before :-')
    pattern = rf'{_ATOM.pattern}(?:\s*,\s*{_ATOM.pattern})*'
    if not re.fullmatch(pattern, body.strip()):
        raise ValueError('Expected one positive CQ with named variables, e.g. q(x,y,z) :- R(x,y), R(y,z), R(z,x)')
    matches = list(_ATOM.finditer(body))
    raw = [(match[1], tuple(var.strip() for var in match[2].split(','))) for match in matches]
    variables = tuple(dict.fromkeys(var for _, fields in raw for var in fields))
    if '_' in variables:
        raise ValueError('Anonymous variables are unsupported; name every variable')
    if head:
        match = _ATOM.fullmatch(head.strip())
        if match is None:
            raise ValueError('Expected one named query head')
        output = tuple(var.strip() for var in match[2].split(','))
        if set(output) != set(variables) or len(output) != len(variables):
            raise ValueError('The query head must contain every body variable exactly once')
    else:
        output = variables
    for _, fields in raw:
        if len(set(fields)) != len(fields):
            raise ValueError('Each atom must use distinct named variables')
    if len({var.lower() for var in variables}) != len(variables):
        raise ValueError('Logical variables cannot differ only by case in DuckDB identifiers')
    counts = Counter(name for name, _ in raw)
    seen = Counter()
    names = []
    for name, _ in raw:
        seen[name] += 1
        names.append(f'{name}{seen[name]}' if counts[name] > 1 else name)
    if len({name.lower() for name in names}) != len(names):
        raise ValueError('Atom names collide after self-join renaming; use distinct predicate names')
    relations = {relation.name: relation for relation in Parse(body)}
    return tuple(relations[name] for name in names), output
