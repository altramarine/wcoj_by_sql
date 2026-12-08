"""Conjunctive query body syntax for the legacy LP diagnostics CLI."""
import re

from . import Relation


def parse_body(query: str) -> list[Relation]:
    """Parse the body atoms of a conjunctive query."""
    if ":-" not in query:
        raise ValueError("query must contain ':-'")
    body = query.split(":-", 1)[1]
    atoms: list[Relation] = []
    position = 0
    atom_pattern = re.compile(r"([A-Za-z_]\w*)\s*\(([^()]*)\)")
    while position < len(body):
        whitespace = re.match(r"\s*", body[position:])
        position += whitespace.end()
        if position == len(body):
            break
        match = atom_pattern.match(body, position)
        if not match:
            raise ValueError(f"invalid query body near {body[position:]!r}")
        variables = [variable.strip() for variable in match.group(2).split(",")]
        if not variables or any(
            not re.fullmatch(r"[A-Za-z_]\w*", variable) for variable in variables
        ):
            raise ValueError(f"invalid variables in atom {match.group(0)!r}")
        atoms.append(Relation(match.group(1), variables))
        position = match.end()
        whitespace = re.match(r"\s*", body[position:])
        position += whitespace.end()
        if position < len(body):
            if body[position] != ",":
                raise ValueError(f"expected ',' near {body[position:]!r}")
            position += 1
    if not atoms:
        raise ValueError("query body has no atoms")
    return atoms
