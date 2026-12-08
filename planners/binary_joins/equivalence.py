"""Equivalence checks for joins of projected, occurrence-labelled CQs.

State ``(S, X)`` denotes ``project_X(join_{i in S} atom_i)``.  Each atom
index is a distinct logical relation symbol, even when two input occurrences
have the same table name or columns.  Repeating an index in two children
repeats that same predicate; it does not share its execution result.

Variables hidden by a child's projection have fresh existential witnesses.
The check below determines whether joining the two child states and projecting
to ``output_head`` is *exactly* the parent state for ``S = left | right``.
It does not check physical restrictions such as excluding Cartesian joins.
"""
from __future__ import annotations


def compatible(
    atom_variables: tuple[tuple[str, ...], ...],
    left_mask: int,
    left_head: tuple[str, ...],
    right_mask: int,
    right_head: tuple[str, ...],
    output_head: tuple[str, ...],
) -> bool:
    """Check projected-child equivalence for every set-valued input database.

    Return whether

    ``project_output(project_left(Q_left) JOIN project_right(Q_right))``

    equals ``project_output(Q_(left | right))``.  Heads must use the original
    logical variable names; malformed masks/heads return ``False``.  Empty
    heads are allowed and have Boolean-existence semantics.

    Let I be the variables exposed by both children.  Atoms connected through
    a variable outside I must obtain that variable's witness from one child.
    Thus every such component must fit entirely in at least one child.  An
    output variable exposed by only one child forces its component to that
    child.  These conditions are also sufficient: choose the indicated child
    copy for each component to witness all original atoms consistently.
    """
    full_mask = (1 << len(atom_variables)) - 1
    if (not isinstance(left_mask, int) or not isinstance(right_mask, int)
            or left_mask <= 0 or right_mask <= 0
            or (left_mask | right_mask) & ~full_mask):
        return False

    left = frozenset(left_head)
    right = frozenset(right_head)
    output = frozenset(output_head)
    if (len(left) != len(left_head) or len(right) != len(right_head)
            or len(output) != len(output_head)):
        return False

    def schema(mask):
        return frozenset(v for i, variables in enumerate(atom_variables)
                         if mask & (1 << i) for v in variables)

    if (not left <= schema(left_mask) or not right <= schema(right_mask)
            or not output <= left | right):
        return False

    mask = left_mask | right_mask
    common = left & right
    ids = [i for i in range(len(atom_variables)) if mask & (1 << i)]
    parent = {i: i for i in ids}

    def find(i):
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    first = {}
    for i in ids:
        for variable in atom_variables[i]:
            if variable in common:
                continue
            if variable in first:
                parent[find(i)] = find(first[variable])
            else:
                first[variable] = i

    components = {}
    for i in ids:
        root = find(i)
        components[root] = components.get(root, 0) | (1 << i)

    # Bit 1 means the left copy can witness the whole component; bit 2 means
    # the right copy can.  A repeated atom is available independently on both.
    allowed = {
        root: (int(not (component & ~left_mask))
               | (int(not (component & ~right_mask)) << 1))
        for root, component in components.items()
    }
    for variable in output - common:
        root = find(first[variable])
        allowed[root] &= 1 if variable in left else 2
    return all(allowed.values())
