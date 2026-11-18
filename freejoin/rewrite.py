"""Logical Free Join nodes, conservative lookup factoring, and SQL lowering.

Reference: Wang, Willsey, Suciu, https://arxiv.org/html/2301.10841, §§3–4.
The SQL backend simulates conditional trie prefixes with DISTINCT projections
and SEMI JOINs. It does not implement COLT, lazy hashing, dynamic cover choice,
or the native Free Join execution cost model. Inputs are non-NULL set relations;
raw duplicates are removed unless the caller explicitly certifies set input.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
import hashlib
import re


def identifier(name: str) -> str:
    if not re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]*', name):
        raise ValueError(f'Invalid identifier: {name!r}')
    return '"' + name + '"'


@dataclass(frozen=True)
class Atom:
    name: str                    # Unique occurrence/provenance, not table name.
    table: str
    variables: tuple[str, ...]
    columns: tuple[str, ...]


@dataclass(frozen=True)
class Subatom:
    atom: str
    variables: tuple[str, ...]


@dataclass(frozen=True)
class Plan:
    atoms: tuple[Atom, ...]
    nodes: tuple[tuple[Subatom, ...], ...]  # First subatom is the fixed cover.
    output: tuple[str, ...]


def validate(plan: Plan):
    """Check partitions, occurrence identity, covers, and full-output safety."""
    if not plan.atoms or not plan.nodes:
        raise ValueError('A plan needs atoms and nodes')
    atoms = {atom.name: atom for atom in plan.atoms}
    if len(atoms) != len(plan.atoms):
        raise ValueError('Atom occurrences must have distinct names')
    for atom in plan.atoms:
        for name in (atom.name, atom.table, *atom.variables, *atom.columns):
            identifier(name)
        if (not atom.variables or len(atom.variables) != len(atom.columns)
                or len(set(atom.variables)) != len(atom.variables)
                or len({c.lower() for c in atom.columns}) != len(atom.columns)):
            raise ValueError('Each atom needs distinct variables and matching distinct columns')
    variables = {v for atom in plan.atoms for v in atom.variables}
    if len({v.lower() for v in variables}) != len(variables):
        raise ValueError('Logical variables cannot differ only by case in DuckDB identifiers')
    if set(plan.output) != variables or len(plan.output) != len(variables):
        raise ValueError('This backend requires the full CQ output, in any order')
    consumed = {name: set() for name in atoms}
    available = set()
    for node in plan.nodes:
        if not node or len({part.atom for part in node}) != len(node):
            raise ValueError('A node must be nonempty and contain each occurrence at most once')
        node_variables = set()
        for part in node:
            if part.atom not in atoms:
                raise ValueError(f'Unknown occurrence: {part.atom}')
            fields = set(part.variables)
            if (len(fields) != len(part.variables)
                    or not fields <= set(atoms[part.atom].variables)
                    or fields & consumed[part.atom]):
                raise ValueError('Subatoms must partition each occurrence without overlapping variables')
            consumed[part.atom].update(fields)
            node_variables.update(fields)
        if not node_variables - available <= set(node[0].variables):
            raise ValueError('The designated cover must contain every new variable of its node')
        available.update(node_variables)
    if any(consumed[name] != set(atom.variables) for name, atom in atoms.items()):
        raise ValueError('Every variable of every occurrence must be consumed')


def binary_to_free_join(atoms: tuple[Atom, ...], output: tuple[str, ...]) -> Plan:
    """Translate an explicitly supplied left-deep order; does not inspect data."""
    if not atoms:
        raise ValueError('Empty binary order')
    nodes = [[Subatom(atoms[0].name, atoms[0].variables)]]
    bound = set(atoms[0].variables)
    for atom in atoms[1:]:
        key = tuple(v for v in atom.variables if v in bound)
        payload = tuple(v for v in atom.variables if v not in bound)
        nodes[-1].append(Subatom(atom.name, key))
        if payload:
            nodes.append([Subatom(atom.name, payload)])
            bound.update(payload)
    plan = Plan(atoms, tuple(map(tuple, nodes)), output)
    validate(plan)
    return plan


def factor_lookups(plan: Plan) -> Plan:
    """Move a leading run of eligible probes one level out, deepest first.

    The fixed cover is an iterator, so only the subsequent lookup subatoms are
    considered. Stop at the first blocked lookup to preserve probe ordering.
    Never move a lookup across an earlier subatom of the same atom occurrence.
    """
    validate(plan)
    nodes = [list(node) for node in plan.nodes]
    for index in range(len(nodes) - 1, 0, -1):
        available = {v for node in nodes[:index] for part in node for v in part.variables}
        for part in list(nodes[index][1:]):
            if (not set(part.variables) <= available
                    or part.atom in {previous.atom for previous in nodes[index - 1]}):
                break
            nodes[index].remove(part)
            nodes[index - 1].append(part)
    result = Plan(plan.atoms, tuple(map(tuple, nodes)), plan.output)
    validate(result)
    return result


@dataclass(frozen=True)
class SQLPlan:
    plan: Plan
    with_clause: str
    output_query: str
    manifest: dict
    stages: tuple[str, ...]

    @property
    def statements(self):
        return ("SET disabled_optimizers='join_order,build_side_probe_side';",
                'SELECT count(*) FROM (\n' + self.with_clause + '\n'
                + self.output_query + '\n) AS answers;',
                "SET disabled_optimizers='';")

    @property
    def sql(self):
        return ('-- Free Join logical plan lowered to SQL; fixed covers, no COLT.\n'
                + '\n\n'.join(self.statements) + '\n')

    def relation_query(self, stage: int | None = None):
        query = self.output_query if stage is None else f'SELECT * FROM {identifier(self.stages[stage])}'
        return self.with_clause + '\n' + query


def compile_sql(plan: Plan, *, materialization='inline', assume_set_input=False,
                share_prefixes=True) -> SQLPlan:
    """Preserve every atom's cumulative prefix when probing or expanding it.

    A probe for S(z) after S(y) must test S(y,z), never the unconditional z
    domain. A proper prefix is DISTINCT; otherwise each hidden witness would
    multiply the partial tuple before its payload is actually enumerated.
    Sharing is keyed by the complete unrestricted producer and physical column
    positions. Every occurrence and variable mapping stays in the manifest.
    """
    validate(plan)
    if materialization not in ('inline', 'all'):
        raise ValueError('Materialization must be inline or all')
    atoms = {atom.name: atom for atom in plan.atoms}
    producers, physical = {}, {}
    definitions, prefix_records = [], []
    occupied = {atom.table.lower() for atom in plan.atoms}

    def fresh(stem):
        name = stem
        while name.lower() in occupied:
            name += '_'
        occupied.add(name.lower())
        return name

    # Table name alone is insufficient: reordered/different source columns
    # define different producers. This API accepts complete unfiltered sources.
    for atom in plan.atoms:
        key = (atom.table, atom.columns)
        if key not in producers:
            name = fresh(f'fj_input_{len(producers)}')
            producers[key] = name
            selection = ', '.join(f'{identifier(c)} AS c{i}' for i, c in enumerate(atom.columns))
            definitions.append((name, ('SELECT ' + ('' if assume_set_input else 'DISTINCT ')
                                       + selection + ' FROM ' + identifier(atom.table)), 'MATERIALIZED'))
    # Plan the prefixes first so shared projected domains can be materialized once.
    consumed = {name: set() for name in atoms}
    occurrences = []
    for index, node in enumerate(plan.nodes):
        current = []
        for part in node:
            atom = atoms[part.atom]
            consumed[part.atom].update(part.variables)
            positions = tuple(i for i, v in enumerate(atom.variables) if v in consumed[part.atom])
            producer = producers[atom.table, atom.columns]
            key = (producer, positions, None if share_prefixes else part.atom)
            if len(positions) == len(atom.variables):
                name = producer
            else:
                if key not in physical:
                    name = fresh(f'fj_prefix_{len(physical)}')
                    if positions:
                        fields = ', '.join(f'c{i}' for i in positions)
                        sql = f'SELECT DISTINCT {fields} FROM {identifier(producer)}'
                    else:
                        sql = f'SELECT DISTINCT 1 AS present FROM {identifier(producer)}'
                    physical[key] = (name, sql)
                name = physical[key][0]
            fields = tuple(atom.variables[i] for i in positions)
            current.append((part, name, positions, fields))
            prefix_records.append({'node': index, 'atom': part.atom, 'subatom': list(part.variables),
                                   'cumulative_variables': list(fields), 'positions': list(positions),
                                   'source_table': atom.table, 'source_columns': list(atom.columns),
                                   'producer': producer, 'sql_relation': name})
        occurrences.append(current)
    uses = Counter(record['sql_relation'] for record in prefix_records)
    for name, sql in physical.values():
        policy = 'MATERIALIZED' if uses[name] > 1 or materialization == 'all' else 'NOT MATERIALIZED'
        definitions.append((name, sql, policy))

    available, stages, node_records = [], [], []
    for index, node in enumerate(occurrences):
        bindings = {v: f'p.{identifier(v)}' for v in available}
        from_sql = f'{identifier(stages[-1])} AS p' if stages else ''
        joins = []
        for ordinal, (part, source, positions, fields) in enumerate(node):
            alias = f'n{index}_{ordinal}'
            conditions, new = [], []
            for position, variable in zip(positions, fields):
                expr = f'{alias}.c{position}'
                if variable in bindings:
                    conditions.append(f'{expr} = {bindings[variable]}')
                else:
                    bindings[variable] = expr
                    new.append(variable)
            if ordinal and new:
                raise AssertionError('A probe cannot introduce a variable outside its cover')
            right = f'{identifier(source)} AS {alias}'
            if not from_sql:
                from_sql, operator = right, 'SCAN'
            else:
                operator = 'INNER' if new else 'SEMI'
                from_sql = (f'({from_sql} {"JOIN" if new else "SEMI JOIN"} {right} ON '
                            + (' AND '.join(conditions) if conditions else 'true') + ')')
            available.extend(new)
            joins.append({'atom': part.atom, 'operator': operator,
                          'prefix_relation': source, 'introduced': new})
        stage = fresh(f'fj_node_{index}')
        selection = ', '.join(f'{bindings[v]} AS {identifier(v)}' for v in available)
        query = 'SELECT ' + (selection or '1 AS present') + ' FROM ' + from_sql
        definitions.append((stage, query, 'MATERIALIZED' if materialization == 'all' else 'NOT MATERIALIZED'))
        stages.append(stage)
        node_records.append({'node': index, 'cover': node[0][0].atom, 'variables': list(available),
                             'operators': joins, 'sql_relation': stage})
    with_clause = 'WITH\n' + ',\n'.join(
        f'  {identifier(name)} AS {policy} (\n    {sql}\n  )' for name, sql, policy in definitions)
    output = 'SELECT ' + ', '.join(identifier(v) for v in plan.output) + ' FROM ' + identifier(stages[-1])
    manifest = {'algorithm': 'Free Join logical nodes / SQL prefix-probe simulation',
                'paper': 'https://arxiv.org/html/2301.10841',
                'physical_limitations': ['fixed covers', 'no COLT', 'no lazy trie',
                                         'no native multiway operator', 'no WCOJ runtime guarantee'],
                'planning_statistics': 'none', 'assume_set_input': assume_set_input,
                'node_materialization': materialization, 'share_prefixes': share_prefixes,
                'plan': asdict(plan), 'prefixes': prefix_records, 'nodes': node_records,
                'projection_policy': 'proper cumulative prefixes DISTINCT; full producers set-valued',
                'sharing_policy': 'same complete unfiltered producer, column order and projected positions'}
    result = SQLPlan(plan, with_clause, output, manifest, tuple(stages))
    manifest['sql_sha256'] = hashlib.sha256(result.sql.encode()).hexdigest()
    return result
