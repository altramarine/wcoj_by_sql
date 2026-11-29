"""Input statistics and integrated variable-projection join planning."""
from __future__ import annotations

from copy import deepcopy
import math
import contextlib
import io
import re

from datalog_query import parse_datalog
from lp_statistics import compute_lp_statistics, parse_query as parse_atoms
from .bounds import bound
from .context import SearchBudgetExceeded


def parse_query(source):
    clean = '\n'.join(re.sub(r'(?:--|//|#).*', '', s) for s in source.splitlines()).strip().rstrip('.').strip()
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        _, output = parse_datalog(clean)
    atoms = parse_atoms(clean)
    return [{'op': 'atom', 'id': i, 'relation': a.relation, 'variables': list(a.variables)}
            for i, a in enumerate(atoms)], tuple(output)


def collect_statistics(con, source, table_names=None, max_p=5):
    """Collect base-input norms only. Never execute an intermediate join.

    Reusing statistics for a physical table does not reuse any execution result:
    each logical occurrence has its own LP alias and fresh SQL scan.
    """
    if not isinstance(max_p,int) or max_p<1:raise ValueError("max_p must be a positive integer")
    atoms, _ = parse_query(source)
    table_names = table_names or {}
    cache={}
    result={'max_p':max_p,'atoms':[],'source':'Exact base relation degree norms; independent occurrence identities; no EXPLAIN estimates or intermediate statistics'}
    for a in atoms:
        table=table_names.get(a['relation'],a['relation']);arity=len(a['variables']);key=table,arity
        if not re.fullmatch(r'[A-Za-z_]\w*',table):raise ValueError('Expected a simple physical table identifier')
        if key not in cache:
            nulls=' OR '.join(f'"col{i}" IS NULL' for i in range(arity))
            if con.execute(f'SELECT 1 FROM "{table}" WHERE {nulls} LIMIT 1').fetchone():raise ValueError('NULL input is unsupported')
            values=[[0.0]*(max_p+2) for _ in range(arity)]
            if con.execute(f'SELECT 1 FROM "{table}" LIMIT 1').fetchone() is not None:
                if arity==1:
                    n=con.execute(f'SELECT COUNT(*) FROM (SELECT DISTINCT col0 FROM "{table}")').fetchone()[0]
                    values[0]=[float(n),*[n**(1/p) for p in range(1,max_p+1)],1.0]
                else:
                    names=[f'v{i}' for i in range(arity)];query='q('+','.join(names)+') :- Input('+','.join(names)+')'
                    for stat in compute_lp_statistics(con,query,{'Input':table},max_p):
                        values[stat.column_index][max_p+1 if math.isinf(stat.p) else int(stat.p)]=stat.norm
            cache[key]=values
        result['atoms'].append({'id':a['id'],'relation':a['relation'],'variables':a['variables'],'norms':dict(zip(a['variables'],deepcopy(cache[key])))})
    return result


def variables(node):
    if node['op'] in ('atom','project'):return tuple(sorted(node['variables']))
    if node['op']=='semi':return variables(node['left'])
    return tuple(sorted(set(variables(node['left']))|set(variables(node['right']))))


def atom_mask(node):
    if node['op']=='atom':return 1<<node['id']
    if node['op']=='project':return atom_mask(node['child'])
    return atom_mask(node['left'])|atom_mask(node['right'])


def tree_key(node):
    if node['op']=='atom':return ('atom',node['id'])
    if node['op']=='project':return ('project',tuple(node['variables']),tree_key(node['child']))
    return (node['op'],tuple(node.get('keys',[])),tree_key(node['left']),tree_key(node['right']))


class StatisticsOracle:
    """Fixed LpBound cardinality for each canonical (atom mask, head) state.

    Bounds depend on original input constraints only, never on the physical
    history used to produce a state. This makes one cheapest label per state
    sufficient for the DP's additive work score.
    """

    def __init__(self, atoms, statistics, *, max_lp_calls=50000):
        self.atoms = atoms
        self.full = (1 << len(atoms)) - 1
        self.lp_budget = max_lp_calls
        self.stats = {row['id']: row for row in statistics['atoms']}
        if len(self.stats) != len(statistics['atoms']):
            raise ValueError('Duplicate atom statistics IDs')
        if set(self.stats) != set(range(len(atoms))):
            raise ValueError('Statistics must cover every atom occurrence exactly once')
        for index, atom in enumerate(atoms):
            row = self.stats[index]
            if set(row['norms']) != set(atom['variables']):
                raise ValueError('Statistics variables do not match atom occurrence')
            if 'variables' in row and row['variables'] != atom['variables']:
                raise ValueError('Statistics column mapping does not match atom occurrence')
            if 'relation' in row and row['relation'] != atom['relation']:
                raise ValueError('Statistics relation does not match atom occurrence')
        self.vars = {
            mask: tuple(sorted({variable for atom in atoms
                                if mask & (1 << atom['id'])
                                for variable in atom['variables']}))
            for mask in range(1, self.full + 1)
        }
        self.bound_cache = {}
        self.lp_calls = 0
        self.lp_sources = {}
        self.max_dual_repair = 0.0

    def lp(self, mask, head=None):
        head = tuple(sorted(self.vars[mask] if head is None else head))
        if not head or len(set(head)) != len(head) or not set(head) <= set(self.vars[mask]):
            raise ValueError('LP head must be a nonempty subset of the state variables')
        key = mask, head
        if key in self.bound_cache:
            return self.bound_cache[key]
        if self.lp_calls >= self.lp_budget:
            raise SearchBudgetExceeded(f'LpBound call budget exhausted ({self.lp_budget})')
        atoms = {f'a{i}': atom['variables'] for i, atom in enumerate(self.atoms)
                 if mask & (1 << i)}
        statistics = {(f'a{i}', variable): values
                      for i, row in self.stats.items() if mask & (1 << i)
                      for variable, values in row['norms'].items()}
        result = bound(atoms, head, statistics)
        self.lp_calls += 1
        if result.status not in ('optimal', 'empty'):
            raise RuntimeError(f'LpBound failed: {result}')
        self.lp_sources.update(dict(result.source_files))
        self.max_dual_repair = max(self.max_dual_repair,
                                   result.dual_residual_repair or 0.0)
        self.bound_cache[key] = result.log2_bound
        return result.log2_bound


def plan_query(source, statistics, *, allow_semijoins=True, max_states=30000,
               max_pair_checks=20000000, max_lp_calls=50000):
    """Optimize joins, projections and semijoins together, without sharing.

    Exhausting a budget raises SearchBudgetExceeded. A partial heuristic result
    is never returned with an optimality claim.
    """
    atoms, output = parse_query(source)
    if not atoms or len(atoms) > 10:
        raise ValueError('Search supports 1–10 atoms')
    if any(not isinstance(value, int) or isinstance(value, bool) or value < 1
           for value in (max_states, max_pair_checks, max_lp_calls)):
        raise ValueError('Search budgets must be positive integers')
    oracle = StatisticsOracle(atoms, statistics, max_lp_calls=max_lp_calls)
    if allow_semijoins:
        from semijoined_binary_plan.dp import IntegratedDP
        engine = IntegratedDP(oracle, max_states=max_states,
                              max_pair_checks=max_pair_checks)
    else:
        from binary_plan.dp import BinaryDP
        engine = BinaryDP(oracle, max_states=max_states,
                          max_pair_checks=max_pair_checks)
    result = engine.optimize()
    result.update(query=source, output_vars=list(output), statistics=statistics)
    return result
