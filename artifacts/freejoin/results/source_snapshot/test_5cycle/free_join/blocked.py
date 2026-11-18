"""One handwritten Free Join plan over full, provenance-preserving prejoins.

T(x,y,z) = E(x,y),E(y,z),E(x,z); P(x,y,z) = E(x,y),E(y,z).
The query is T(a,b,c),T(b,c,d),P(d,e,a). The repeated E(b,c) is
idempotent because inputs have set semantics; no variable is projected away.
"""
import hashlib

from .rewrite import Atom, Plan, SQLPlan, Subatom, compile_sql


def triangle_path_plan():
    atoms = (Atom('left', 'fj_triangle', ('a', 'b', 'c'), ('x', 'y', 'z')),
             Atom('right', 'fj_triangle', ('b', 'c', 'd'), ('x', 'y', 'z')),
             Atom('tail', 'fj_path', ('d', 'e', 'a'), ('x', 'y', 'z')))
    plan = Plan(atoms, (
        (Subatom('left', ('a', 'b', 'c')), Subatom('right', ('b', 'c')), Subatom('tail', ('a',))),
        (Subatom('right', ('d',)), Subatom('tail', ('d',))),
        (Subatom('tail', ('e',)),),
    ), ('a', 'b', 'c', 'd', 'e'))
    # The prejoins below are unique on their complete output: edges are a set,
    # every witness variable is retained, and the closing atom is existential.
    compiled = compile_sql(plan, assume_set_input=True)
    prelude = '''  "fj_graph_edges" AS MATERIALIZED (
    SELECT DISTINCT col0 AS x,col1 AS y FROM R
  ),
  "fj_triangle" AS NOT MATERIALIZED (
    SELECT p.x AS x,p.y AS y,q.y AS z FROM
      (("fj_graph_edges" p JOIN "fj_graph_edges" q ON q.x=p.y)
       SEMI JOIN "fj_graph_edges" r ON r.x=p.x AND r.y=q.y)
  ),
  "fj_path" AS NOT MATERIALIZED (
    SELECT p.x AS x,p.y AS y,q.y AS z FROM
      ("fj_graph_edges" p JOIN "fj_graph_edges" q ON q.x=p.y)
  )'''
    with_clause = 'WITH\n' + prelude + ',\n' + compiled.with_clause.removeprefix('WITH\n')
    manifest = {**compiled.manifest,
                'original_query': ['ab', 'bc', 'cd', 'de', 'ea', 'ac', 'bd'],
                'prejoins': {
                    'fj_triangle': {'rule': 'T(x,y,z) :- E(x,y),E(y,z),E(x,z)',
                                    'retains': ['x', 'y', 'z'],
                                    'calls': {'left': ['a', 'b', 'c'], 'right': ['b', 'c', 'd']}},
                    'fj_path': {'rule': 'P(x,y,z) :- E(x,y),E(y,z)',
                                'retains': ['x', 'y', 'z'], 'calls': {'tail': ['d', 'e', 'a']}}},
                'input_set_proof': 'raw R deduplicated; full prejoin witnesses retained; duplicate bc constraint idempotent',
                'sharing_policy': 'left/right are aliases of the identical complete triangle producer with explicit column rebinding'}
    result = SQLPlan(plan, with_clause, compiled.output_query, manifest, compiled.stages)
    manifest['sql_sha256'] = hashlib.sha256(result.sql.encode()).hexdigest()
    return result
