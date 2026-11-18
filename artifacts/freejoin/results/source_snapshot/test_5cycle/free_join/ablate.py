"""Separate shared full prejoins from the additional Free Join prefix probes."""
import hashlib
import json
from pathlib import Path
import random
import statistics

import duckdb

from ..prepare_upstream import CACHE_ROOT, cache_name
from ..upstream_benchmark import execute
from .blocked import triangle_path_plan


CONTROL = '''-- Binary control: same shared complete triangle and two-edge path.
SET disabled_optimizers='join_order,build_side_probe_side';
SELECT count(*) FROM (
WITH
  edges AS MATERIALIZED (SELECT DISTINCT col0 AS x,col1 AS y FROM R),
  tri AS MATERIALIZED (
    SELECT p.x AS x,p.y AS y,q.y AS z FROM
      ((edges p JOIN edges q ON q.x=p.y)
       SEMI JOIN edges r ON r.x=p.x AND r.y=q.y)
  ),
  path AS MATERIALIZED (
    SELECT p.x AS x,p.y AS y,q.y AS z FROM (edges p JOIN edges q ON q.x=p.y)
  )
SELECT l.x AS a,l.y AS b,l.z AS c,r.z AS d,p.y AS e FROM
  ((tri l JOIN tri r ON r.x=l.y AND r.y=l.z)
   JOIN path p ON p.x=r.z AND p.z=l.x)
) AS answers;
SET disabled_optimizers='';
'''


def main():
    root = Path(__file__).parent / 'results'
    target = root / 'ablation.json'
    if target.exists():
        raise SystemExit('Ablation already exists; preserve existing measurements')
    measured = json.loads((root / 'results.json').read_text())
    sqls = {'hand_triangle_path': triangle_path_plan().sql, 'shared_prejoin_binary': CONTROL}
    (root / 'sql' / '5cycle_2' / 'shared_prejoin_binary.sql').write_text(CONTROL)
    report = {'duckdb': duckdb.__version__, 'workers': 64, 'memory_limit': '220GB',
              'spilling': False, 'repeat': 3, 'warmup': 1, 'timeout_seconds': 30, 'seed': 314,
              'source_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
              'timing': measured['timing'], 'source_experiment': 'results.json',
              'purpose': 'same complete set-valued prejoins; compare presence/absence of prefix projections and probes',
              'cells': []}
    rng = random.Random(314)
    for dataset in ('amazon', 'berkstan'):
        scale = 1 if dataset == 'amazon' else .3
        metadata = json.loads((CACHE_ROOT / f'{cache_name(dataset, scale, 42)}.json').read_text())
        reference = next(c for c in measured['cells'] if c['dataset'] == dataset)
        if metadata != reference['input']:
            raise ValueError('Ablation input differs from the first experiment')
        cell = {'dataset': dataset, 'expected_count': reference['expected_count'], 'input': metadata,
                'plans': {name: {'sql_sha256': hashlib.sha256(sql.encode()).hexdigest(),
                                  'runs': [], 'warmups': []} for name, sql in sqls.items()}}
        report['cells'].append(cell)
        for repeat in range(-1, 3):
            names = list(sqls)
            rng.shuffle(names)
            for name in names:
                run = execute(Path(metadata['database']), sqls[name], workers=64, timeout=30, memory='220GB')
                if run['status'] != 'ok' or run['count'] != cell['expected_count']:
                    raise AssertionError((dataset, name, run))
                cell['plans'][name]['warmups' if repeat < 0 else 'runs'].append(run)
                print(dataset, name, repeat, run['seconds'], flush=True)
        for name, record in cell['plans'].items():
            record['median_seconds'] = statistics.median(run['seconds'] for run in record['runs'])
            print('median', dataset, name, record['median_seconds'], flush=True)
        target.write_text(json.dumps(report, indent=2) + '\n')


if __name__ == '__main__':
    main()
