"""Bounded fresh comparisons with the same set input and preprocessing policy."""
import argparse
import hashlib
import json
from pathlib import Path
import platform
import random
import statistics

import duckdb

from ..prepare_upstream import CACHE_ROOT, cache_name
from ..upstream_benchmark import execute
from .plans import QUERIES, compiled_variants


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--queries', nargs='+', choices=QUERIES, default=['5cycle_2'])
    parser.add_argument('--datasets', nargs='+', choices=('amazon', 'berkstan'), default=['amazon', 'berkstan'])
    parser.add_argument('--repeat', type=int, default=3)
    parser.add_argument('--warmup', type=int, default=1)
    parser.add_argument('--workers', type=int, default=64)
    parser.add_argument('--timeout', type=float, default=30)
    parser.add_argument('--memory', default='220GB')
    parser.add_argument('--include-default', action='store_true', help='default CQ can take >30s; increase timeout')
    parser.add_argument('--output', type=Path, default=Path(__file__).parent / 'results')
    args = parser.parse_args()
    if min(args.repeat, args.workers, args.timeout) <= 0 or args.warmup < 0:
        parser.error('Invalid repeat, workers, timeout or warmup')
    if (args.output / 'results.json').exists():
        parser.error('Use a fresh output directory; existing measurements are not overwritten')
    args.output.mkdir(parents=True, exist_ok=True)
    old_root = Path(__file__).parents[1] / 'upstream_results'
    historical = [json.loads(line) for line in (old_root / 'results.jsonl').read_text().splitlines()]
    source_files = [Path(__file__), Path(__file__).with_name('plans.py'), Path(__file__).with_name('rewrite.py'),
                    Path(__file__).with_name('blocked.py'), Path(__file__).parents[1] / 'upstream_benchmark.py']
    hashes = {str(path.relative_to(Path(__file__).parents[2])): hashlib.sha256(path.read_bytes()).hexdigest()
              for path in source_files}
    report = {'duckdb': duckdb.__version__, 'platform': platform.platform(), 'workers': args.workers,
              'repeat': args.repeat, 'warmup': args.warmup, 'timeout_seconds': args.timeout,
              'memory_limit': args.memory, 'spilling': False, 'seed': 42,
              'analyze': 'no explicit ANALYZE; same immutable input caches as upstream_results',
              'source_sha256': hashes,
              'timing': 'fresh read-only connection per execution; SQL parse, SET/RESET, input dedup, prefix DISTINCT, joins and COUNT included; input loading, connection startup, plan generation excluded',
              'selection': 'handwritten covers and structural factoring; no EXPLAIN or degree numbers used to plan',
              'cells': []}
    rng = random.Random(42)
    for query in args.queries:
        sqls, aliases = {}, {}
        for name, compiled in compiled_variants(query).items():
            sql = compiled.sql
            duplicate = next((key for key, value in sqls.items() if sql == value), None)
            if duplicate is None:
                sqls[name] = sql
            else:
                aliases[name] = duplicate
        # Controls use exactly the previously saved backend SQL, freshly timed.
        for control in ('base', 'h9'):
            path = old_root / 'sql' / query / f'{control}.sql'
            if path.exists():
                sqls[control] = path.read_text()
        if args.include_default:
            sqls['duckdb_default'] = (old_root / 'sql' / query / 'duckdb_default.sql').read_text()
        for name, sql in sqls.items():
            path = args.output / 'sql' / query / f'{name}.sql'
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(sql)
        for dataset in args.datasets:
            scale = 1.0 if dataset == 'amazon' else .15 if query == '5starfish' else .3
            metadata = json.loads((CACHE_ROOT / f'{cache_name(dataset, scale, 42)}.json').read_text())
            old = next(r for r in historical if r['query'] == query and r['input']['dataset'] == dataset
                       and r['algorithm'] == ('duckdb_default' if query != '5clique' or dataset != 'berkstan' else 'base'))
            if metadata['input_csv_sha256'] != old['input']['input_csv_sha256']:
                raise ValueError('Input differs from the independent count reference')
            expected = old['result_value']
            cell = {'query': query, 'dataset': dataset, 'input': metadata, 'expected_count': expected,
                    'equivalent_sql_aliases': aliases,
                    'plans': {name: {'sql_sha256': hashlib.sha256(sql.encode()).hexdigest(),
                                     'runs': [], 'warmups': []} for name, sql in sqls.items()}}
            report['cells'].append(cell)
            disabled = set()
            for repeat in range(-args.warmup, args.repeat):
                names = list(sqls)
                rng.shuffle(names)
                for name in names:
                    if name in disabled:
                        continue
                    result = execute(Path(metadata['database']), sqls[name], workers=args.workers,
                                     timeout=args.timeout, memory=args.memory)
                    if result['status'] == 'ok' and result['count'] != expected:
                        raise AssertionError(f'Wrong count: {query}/{dataset}/{name}: {result}')
                    result['matches'] = result['count'] == expected if result['status'] == 'ok' else None
                    cell['plans'][name]['warmups' if repeat < 0 else 'runs'].append(result)
                    if result['status'] != 'ok':
                        disabled.add(name)
                    print(query, dataset, name, 'warmup' if repeat < 0 else repeat,
                          result['status'], f"{result['seconds']:.3f}s", flush=True)
                    (args.output / 'results.json').write_text(json.dumps(report, indent=2) + '\n')
            for name, record in cell['plans'].items():
                runs = record['runs']
                complete = len(runs) == args.repeat and all(run['status'] == 'ok' for run in runs)
                record['median_seconds'] = statistics.median(run['seconds'] for run in runs) if complete else None
                print('median', query, dataset, name, record['median_seconds'], flush=True)
            (args.output / 'results.json').write_text(json.dumps(report, indent=2) + '\n')


if __name__ == '__main__':
    main()
