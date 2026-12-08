"""Plot plan spread and summarize the upstream-configured SQL sweep."""
import argparse
from collections import Counter
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import statistics
import tempfile
import textwrap

os.environ.setdefault('MPLCONFIGDIR', str(Path(tempfile.gettempdir()) / 'wcoj-matplotlib-cache'))
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch

from benchmarks.test_5cycle import WORKLOAD_DIR


def file_sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def load_pipeline_supplement(root):
    """Read completed measurements without changing the historical results."""
    root = root.resolve()

    def read(name):
        return json.loads((root / name).read_text())

    progress = read('progress.json')
    if progress.get('status') != 'complete' or progress.get('stage') != 'pipeline':
        raise ValueError('The supplemental pipeline experiment is not complete')
    audit = read('audit.json')
    if audit.get('status') != 'passed':
        raise ValueError('The supplemental pipeline artifact audit must pass first')
    analysis_bytes = (root / 'analysis_provenance.json').read_bytes()
    if hashlib.sha256(analysis_bytes).hexdigest() != audit.get('analysis_provenance_sha256'):
        raise ValueError('Analysis provenance hash does not match the passed audit')
    analysis = json.loads(analysis_bytes)
    manifest_bytes = (root / 'manifest.json').read_bytes()
    if hashlib.sha256(manifest_bytes).hexdigest() != analysis.get('manifest_sha256'):
        raise ValueError('Manifest hash does not match the audited analysis provenance')
    manifest = json.loads(manifest_bytes)
    if not manifest.get('full_dataset') or manifest.get('dataset') != 'topcats':
        raise ValueError('Expected a completed full-TopCats pipeline experiment')
    if manifest.get('threads') != 32:
        raise ValueError('This supplemental panel requires the 32-thread experiment')
    queries = ['5cycle_1', '5cycle_2', '5cycle_4', '5cycle_5']
    if set(manifest['query_order']) != set(queries):
        raise ValueError('The supplemental experiment must contain exactly the four chorded families')
    selected = read('selected_baselines.json')
    run_paths = sorted((root / 'runs').glob('*.json'))
    recorded_hashes = analysis.get('run_record_sha256')
    if not isinstance(recorded_hashes, dict) or set(recorded_hashes) != {path.name for path in run_paths}:
        raise ValueError('Run record inventory does not match the audited analysis provenance')
    records = []
    for path in run_paths:
        payload = path.read_bytes()
        if hashlib.sha256(payload).hexdigest() != recorded_hashes[path.name]:
            raise ValueError(f'Run record hash does not match the audited analysis provenance: {path.name}')
        records.append(json.loads(payload))
    used_ids = set()
    cells = []

    def mean_of_three(query, plan, required=True):
        rows = [row for row in records if row['query'] == query and row['plan'] == plan
                and row.get('phase') == 'confirmation' and row.get('mode') == 'benchmark']
        if len(rows) != 3 or any(row['status'] != 'ok' for row in rows):
            if not required:
                return None, []
            raise ValueError(f'Expected three successful fresh confirmations: {query}/{plan}')
        if any(row['count'] != manifest['expected_counts'][query] for row in rows):
            raise ValueError(f'Confirmation count mismatch: {query}/{plan}')
        used_ids.update(row['run_id'] for row in rows)
        return statistics.mean(row['wall_seconds'] for row in rows), [row['wall_seconds'] for row in rows]

    for query in queries:
        screens = [row for row in records if row['query'] == query and row.get('phase') == 'baseline_screen']
        if Counter(row['plan'] for row in screens) != Counter(manifest['baseline_order'][query]):
            raise ValueError(f'Incomplete native binary screening: {query}')
        used_ids.update(row['run_id'] for row in screens)
        successful = [row for row in screens if row['status'] == 'ok']
        if any(row['count'] != manifest['expected_counts'][query] for row in successful):
            raise ValueError(f'Native screening count mismatch: {query}')
        best_native = selected[query]
        if not successful or best_native is None:
            raise ValueError(f'No successful native binary is available: {query}')
        if best_native['plan'] != min(successful, key=lambda row: row['wall_seconds'])['plan']:
            raise ValueError(f'Selected native binary does not match screening: {query}')
        native_mean, native_times = mean_of_three(query, best_native['plan'])
        control_plan = best_native['plan'] + '__no_split'
        control_mean, control_times = mean_of_three(query, control_plan, required=False)
        chosen = manifest['pipeline_winners'][query]
        chosen_is_split = bool(chosen and chosen not in (best_native['plan'], best_native['plan'] + '__no_split'))
        split_mean, split_times = mean_of_three(query, chosen) if chosen_is_split else (None, [])
        cells.append({
            'query': query, 'result_count': manifest['expected_counts'][query],
            'screened_native_count': len(screens), 'successful_native_count': len(successful),
            'native_screens': [{key: row.get(key) for key in
                                ('run_id', 'plan', 'status', 'timeout_seconds', 'wall_seconds', 'count')}
                               for row in screens],
            'screen_status_counts': dict(Counter(row['status'] for row in screens)),
            'selected_native_plan': best_native['plan'], 'native_confirmation_mean_seconds': native_mean,
            'native_confirmation_seconds': native_times,
            'generated_no_split_plan': control_plan,
            'generated_no_split_confirmation_mean_seconds': control_mean,
            'generated_no_split_confirmation_seconds': control_times,
            'selected_plan': chosen, 'selected_is_split': chosen_is_split,
            'split_confirmation_mean_seconds': split_mean, 'split_confirmation_seconds': split_times,
        })
    artifact_names = ['manifest.json', 'audit.json', 'analysis_provenance.json', 'progress.json', 'selected_baselines.json',
                      'pipeline_winners.json', 'candidate_validation.json', 'candidate_catalog.json']
    provenance = {
        'schema_version': 1, 'source_experiment': str(root),
        'artifact_sha256': {name: file_sha256(root / name) for name in artifact_names},
        'used_run_record_sha256': {path.name: file_sha256(path) for path in sorted((root / 'runs').glob('*.json'))
                                  if path.stem in used_ids},
        'dataset': 'topcats', 'full_dataset': True, 'rows': manifest['rows_expected'],
        'duckdb': manifest['duckdb'], 'threads': manifest['threads'],
        'memory_limit': manifest['memory_limit'], 'spill': manifest['spill'],
        'affinity_policy': manifest['affinity_policy'], 'timing': manifest['timing'],
        'baseline_screen_policy': manifest['baseline_screen_policy'],
        'confirmation_policy': manifest.get('pipeline_confirmation_policy'),
        'audit_binding': 'The passed audit binds analysis_provenance.json; that provenance binds '
                         'the current manifest and the complete current run-record inventory. '
                         'Hashes are checked before any supplementary means are calculated.',
        'interpretation': 'Boxes/points are one successful native base/b screening execution per plan; '
                          'distinct markers show three new confirmation runs averaged for the selected native binary, '
                          'generated no-split binary control and selected automatic split. '
                          'Failed and censored screenings appear only as top-of-panel status markers. '
                          'This panel does not include 5cycle_3 or previous campaigns.',
        'cells': cells,
    }
    return provenance


def plot_pipeline_panel(axis, supplement, color):
    """Use seconds, keeping plan spread distinct from repeated-run means."""
    cells = supplement['cells']
    for index, cell in enumerate(cells):
        values = [row['wall_seconds'] for row in cell['native_screens'] if row['status'] == 'ok']
        if values:
            boxes = axis.boxplot([values], positions=[index], widths=.33, patch_artist=True,
                                 manage_ticks=False, showfliers=False, whis=(0, 100),
                                 medianprops={'color': 'black'})
            boxes['boxes'][0].set(facecolor=color, alpha=.35)
            xs = [index + .12 * (position / max(1, len(values) - 1) - .5) for position in range(len(values))]
            axis.scatter(xs, values, s=18, color=color, alpha=.8, zorder=3)
        axis.scatter(index - .09, cell['native_confirmation_mean_seconds'], marker='v',
                     color='black', s=75, zorder=6)
        if cell['generated_no_split_confirmation_mean_seconds'] is not None:
            axis.scatter(index, cell['generated_no_split_confirmation_mean_seconds'], marker='s',
                         color='#777777', edgecolors='white', linewidths=.6, s=38, zorder=7)
        if cell['selected_is_split']:
            axis.scatter(index + .09, cell['split_confirmation_mean_seconds'], marker='P',
                         color='#6f2da8', s=85, zorder=7)
        failed = {status: count for status, count in cell['screen_status_counts'].items() if status != 'ok'}
        if failed:
            labels = {'screen_budget_exceeded': 'censored', 'timeout': 'timeout',
                      'oom': 'OOM', 'memory_out': 'OOM', 'hard_timeout': 'hard timeout'}
            text = ', '.join(f'{count} {labels.get(status, status)}' for status, count in failed.items())
            axis.scatter(index, .97, transform=axis.get_xaxis_transform(), marker='^', color='#b62626', s=45)
            axis.annotate(text, (index, .97), xycoords=axis.get_xaxis_transform(), xytext=(0, -15),
                          textcoords='offset points', ha='center', fontsize=8, color='#b62626')
    axis.set_yscale('log')
    axis.set_ylabel('Execution time (seconds, log scale)')
    labels = [f"{cell['query']}\n{cell['successful_native_count']}/{cell['screened_native_count']} screens completed; "
              f"|Q|={cell['result_count']:,}" for cell in cells]
    axis.set_xticks(range(len(cells)), labels, fontsize=9)
    axis.set_xlim(-.55, len(cells) - .45)
    axis.set_title(f"topcats: full graph ({supplement['rows']:,} edges); {supplement['threads']} threads; "
                   'native base/b screens and fresh 3-run means', loc='left', fontweight='bold')
    axis.grid(axis='y', which='both', alpha=.2)


def load_amazon_split_supplement(root):
    """Read audited Amazon confirmations without requiring fresh native plans."""
    root = root.resolve()

    def read(name):
        return json.loads((root / name).read_bytes())

    if read('progress.json').get('status') != 'complete':
        raise ValueError('The supplemental Amazon experiment is not complete')
    audit = read('audit.json')
    if audit.get('status') != 'passed':
        raise ValueError('The supplemental Amazon artifact audit must pass first')
    analysis_bytes = (root / 'analysis_provenance.json').read_bytes()
    if hashlib.sha256(analysis_bytes).hexdigest() != audit.get('analysis_provenance_sha256'):
        raise ValueError('Amazon analysis provenance hash does not match its passed audit')
    analysis = json.loads(analysis_bytes)

    def bound_json(name, key):
        payload = (root / name).read_bytes()
        if hashlib.sha256(payload).hexdigest() != analysis.get(key):
            raise ValueError(f'Amazon {name} hash does not match its audited analysis provenance')
        return json.loads(payload)

    manifest = bound_json('manifest.json', 'manifest_sha256')
    summary = bound_json('summary.json', 'summary_sha256')
    queries = ['5cycle_1', '5cycle_2', '5cycle_4', '5cycle_5']
    if manifest.get('dataset') != 'amazon' or not manifest.get('full_dataset'):
        raise ValueError('Expected a full-Amazon supplemental experiment')
    if set(manifest['query_order']) != set(queries) or set(summary['families']) != set(queries):
        raise ValueError('Amazon supplement must contain exactly the four chorded families')
    paths = sorted((root / 'runs').glob('*.json'))
    run_files = analysis.get('run_files')
    if not isinstance(run_files, dict) or set(run_files) != {path.relative_to(root).as_posix() for path in paths}:
        raise ValueError('Amazon run inventory does not match its audited analysis provenance')
    records, record_hashes = {}, {}
    for path in paths:
        payload = path.read_bytes()
        relative = path.relative_to(root).as_posix()
        if hashlib.sha256(payload).hexdigest() != run_files[relative]:
            raise ValueError(f'Amazon run hash does not match its audited analysis provenance: {relative}')
        row = json.loads(payload)
        if row['run_id'] in records:
            raise ValueError('Duplicate Amazon run ID')
        records[row['run_id']] = row
        record_hashes[row['run_id']] = (relative, run_files[relative])
    used_ids, cells = set(), []
    for query in queries:
        family = summary['families'][query]
        role_results = {}
        for role, field in [('selected', 'selected_plan'), ('control', 'control_plan'), ('transfer', 'transfer_plan')]:
            spec = family['confirmations'][role]
            ids = spec['run_ids']
            if spec['plan'] != family[field] or len(ids) != 3 or len(set(ids)) != 3:
                raise ValueError(f'Expected three distinct Amazon confirmation IDs: {query}/{role}')
            rows = [records[run_id] for run_id in ids]
            for row in rows:
                if (row['query'] != query or row['plan'] != spec['plan'] or row.get('phase') != 'confirmation'
                        or row.get('mode') != 'benchmark' or row['status'] != 'ok'
                        or row['count'] != manifest['expected_counts'][query]
                        or row.get('threads') != manifest['threads'] or row.get('duckdb') != manifest['duckdb']):
                    raise ValueError(f'Amazon confirmation settings/count mismatch: {query}/{role}')
                if not math.isfinite(row['wall_seconds']) or row['wall_seconds'] <= 0:
                    raise ValueError('Amazon confirmation duration must be positive and finite')
            values = [row['wall_seconds'] for row in rows]
            mean = statistics.mean(values)
            if not math.isclose(mean, spec['mean_s'], rel_tol=1e-9, abs_tol=1e-9):
                raise ValueError(f'Amazon summary mean differs from audited run records: {query}/{role}')
            used_ids.update(ids)
            role_results[role] = {'plan': spec['plan'], 'mean_seconds': mean,
                                  'seconds': values, 'run_ids': ids}
        cells.append({'query': query, 'source': manifest['sources'][query],
                      'result_count': manifest['expected_counts'][query],
                      'selected_is_split': family['selected_plan'] != family['control_plan'],
                      'fallback_plan': family.get('fallback_plan'),
                      'confirmations': role_results})
    names = ['manifest.json', 'summary.json', 'analysis_provenance.json', 'audit.json', 'progress.json']
    return {
        'schema_version': 1, 'source_experiment': str(root), 'dataset': 'amazon', 'full_dataset': True,
        'rows': manifest['rows_expected'], 'duckdb': manifest['duckdb'], 'threads': manifest['threads'],
        'memory_limit': manifest['memory_limit'], 'spill': manifest['spill'],
        'affinity_policy': manifest['affinity_policy'], 'timing': manifest['timing'],
        'historical_references': manifest.get('historical_references'),
        'historical_results_sha256_expected': manifest.get('historical_results_sha256'),
        'artifact_sha256': {name: file_sha256(root / name) for name in names},
        'used_run_record_sha256': {record_hashes[run_id][0]: record_hashes[run_id][1] for run_id in sorted(used_ids)},
        'audit_binding': 'Passed audit binds analysis provenance, which binds manifest, summary and '
                         'the complete current run inventory. All means are recomputed from verified run bytes.',
        'interpretation': 'The existing Amazon plan boxes and one-run historical timings are unchanged. '
                          'Only three fresh confirmation means for generated no-split controls, selected '
                          'generated splits and TopCats-selected transfers are overlaid. Native binary '
                          'plans are not rerun or replaced. Selected means the best tested split, which may '
                          'be slower than the no-split control. Failed/censored runs are excluded from these means.',
        'cells': cells,
    }


def plot_amazon_split_overlay(axis, supplement, queries):
    positions = {query: index for index, query in enumerate(queries)}
    for cell in supplement['cells']:
        if cell['query'] not in positions:
            raise ValueError(f"Amazon historical panel is missing {cell['query']}")
        position = positions[cell['query']]
        roles = cell['confirmations']
        axis.scatter(position + .04, roles['control']['mean_seconds'], marker='s', color='#777777',
                     edgecolors='white', linewidths=.6, s=38, zorder=8)
        if cell['selected_is_split']:
            axis.scatter(position - .06, roles['selected']['mean_seconds'], marker='P',
                         color='#6f2da8', s=85, zorder=9)
        axis.scatter(position + .13, roles['transfer']['mean_seconds'], marker='o',
                     facecolors='none', edgecolors='#008080', linewidths=1.5, s=65, zorder=10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', nargs='?', type=Path, default=WORKLOAD_DIR / 'upstream_results')
    parser.add_argument('--pipeline-experiment', type=Path,
                        help='Append a separate full-TopCats panel from a completed, audited pipeline experiment')
    parser.add_argument('--amazon-split-experiment', type=Path,
                        help='Overlay audited fresh generated-plan means on the existing historical Amazon panel')
    args = parser.parse_args()
    root = args.directory
    records = [json.loads(line) for line in (root / 'results.jsonl').read_text().splitlines() if line.strip()]
    metadata = json.loads((root / 'run_metadata.json').read_text())
    queries = list(dict.fromkeys(row['query'] for row in records))
    datasets = list(dict.fromkeys(Path(row['dataset_file']).stem for row in records))
    supplement = load_pipeline_supplement(args.pipeline_experiment) if args.pipeline_experiment else None
    amazon_supplement = load_amazon_split_supplement(args.amazon_split_experiment) if args.amazon_split_experiment else None
    if amazon_supplement and 'amazon' not in datasets:
        raise ValueError('An Amazon supplement requires an existing historical Amazon panel')
    if (amazon_supplement and amazon_supplement['historical_results_sha256_expected'] is not None
            and file_sha256(root / 'results.jsonl') != amazon_supplement['historical_results_sha256_expected']):
        raise ValueError('Historical graph measurements differ from the Amazon experiment references')
    summary = {'records': len(records), 'statuses': dict(Counter(row['status'] for row in records)),
               'direct_cq_mismatches': sum(row['correctness_match'] is False for row in records),
               'historical_only_verified': sum(row['status'] == 'ok' and row['correctness_match'] is None
                                               and row['historical_count_matches'] is True for row in records),
               'historical_counts_checked': sum(row['historical_count_matches'] is not None for row in records),
               'historical_count_mismatches': sum(row['historical_count_matches'] is False for row in records),
               'cells': []}
    panel_count = len(datasets) + bool(supplement)
    fig, axes = plt.subplots(panel_count, 1, figsize=(15, 4.8 * panel_count), squeeze=False)
    colors = {'split': '#3274a1', 'binary': '#e58b32'}
    for axis, dataset in zip(axes[:, 0], datasets):
        for index, query in enumerate(queries):
            rows = [row for row in records if row['query'] == query and Path(row['dataset_file']).stem == dataset]
            if not rows:
                continue
            # A default CQ may time out while translated plans finish. Keep
            # historical-count verification explicit rather than dropping them.
            ok = {row['algorithm']: row for row in rows if row['status'] == 'ok' and
                  (row['correctness_match'] is True or (row['correctness_match'] is None
                   and row['historical_count_matches'] is True))}
            groups = {'split': {name: row for name, row in ok.items() if name.startswith('h')},
                      'binary': {name: row for name, row in ok.items() if name.startswith('b') and name != 'base'}}
            cell = {'dataset': dataset, 'scale': rows[0]['scale'], 'query': query,
                    'completed': len(ok), 'attempted': len(rows),
                    'failed': sum(row['status'] != 'ok' for row in rows),
                    'unverified': sum(row['status'] == 'ok' and row['algorithm'] not in ok for row in rows)}
            for offset, (group, members) in zip((-.17, .17), groups.items()):
                if members:
                    values = [row['elapsed_s_mean'] for row in members.values()]
                    boxes = axis.boxplot([values], positions=[index + offset], widths=.25,
                                         patch_artist=True, manage_ticks=False, showfliers=False, whis=(0, 100),
                                         medianprops={'color': 'black'})
                    boxes['boxes'][0].set(facecolor=colors[group], alpha=.35)
                    axis.scatter([index + offset] * len(values), values, s=13, color=colors[group], alpha=.8, zorder=3)
                    best = min(members, key=lambda name: members[name]['elapsed_s_mean'])
                    cell[f'best_{group}_plan'] = best
                    cell[f'best_{group}_seconds'] = members[best]['elapsed_s_mean']
            for name, marker, color in [('duckdb_default', 'D', 'black'), ('base', '*', '#218838'), ('onerule', 'x', '#9b51a6')]:
                if name in ok:
                    value = ok[name]['elapsed_s_mean']
                    axis.scatter(index, value, marker=marker, color=color, s=55, zorder=5)
                    cell[f'{name}_seconds'] = value
            if cell.get('best_split_seconds') and cell.get('duckdb_default_seconds'):
                cell['default_over_best_split'] = cell['duckdb_default_seconds'] / cell['best_split_seconds']
            failed = [row for row in rows if row['status'] != 'ok']
            if failed:
                transform = axis.get_xaxis_transform()
                axis.scatter(index, .97, transform=transform, marker='^', color='#b62626', s=45)
                label = f'{len(failed)} failed'
                if len(failed) == 1:
                    name = 'default' if failed[0]['algorithm'] == 'duckdb_default' else failed[0]['algorithm']
                    reason = {'memory_out': 'OOM', 'timeout': 'timeout'}.get(failed[0]['status'], 'error')
                    label = f'{name}: {reason}'
                axis.annotate(label, (index, .97), xycoords=transform,
                              xytext=(0, -15), textcoords='offset points', ha='center', fontsize=8, color='#b62626')
            summary['cells'].append(cell)
        axis.set_yscale('log')
        axis.set_ylabel('Execution time (seconds, log scale)')
        axis.set_xticks(range(len(queries)), queries)
        axis.set_xlim(-.55, len(queries) - .45)
        scale_label = 'full graph' if dataset == 'amazon' else '30% vertices; starfish: 15% vertices'
        historical_settings = f"; {metadata['workers']} threads; {metadata['repeat']} execution(s)/plan" if supplement or amazon_supplement else ''
        if dataset == 'amazon' and amazon_supplement:
            plot_amazon_split_overlay(axis, amazon_supplement, queries)
            historical_settings += f"; new generated means: {amazon_supplement['threads']} threads, 3 fresh runs"
        axis.set_title(f'{dataset}: {scale_label}{historical_settings}', loc='left', fontweight='bold')
        axis.grid(axis='y', which='both', alpha=.2)
    handles = [Patch(facecolor=colors['split'], alpha=.4, label='Split/hybrid plans (h*)'),
               Patch(facecolor=colors['binary'], alpha=.4, label='Binary plans (b*)'),
               Line2D([], [], marker='D', color='black', linestyle='', label='Default DuckDB CQ'),
               Line2D([], [], marker='*', color='#218838', linestyle='', markersize=10, label='Translated upstream baseline'),
               Line2D([], [], marker='x', color='#9b51a6', linestyle='', label='Fixed-order one-rule plan')]
    failures = any(row['status'] != 'ok' for row in records)
    if supplement:
        plot_pipeline_panel(axes[-1, 0], supplement, colors['binary'])
        handles[1].set_label('Binary plans (b*; TopCats includes base)')
        handles += [Line2D([], [], marker='v', color='black', linestyle='', markersize=8,
                           label='TopCats selected native binary: fresh 3-run mean'),
                    Line2D([], [], marker='s', color='#777777', linestyle='', markersize=6,
                           label='TopCats generated no-split binary: fresh 3-run mean'),
                    Line2D([], [], marker='P', color='#6f2da8', linestyle='', markersize=8,
                           label='TopCats selected automatic split: fresh 3-run mean')]
        failures |= any(any(status != 'ok' for status in cell['screen_status_counts']) for cell in supplement['cells'])
    if amazon_supplement:
        handles += [Line2D([], [], marker='s', color='#777777', linestyle='', markersize=6,
                           label='Amazon generated no-split binary: fresh 3-run mean'),
                    Line2D([], [], marker='P', color='#6f2da8', linestyle='', markersize=8,
                           label='Amazon best tested split: fresh 3-run mean'),
                    Line2D([], [], marker='o', markerfacecolor='none', color='#008080', linestyle='', markersize=8,
                           label='Amazon TopCats-selected transfer: fresh 3-run mean')]
    if failures:
        handles.append(Line2D([], [], marker='^', color='#b62626', linestyle='', label='Failed run (top marker)'))
    fig.legend(handles=handles, loc='upper center', ncol=3, bbox_to_anchor=(.5, .98))
    fig.suptitle('Upstream hand-selected workload, ordered WITH SQL backend', y=1.01, fontsize=16)
    note = (f"DuckDB {metadata['duckdb']}; {metadata['workers']} threads; seed={metadata['seed']}; "
            f"{metadata['repeat']} execution(s)/plan; timeout={metadata['timeout_seconds']:g}s; "
            f"memory={metadata['memory_limit']}; spilling disabled.\n"
            'Boxes show spread across plans. Input loading excluded; degree/routing included.')
    if supplement or amazon_supplement:
        note = 'Historical panels: ' + note
    if failures:
        note += '\nFailure triangles sit at the top of the panel and do not represent a runtime.'
    if supplement:
        note += (f"\nHistorical panels above retain {metadata['workers']}-thread samples. "
                 f"TopCats: {supplement['duckdb']}, {supplement['threads']} threads, full graph; "
                 'native plan screening includes censored budget stops; prominent means use 3 fresh runs. '
                 'Gray squares show generated no-split binary controls. '
                 'All panels show raw seconds, not normalized values.')
    if amazon_supplement:
        note += (f"\nAmazon overlay: DuckDB {amazon_supplement['duckdb']}, {amazon_supplement['threads']} threads, "
                 '3 fresh runs per generated plan; historical boxes/timings retained, no native binary reruns. '
                 'Gray squares = no-split controls; purple pluses = best tested splits; teal rings = TopCats transfers. '
                 'Raw seconds, not normalized.')
        note = '\n'.join(textwrap.fill(line, width=210) for line in note.splitlines())
    fig.text(.02, .008, note, fontsize=9)
    bottom = .105 if supplement and amazon_supplement else .09 if amazon_supplement else .065 if supplement else .05 if failures else .03
    top = .88 if supplement and amazon_supplement else .91
    fig.tight_layout(rect=(0, bottom, 1, top))
    fig.savefig(root / 'runtime_spread.png', dpi=180, bbox_inches='tight')
    fig.savefig(root / 'runtime_spread.pdf', bbox_inches='tight')
    plt.close(fig)
    if supplement:
        supplement.update({
            'legacy_results_sha256': file_sha256(root / 'results.jsonl'),
            'legacy_metadata_sha256': file_sha256(root / 'run_metadata.json'),
            'legacy_summary_policy': 'Existing summary.json/summary.tsv retain historical records only; '
                                     'TopCats measurements and provenance are stored in this sidecar.',
            'plot_script_sha256': file_sha256(__file__),
            'figure_sha256': {name: file_sha256(root / name) for name in ('runtime_spread.png', 'runtime_spread.pdf')},
        })
        if amazon_supplement:
            supplement['amazon_overlay_source'] = {'experiment': amazon_supplement['source_experiment'],
                                                   'artifact_sha256': amazon_supplement['artifact_sha256']}
        (root / 'runtime_spread.pipeline.provenance.json').write_text(json.dumps(supplement, indent=2) + '\n')
    if amazon_supplement:
        amazon_supplement.update({
            'legacy_results_sha256': file_sha256(root / 'results.jsonl'),
            'legacy_metadata_sha256': file_sha256(root / 'run_metadata.json'),
            'legacy_summary_policy': 'Historical results and summaries remain unchanged; fresh Amazon means live in this sidecar.',
            'plot_script_sha256': file_sha256(__file__),
            'figure_sha256': {name: file_sha256(root / name) for name in ('runtime_spread.png', 'runtime_spread.pdf')},
        })
        if supplement:
            amazon_supplement['topcats_panel_source'] = {'experiment': supplement['source_experiment'],
                                                       'artifact_sha256': supplement['artifact_sha256']}
        (root / 'runtime_spread.amazon_split.provenance.json').write_text(json.dumps(amazon_supplement, indent=2) + '\n')
    (root / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    columns = ['dataset', 'scale', 'query', 'completed', 'attempted', 'failed', 'unverified',
               'duckdb_default_seconds', 'base_seconds', 'onerule_seconds',
               'best_split_plan', 'best_split_seconds', 'best_binary_plan', 'best_binary_seconds', 'default_over_best_split']
    with (root / 'summary.tsv').open('w') as stream:
        writer = csv.DictWriter(stream, fieldnames=columns, delimiter='\t', lineterminator='\n', restval='NA')
        writer.writeheader()
        writer.writerows(summary['cells'])
    with (root / 'historical_counts.tsv').open('w') as stream:
        writer = csv.writer(stream, delimiter='\t', lineterminator='\n')
        writer.writerow(['dataset', 'scale', 'query', 'algorithm', 'sql_count', 'historical_flowlog_count',
                         'count_matches', 'sql_seconds', 'historical_flowlog_seconds', 'historical_flowlog_commit'])
        for row in records:
            old = row['historical_flowlog']
            if old:
                writer.writerow([Path(row['dataset_file']).stem, row['scale'], row['query'], row['algorithm'],
                                 row['result_value'], old['result_value'], row['historical_count_matches'],
                                 row['elapsed_s_mean'], old['elapsed_s_mean'], old['flowlog_commit']])
    print(json.dumps({key: value for key, value in summary.items() if key != 'cells'}, indent=2))
    print('Saved', root / 'runtime_spread.png')


if __name__ == '__main__':
    main()
