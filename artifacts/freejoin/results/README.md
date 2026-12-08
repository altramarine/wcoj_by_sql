# Free Join SQL rewrite: measured results

These measurements cover **Free Join logical plans lowered to SQL**, without COLT or a native multiway operator. Planning used hand-selected structures and no EXPLAIN estimates or degree statistics. Execution included the required deduplication, prefix construction, prejoins, and COUNT.

This directory retains SQL, timings, plots, and validation records from the earlier hand-selected plan experiment. Raw timing records and `source_snapshot/` preserve the paths and source code used for those measurements; `test_5cycle/free_join/` is a historical path. The current [Free Join generator](../../../planners/freejoin/README.md) accepts Datalog and outputs SQL for execution through `engine/run_sql.py`. It no longer provides separate benchmark or plotting entry points.

The [upstream workload](../../../benchmarks/test_5cycle/upstream_results/README.md) used the same inputs. The full Amazon graph has 3,387,388 edges, and the BerkStan subgraph induced by a 30% node sample has 690,966 edges. Input metadata and hashes are recorded in [results.json](results.json). The databases remain unchanged under `/data/wcoj_by_sql/flowlog_sql/`.

Settings: DuckDB 1.3.0, 64 threads, 220GB, spilling disabled, and no explicit ANALYZE. Each SQL plan had one warmup and three timed runs, shuffled with a fixed seed. Every execution used a fresh read-only connection. Timing excluded input loading, connection startup, and SQL generation, but included SQL parsing, SET/RESET, all SQL preprocessing, and COUNT. Values below are median execution times in seconds.

## Experiment 1: plan structure and cover selection

| Plan | Amazon | BerkStan |
|---|---:|---:|
| `hand_cd` | 2.808 | 4.793 |
| `from_binary` | 2.755 | 4.065 |
| `hand_bd` | 2.615 | 4.427 |
| `hand_triangle_path` | 1.674 | 1.023 |
| Original `base`, rerun | 1.205 | 1.220 |
| Original `h9`, rerun | 1.315 | 0.882 |

For this query, `factored_binary` produced SQL identical to `from_binary`. It was recorded as an alias rather than timed as a separate plan. `from_binary` used an explicitly supplied hand-selected order, not an order obtained from DuckDB.

![Fresh plan comparison](comparison.png)

Files: [raw records](results.json), [summary](summary.tsv), [executed SQL](sql/5cycle_2/), and [PDF](comparison.pdf). Dots show medians; whiskers show the observed minimum and maximum across three runs, not confidence intervals.

## Experiment 2: isolating prefix-probe costs

The blocked plan in the first experiment also changed prejoin sharing, so its improvement over the original `base` cannot be attributed entirely to Free Join. This second experiment compared prefix probes against a binary control using the same complete triangle and two-edge path prejoins:

| Plan | Amazon | BerkStan |
|---|---:|---:|
| Blocked plan with prefix probes | 1.653 | 1.023 |
| Binary control with identical shared prejoins | **0.962** | **0.847** |

![Matched prejoin ablation](ablation.png)

Files: [raw records](ablation.json), [summary](ablation_summary.tsv), [binary control SQL](sql/5cycle_2/shared_prejoin_binary.sql), and [PDF](ablation.pdf). The two experiments were run separately; their medians were calculated independently.

On both datasets, the extra prefix construction and probing cost exceeded the filtering benefit. These results support sharing complete prejoins, but do not show this SQL prefix-probe version outperforming the binary control with identical prejoins. Individual prefix costs and native Free Join execution were not measured.

## Correctness and provenance

- **348 full-tuple checks** covered eight query families, 29 generated plans including aliases, and 12 small graphs, with no duplicate outputs or mismatches. Fixtures included empty graphs, self-loops, duplicate inputs, distinct projection witnesses, and random directed graphs. An independent brute-force evaluation of the original CQ served as the oracle.
- **27 unit tests passed** at the time of measurement: 10 Free Join regressions and 17 existing translator tests.
- **All 48 timed runs and 16 warmups succeeded**, matching the independent reference counts: 244,606,197 for Amazon and 1,127,784,918 for BerkStan.
- [audit.json](audit.json) records checks of executed SQL hashes, source snapshot hashes, aliases, counts, and SQL byte equality with the generator used for that audit. Measured backend source is retained in [source_snapshot/](source_snapshot/).
- [../validation.json](../validation.json) contains the per-fixture checks. [../sql/](../sql/) contains manifests for nodes, prefixes, atom occurrences, and variable mappings.

The default optimizer, `h6`, and `h-old` were not rerun in these experiments. Earlier single-run timings were not mixed into the three-run statistics. These are historical measurements, not performance results for the current general-purpose generator.
