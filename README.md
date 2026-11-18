# README

To use:

```
uv sync

run.sh
```

## Paper datasets

`setup.sh` calls `load_datasets.sh` to copy existing files from the repository's
`datasets/` directory and download any missing datasets among all ten supported
datasets (including Twitter-2010). To run this step separately:

```bash
bash load_datasets.sh
```

To copy only existing local CSVs and archives without downloading:

```bash
bash load_datasets.sh --local-only
```

The default destination is `/data/wcoj_by_sql/datasets`. Set `DATASET_DIR` to
override it for loading, downloading, and running queries. Original local files
are preserved; existing destination files must match before they are reused.


`download.sh` retains the repository's original four downloads (`skitters`,
`topcats`, `gplus`, and `uspatent`) and adds the six datasets from Table 8 of
the paper. Each dataset is converted to a headerless `source,destination` CSV
under `/data/wcoj_by_sql/datasets/`; existing CSV files are left untouched. Downloaded `.txt.gz`
and `.tar.gz` archives are removed automatically after successful conversion:

```bash
./download.sh
```

With no arguments, the command downloads only the original four datasets.
The paper datasets must be selected explicitly by name.

Individual datasets can be selected by name. This is useful for the very large
Twitter-2010 graph (the compressed download alone is about 5.5 GB, and the CSV
requires substantially more space):

```bash
./download.sh skitters topcats gplus uspatent
./download.sh epinions livejournal berkstan google amazon
./download.sh twitter
```

Run `./download.sh --help` for the accepted names and output-directory option.

## Robustness tests and plots

The [hand-selected FlowLog SQL rewrites](test_5cycle/README.md) translate all 80
plans in `Partitioned-Join-Flowlog/robustness/hand_selected_split`, preserving
multi-stage splits, projection filters, shared producers, and set semantics.
The default backend uses an ordered WITH closure, disables join reordering and
build/probe swapping, materializes shared producers, and streams the final count.
Generated SQL runs against the same `R(col0,col1)` input used by the existing runner.
The [upstream workload results](test_5cycle/upstream_results/README.md) replay
the original hand-plan configuration on full Amazon and sampled BerkStan,
including plan distributions, default DuckDB controls and count validation.

The [Free Join SQL generator](freejoin/README.md) reads Datalog from stdin,
uses the atom order in the input, and writes SQL to stdout. Run the SQL with the
existing runner:

```bash
.venv/bin/python make_freejoin_plan.py < queries/3cycle.sql > /tmp/freejoin.sql
.venv/bin/python run_sql.py /tmp/freejoin.sql --dataset amazon --timeout 60
```

The [left-deep semijoin generator](leftdeep_semijoin/README.md) lives in
`leftdeep_semijoin/` and uses the same Datalog input. It follows FlowLog's
positive semijoin folding rules before the first join and after every join,
preserving the body order of the remaining joins.

```bash
.venv/bin/python -m leftdeep_semijoin < queries/3cycle.sql > /tmp/leftdeep.sql
.venv/bin/python run_sql.py /tmp/leftdeep.sql --dataset amazon --timeout 60
```

Both generators share [ordered Datalog parsing](datalog_query.py), emit an
ordered WITH closure, and leave execution to `run_sql.py`. Their implementations
and documentation live in separate packages; root-level scripts are thin entry
points.

Run robustness plans with a 15-minute timeout per query:

```bash
./run_robustness_test.sh \
  -d skitters \
  -t 900 \
  -o robustness-test/results-skitters-15min.tsv
```

Multiple datasets can be supplied with spaces, commas, or repeated `-d`
arguments. Without `-o`, each dataset is written to its own result file:

```bash
./run_robustness_test.sh -d "skitters,epinions,amazon" -t 900
```

The regular result format is:

```text
family  query  status  execution_time
```

Run the normal SQL queries in `queries/normal` as baselines. Results for every
selected dataset are appended to the shared `robustness-test/baseline.tsv`:

```bash
./run_robustness_test.sh \
  -b \
  -d "skitters epinions amazon" \
  -t 900
```

The baseline result format is:

```text
dataset  query  status  execution_time
```

`robustness-test/test.sh` keeps the commands for the complete experiment. Commands
for result files that have already been generated are commented out; currently the
active command appends to `baseline.tsv`.

Generate all regular and filtered plots from the `results-*-15min.tsv` files:

```bash
./robustness-test/plot.sh
```

Compare one query across multiple datasets with repeated `DATASET=PATH`
arguments:

```bash
uv run python single_query_multiple_dataset.py \
  --query 5cycle \
  --result topcats=robustness-test/results-topcats-5cycle-15min.tsv \
  --baseline topcats=robustness-test/baseline-topcats-5cycle.tsv \
  --result berkstan=robustness-test/results-berkstan-5cycle-15min.tsv \
  --baseline berkstan=robustness-test/baseline-berkstan-5cycle.tsv \
  -o robustness-test/results-topcats-berkstan-5cycle-15min-boxplot.png
```

The plots report slowdown relative to the matching baseline on a base-2 logarithmic
axis. A successful baseline is the normalization time. If a baseline times out or
runs out of memory, the median of the successful binary plans for that dataset and
query type is used for both binary and WCOJ. That fallback time is shown in red below
the query label. The baseline `1x` sample is included only in the binary box plot.

Each box plot uses the five-number summary directly: 0%, 25%, 50%, 75%, and 100%.
Timeout and out-of-memory plans are excluded from the box statistics and shown as
red counts aligned at the top of the plot. The filtered plots additionally exclude
disconnected binary plans containing `CROSS JOIN`.

## Split plans

The [split-plan package](split_plan/README.md) contains the interactive split
planner, random-plan generator, usage instructions, and SQL examples.
Run `python -m split_plan` for the interactive generator or
`python -m split_plan.random_generator` for random plans. Existing script entry
points remain supported.
