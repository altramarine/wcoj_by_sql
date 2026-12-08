#!/usr/bin/env bash

set -u

repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd) || exit

usage() {
  echo "Usage: $0 [-d DATASETS] [-t SECONDS] [-o OUTPUT] [-q QUERY_TYPES] [-r] [-b]"
  echo "  DATASETS: names separated by spaces or commas; -d may also be repeated"
  echo "  QUERY_TYPES: query directories separated by spaces or commas, e.g. '3 4' or '3,4'"
  echo "  -b: append queries/normal baselines for the selected datasets to baseline.tsv"
}

read_execution_time() {
  local log_path=$1
  execution_time="NA"
  if [[ "$status" == "NORMAL" && "$exit_code" -ne 0 ]]; then
    status="ERROR"
  fi
  if [[ "$status" == "NORMAL" ]]; then
    execution_time=$(sed -nE 's/^Execution time: ([0-9]+(\.[0-9]+)?)s$/\1/p' "$log_path" | tail -n 1)
    if [[ -z "$execution_time" ]]; then
      echo "Missing query execution time in $log_path" >&2
      status="ERROR"
      execution_time="NA"
    fi
  fi
}

write_run_details() {
  local log_path=$1
  {
    printf 'dataset\t%s\nsql_file\t%s\n' "$dataset" "$sql_file"
    printf 'status\t%s\nexit_code\t%s\n' "$status" "$exit_code"
    printf 'execution_seconds\t%s\n' "$execution_time"
    awk -v start="$start_time" -v end="$end_time" \
      'BEGIN { printf "process_wall_seconds\t%.3f\n", end - start }'
  } > "${log_path}.meta.tsv"
}

datasets=()
timeout_seconds="600"
output=""
resume=false
query_types=""
baseline=false

while getopts ":d:t:o:q:hrb" option; do
  case "$option" in
    d)
      dataset_argument=${OPTARG//,/ }
      for selected_dataset in $dataset_argument; do
        datasets+=("$selected_dataset")
      done
      ;;
    t) timeout_seconds="$OPTARG" ;;
    o) output="$OPTARG" ;;
    q) query_types="${OPTARG//,/ }" ;;
    h) usage; exit 0 ;;
    r) resume=true ;;
    b) baseline=true ;;
    \?) usage >&2; exit 2 ;;
    :) echo "Option -$OPTARG requires an argument" >&2; usage >&2; exit 2 ;;
  esac
done

if (( ${#datasets[@]} == 0 )); then
  datasets=(skitters)
fi

if [[ -n "$query_types" ]]; then
  for query_type in $query_types; do
    if [[ ! "$query_type" =~ ^[A-Za-z0-9_-]+$ ]]; then
      echo "Invalid query type: $query_type" >&2
      exit 2
    fi
  done
else
  query_types=$(find robustness-test/binary -mindepth 1 -maxdepth 1 -type d -printf '%f\n' | sort -V)
fi

for dataset in "${datasets[@]}"; do
  case "$dataset" in
    skitters|topcats|gplus|uspatent|epinions|livejournal|twitter|berkstan|google|amazon) ;;
    *) echo "Unsupported dataset: $dataset" >&2; exit 2 ;;
  esac
done

if [[ "$baseline" == true ]]; then
  if [[ -z "$output" ]]; then
    output="robustness-test/baseline.tsv"
  fi
  mkdir -p "$(dirname "$output")"
  if [[ ! -s "$output" ]]; then
    printf 'dataset\tquery\tstatus\texecution_time\n' > "$output"
  fi

  for dataset in "${datasets[@]}"; do
    for query_type in $query_types; do
      sql_file="queries/normal/${query_type}.sql"
      [[ -f "$sql_file" ]] || continue
      log_file="${output%.tsv}.logs/${dataset}/baseline/${query_type}.log"
      mkdir -p "$(dirname "$log_file")"

      start_time=$(date +%s.%N)
      timeout --signal=TERM --kill-after=10s "${timeout_seconds}s" \
        uv run --project "$repo_root" python -u "$repo_root/engine/run_sql.py" "$sql_file" -d "$dataset" \
          --timeout "$timeout_seconds" > "$log_file" 2>&1
      exit_code=$?
      end_time=$(date +%s.%N)

      status=$(sed -n 's/^STATUS: //p' "$log_file" | tail -n 1)
      if [[ -z "$status" ]]; then
        elapsed_seconds=$(awk -v start="$start_time" -v end="$end_time" 'BEGIN { print end - start }')
        if awk -v elapsed="$elapsed_seconds" -v limit="$timeout_seconds" 'BEGIN { exit !(elapsed >= limit) }'; then
          status="TIMEOUT"
        elif [[ "$exit_code" -eq 137 ]]; then
          status="MEMORY_OUT"
        else
          status="ERROR"
        fi
      fi

      read_execution_time "$log_file"
      write_run_details "$log_file"
      printf '%s\t%s\t%s\t%s\n' \
        "$dataset" "${query_type}.sql" "$status" "$execution_time" >> "$output"
      printf '%s/%s: %s (%ss)\n' \
        "$dataset" "${query_type}.sql" "$status" "$execution_time"
    done
  done

  echo "Baseline results appended to $output"
  exit 0
fi

if (( ${#datasets[@]} > 1 )); then
  if [[ -n "$output" ]]; then
    echo "-o can only be used with one dataset outside baseline mode" >&2
    exit 2
  fi

  for dataset in "${datasets[@]}"; do
    command=("$0" -d "$dataset" -t "$timeout_seconds" -q "$query_types")
    if [[ "$resume" == true ]]; then
      command+=(-r)
    fi
    "${command[@]}"
  done
  exit 0
fi

dataset=${datasets[0]}
if [[ -z "$output" ]]; then
  output="robustness-test/results-${dataset}.tsv"
fi

mkdir -p "$(dirname "$output")"
declare -A completed_queries=()
if [[ "$resume" == true && -f "$output" ]]; then
  while IFS=$'\t' read -r family query status execution_time; do
    [[ "$family" == "family" ]] && continue
    completed_queries["$family/$query"]="$status"
  done < "$output"
else
  printf 'family\tquery\tstatus\texecution_time\n' > "$output"
fi
declare -A status_counts=([NORMAL]=0 [TIMEOUT]=0 [MEMORY_OUT]=0)

for family in binary wcoj; do
  for query_type in $query_types; do
    while IFS= read -r sql_file; do
    query_name=${sql_file#robustness-test/"$family"/}
    if [[ "$resume" == true && -n "${completed_queries[$family/$query_name]+x}" ]]; then
      continue
    fi
    log_file="${output%.tsv}.logs/${dataset}/${family}/${query_name%.sql}.log"
    mkdir -p "$(dirname "$log_file")"
    start_time=$(date +%s.%N)
    timeout --signal=TERM --kill-after=10s "${timeout_seconds}s" \
      uv run --project "$repo_root" python -u "$repo_root/engine/run_sql.py" "$sql_file" \
        -d "$dataset" --timeout "$timeout_seconds" > "$log_file" 2>&1
    exit_code=$?
    end_time=$(date +%s.%N)

    status=$(sed -n 's/^STATUS: //p' "$log_file" | tail -n 1)
    if [[ -z "$status" ]]; then
      elapsed_seconds=$(awk -v start="$start_time" -v end="$end_time" 'BEGIN { print end - start }')
      if awk -v elapsed="$elapsed_seconds" -v limit="$timeout_seconds" 'BEGIN { exit !(elapsed >= limit) }'; then
        status="TIMEOUT"
      elif [[ "$exit_code" -eq 137 ]]; then
        status="MEMORY_OUT"
      else
        status="ERROR"
      fi
    fi
    read_execution_time "$log_file"
    write_run_details "$log_file"
    printf '%s\t%s\t%s\t%s\n' "$family" "$query_name" "$status" "$execution_time" >> "$output"
    if [[ -n "${status_counts[$status]+x}" ]]; then
      status_counts[$status]=$((status_counts[$status] + 1))
    fi
    printf '%s/%s: %s (%ss)\n' "$family" "$query_name" "$status" "$execution_time"
    done < <(find "robustness-test/$family/$query_type" -type f -name '*.sql' -print 2>/dev/null | sort -V)
  done
done

printf 'NORMAL: %s\n' "${status_counts[NORMAL]}"
printf 'TIMEOUT: %s\n' "${status_counts[TIMEOUT]}"
printf 'MEMORY_OUT: %s\n' "${status_counts[MEMORY_OUT]}"
echo "Results written to $output"
