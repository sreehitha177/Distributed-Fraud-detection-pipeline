#!/usr/bin/env bash
# Run a local Kafka/Spark parameter grid and build a ranked result table.
set -uo pipefail

PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

RUN_DIR="${RUN_DIR:-$PROJECT_ROOT/ml_model/runs/20260917T175051Z_c44c05c3}"
VENV_DIR="${VENV_DIR:-$PROJECT_ROOT/.venv}"
RATES="${RATES:-100 250 400}"
PARTITIONS="${PARTITIONS:-1 2 4}"
CORES="${CORES:-1 2 4}"
TRIGGERS="${TRIGGERS:-0.5 2}"
COUNT="${COUNT:-5000}"
REPEATS="${REPEATS:-1}"
MAX_OFFSETS_PER_TRIGGER="${MAX_OFFSETS_PER_TRIGGER:-10000}"
SPARK_KAFKA_PACKAGE="${SPARK_KAFKA_PACKAGE:-org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.4}"

[[ -f "$RUN_DIR/manifest.json" ]] || { printf 'Missing completed run: %s\n' "$RUN_DIR" >&2; exit 2; }
[[ -x "$VENV_DIR/bin/python" ]] || { printf 'Missing virtual environment: %s\n' "$VENV_DIR" >&2; exit 2; }
[[ "$REPEATS" =~ ^[1-9][0-9]*$ ]] || { printf 'REPEATS must be a positive integer.\n' >&2; exit 2; }
command -v spark-submit >/dev/null 2>&1 || { printf 'spark-submit is not on PATH.\n' >&2; exit 2; }
if command -v kafka-topics >/dev/null 2>&1; then
    KAFKA_TOPICS_TOOL="kafka-topics"
elif command -v kafka-topics.sh >/dev/null 2>&1; then
    KAFKA_TOPICS_TOOL="kafka-topics.sh"
else
    printf 'kafka-topics is not on PATH.\n' >&2
    exit 2
fi

source "$VENV_DIR/bin/activate"
export PYSPARK_PYTHON="$VENV_DIR/bin/python"
sweep_id="$(date -u +%Y%m%dT%H%M%SZ)_$$"
SUITE_DIR="${SUITE_DIR:-$PROJECT_ROOT/kafka_stream/runtime/benchmark_sweeps/$sweep_id}"
if [[ -e "$SUITE_DIR" ]]; then
    [[ -d "$SUITE_DIR" ]] || { printf 'Suite path is not a directory: %s\n' "$SUITE_DIR" >&2; exit 2; }
    [[ -z "$(find "$SUITE_DIR" -mindepth 1 -print -quit)" ]] || {
        printf 'Suite directory must be new or empty: %s\n' "$SUITE_DIR" >&2
        exit 2
    }
fi
mkdir -p "$SUITE_DIR/logs"
printf '%s\n' "$REPEATS" > "$SUITE_DIR/expected_repeats.txt"
bootstrap="127.0.0.1:9092"
broker_pid=""

broker_ready() {
    "$KAFKA_TOPICS_TOOL" --bootstrap-server "$bootstrap" --list >/dev/null 2>&1
}

cleanup() {
    trap - EXIT INT TERM
    if [[ -n "$broker_pid" ]]; then
        kill -TERM -- "-$broker_pid" 2>/dev/null || true
        for _ in $(seq 1 20); do
            kill -0 -- "-$broker_pid" 2>/dev/null || break
            sleep 1
        done
        kill -KILL -- "-$broker_pid" 2>/dev/null || true
        wait "$broker_pid" 2>/dev/null || true
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if broker_ready; then
    printf 'Using Kafka already running at %s; it will be left running.\n' "$bootstrap"
else
    bash kafka_stream/local_kafka.sh init > "$SUITE_DIR/logs/kafka-init.log" 2>&1 || {
        cat "$SUITE_DIR/logs/kafka-init.log" >&2; exit 2;
    }
    # A separate process group lets cleanup stop Kafka and all Java children.
    set -m
    bash kafka_stream/local_kafka.sh start > "$SUITE_DIR/logs/kafka-server.log" 2>&1 &
    broker_pid=$!
    set +m
    ready=0
    for _ in $(seq 1 60); do
        if broker_ready; then ready=1; break; fi
        sleep 1
    done
    [[ "$ready" -eq 1 ]] || {
        printf 'Kafka did not start; see %s\n' "$SUITE_DIR/logs/kafka-server.log" >&2; exit 2;
    }
    printf 'Started Kafka at %s for this sweep.\n' "$bootstrap"
fi

read -r -a rate_values <<< "$RATES"
read -r -a partition_values <<< "$PARTITIONS"
read -r -a core_values <<< "$CORES"
read -r -a trigger_values <<< "$TRIGGERS"
total=$(( ${#rate_values[@]} * ${#partition_values[@]} * ${#core_values[@]} * ${#trigger_values[@]} * REPEATS ))
number=0
failures=0
printf 'Results: %s\nConfigurations: %d\n' "$SUITE_DIR" "$total"

for rate in "${rate_values[@]}"; do
    for partitions in "${partition_values[@]}"; do
        for cores in "${core_values[@]}"; do
            for trigger in "${trigger_values[@]}"; do
                for repeat in $(seq 1 "$REPEATS"); do
                    number=$((number + 1))
                    label="p${partitions}_c${cores}_t${trigger}_r${rate}_rep${repeat}"
                    run_output="$SUITE_DIR/runs/$label"
                    run_log="$SUITE_DIR/logs/$label.log"
                    printf '[%d/%d] %s\n' "$number" "$total" "$label"
                    if spark-submit \
                        --conf "spark.pyspark.python=$VENV_DIR/bin/python" \
                        --conf "spark.pyspark.driver.python=$VENV_DIR/bin/python" \
                        --packages "$SPARK_KAFKA_PACKAGE" \
                        kafka_stream/benchmark.py \
                        --run-dir "$RUN_DIR" --bootstrap-servers "$bootstrap" \
                        --count "$COUNT" --rate "$rate" \
                        --partitions "$partitions" --cores "$cores" \
                        --trigger-seconds "$trigger" \
                        --max-offsets-per-trigger "$MAX_OFFSETS_PER_TRIGGER" \
                        --output-dir "$run_output" > "$run_log" 2>&1; then
                        printf '  completed\n'
                    else
                        failures=$((failures + 1))
                        mkdir -p "$run_output"
                        printf 'See %s\n' "$run_log" > "$run_output/FAILED"
                        printf '  FAILED: see %s\n' "$run_log" >&2
                    fi
                    "$VENV_DIR/bin/python" kafka_stream/summarize_benchmarks.py "$SUITE_DIR" \
                        > "$SUITE_DIR/logs/latest-summary.log"
                done
            done
        done
    done
done

"$VENV_DIR/bin/python" kafka_stream/summarize_benchmarks.py "$SUITE_DIR"
printf 'Sweep complete: %s\n' "$SUITE_DIR"
[[ "$failures" -eq 0 ]]
