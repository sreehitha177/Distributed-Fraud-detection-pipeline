"""Create ranked CSV and Markdown tables from benchmark sweep reports."""

import argparse
import csv
import json
import statistics
from collections import defaultdict
from pathlib import Path


def load_reports(root):
    reports = []
    for path in sorted((Path(root) / "runs").glob("*/benchmark.json")):
        report = json.loads(path.read_text())
        if report.get("status") == "completed":
            reports.append(report)
    return reports


def aggregate(reports, expected_runs=None):
    groups = defaultdict(list)
    for report in reports:
        config = report["configuration"]
        key = (
            config["partitions"], config["spark_cores"], config["trigger_seconds"],
            config["requested_rate_tps"], config["event_count"], config["model_uid"],
        )
        groups[key].append(report)

    if expected_runs is None:
        expected_runs = max((len(runs) for runs in groups.values()), default=0)

    rows = []
    for key, runs in groups.items():
        partitions, cores, trigger, requested_rate, event_count, model_uid = key
        producers = [run["producer"] for run in runs]
        consumers = [run["consumer"] for run in runs]
        producer_rate = statistics.median(row["actual_rate"] for row in producers)
        processing_rate = statistics.median(
            row["processing_throughput_tps"] for row in consumers
        )
        end_rate = statistics.median(
            row["end_to_end_throughput_tps"] for row in consumers
        )
        rejected = sum(row["rejected"] for row in consumers)
        complete = (len(runs) == expected_runs and
                    all(row["processed_events"] == event_count for row in consumers))
        # End-to-end throughput for a finite run includes fixed Spark startup and
        # final-batch drain time. Use active processing capacity to decide whether
        # the consumer can sustain the observed producer rate.
        keeps_up = complete and rejected == 0 and processing_rate >= producer_rate
        rows.append({
            "best": "", "partitions": partitions, "spark_cores": cores,
            "trigger_seconds": trigger, "requested_rate_tps": requested_rate,
            "event_count": event_count, "runs": len(runs),
            "expected_runs": expected_runs,
            "repeat_coverage": f"{len(runs)}/{expected_runs}",
            "producer_rate_tps": producer_rate,
            "processing_throughput_tps": processing_rate,
            "end_to_end_throughput_tps": end_rate,
            "mean_latency_ms": statistics.median(
                row["latency_ms"]["mean"] for row in consumers
            ),
            "p50_latency_ms": statistics.median(
                row["latency_ms"]["p50"] for row in consumers
            ),
            "p95_latency_ms": statistics.median(
                row["latency_ms"]["p95"] for row in consumers
            ),
            "p99_latency_ms": statistics.median(
                row["latency_ms"]["p99"] for row in consumers
            ),
            "maximum_latency_ms": statistics.median(
                row["latency_ms"]["maximum"] for row in consumers
            ),
            "rejected_total": rejected, "kept_up": "yes" if keeps_up else "no",
            "model_uid": model_uid,
        })

    rows.sort(key=lambda row: (
        row["requested_rate_tps"], row["kept_up"] != "yes", row["p95_latency_ms"],
        -row["end_to_end_throughput_tps"], row["spark_cores"], row["partitions"],
    ))
    marked_rates = set()
    for row in rows:
        rate = row["requested_rate_tps"]
        if row["kept_up"] == "yes" and rate not in marked_rates:
            row["best"] = "yes"
            marked_rates.add(rate)
    return rows


def write_tables(rows, suite_dir):
    suite_dir = Path(suite_dir)
    failed = len(list((suite_dir / "runs").glob("*/FAILED")))
    complete = sum(row["runs"] == row["expected_runs"] for row in rows)
    incomplete = len(rows) - complete
    csv_path = suite_dir / "summary.csv"
    markdown_path = suite_dir / "summary.md"
    if rows:
        with csv_path.open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    else:
        csv_path.write_text("")

    columns = [
        ("Best", "best"), ("Partitions", "partitions"), ("Cores", "spark_cores"),
        ("Trigger s", "trigger_seconds"), ("Target tx/s", "requested_rate_tps"),
        ("Runs", "repeat_coverage"), ("Producer tx/s", "producer_rate_tps"),
        ("Processing tx/s", "processing_throughput_tps"),
        ("End-to-end tx/s", "end_to_end_throughput_tps"),
        ("P50 ms", "p50_latency_ms"), ("P95 ms", "p95_latency_ms"),
        ("P99 ms", "p99_latency_ms"), ("Keeps up", "kept_up"),
    ]
    lines = [
        "# Kafka and Spark benchmark summary", "",
        ("Within each requested rate, configurations are ranked with sustainable runs first, "
         "then lower P95 latency. Values are medians when repeats exceed one."), "",
        (f"Configurations with results: {len(rows)}; complete: {complete}; "
         f"incomplete: {incomplete}. Failed runs: {failed}."), "",
        "| " + " | ".join(label for label, _ in columns) + " |",
        "| " + " | ".join("---" for _ in columns) + " |",
    ]
    for row in rows:
        values = []
        for _, key in columns:
            value = row[key]
            values.append(f"{value:.2f}" if isinstance(value, float) else str(value))
        lines.append("| " + " | ".join(values) + " |")
    lines.extend([
        "", "`Keeps up` requires all planned repeats to finish, every event to finish, "
        "zero rejections, and active processing throughput at least equal to producer "
        "throughput. End-to-end throughput remains in the table but includes fixed "
        "startup and final-drain time.", "",
        "`Best` marks the lowest-P95 configuration that kept up at each requested rate.", "",
    ])
    markdown_path.write_text("\n".join(lines))
    return csv_path, markdown_path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite_dir", type=Path)
    args = parser.parse_args(argv)
    expected_path = args.suite_dir / "expected_repeats.txt"
    expected_runs = int(expected_path.read_text().strip()) if expected_path.exists() else None
    rows = aggregate(load_reports(args.suite_dir), expected_runs)
    csv_path, markdown_path = write_tables(rows, args.suite_dir)
    print(markdown_path.read_text())
    print(f"CSV: {csv_path}")


if __name__ == "__main__":
    main()
