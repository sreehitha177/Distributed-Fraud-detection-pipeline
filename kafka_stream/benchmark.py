"""Measure one Kafka/Spark fraud-scoring configuration end to end."""

import argparse
import json
import math
import statistics
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from pyspark.sql import SparkSession
from pyspark.storagelevel import StorageLevel


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from kafka_stream.consumer import parse_events, score_events
from kafka_stream.producer import (
    ACK_TIMEOUT_SECONDS, load_transactions, send_transactions,
)
from ml_model.model_utils import (
    get_classifier, load_fraud_model, load_run_manifest, validate_run_model,
)
from ml_model.train import FEATURE_COLUMNS, write_json
from ml_model.tune_threshold import load_selected_threshold


def positive_finite(value):
    value = float(value)
    if not math.isfinite(value) or value <= 0:
        raise argparse.ArgumentTypeError("must be finite and greater than zero")
    return value


def positive_integer(value):
    value = int(value)
    if value <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return value


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", required=True, type=Path)
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9092")
    parser.add_argument("--count", type=positive_integer, default=1000)
    parser.add_argument("--rate", type=positive_finite, default=100.0,
                        help="Requested producer rate in transactions/second")
    parser.add_argument("--partitions", type=positive_integer, default=1)
    parser.add_argument("--cores", type=positive_integer, default=2)
    parser.add_argument("--trigger-seconds", type=positive_finite, default=2.0)
    parser.add_argument("--max-offsets-per-trigger", type=positive_integer, default=10000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--keep-topic", action="store_true",
                        help="Retain the temporary Kafka topic after the benchmark")
    parser.add_argument("--output-dir", type=Path,
                        help="Must be new or empty; default is runtime/benchmarks/<run-id>")
    args = parser.parse_args(argv)
    args.run_dir = args.run_dir.resolve()
    args.benchmark_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ_") + uuid.uuid4().hex[:8]
    args.topic = "fraud-benchmark-" + args.benchmark_id.lower().replace("_", "-")
    args.output_dir = (args.output_dir or PROJECT_ROOT / "kafka_stream" / "runtime"
                       / "benchmarks" / args.benchmark_id).resolve()
    if args.output_dir.exists() and any(args.output_dir.iterdir()):
        parser.error("--output-dir must be new or empty")
    return args


def percentile(values, fraction):
    """Linear percentile for a nonempty numeric sequence."""
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def create_topic(bootstrap_servers, topic, partitions):
    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
    try:
        admin.create_topics([NewTopic(
            name=topic, num_partitions=partitions, replication_factor=1,
        )])
    finally:
        admin.close()


def delete_topic(bootstrap_servers, topic):
    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
    try:
        admin.delete_topics([topic], timeout_ms=10000)
    finally:
        admin.close()


def main():
    args = parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    manifest = load_run_manifest(args.run_dir)
    spark = (SparkSession.builder.master(f"local[{args.cores}]")
             .appName("FraudStreamingBenchmark")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(args.cores))
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    query = producer = None
    topic_created = False
    state = {
        "processed": 0, "scored": 0, "rejected": 0, "fraud_alerts": 0,
        "processing_seconds": 0.0, "latencies": [], "batches": [],
        "first_event_timestamp": None,
    }
    state_lock = threading.Lock()
    complete = threading.Event()
    try:
        model = load_fraud_model(args.run_dir / "model")
        features = validate_run_model(manifest, model, FEATURE_COLUMNS)
        classifier = get_classifier(model)
        threshold = load_selected_threshold(
            args.run_dir / "threshold.json", classifier.uid, features,
        )
        transactions = load_transactions(spark, args.run_dir / "test.parquet", features)
        create_topic(args.bootstrap_servers, args.topic, args.partitions)
        topic_created = True

        source = (spark.readStream.format("kafka")
                  .option("kafka.bootstrap.servers", args.bootstrap_servers)
                  .option("subscribe", args.topic)
                  .option("startingOffsets", "earliest")
                  .option("failOnDataLoss", "true")
                  .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
                  .load())
        predictions = score_events(parse_events(source, features), model, features, threshold)

        def process_batch(batch, batch_id):
            started = time.perf_counter()
            batch = batch.persist(StorageLevel.MEMORY_AND_DISK)
            batch_path = args.output_dir / "predictions" / f"batch-{batch_id:020d}"
            try:
                batch.write.mode("overwrite").json(str(batch_path))
                completed_at = time.time()
                processing_duration = time.perf_counter() - started
                rows = batch.select(
                    "EventTimestamp", "status", "final_prediction",
                ).collect()
            finally:
                batch.unpersist()
            if not rows:
                return
            latencies = [completed_at - row["EventTimestamp"] for row in rows
                         if row["EventTimestamp"] is not None]
            event_timestamps = [row["EventTimestamp"] for row in rows
                                if row["EventTimestamp"] is not None]
            scored = sum(row["status"] == "scored" for row in rows)
            rejected = len(rows) - scored
            fraud_alerts = sum((row["final_prediction"] or 0) == 1 for row in rows)
            result = {
                "batch_id": batch_id,
                "events": len(rows),
                "processing_seconds": processing_duration,
                "processing_throughput_tps": len(rows) / processing_duration,
                "completion_epoch_seconds": completed_at,
                "latency_p50_ms": percentile(latencies, 0.50) * 1000,
                "latency_p95_ms": percentile(latencies, 0.95) * 1000,
                "latency_p99_ms": percentile(latencies, 0.99) * 1000,
            }
            with state_lock:
                state["processed"] += len(rows)
                state["scored"] += scored
                state["rejected"] += rejected
                state["fraud_alerts"] += fraud_alerts
                state["processing_seconds"] += processing_duration
                state["latencies"].extend(latencies)
                state["batches"].append(result)
                batch_first_event = min(event_timestamps)
                if (state["first_event_timestamp"] is None
                        or batch_first_event < state["first_event_timestamp"]):
                    state["first_event_timestamp"] = batch_first_event
                processed = state["processed"]
            print(f"Batch {batch_id}: {len(rows)} events, "
                  f"{result['processing_throughput_tps']:.2f} tx/s processing, "
                  f"P95 latency {result['latency_p95_ms']:.1f} ms", flush=True)
            if processed >= args.count:
                complete.set()

        query = (predictions.writeStream.foreachBatch(process_batch)
                 .option("checkpointLocation", str(args.output_dir / "checkpoint"))
                 .trigger(processingTime=f"{args.trigger_seconds} seconds")
                 .start())
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap_servers,
            value_serializer=lambda value: json.dumps(value, allow_nan=False).encode("utf-8"),
            acks="all", retries=3, max_in_flight_requests_per_connection=1,
        )
        producer_result = send_transactions(
            producer, transactions, topic=args.topic, rate=args.rate, count=args.count,
            seed=args.seed,
        )
        timeout = max(60.0, args.count / args.rate * 4 + 30)
        if not complete.wait(timeout):
            raise TimeoutError(
                f"Timed out after {timeout:.1f}s with {state['processed']}/{args.count} events written"
            )
        if state["processed"] != args.count:
            raise RuntimeError(
                f"Expected exactly {args.count} events, processed {state['processed']}"
            )
        latencies = state["latencies"]
        last_completion = max(batch["completion_epoch_seconds"] for batch in state["batches"])
        first_send = state["first_event_timestamp"]
        summary = {
            "status": "completed",
            "benchmark_id": args.benchmark_id,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "configuration": {
                "topic": args.topic, "partitions": args.partitions,
                "spark_master": f"local[{args.cores}]", "spark_cores": args.cores,
                "trigger_seconds": args.trigger_seconds,
                "max_offsets_per_trigger": args.max_offsets_per_trigger,
                "requested_rate_tps": args.rate, "event_count": args.count,
                "model_uid": classifier.uid, "threshold": threshold,
                "run_dir": str(args.run_dir),
            },
            "producer": producer_result,
            "consumer": {
                "processed_events": state["processed"], "scored": state["scored"],
                "rejected": state["rejected"], "fraud_alerts": state["fraud_alerts"],
                "micro_batches": len(state["batches"]),
                "processing_seconds_total": state["processing_seconds"],
                "processing_throughput_tps": (
                    state["processed"] / state["processing_seconds"]
                ),
                "end_to_end_throughput_tps": state["processed"] / (last_completion - first_send),
                "latency_ms": {
                    "mean": statistics.fmean(latencies) * 1000,
                    "p50": percentile(latencies, 0.50) * 1000,
                    "p95": percentile(latencies, 0.95) * 1000,
                    "p99": percentile(latencies, 0.99) * 1000,
                    "maximum": max(latencies) * 1000,
                },
            },
            "batches": state["batches"],
            "measurement": (
                "Latency is producer EventTimestamp to completion of the local JSON prediction "
                "write for that micro-batch. Processing throughput includes model scoring and "
                "prediction-file writing."
            ),
        }
        write_json(args.output_dir / "benchmark.json", summary)
        print("\nBENCHMARK RESULT", flush=True)
        print(json.dumps(summary["configuration"], indent=2), flush=True)
        print(json.dumps(summary["consumer"], indent=2), flush=True)
        print(f"Full report: {args.output_dir / 'benchmark.json'}", flush=True)
    finally:
        if producer is not None:
            try:
                producer.close(timeout=ACK_TIMEOUT_SECONDS)
            except Exception as error:  # Keep cleaning up after a benchmark failure.
                print(f"Warning: producer cleanup failed: {error}", file=sys.stderr)
        if query is not None and query.isActive:
            try:
                query.stop()
            except Exception as error:
                print(f"Warning: streaming-query cleanup failed: {error}", file=sys.stderr)
        try:
            spark.stop()
        except Exception as error:
            print(f"Warning: Spark cleanup failed: {error}", file=sys.stderr)
        if topic_created and not args.keep_topic:
            try:
                delete_topic(args.bootstrap_servers, args.topic)
                print(f"Deleted temporary Kafka topic: {args.topic}", flush=True)
            except Exception as error:
                print(f"Warning: could not delete temporary topic {args.topic}: {error}",
                      file=sys.stderr)


if __name__ == "__main__":
    main()
