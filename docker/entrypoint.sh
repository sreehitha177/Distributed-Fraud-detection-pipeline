#!/bin/sh
set -eu

usage() {
    cat <<'EOF'
Fraud detection pipeline container

Usage:
  fraud-pipeline consumer [arguments]  Run the Spark/Kafka streaming consumer
  fraud-pipeline producer [arguments]  Publish saved test transactions to Kafka
  fraud-pipeline train [arguments]     Train and save a model run
  fraud-pipeline evaluate [arguments]  Evaluate a completed model run
  fraud-pipeline test [arguments]      Run the Python test suite
  fraud-pipeline shell                 Start a shell
  fraud-pipeline COMMAND [arguments]   Run any other command

Examples:
  fraud-pipeline consumer --run-dir /models/RUN_ID --bootstrap-servers kafka:9092
  fraud-pipeline producer --run-dir /models/RUN_ID --bootstrap-servers kafka:9092
EOF
}

command_name="${1:-help}"
if [ "$#" -gt 0 ]; then
    shift
fi

case "$command_name" in
    help|--help|-h)
        usage
        ;;
    consumer)
        exec spark-submit kafka_stream/consumer.py "$@"
        ;;
    producer)
        exec python kafka_stream/producer.py "$@"
        ;;
    train)
        exec python ml_model/train.py "$@"
        ;;
    evaluate)
        exec python ml_model/evaluate.py "$@"
        ;;
    test)
        exec python -m unittest discover -s tests -v "$@"
        ;;
    shell)
        exec /bin/sh "$@"
        ;;
    *)
        exec "$command_name" "$@"
        ;;
esac
