#!/usr/bin/env bash
set -euo pipefail

# Fraud Detection System - Quick Run Script (POSIX shell conversion)
# Usage: ./run.sh <command> [options]

COMMAND="help"
NUM_TRANSACTIONS=50
FRAUD_PERCENTAGE=0.2
INTERVAL=2.0
SCHEMA_VERSION="v1"

show_help() {
  cat <<'EOF'
Fraud Detection System - Quick Run Script
=========================================

Usage: ./run.sh <command> [options]

Commands:
  all                  - Start Docker services and validate schemas
  docker               - Start Docker services (Kafka, Schema Registry, etc.)
  producer             - Start transaction producer
  consumer             - Start fraud alert consumer
  processor            - Start fraud stream processor
  dashboard            - Start real-time dashboard
  dashboard-partitioned - Start partitioned dashboard (shows partition metrics)
  validate             - Validate schemas (v1 and v2)
  stop                 - Stop Docker services
  help                 - Show this help message

Producer Options:
  --num-transactions   Number of transactions to generate (default: 50)
  --fraud-percentage   Fraud percentage 0.0-1.0 (default: 0.2)
  --interval           Seconds between transactions (default: 2.0)
  --schema-version     Schema version v1 or v2 (default: v1)

Examples:
  ./run.sh all
  ./run.sh docker
  ./run.sh producer --num-transactions 100 --fraud-percentage 0.3

EOF
}

start_docker_services() {
  printf "\n========================================\n"
  printf "Starting Docker Services...\n"
  printf "========================================\n\n"

  docker-compose up -d
  rc=$?
  if [ $rc -eq 0 ]; then
    printf "\n✓ Docker services started successfully!\n"
    printf "\nWaiting 30 seconds for services to initialize...\n"
    sleep 30
    printf "\nService Status:\n"
    docker-compose ps
    printf "\n✓ Kafka UI available at: http://localhost:8080\n"
    printf "✓ Schema Registry available at: http://localhost:8081\n"
  else
    printf "\n✗ Failed to start Docker services\n" >&2
    exit 1
  fi
}

stop_docker_services() {
  printf "\n========================================\n"
  printf "Stopping Docker Services...\n"
  printf "========================================\n\n"
  docker-compose down
  rc=$?
  if [ $rc -eq 0 ]; then
    printf "\n✓ Docker services stopped successfully!\n"
  else
    printf "\n✗ Failed to stop Docker services\n" >&2
    exit 1
  fi
}

start_producer() {
  printf "\n========================================\n"
  printf "Starting Transaction Producer\n"
  printf "========================================\n"
  printf "Transactions:    %s\n" "$NUM_TRANSACTIONS"
  printf "Fraud Rate:      %s%%\n" "$(awk -v p="$FRAUD_PERCENTAGE" 'BEGIN{printf "%.0f", p*100}')"
  printf "Interval:        %s seconds\n" "$INTERVAL"
  printf "Schema Version:  %s\n" "$SCHEMA_VERSION"
  printf "========================================\n\n"

  python3 src/fraud_producer.py \
    --num-transactions "$NUM_TRANSACTIONS" \
    --fraud-percentage "$FRAUD_PERCENTAGE" \
    --interval "$INTERVAL" \
    --schema-version "$SCHEMA_VERSION"
}

start_consumer() {
  printf "\n========================================\n"
  printf "Starting Fraud Alert Consumer\n"
  printf "========================================\n\n"
  python3 src/fraud_consumer.py
}

start_processor() {
  printf "\n========================================\n"
  printf "Starting Fraud Stream Processor\n"
  printf "========================================\n\n"
  python3 src/fraud_stream_processor.py
}

start_dashboard() {
  printf "\n========================================\n"
  printf "Starting Real-Time Streamlit Dashboard\n"
  printf "========================================\n\n"
  printf "Dashboard will be available at: http://localhost:8501\n"
  cd "$(dirname "$0")/.." || exit 1
  python3 -m streamlit run utils/dashboard.py --server.headless true --server.port 8501 -- --bootstrap-servers localhost:9092 --alerts-topic fraud-alerts
}

start_partitioned_dashboard() {
  printf "\n========================================\n"
  printf "Starting Partitioned Dashboard\n"
  printf "========================================\n\n"
  printf "Dashboard will be available at: http://localhost:8501\n"
  printf "This version shows partition-level metrics.\n"
  cd "$(dirname "$0")/.." || exit 1
  python3 -m streamlit run utils/partitioned_dashboard.py --server.headless true --server.port 8501 -- --bootstrap-servers localhost:9092 --alerts-topic fraud-alerts
}

test_schemas() {
  printf "\n========================================\n"
  printf "Validating Schemas\n"
  printf "========================================\n\n"

  printf "Validating Schema v1...\n"
  python3 validation/validate_v1.py
  rc1=$?

  printf "\n\nValidating Schema v2...\n"
  python3 validation/validate_v2.py
  rc2=$?

  if [ $rc1 -eq 0 ] && [ $rc2 -eq 0 ]; then
    printf "\n✓ All schema validations passed!\n"
  else
    printf "\n✗ Schema validation failed\n" >&2
    exit 1
  fi
}

start_all() {
  start_docker_services
  printf "\n"
  test_schemas
  printf "\n========================================\n"
  printf "Setup Complete!\n"
  printf "========================================\n\n"
  printf "Next steps:\n  1. Open 3 more terminals\n  2. Terminal 2: ./run.sh processor\n  3. Terminal 3: ./run.sh consumer\n  4. Terminal 4: ./run.sh producer\n"
}

# --- Argument parsing ---
if [ $# -gt 0 ]; then
  case "$1" in
    all|docker|producer|consumer|processor|dashboard|dashboard-partitioned|validate|stop|help)
      COMMAND="$1"
      shift
      ;;
    *)
      ;;
  esac
fi

# Parse remaining options for producer
while [ $# -gt 0 ]; do
  case "$1" in
    --num-transactions|-n)
      NUM_TRANSACTIONS="$2"; shift 2;;
    --fraud-percentage|-f)
      FRAUD_PERCENTAGE="$2"; shift 2;;
    --interval|-i)
      INTERVAL="$2"; shift 2;;
    --schema-version|-s)
      SCHEMA_VERSION="$2"; shift 2;;
    --help|-h)
      show_help; exit 0;;
    *)
      # unknown option
      shift;;
  esac
done

case "$COMMAND" in
  all) start_all ;;
  docker) start_docker_services ;;
  producer) start_producer ;;
  consumer) start_consumer ;;
  processor) start_processor ;;
  dashboard) start_dashboard ;;
  dashboard-partitioned) start_partitioned_dashboard ;;
  validate) test_schemas ;;
  stop) stop_docker_services ;;
  help|*) show_help ;;
esac
