#!/bin/bash
# End-to-End Scaling Test
# Tests partitioned topics, consumer scaling, and high-throughput producer

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

printf "${GREEN}╔════════════════════════════════════════════════════════╗${NC}\n"
printf "${GREEN}║   Fraud Detection System - Scaling Test Suite        ║${NC}\n"
printf "${GREEN}╚════════════════════════════════════════════════════════╝${NC}\n\n"

# Get the project root
PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PROJECT_ROOT"

printf "${YELLOW}Step 1: Checking/Creating Partitioned Topics${NC}\n"
printf "═══════════════════════════════════════════════════════\n"

# Check if topics exist with partitions
TRANSACTIONS_PARTITIONS=$(docker exec kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic transactions 2>/dev/null | grep -c "PartitionCount: 3" || echo "0")

if [ "$TRANSACTIONS_PARTITIONS" = "0" ]; then
  printf "  Creating partitioned topics...\n"
  ./scripts/create_partitioned_topics.sh
  printf "${GREEN}✓ Partitioned topics created${NC}\n\n"
else
  printf "  ✓ Topics already exist with 3 partitions\n"
  printf "${GREEN}✓ Using existing partitioned topics${NC}\n\n"
fi

printf "${YELLOW}Step 2: Starting Stream Processors (2 instances)${NC}\n"
printf "═══════════════════════════════════════════════════════\n"
python3 src/fraud_stream_processor.py > /tmp/processor1.log 2>&1 &
PROCESSOR1_PID=$!
printf "  ✓ Processor 1 started (PID: $PROCESSOR1_PID)\n"

python3 src/fraud_stream_processor.py > /tmp/processor2.log 2>&1 &
PROCESSOR2_PID=$!
printf "  ✓ Processor 2 started (PID: $PROCESSOR2_PID)\n"

# Wait for processors to initialize
printf "  ⏳ Waiting for processors to initialize (10s)...\n"
sleep 10
printf "${GREEN}✓ Stream processors ready${NC}\n\n"

printf "${YELLOW}Step 3: Starting Scaled Consumers (3 instances)${NC}\n"
printf "═══════════════════════════════════════════════════════\n"
python3 src/scaled_consumer.py --consumer-id consumer-1 > /tmp/consumer1.log 2>&1 &
CONSUMER1_PID=$!
printf "  ✓ Consumer 1 started (PID: $CONSUMER1_PID)\n"

python3 src/scaled_consumer.py --consumer-id consumer-2 > /tmp/consumer2.log 2>&1 &
CONSUMER2_PID=$!
printf "  ✓ Consumer 2 started (PID: $CONSUMER2_PID)\n"

python3 src/scaled_consumer.py --consumer-id consumer-3 > /tmp/consumer3.log 2>&1 &
CONSUMER3_PID=$!
printf "  ✓ Consumer 3 started (PID: $CONSUMER3_PID)\n"

# Wait for consumers to join group and rebalance
printf "  ⏳ Waiting for consumer group rebalancing (15s)...\n"
sleep 15
printf "${GREEN}✓ Scaled consumers ready${NC}\n\n"

printf "${YELLOW}Step 4: Starting Partitioned Dashboard${NC}\n"
printf "═══════════════════════════════════════════════════════\n"
python3 -m streamlit run utils/partitioned_dashboard.py --server.headless true --server.port 8501 -- --bootstrap-servers localhost:9092 --alerts-topic fraud-alerts > /tmp/dashboard_partitioned.log 2>&1 &
DASHBOARD_PID=$!
printf "  ✓ Dashboard started (PID: $DASHBOARD_PID)\n"
printf "  📊 Dashboard URL: ${GREEN}http://localhost:8501${NC}\n"
sleep 5
printf "${GREEN}✓ Dashboard ready${NC}\n\n"

printf "${YELLOW}Step 5: Running High-Throughput Producer${NC}\n"
printf "═══════════════════════════════════════════════════════\n"
printf "  Mode: Sustained (167 TPS target)\n"
printf "  Duration: 60 seconds\n"
printf "  Partitioning: Key-based (by user_id)\n"
printf "  Expected: ~10,000 transactions\n\n"

printf "  ▶ Starting producer...\n"
python3 src/high_throughput_producer.py \
  --mode sustained \
  --tps 167 \
  --duration 60 \
  --partitioning key-based

PRODUCER_EXIT=$?

if [ $PRODUCER_EXIT -eq 0 ]; then
  printf "\n${GREEN}✓ Producer completed successfully${NC}\n\n"
else
  printf "\n${RED}✗ Producer failed with exit code $PRODUCER_EXIT${NC}\n\n"
fi

printf "${YELLOW}Step 6: Monitoring Phase${NC}\n"
printf "═══════════════════════════════════════════════════════\n"
printf "  ⏳ Allowing time for processing and consumption (30s)...\n"
sleep 30
printf "${GREEN}✓ Processing complete${NC}\n\n"

printf "${YELLOW}Step 7: Results${NC}\n"
printf "═══════════════════════════════════════════════════════\n\n"

printf "📊 ${GREEN}Processor Logs:${NC}\n"
printf "  View with: tail -f /tmp/processor1.log /tmp/processor2.log\n\n"

printf "📊 ${GREEN}Consumer Logs:${NC}\n"
printf "  Consumer 1: tail -f /tmp/consumer1.log\n"
printf "  Consumer 2: tail -f /tmp/consumer2.log\n"
printf "  Consumer 3: tail -f /tmp/consumer3.log\n\n"

printf "📊 ${GREEN}Dashboard:${NC}\n"
printf "  URL: http://localhost:8501\n"
printf "  Log: tail -f /tmp/dashboard_partitioned.log\n\n"

printf "📊 ${GREEN}Kafka UI:${NC}\n"
printf "  URL: http://localhost:8080\n"
printf "  Topics: transactions, fraud-alerts\n\n"

printf "${GREEN}═══════════════════════════════════════════════════════${NC}\n"
printf "${GREEN}Test Complete!${NC}\n"
printf "${GREEN}═══════════════════════════════════════════════════════${NC}\n\n"

printf "Running Processes:\n"
printf "  • Stream Processor 1: PID $PROCESSOR1_PID\n"
printf "  • Stream Processor 2: PID $PROCESSOR2_PID\n"
printf "  • Consumer 1: PID $CONSUMER1_PID\n"
printf "  • Consumer 2: PID $CONSUMER2_PID\n"
printf "  • Consumer 3: PID $CONSUMER3_PID\n"
printf "  • Dashboard: PID $DASHBOARD_PID\n\n"

printf "To stop all processes:\n"
printf "  kill $PROCESSOR1_PID $PROCESSOR2_PID $CONSUMER1_PID $CONSUMER2_PID $CONSUMER3_PID $DASHBOARD_PID\n\n"

printf "${YELLOW}Press Ctrl+C to stop monitoring and exit...${NC}\n"
wait
