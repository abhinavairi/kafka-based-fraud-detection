#!/bin/bash
# Production Load Test - 10,000 transactions per minute
# Automated script for continuous high-throughput testing

set -e

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Get the project root
PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PROJECT_ROOT"

# Configuration
TPS=167  # 10,000 transactions per minute = 167 TPS
DURATION=60  # Run for 60 seconds
PARTITIONING="key-based"  # or "round-robin"
MODE="sustained"  # or "burst"

printf "${GREEN}╔════════════════════════════════════════════════════════╗${NC}\n"
printf "${GREEN}║   Production Load Test - 10,000 Transactions/Min     ║${NC}\n"
printf "${GREEN}╚════════════════════════════════════════════════════════╝${NC}\n\n"

printf "${YELLOW}Configuration:${NC}\n"
printf "  Target TPS: ${GREEN}${TPS}${NC} (10,000 transactions/minute)\n"
printf "  Duration: ${GREEN}${DURATION}s${NC}\n"
printf "  Partitioning: ${GREEN}${PARTITIONING}${NC}\n"
printf "  Mode: ${GREEN}${MODE}${NC}\n\n"

# Parse command line arguments
while [[ $# -gt 0 ]]; do
  case $1 in
    --tps)
      TPS="$2"
      shift 2
      ;;
    --duration)
      DURATION="$2"
      shift 2
      ;;
    --partitioning)
      PARTITIONING="$2"
      shift 2
      ;;
    --mode)
      MODE="$2"
      shift 2
      ;;
    --continuous)
      CONTINUOUS=true
      shift
      ;;
    --help)
      echo "Usage: $0 [options]"
      echo ""
      echo "Options:"
      echo "  --tps N              Target transactions per second (default: 167)"
      echo "  --duration N         Duration in seconds (default: 60)"
      echo "  --partitioning TYPE  Partitioning strategy: key-based or round-robin (default: key-based)"
      echo "  --mode TYPE          Mode: sustained or burst (default: sustained)"
      echo "  --continuous         Run continuously (restarts after each cycle)"
      echo "  --help               Show this help message"
      echo ""
      echo "Examples:"
      echo "  $0                                    # Run default (167 TPS for 60s)"
      echo "  $0 --tps 100 --duration 120          # Run 100 TPS for 2 minutes"
      echo "  $0 --continuous                      # Run continuously"
      echo "  $0 --partitioning round-robin        # Use round-robin partitioning"
      exit 0
      ;;
    *)
      printf "${RED}Unknown option: $1${NC}\n"
      exit 1
      ;;
  esac
done

# Function to run the producer
run_producer() {
    local cycle=$1
    
    if [ -n "$cycle" ]; then
        printf "\n${BLUE}═══════════════════════════════════════════════════════${NC}\n"
        printf "${BLUE}Cycle #${cycle}${NC}\n"
        printf "${BLUE}═══════════════════════════════════════════════════════${NC}\n\n"
    fi
    
    printf "${YELLOW}Starting high-throughput producer...${NC}\n\n"
    
    python3 src/high_throughput_producer.py \
        --mode "$MODE" \
        --tps "$TPS" \
        --duration "$DURATION" \
        --partitioning "$PARTITIONING"
    
    EXIT_CODE=$?
    
    if [ $EXIT_CODE -eq 0 ]; then
        printf "\n${GREEN}✓ Producer completed successfully${NC}\n"
        return 0
    else
        printf "\n${RED}✗ Producer failed with exit code $EXIT_CODE${NC}\n"
        return $EXIT_CODE
    fi
}

# Main execution
if [ "$CONTINUOUS" = true ]; then
    printf "${YELLOW}Running in CONTINUOUS mode. Press Ctrl+C to stop.${NC}\n\n"
    
    cycle=1
    while true; do
        run_producer $cycle
        
        # Calculate stats
        total_transactions=$((TPS * DURATION * cycle))
        runtime=$((DURATION * cycle))
        
        printf "\n${GREEN}═══════════════════════════════════════════════════════${NC}\n"
        printf "${GREEN}Cumulative Statistics:${NC}\n"
        printf "  Cycles completed: ${GREEN}${cycle}${NC}\n"
        printf "  Total transactions: ${GREEN}${total_transactions}${NC}\n"
        printf "  Total runtime: ${GREEN}${runtime}s${NC}\n"
        printf "${GREEN}═══════════════════════════════════════════════════════${NC}\n\n"
        
        printf "${YELLOW}Waiting 5 seconds before next cycle...${NC}\n"
        sleep 5
        
        cycle=$((cycle + 1))
    done
else
    # Single run
    run_producer
    
    # Calculate stats
    total_transactions=$((TPS * DURATION))
    
    printf "\n${GREEN}═══════════════════════════════════════════════════════${NC}\n"
    printf "${GREEN}Production Load Test Complete!${NC}\n"
    printf "${GREEN}═══════════════════════════════════════════════════════${NC}\n\n"
    printf "Expected transactions: ${GREEN}${total_transactions}${NC}\n"
    printf "Check the dashboard at: ${BLUE}http://localhost:8501${NC}\n\n"
    
    printf "${YELLOW}To view Kafka metrics:${NC}\n"
    printf "  Consumer groups: docker exec kafka kafka-consumer-groups --bootstrap-server localhost:29092 --list\n"
    printf "  Topic details: docker exec kafka kafka-topics --bootstrap-server localhost:29092 --describe --topic transactions\n\n"
fi
