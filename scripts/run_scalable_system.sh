#!/bin/bash

################################################################################
# Fraud Detection System - Scalable Deployment Script
################################################################################
# This script orchestrates the complete fraud detection system with:
# - 3 partitions per topic for horizontal scalability
# - High-throughput producer (10k+ TPS capability)
# - Multiple consumer instances for load balancing
# - Real-time fraud stream processor
# - Streamlit dashboard with partition metrics
#
# Usage:
#   ./scripts/run_scalable_system.sh [OPTIONS]
#
# Options:
#   --consumers N     Number of consumer instances to start (default: 3)
#   --skip-docker     Skip Docker services startup (use if already running)
#   --no-dashboard    Don't start the Streamlit dashboard
#   --help            Show this help message
################################################################################

set -e  # Exit on error

# Color codes for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
MAGENTA='\033[0;35m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color
BOLD='\033[1m'

# Default configuration
NUM_CONSUMERS=3
SKIP_DOCKER=false
NO_DASHBOARD=false
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
LOG_DIR="/tmp/fraud_detection"

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --consumers)
            NUM_CONSUMERS="$2"
            shift 2
            ;;
        --skip-docker)
            SKIP_DOCKER=true
            shift
            ;;
        --no-dashboard)
            NO_DASHBOARD=true
            shift
            ;;
        --help)
            grep "^#" "$0" | grep -v "#!/bin/bash" | sed 's/^# //'
            exit 0
            ;;
        *)
            echo -e "${RED}Unknown option: $1${NC}"
            echo "Use --help for usage information"
            exit 1
            ;;
    esac
done

# Create log directory
mkdir -p "$LOG_DIR"

################################################################################
# Helper Functions
################################################################################

print_header() {
    echo -e "\n${BOLD}${CYAN}╔════════════════════════════════════════════════════════════════╗${NC}"
    echo -e "${BOLD}${CYAN}║  $1${NC}"
    echo -e "${BOLD}${CYAN}╚════════════════════════════════════════════════════════════════╝${NC}\n"
}

print_step() {
    echo -e "${BLUE}▶ $1${NC}"
}

print_success() {
    echo -e "${GREEN}✓ $1${NC}"
}

print_warning() {
    echo -e "${YELLOW}⚠ $1${NC}"
}

print_error() {
    echo -e "${RED}✗ $1${NC}"
}

wait_for_service() {
    local service=$1
    local port=$2
    local max_wait=$3
    local elapsed=0
    
    print_step "Waiting for $service on port $port..."
    while ! nc -z localhost $port > /dev/null 2>&1; do
        if [ $elapsed -ge $max_wait ]; then
            print_error "$service failed to start within ${max_wait}s"
            return 1
        fi
        sleep 1
        elapsed=$((elapsed + 1))
    done
    print_success "$service is ready (${elapsed}s)"
}

cleanup_on_exit() {
    echo -e "\n${YELLOW}Cleaning up...${NC}"
    # Note: We don't kill services automatically to allow inspection
    echo -e "${CYAN}Services are still running. To stop them, run:${NC}"
    echo -e "${CYAN}  docker-compose down${NC}"
    echo -e "${CYAN}  pkill -9 -f fraud_stream_processor${NC}"
    echo -e "${CYAN}  pkill -9 -f scaled_consumer${NC}"
    echo -e "${CYAN}  pkill -9 -f streamlit${NC}"
}

trap cleanup_on_exit EXIT

################################################################################
# Main Deployment
################################################################################

print_header "Fraud Detection System - Scalable Deployment"

echo -e "${BOLD}Configuration:${NC}"
echo -e "  Project Root:        ${PROJECT_ROOT}"
echo -e "  Consumer Instances:  ${NUM_CONSUMERS}"
echo -e "  Skip Docker:         ${SKIP_DOCKER}"
echo -e "  Dashboard:           $([ "$NO_DASHBOARD" = true ] && echo "disabled" || echo "enabled")"
echo -e "  Log Directory:       ${LOG_DIR}"
echo ""

# Step 1: Docker Services
if [ "$SKIP_DOCKER" = false ]; then
    print_header "Step 1: Starting Docker Services"
    
    cd "$PROJECT_ROOT"
    
    print_step "Checking if Docker is running..."
    if ! docker info > /dev/null 2>&1; then
        print_error "Docker is not running. Please start Docker and try again."
        exit 1
    fi
    print_success "Docker is running"
    
    print_step "Starting Kafka infrastructure..."
    docker-compose down > /dev/null 2>&1 || true
    docker-compose up -d
    
    print_step "Waiting for services to be ready..."
    wait_for_service "Zookeeper" 2181 30
    wait_for_service "Kafka" 9092 60
    wait_for_service "Schema Registry" 8081 45
    wait_for_service "Kafka UI" 8080 30
    
    print_success "All Docker services are running"
    echo -e "${CYAN}  Kafka UI: http://localhost:8080${NC}"
else
    print_header "Step 1: Docker Services (Skipped)"
    print_warning "Assuming Docker services are already running"
fi

# Step 2: Create Partitioned Topics
print_header "Step 2: Creating Partitioned Topics"

print_step "Creating topics with 3 partitions each..."
"$SCRIPT_DIR/create_partitioned_topics.sh" > "$LOG_DIR/topic_creation.log" 2>&1

# Verify topics were created
print_step "Verifying topics..."
if docker exec kafka kafka-topics --bootstrap-server localhost:29092 --describe --topic transactions | grep -q "PartitionCount: 3"; then
    print_success "Topic 'transactions' has 3 partitions"
else
    print_warning "Topic 'transactions' partition count may be incorrect"
fi

if docker exec kafka kafka-topics --bootstrap-server localhost:29092 --describe --topic fraud-alerts | grep -q "PartitionCount: 3"; then
    print_success "Topic 'fraud-alerts' has 3 partitions"
else
    print_warning "Topic 'fraud-alerts' partition count may be incorrect"
fi

# Step 3: Start Fraud Stream Processor
print_header "Step 3: Starting Fraud Stream Processor"

print_step "Stopping any existing processor..."
pkill -9 -f fraud_stream_processor > /dev/null 2>&1 || true
sleep 2

print_step "Starting fraud stream processor..."
cd "$PROJECT_ROOT"
nohup python3 src/fraud_stream_processor.py > "$LOG_DIR/processor.log" 2>&1 &
PROCESSOR_PID=$!

sleep 3

if ps -p $PROCESSOR_PID > /dev/null; then
    print_success "Fraud stream processor started (PID: $PROCESSOR_PID)"
    echo -e "${CYAN}  Log: $LOG_DIR/processor.log${NC}"
else
    print_error "Fraud stream processor failed to start"
    echo -e "${CYAN}  Check log: $LOG_DIR/processor.log${NC}"
    exit 1
fi

# Step 4: Start Multiple Consumer Instances
print_header "Step 4: Starting Consumer Instances"

print_step "Stopping any existing consumers..."
pkill -9 -f scaled_consumer > /dev/null 2>&1 || true
sleep 2

print_step "Starting $NUM_CONSUMERS consumer instances..."
CONSUMER_PIDS=()

for i in $(seq 1 $NUM_CONSUMERS); do
    nohup python3 src/scaled_consumer.py > "$LOG_DIR/consumer_$i.log" 2>&1 &
    pid=$!
    CONSUMER_PIDS+=($pid)
    sleep 1
    
    if ps -p $pid > /dev/null; then
        print_success "Consumer instance $i started (PID: $pid)"
        echo -e "${CYAN}  Log: $LOG_DIR/consumer_$i.log${NC}"
    else
        print_error "Consumer instance $i failed to start"
    fi
done

# Wait for consumers to join the group
print_step "Waiting for consumers to join consumer group..."
sleep 5

# Verify consumer group
print_step "Verifying consumer group membership..."
CONSUMER_COUNT=$(docker exec kafka kafka-consumer-groups --bootstrap-server localhost:29092 --describe --group fraud-alert-consumers-scaled 2>/dev/null | grep -c "fraud-alert-consumers-scaled" || echo "0")

if [ "$CONSUMER_COUNT" -gt 0 ]; then
    print_success "Consumer group is active with members"
else
    print_warning "Consumer group may not be fully initialized yet"
fi

# Step 5: Start Streamlit Dashboard
if [ "$NO_DASHBOARD" = false ]; then
    print_header "Step 5: Starting Streamlit Dashboard"
    
    print_step "Stopping any existing dashboard..."
    pkill -9 -f streamlit > /dev/null 2>&1 || true
    sleep 2
    
    print_step "Starting Streamlit dashboard with partition metrics..."
    cd "$PROJECT_ROOT"
    nohup python3 -m streamlit run utils/dashboard.py --server.port 8501 --server.address localhost > "$LOG_DIR/dashboard.log" 2>&1 &
    DASHBOARD_PID=$!
    
    sleep 5
    
    if ps -p $DASHBOARD_PID > /dev/null; then
        print_success "Streamlit dashboard started (PID: $DASHBOARD_PID)"
        echo -e "${CYAN}  URL: http://localhost:8501${NC}"
        echo -e "${CYAN}  Log: $LOG_DIR/dashboard.log${NC}"
    else
        print_error "Streamlit dashboard failed to start"
        echo -e "${CYAN}  Check log: $LOG_DIR/dashboard.log${NC}"
    fi
else
    print_header "Step 5: Streamlit Dashboard (Skipped)"
fi

# Step 6: System Status
print_header "Deployment Complete"

echo -e "${BOLD}${GREEN}System Status:${NC}"
echo -e "  ${GREEN}✓${NC} Kafka Infrastructure:  Running"
echo -e "  ${GREEN}✓${NC} Partitioned Topics:    Created (3 partitions each)"
echo -e "  ${GREEN}✓${NC} Fraud Processor:       Running (PID: $PROCESSOR_PID)"
echo -e "  ${GREEN}✓${NC} Consumer Instances:    $NUM_CONSUMERS running"
if [ "$NO_DASHBOARD" = false ]; then
    echo -e "  ${GREEN}✓${NC} Streamlit Dashboard:   Running (PID: $DASHBOARD_PID)"
fi
echo ""

echo -e "${BOLD}${CYAN}Access Points:${NC}"
echo -e "  ${CYAN}Dashboard:${NC}        http://localhost:8501"
echo -e "  ${CYAN}Kafka UI:${NC}         http://localhost:8080"
echo -e "  ${CYAN}Schema Registry:${NC}  http://localhost:8081"
echo ""

echo -e "${BOLD}${CYAN}Log Files:${NC}"
echo -e "  ${CYAN}Processor:${NC}        $LOG_DIR/processor.log"
for i in $(seq 1 $NUM_CONSUMERS); do
    echo -e "  ${CYAN}Consumer $i:${NC}       $LOG_DIR/consumer_$i.log"
done
if [ "$NO_DASHBOARD" = false ]; then
    echo -e "  ${CYAN}Dashboard:${NC}        $LOG_DIR/dashboard.log"
fi
echo ""

echo -e "${BOLD}${CYAN}Next Steps:${NC}"
echo -e "  1. Open dashboard: ${CYAN}http://localhost:8501${NC}"
echo -e "  2. Run load test:  ${CYAN}./scripts/production_load_test.sh${NC}"
echo -e "  3. Monitor Kafka:  ${CYAN}http://localhost:8080${NC}"
echo ""

echo -e "${BOLD}${CYAN}Monitoring Commands:${NC}"
echo -e "  # View consumer group status"
echo -e "  ${CYAN}docker exec kafka kafka-consumer-groups --bootstrap-server localhost:29092 \\${NC}"
echo -e "  ${CYAN}    --describe --group fraud-alert-consumers-scaled${NC}"
echo ""
echo -e "  # View topic partition distribution"
echo -e "  ${CYAN}docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \\${NC}"
echo -e "  ${CYAN}    --broker-list localhost:29092 --topic fraud-alerts${NC}"
echo ""
echo -e "  # Tail processor logs"
echo -e "  ${CYAN}tail -f $LOG_DIR/processor.log${NC}"
echo ""

echo -e "${BOLD}${CYAN}To Stop All Services:${NC}"
echo -e "  ${CYAN}docker-compose down${NC}"
echo -e "  ${CYAN}pkill -9 -f fraud_stream_processor${NC}"
echo -e "  ${CYAN}pkill -9 -f scaled_consumer${NC}"
echo -e "  ${CYAN}pkill -9 -f streamlit${NC}"
echo ""

print_success "Fraud Detection System is ready for production load!"
