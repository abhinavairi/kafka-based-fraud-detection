#!/usr/bin/env bash
# Validation script converted from PowerShell to POSIX shell (bash)

all_passed=true

printf "\n╔═══════════════════════════════════════════════════════════════════╗\n"
printf "║        FRAUD DETECTION SYSTEM - FINAL VALIDATION                 ║\n"
printf "╚═══════════════════════════════════════════════════════════════════╝\n\n"

# Test 1: Docker Services
printf "Test 1: Checking Docker Services...\n"
docker_status=$(docker-compose ps 2>&1 || true)
if echo "$docker_status" | grep -E -q "kafka.*Up" && echo "$docker_status" | grep -E -q "zookeeper.*Up"; then
  printf "  ✓ Docker services running\n"
else
  printf "  ✗ Docker services not running\n"
  printf "    Run: ./run.sh docker\n"
  all_passed=false
fi

# Test 2: Python Dependencies
printf "\nTest 2: Checking Python Dependencies...\n"
streamlit_version=$(python -c "import streamlit; print(streamlit.__version__)" 2>/dev/null || true)
if [[ "$streamlit_version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  printf "  ✓ Streamlit %s installed\n" "$streamlit_version"
else
  printf "  ✗ Streamlit not installed\n"
  printf "    Run: pip install streamlit\n"
  all_passed=false
fi

if python -c "import confluent_kafka, kafka, plotly, pandas" >/dev/null 2>&1; then
  printf "  ✓ Kafka and visualization libraries installed\n"
else
  printf "  ✗ Some dependencies missing\n"
  printf "    Run: pip install -r requirements.txt\n"
  all_passed=false
fi

# Test 3: Dashboard Module
printf "\nTest 3: Checking Dashboard Module...\n"
if python -c "from utils.dashboard import FraudDashboard; print('OK')" >/dev/null 2>&1; then
  printf "  ✓ Dashboard module loads correctly\n"
else
  printf "  ✗ Dashboard module has errors\n"
  all_passed=false
fi

# Test 4: Schema Files
printf "\nTest 4: Checking Schema Files...\n"
if [ -f "schemas/fraud_v1.avsc" ]; then
  printf "  ✓ Schema v1 found\n"
else
  printf "  ✗ Schema v1 missing\n"
  all_passed=false
fi

if [ -f "schemas/fraud_v2.avsc" ]; then
  printf "  ✓ Schema v2 found\n"
else
  printf "  ✗ Schema v2 missing\n"
  all_passed=false
fi

# Test 5: Application Files
printf "\nTest 5: Checking Application Files...\n"
required_files=(
  "src/fraud_producer.py"
  "src/fraud_consumer.py"
  "src/fraud_stream_processor.py"
  "utils/dashboard.py"
  "scripts/run.sh"
  "docker-compose.yml"
)
for f in "${required_files[@]}"; do
  if [ -e "$f" ]; then
    printf "  ✓ %s exists\n" "$f"
  else
    printf "  ✗ %s missing\n" "$f"
    all_passed=false
  fi
done

# Test 6: Documentation
printf "\nTest 6: Checking Documentation...\n"
doc_files=(
  "docs/README.md"
  "docs/QUICKSTART.md"
  "docs/TESTING_GUIDE.md"
  "docs/STREAMLIT_MIGRATION.md"
  "docs/QUICK_REFERENCE.md"
)
for f in "${doc_files[@]}"; do
  if [ -e "$f" ]; then
    printf "  ✓ %s exists\n" "$f"
  else
    printf "  ✗ %s missing\n" "$f"
    all_passed=false
  fi
done

# Test 7: Kafka Topics (best-effort)
printf "\nTest 7: Checking Kafka Topics...\n"
if docker ps >/dev/null 2>&1; then
  topics=$(docker exec kafka kafka-topics --bootstrap-server localhost:29092 --list 2>/dev/null || true)
  if echo "$topics" | grep -q "transactions" && echo "$topics" | grep -q "fraud-alerts"; then
    printf "  ✓ Kafka topics exist\n"
  else
    printf "  ⚠ Kafka topics not created yet (will be created when producer runs)\n"
  fi
else
  printf "  ⚠ Docker not available to check topics\n"
fi

# Test 8: Ports Availability
printf "\nTest 8: Checking Port Accessibility...\n"
# Portable ports check (avoid associative arrays for POSIX sh)
PORTS_LIST=("8080:Kafka UI" "8081:Schema Registry" "8501:Streamlit Dashboard" "9092:Kafka")

for entry in "${PORTS_LIST[@]}"; do
  port=${entry%%:*}
  service=${entry#*:}
  accessible=false
  if command -v nc >/dev/null 2>&1; then
    if nc -z localhost "$port" >/dev/null 2>&1; then accessible=true; fi
  else
    # fallback to /dev/tcp (bash feature)
    if (echo >/dev/tcp/localhost/$port) >/dev/null 2>&1; then accessible=true; fi
  fi

  if [ "$accessible" = true ]; then
    printf "  ✓ Port %s (%s) is accessible\n" "$port" "$service"
  else
    if [ "$port" -eq 8501 ]; then
      printf "  ⚠ Port %s (%s) not in use (start dashboard to use)\n" "$port" "$service"
    else
      printf "  ✗ Port %s (%s) not accessible\n" "$port" "$service"
    fi
    all_passed=false
  fi
done

# Final Summary
printf "\n═══════════════════════════════════════════════════════════════════\n"
if [ "$all_passed" = true ]; then
  printf "  VALIDATION RESULT: ✓ ALL TESTS PASSED\n"
  printf "\n  System is ready to use!\n\n"
  printf "  Quick Start:\n    1. ./run.sh processor   # Terminal 1\n    2. ./run.sh consumer    # Terminal 2\n    3. ./run.sh producer    # Terminal 3\n    4. ./run.sh dashboard   # Terminal 4 (Optional)\n\n"
    printf "  Quick Start:\n    1. ./scripts/run.sh processor   # Terminal 1\n    2. ./scripts/run.sh consumer    # Terminal 2\n    3. ./scripts/run.sh producer    # Terminal 3\n    4. ./scripts/run.sh dashboard   # Terminal 4 (Optional)\n\n"
  printf "  Access Points:\n    • Streamlit Dashboard: http://localhost:8501\n    • Kafka UI:           http://localhost:8080\n    • Schema Registry:    http://localhost:8081\n"
else
  printf "  VALIDATION RESULT: ⚠ SOME ISSUES FOUND\n\n"
  printf "  Please review the errors above and fix them.\n"
fi
printf "═══════════════════════════════════════════════════════════════════\n\n"
