# Testing Guide - Fraud Detection System

## Overview

This guide provides comprehensive testing scenarios for the Kafka-based Fraud Detection System.

## Prerequisites

Before running tests, ensure:
- ✅ Docker Desktop is running
- ✅ Python 3.8+ is installed
- ✅ Dependencies are installed (`pip install -r requirements.txt`)

## Quick System Check

Run this command to verify the installation:

```powershell
python -c "import confluent_kafka, kafka, dash, plotly; print('✓ All dependencies installed')"
```

## Test Scenarios

### Test 1: Infrastructure Setup

**Objective**: Verify Docker services start correctly

```powershell
# Start services
../scripts/run.sh docker

# Verify services are running
docker-compose ps

# Expected output: 4 services in "Up" state
# - zookeeper
# - kafka
# - schema-registry
# - kafka-ui
```

**Validation**:
- Kafka UI accessible at http://localhost:8080
- Schema Registry accessible at http://localhost:8081

### Test 2: Schema Validation

**Objective**: Validate Avro schemas and compatibility

```powershell
# Validate schema v1
python validation/validate_v1.py

# Validate schema v2 and compatibility
python validation/validate_v2.py
```

**Expected Results**:
```
✓ Schema v1 validation completed successfully!
✓ Schema v2 validation completed successfully!
✓ Schema v2 is compatible with v1
```

### Test 3: Basic End-to-End Flow

**Objective**: Test basic message flow through the system

**Terminal 1** - Stream Processor:
```powershell
python src/fraud_stream_processor.py
```

**Terminal 2** - Consumer:
```powershell
python src/fraud_consumer.py
```

**Terminal 3** - Producer (10 transactions, low fraud rate):
```powershell
python src/fraud_producer.py --num-transactions 10 --fraud-percentage 0.1 --interval 3
```

**Expected Behavior**:
- Producer: Shows 10 transactions being generated
- Stream Processor: Processes each transaction, may flag 1-2 as fraudulent
- Consumer: Displays any fraud alerts with details

### Test 4: High Fraud Detection

**Objective**: Test fraud detection with high fraud injection rate

```powershell
# In producer terminal
python src/fraud_producer.py --num-transactions 20 --fraud-percentage 0.5 --interval 2
```

**Expected Results**:
- ~10 transactions flagged as fraudulent (50% rate)
- Various fraud reasons: high_amount, suspicious_amount, velocity_check, etc.
- Fraud scores ranging from 30-100

**Validation Points**:
- Stream processor detects multiple fraud patterns
- Consumer displays categorized alerts (High/Medium/Low risk)
- Statistics show approximately 50% fraud rate

### Test 5: Schema Evolution (v1 to v2)

**Objective**: Verify backward compatibility

**Step 1** - Produce with v1 schema:
```powershell
python src/fraud_producer.py --schema-version v1 --num-transactions 5 --interval 2
```

**Step 2** - Produce with v2 schema:
```powershell
python src/fraud_producer.py --schema-version v2 --num-transactions 5 --interval 2
```

**Expected Results**:
- Both v1 and v2 messages processed successfully
- Stream processor handles both formats
- No errors or compatibility issues
- v2 messages include additional fields (device_id, ip_address, card_type)

### Test 6: Velocity-Based Fraud Detection

**Objective**: Trigger velocity-based fraud alerts

```powershell
# Generate rapid transactions (0.5 second interval)
python src/fraud_producer.py --num-transactions 30 --fraud-percentage 0.1 --interval 0.5
```

**Expected Results**:
- Multiple velocity_check flags for same users
- Alerts showing "Velocity Check" in fraud reasons
- Demonstrates detection of suspicious transaction patterns

### Test 7: Real-Time Dashboard

**Objective**: Verify Streamlit dashboard visualization

**Terminal 1** - Start Dashboard:
```powershell
streamlit run utils/dashboard.py
```

**Terminal 2** - Generate Continuous Traffic:
```powershell
python src/fraud_producer.py --num-transactions 100 --fraud-percentage 0.3 --interval 1
```

**Validation**:
1. Open http://localhost:8501
2. Verify dashboard shows:
   - Total alerts counter incrementing
   - Risk level distribution (High/Medium/Low)
   - Fraud score timeline updating
   - Amount distribution histogram
   - Fraud reasons pie chart
   - Top users bar chart
   - Recent alerts table with color coding

**Expected Behavior**:
- Dashboard auto-refreshes every 2 seconds
- Charts update in real-time using Streamlit
- Statistics accumulate correctly
- Interactive Plotly charts
- Color-coded risk levels (Red/Yellow/Blue)

### Test 8: Fraud Pattern Detection

**Objective**: Test specific fraud detection rules

#### Test 8.1: High Amount Detection
```powershell
# The producer automatically includes high-value transactions in fraudulent data
python src/fraud_producer.py --num-transactions 20 --fraud-percentage 0.3 --interval 2
```
**Look for**: Transactions with amounts > $5,000 flagged with "high_amount"

#### Test 8.2: Suspicious Amount Detection
**Look for**: Transactions with exactly $9,999.99 flagged with "suspicious_amount"

#### Test 8.3: Micro-Transaction Detection
**Look for**: Transactions < $1.00 flagged with "micro_transaction"

#### Test 8.4: Location Change Detection
**Look for**: Rapid location changes (e.g., NY → Tokyo → LA) flagged with "location_change"

### Test 9: Stress Test

**Objective**: Test system under high load

```powershell
# Generate 500 transactions with 1-second interval
python src/fraud_producer.py --num-transactions 500 --fraud-percentage 0.2 --interval 1
```

**Monitor**:
- CPU and memory usage
- Message processing lag
- No dropped messages
- All components remain responsive

**Success Criteria**:
- All 500 messages processed
- No errors in any component
- Fraud detection maintains accuracy
- Dashboard remains responsive

### Test 10: Multi-Consumer Test

**Objective**: Verify multiple consumers can process alerts

**Terminal 1** - Consumer 1:
```powershell
python src/fraud_consumer.py --consumer-group group1
```

**Terminal 2** - Consumer 2:
```powershell
python src/fraud_consumer.py --consumer-group group2
```

**Terminal 3** - Producer:
```powershell
python src/fraud_producer.py --num-transactions 20 --fraud-percentage 0.4 --interval 2
```

**Expected Results**:
- Both consumers receive same alerts (different consumer groups)
- Each consumer maintains independent statistics
- No message loss

### Test 11: Kafka UI Verification

**Objective**: Verify messages in Kafka UI

1. Open http://localhost:8080
2. Click on "local" cluster
3. Navigate to Topics
4. Verify topics exist:
   - `transactions`
   - `fraud-alerts`

**For each topic**:
- View messages
- Check message count
- Verify message format (Avro for transactions, JSON for alerts)
- Check consumer group offsets

### Test 12: Schema Registry Verification

**Objective**: Verify schemas in Schema Registry

**Method 1** - Via Kafka UI:
1. Go to http://localhost:8080
2. Navigate to Schema Registry
3. Verify schemas:
   - `transactions-value` (v1 and/or v2)

**Method 2** - Via API:
```powershell
# List all subjects
curl http://localhost:8081/subjects

# Get latest schema for transactions
curl http://localhost:8081/subjects/transactions-value/versions/latest
```

**Expected Results**:
- Schema(s) registered successfully
- Compatible versions maintained
- Schema IDs assigned

## Performance Benchmarks

### Expected Throughput

| Component | Expected Rate | Notes |
|-----------|--------------|-------|
| Producer | 1-1000 msg/sec | Configurable via --interval |
| Stream Processor | >1000 msg/sec | Depends on fraud rule complexity |
| Consumer | >1000 msg/sec | Display limited by console output |
| Dashboard | 100-500 msg/sec | Limited by UI refresh rate |

### Latency Targets

| Metric | Target | Notes |
|--------|--------|-------|
| Producer → Kafka | <10ms | Network dependent |
| Kafka → Stream Processor | <50ms | Processing time |
| Stream Processor → Alert | <100ms | Fraud detection logic |
| Alert → Dashboard | <2s | Dashboard refresh interval |

## Common Test Issues & Solutions

### Issue 1: Schema Registry Connection Error

**Symptom**: `Schema Registry not available`

**Solution**:
```powershell
# Wait for Schema Registry to start (can take 30-60 seconds)
Start-Sleep -Seconds 30

# Verify it's running
curl http://localhost:8081/subjects
```

### Issue 2: Kafka Connection Timeout

**Symptom**: `Kafka broker not available`

**Solution**:
```sh
# Restart Kafka services
docker-compose restart kafka

# Check Kafka logs
docker-compose logs kafka
```

### Issue 3: No Fraud Alerts Generated

**Symptom**: Consumer receives no alerts despite producer running

**Solution**:
- Verify stream processor is running
- Check fraud-percentage is > 0
- Increase fraud percentage to 0.5 for testing
- Check stream processor terminal for errors

### Issue 4: Dashboard Not Updating

**Symptom**: Dashboard shows no data

**Solution**:
- Verify alerts are being generated (check consumer)
- Refresh browser (Ctrl+F5)
- Check dashboard terminal for errors
- Verify dashboard is consuming from correct topic

### Issue 5: Import Errors

**Symptom**: `ModuleNotFoundError`

**Solution**:
```sh
# Reinstall dependencies
pip install -r requirements.txt --force-reinstall

# Or install specific package
pip install 'confluent-kafka[avro]'
```

## Automated Testing Script

Save this as `test_all.sh`:

```sh
#!/usr/bin/env bash
set -euo pipefail

echo "Starting Fraud Detection System Tests..."

echo "\nTest 1: Schema Validation"
python validation/validate_v1.py
python validation/validate_v2.py

echo "✓ All tests passed!"
```

## Test Checklist

Before considering the system production-ready, verify:

- [ ] Docker services start successfully
- [ ] Schema validation passes for v1 and v2
- [ ] Schema compatibility verified
- [ ] Producer generates transactions
- [ ] Stream processor detects fraud
- [ ] Consumer displays alerts
- [ ] Dashboard visualizes data in real-time
- [ ] All fraud detection rules trigger correctly
- [ ] Schema evolution works (v1 → v2)
- [ ] Multiple consumers work independently
- [ ] Kafka UI shows topics and messages
- [ ] Schema Registry contains schemas
- [ ] System handles 100+ transactions without errors
- [ ] No memory leaks under extended operation
- [ ] Clean shutdown of all components

## Next Steps After Testing

1. **Customize Fraud Rules**: Modify thresholds in `fraud_stream_processor.py`
2. **Add New Detection Logic**: Extend fraud detection algorithms
3. **Enhance Dashboard**: Add custom visualizations
4. **Create Schema v3**: Practice schema evolution
5. **Add Persistence**: Integrate with database for alert storage
6. **Add Alerting**: Integrate with email/SMS notification systems
7. **Performance Tuning**: Optimize for higher throughput
8. **Add Monitoring**: Integrate with Prometheus/Grafana

## Reporting Issues

If you encounter issues during testing:

1. Check component logs in respective terminals
2. Review Docker logs: `docker-compose logs [service-name]`
3. Verify network connectivity
4. Check port availability
5. Review error messages in detail

## Success Criteria

A successful test run shows:
- ✅ All components start without errors
- ✅ Messages flow through the pipeline
- ✅ Fraud detection triggers on suspicious patterns
- ✅ Dashboard displays real-time data
- ✅ Schema evolution works seamlessly
- ✅ No data loss or corruption
- ✅ System recovers gracefully from interruptions

Happy Testing! 🚀
