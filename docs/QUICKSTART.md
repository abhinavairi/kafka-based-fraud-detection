# Quick Start Guide - Fraud Detection System

This guide will help you get the fraud detection system up and running in minutes.

## Prerequisites

- Python 3.8 or higher
- Docker Desktop installed and running
- A POSIX-compatible shell (bash/zsh)

## Step 1: Start Kafka Infrastructure

Open a terminal and navigate to the project directory:

```sh
cd /path/to/fraud_detection_system
```

Start Kafka, Zookeeper, Schema Registry, and Kafka UI (detached):

```sh
docker-compose up -d
```

Wait about 30 seconds for all services to start. Verify they're running:

```sh
docker-compose ps
```

You should see 4 services running:
- zookeeper
- kafka
- schema-registry
- kafka-ui

### Access Kafka UI

Open your browser and go to: http://localhost:8080

This provides a web interface to monitor Kafka topics, messages, and consumer groups.

## Step 2: Install Python Dependencies

Create a virtual environment (optional but recommended):

```sh
python -m venv venv
source venv/bin/activate
```

Install required packages:

```sh
pip install -r requirements.txt
```

## Step 3: Validate Schemas

Test schema version 1:

```powershell
python validation/validate_v1.py
```

Test schema version 2 and compatibility:

```powershell
python validation/validate_v2.py
```

Both should show "✓ PASSED" for all validations.

## Step 4: Run the System

You'll need 4 separate PowerShell terminals for this demo.

### Terminal 1: Start the Stream Processor

```powershell
cd "c:/Kafka_training_06092025/Kafka_Phase_2/day_4/fraud_detection_system"
python src/fraud_stream_processor.py
```

This component applies fraud detection rules to incoming transactions.

### Terminal 2: Start the Consumer

```powershell
cd "c:/Kafka_training_06092025/Kafka_Phase_2/day_4/fraud_detection_system"
python src/fraud_consumer.py
```

This component receives fraud alerts and displays them.

### Terminal 3: Start the Dashboard (Optional)

```powershell
cd "c:/Kafka_training_06092025/Kafka_Phase_2/day_4/fraud_detection_system"
streamlit run utils/dashboard.py
```

Open your browser to: http://localhost:8501

You'll see a real-time dashboard showing fraud statistics and alerts.

### Terminal 4: Start the Producer

```powershell
cd "c:/Kafka_training_06092025/Kafka_Phase_2/day_4/fraud_detection_system"
python src/fraud_producer.py --num-transactions 50 --fraud-percentage 0.2 --interval 2
```

This will generate 50 transactions with 20% fraud rate, 2 seconds apart.

## What You'll See

1. **Producer Terminal**: Shows generated transactions
2. **Stream Processor Terminal**: Shows fraud detection analysis
3. **Consumer Terminal**: Shows fraud alerts with detailed information
4. **Dashboard** (if running): Real-time visualization of fraud patterns

## Testing Different Scenarios

### Test with Schema V1

```powershell
python src/fraud_producer.py --schema-version v1 --num-transactions 20
```

### Test with Schema V2 (with additional fields)

```powershell
python src/fraud_producer.py --schema-version v2 --num-transactions 20
```

### Generate High Fraud Rate

```powershell
python src/fraud_producer.py --num-transactions 30 --fraud-percentage 0.5 --interval 1
```

This generates 30 transactions with 50% fraud rate, 1 second apart.

### Continuous Mode (runs until Ctrl+C)

```powershell
python src/fraud_producer.py --num-transactions 1000 --fraud-percentage 0.15 --interval 0.5
```

## Understanding Fraud Detection Rules

The stream processor detects fraud based on:

1. **High Amount**: Transactions over $5,000
2. **Suspicious Amount**: Exactly $9,999.99 (common fraud pattern)
3. **Velocity Check**: More than 5 transactions per minute from same user
4. **Location Change**: Rapid geographic changes (e.g., US → UK → US)
5. **Micro-transactions**: Very small amounts (< $1) used to test stolen cards

Each rule contributes to a fraud score (0-100). Scores ≥ 30 generate alerts.

## Monitoring with Kafka UI

1. Go to http://localhost:8080
2. Click on "local" cluster
3. View Topics:
   - `transactions`: All incoming transactions
   - `fraud-alerts`: Detected fraud alerts
4. View Consumer Groups to see processing status

## Cleanup

To stop all components:

1. Press `Ctrl+C` in each terminal
2. Stop Docker services:

```powershell
docker-compose down
```

To remove all data and start fresh:

```powershell
docker-compose down -v
```

## Troubleshooting

### Issue: "No module named 'confluent_kafka'"

**Solution**: Ensure you've installed dependencies:
```powershell
pip install -r requirements.txt
```

### Issue: Docker containers not starting

**Solution**: 
1. Ensure Docker Desktop is running
2. Check ports 9092, 8081, 8080, 2181 are not in use
3. Run: `docker-compose down -v` then `docker-compose up -d`

### Issue: Schema Registry connection failed

**Solution**: 
1. Wait 30-60 seconds after starting Docker
2. Verify Schema Registry is running: `docker-compose ps`
3. Check logs: `docker-compose logs schema-registry`

### Issue: Kafka connection timeout

**Solution**:
1. Verify Kafka is running: `docker-compose ps`
2. Check Kafka logs: `docker-compose logs kafka`
3. Ensure firewall isn't blocking ports

## Next Steps

- Explore the code in `src/` directory
- Modify fraud detection rules in `fraud_stream_processor.py`
- Customize the dashboard in `utils/dashboard.py`
- Experiment with schema evolution by creating `fraud_v3.avsc`

## Getting Help

- Check the main docs/README.md for architecture details
- Review individual Python files for inline documentation
- Check Docker logs: `docker-compose logs [service-name]`

Enjoy exploring the Kafka-based fraud detection system! 🚀
