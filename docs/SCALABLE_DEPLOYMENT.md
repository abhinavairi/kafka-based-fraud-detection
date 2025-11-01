# Scalable Fraud Detection System - Deployment Guide

## Overview

This guide covers deploying the fraud detection system with horizontal scalability, supporting production workloads of **10,000+ transactions per minute** with:

- **3 partitions per topic** for parallel processing
- **Multiple consumer instances** with automatic load balancing
- **High-throughput producer** (11,649+ TPS burst, 167+ TPS sustained)
- **Round-robin alert distribution** across partitions
- **Real-time dashboard** with partition metrics

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     Kafka Infrastructure                         │
│  ┌──────────┐  ┌──────────┐  ┌────────────────┐  ┌──────────┐  │
│  │Zookeeper │  │  Kafka   │  │Schema Registry │  │Kafka UI  │  │
│  │  :2181   │  │  :9092   │  │     :8081      │  │  :8080   │  │
│  └──────────┘  └──────────┘  └────────────────┘  └──────────┘  │
└─────────────────────────────────────────────────────────────────┘
                               │
                   ┌───────────┴───────────┐
                   │                       │
        ┌──────────▼──────────┐ ┌─────────▼──────────┐
        │ transactions topic  │ │ fraud-alerts topic │
        │   (3 partitions)    │ │   (3 partitions)   │
        └─────────────────────┘ └────────────────────┘
                   │                       │
        ┌──────────▼──────────┐           │
        │  High-Throughput    │           │
        │     Producer        │           │
        │  (10k+ TPS burst)   │           │
        └─────────────────────┘           │
                   │                       │
        ┌──────────▼──────────┐           │
        │ Fraud Stream        │           │
        │   Processor         │───────────┘
        │ (Round-robin dist.) │
        └─────────────────────┘
                               │
                   ┌───────────┴───────────┬───────────┐
                   │                       │           │
        ┌──────────▼──────────┐ ┌─────────▼─┐ ┌──────▼─────┐
        │  Consumer Instance  │ │ Consumer  │ │ Consumer   │
        │        #1           │ │    #2     │ │    #3      │
        │   (Partition 0)     │ │(Part. 1)  │ │(Part. 2)   │
        └─────────────────────┘ └───────────┘ └────────────┘
                               │
                   ┌───────────┴───────────┐
                   │                       │
        ┌──────────▼──────────┐ ┌─────────▼──────────┐
        │ Streamlit Dashboard │ │  External Systems  │
        │   (Port 8501)       │ │  (Future: SIEM,    │
        │ - Partition metrics │ │   Analytics, etc.) │
        └─────────────────────┘ └────────────────────┘
```

## Quick Start

### 1. One-Command Deployment

```bash
# Start entire scalable system with 3 consumer instances
./scripts/run_scalable_system.sh

# Custom number of consumers
./scripts/run_scalable_system.sh --consumers 5

# Skip Docker startup (if already running)
./scripts/run_scalable_system.sh --skip-docker

# Without dashboard
./scripts/run_scalable_system.sh --no-dashboard
```

### 2. Access the System

- **Dashboard**: http://localhost:8501
- **Kafka UI**: http://localhost:8080
- **Schema Registry**: http://localhost:8081

### 3. Run Load Test

```bash
# Default: 10,000 transactions in 60 seconds
./scripts/production_load_test.sh

# Continuous production load
./scripts/production_load_test.sh --continuous

# Custom throughput (20k/min)
./scripts/production_load_test.sh --tps 333 --duration 60
```

## Component Details

### Partitioned Topics

Both topics use **3 partitions** for parallel processing:

```bash
# View topic details
docker exec kafka kafka-topics --bootstrap-server localhost:29092 \
  --describe --topic transactions

docker exec kafka kafka-topics --bootstrap-server localhost:29092 \
  --describe --topic fraud-alerts
```

**Expected Output:**
```
Topic: transactions	PartitionCount: 3	ReplicationFactor: 1
	Topic: transactions	Partition: 0	Leader: 1	Replicas: 1	Isr: 1
	Topic: transactions	Partition: 1	Leader: 1	Replicas: 1	Isr: 1
	Topic: transactions	Partition: 2	Leader: 1	Replicas: 1	Isr: 1
```

### High-Throughput Producer

Located in `src/high_throughput_producer.py`:

**Performance Metrics:**
- **Burst Mode**: 11,649 TPS
- **Sustained Mode**: 40-167 TPS (configurable)
- **Compression**: LZ4
- **Batch Size**: 32KB
- **Buffer**: 64MB

**Partitioning Strategies:**
1. **Key-based**: Routes transactions by `user_id` (same user → same partition)
2. **Round-robin**: No key, even distribution across partitions

**Usage:**
```bash
# 100 TPS for 60 seconds with key-based partitioning
python3 src/high_throughput_producer.py --mode sustained --tps 100 \
  --duration 60 --partitioning key-based

# Burst mode with round-robin
python3 src/high_throughput_producer.py --mode burst --num-transactions 10000 \
  --partitioning round-robin
```

### Fraud Stream Processor

Located in `src/fraud_stream_processor.py`:

**Key Features:**
- Consumes from all 3 partitions of `transactions` topic
- Applies 5 fraud detection algorithms
- Produces alerts with **round-robin distribution** (key=None)
- Compression: LZ4
- Real-time stateful processing

**Fraud Detection Logic:**
1. High amount (> $5,000)
2. Suspicious round amounts ($9,999.99)
3. Transaction velocity (> 5 per minute)
4. Rapid location changes
5. Micro-transactions (< $1)

### Scaled Consumers

Located in `src/scaled_consumer.py`:

**Scalability Features:**
- Consumer Group: `fraud-alert-consumers-scaled`
- Auto-partition assignment via group coordination
- Partition-level metrics tracking
- Max poll records: 500 (batch processing)

**Scaling Behavior:**
```
1 Consumer:  Consumes from partitions 0, 1, 2
2 Consumers: Consumer 1 → partitions 0, 1; Consumer 2 → partition 2
3 Consumers: Consumer 1 → partition 0; Consumer 2 → partition 1; Consumer 3 → partition 2
4+ Consumers: Some consumers idle (max 3 partitions available)
```

**View Consumer Group:**
```bash
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:29092 \
  --describe --group fraud-alert-consumers-scaled
```

### Streamlit Dashboard

Located in `utils/dashboard.py`:

**Features:**
- **Session State Persistence**: Alert queue survives reruns
- **Partition Metrics**: 
  - Count per partition
  - Pie chart showing distribution
- **Real-time Updates**: Background consumer thread
- **Risk Classification**: High/Medium/Low
- **Fraud Pattern Analysis**: Pie charts and time series

**Partition Visualization:**
```python
# Session state includes:
st.session_state.partition_counts = {0: 1250, 1: 1380, 2: 1370}
st.session_state.num_partitions = 3
```

## Monitoring

### Check Partition Distribution

```bash
# View message counts per partition
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:29092 --topic fraud-alerts
```

**Example Output:**
```
fraud-alerts:0:3736
fraud-alerts:1:4106
fraud-alerts:2:4933
```

### Consumer Lag Monitoring

```bash
# Check consumer lag
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:29092 \
  --describe --group fraud-alert-consumers-scaled

# Expected: LAG column should be 0 or low
```

### View Logs

```bash
# Processor logs
tail -f /tmp/fraud_detection/processor.log

# Consumer logs (instance 1, 2, 3)
tail -f /tmp/fraud_detection/consumer_1.log
tail -f /tmp/fraud_detection/consumer_2.log
tail -f /tmp/fraud_detection/consumer_3.log

# Dashboard logs
tail -f /tmp/fraud_detection/dashboard.log
```

## Performance Tuning

### Producer Optimization

Edit `src/high_throughput_producer.py`:

```python
producer_config = {
    'compression.type': 'lz4',           # Fast compression
    'linger.ms': 10,                     # Batch wait time
    'batch.size': 32768,                 # 32KB batches
    'queue.buffering.max.kbytes': 65536, # 64MB buffer
    'acks': 1                            # Leader acknowledgment
}
```

### Consumer Optimization

Edit `src/scaled_consumer.py`:

```python
consumer = KafkaConsumer(
    max_poll_records=500,      # Batch size
    session_timeout_ms=30000,  # Group coordination
    fetch_min_bytes=1024,      # Minimum fetch size
    fetch_max_wait_ms=500      # Max wait for fetch
)
```

### Kafka Broker Tuning

Edit `docker-compose.yml`:

```yaml
environment:
  KAFKA_NUM_NETWORK_THREADS: 8
  KAFKA_NUM_IO_THREADS: 8
  KAFKA_SOCKET_SEND_BUFFER_BYTES: 102400
  KAFKA_SOCKET_RECEIVE_BUFFER_BYTES: 102400
  KAFKA_LOG_RETENTION_HOURS: 168
  KAFKA_LOG_SEGMENT_BYTES: 1073741824
```

## Scaling Strategies

### Horizontal Scaling

**Add More Consumers:**
```bash
# Start 5 consumers instead of 3
./scripts/run_scalable_system.sh --consumers 5
```

**Note**: Maximum effective consumers = number of partitions (3)

**Add More Partitions:**
```bash
# Increase to 6 partitions (allows 6 consumers)
docker exec kafka kafka-topics --bootstrap-server localhost:29092 \
  --alter --topic fraud-alerts --partitions 6

# Restart consumers to rebalance
pkill -9 -f scaled_consumer
./scripts/run_scalable_system.sh --skip-docker
```

### Vertical Scaling

**Increase Docker Resources:**

Edit `docker-compose.yml`:

```yaml
services:
  kafka:
    deploy:
      resources:
        limits:
          cpus: '4'
          memory: 4G
```

**Increase Consumer Batch Size:**

```python
# In scaled_consumer.py
max_poll_records=1000  # Increase from 500
```

## Troubleshooting

### Dashboard Shows 0 Alerts

**Cause**: Alert queue not in session state

**Fix**: Verify in `utils/dashboard.py`:
```python
if 'alert_queue' not in st.session_state:
    st.session_state.alert_queue = queue.Queue()
self.alert_queue = st.session_state.alert_queue  # Reference shared queue
```

### Alerts Only in One Partition

**Cause**: Key-based partitioning with limited user_id range

**Fix**: Processor uses round-robin (key=None):
```python
# In fraud_stream_processor.py
self.producer.send(
    self.output_topic,
    key=None,  # Round-robin distribution
    value=alert
)
```

### Consumer Lag Increasing

**Solutions:**
1. Add more consumer instances
2. Increase `max_poll_records`
3. Add more partitions
4. Optimize fraud detection logic

### Bootstrap Server Errors

**Internal Docker**: Use `localhost:29092`
**External Host**: Use `localhost:9092`

```bash
# Verify connectivity
nc -zv localhost 9092
```

## Production Checklist

- [ ] Increase partitions based on expected throughput (1 partition per 50k msgs/day)
- [ ] Set up consumer lag monitoring/alerting
- [ ] Configure log retention policies
- [ ] Enable authentication (SASL/SSL)
- [ ] Set up backup/disaster recovery
- [ ] Configure monitoring (Prometheus/Grafana)
- [ ] Implement dead letter queue for failed messages
- [ ] Set up alerting for consumer group rebalancing
- [ ] Configure auto-scaling policies
- [ ] Document runbooks for common issues

## Load Testing

### Sustained Load Test

```bash
# 10,000 transactions/minute for 5 minutes
./scripts/production_load_test.sh --tps 167 --duration 300

# Expected results:
# - 0 errors
# - Even partition distribution (±5%)
# - Consumer lag < 100
# - Dashboard updates in real-time
```

### Burst Load Test

```bash
# Send 50,000 transactions as fast as possible
python3 src/high_throughput_producer.py --mode burst --num-transactions 50000

# Monitor:
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:29092 \
  --describe --group fraud-alert-consumers-scaled
```

### Continuous Load Test

```bash
# Run indefinitely at 10k/min
./scripts/production_load_test.sh --continuous

# Stop with Ctrl+C
```

## Stopping the System

### Stop All Services

```bash
# Stop application components
pkill -9 -f fraud_stream_processor
pkill -9 -f scaled_consumer
pkill -9 -f streamlit

# Stop Docker infrastructure
docker-compose down
```

### Clean Kafka Data (Reset)

```bash
# Warning: Deletes all messages
docker-compose down -v
docker-compose up -d

# Recreate topics
./scripts/create_partitioned_topics.sh
```

## Next Steps

1. **Monitor**: Check dashboard at http://localhost:8501
2. **Load Test**: Run `./scripts/production_load_test.sh`
3. **Scale**: Add consumers with `--consumers N`
4. **Integrate**: Connect external systems to Kafka topics
5. **Optimize**: Tune based on metrics and requirements

## Support

- **Documentation**: See `docs/` folder
- **Quick Reference**: `docs/SCALING_QUICK_REFERENCE.md`
- **Troubleshooting**: `docs/TROUBLESHOOTING.md`
- **Architecture**: `docs/ARCHITECTURE_DIAGRAMS.md`
