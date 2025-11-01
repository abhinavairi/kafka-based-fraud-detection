# Kafka-Based Fraud Detection System

## Overview
A **production-ready, horizontally scalable** real-time fraud detection system built using Apache Kafka, featuring:
- **10,000+ transactions per minute** processing capability
- **3-partition architecture** for parallel processing
- **Auto-scaling consumer groups** with partition-aware load balancing
- **Avro schema evolution** with backward compatibility
- **Real-time dashboard** with partition metrics visualization

## Quick Start

```bash
# One-command deployment of the entire scalable system
./scripts/run_scalable_system.sh

# Access dashboard: http://localhost:8501
# Run load test: ./scripts/production_load_test.sh
```

For detailed deployment instructions, see [SCALABLE_DEPLOYMENT.md](./SCALABLE_DEPLOYMENT.md)

## Architecture Components

### Core Components

#### 1. **High-Throughput Producer** (`src/high_throughput_producer.py`)
- **Performance**: 11,649 TPS burst, 167+ TPS sustained
- **Partitioning**: Key-based (user_id) and round-robin strategies
- **Compression**: LZ4 for optimal throughput
- **Batch Processing**: 32KB batches, 64MB buffer
- **Avro Serialization**: Schema Registry integration

#### 2. **Fraud Stream Processor** (`src/fraud_stream_processor.py`)
- **Real-time Detection**: 5 fraud algorithms running concurrently
- **Stateful Processing**: User transaction history and velocity tracking
- **Alert Distribution**: Round-robin across 3 partitions
- **Throughput**: Processes 100+ transactions/second
- **Algorithms**:
  - High amount detection (> $5,000)
  - Suspicious round amounts ($9,999.99)
  - Transaction velocity (> 5 per minute)
  - Rapid location changes
  - Micro-transaction patterns

#### 3. **Scaled Consumers** (`src/scaled_consumer.py`)
- **Consumer Group**: `fraud-alert-consumers-scaled`
- **Auto-balancing**: Kafka partition assignment
- **Batch Processing**: 500 records per poll
- **Partition Metrics**: Per-partition tracking and statistics
- **Scalability**: Add instances to handle increased load

#### 4. **Streamlit Dashboard** (`utils/dashboard.py`)
- **Real-time Visualization**: Auto-refreshing metrics
- **Partition Metrics**: Distribution pie chart and counts
- **Session State**: Persistent alert queue across reruns
- **Risk Classification**: High/Medium/Low alerts
- **Pattern Analysis**: Fraud reason distribution

#### 5. **Legacy Components**
- `src/fraud_producer.py` - Basic producer (legacy)
- `src/fraud_consumer.py` - Basic consumer (legacy)
### Supporting Infrastructure

#### Schema Management
- `schemas/fraud_v1.avsc` and `fraud_v2.avsc` - Versioned Avro schemas
- `src/load_schema.py` - Dynamic schema loading utility
- `src/schema_registry_client.py` - Confluent Schema Registry client

#### Docker Infrastructure (`docker-compose.yml`)
- **Kafka Broker**: Port 9092 (external), 29092 (internal)
- **Zookeeper**: Port 2181
- **Schema Registry**: Port 8081
- **Kafka UI**: Port 8080 (web interface)

#### Validation & Testing
- `validation/validate_v1.py` - Schema v1 compatibility tests
- `validation/validate_v2.py` - Schema v2 compatibility tests
- `scripts/validate_system.sh` - End-to-end system validation

## Key Features

### Scalability & Performance

1. **Horizontal Scaling**
   - 3 partitions per topic (transactions, fraud-alerts)
   - Consumer group auto-balancing
   - Add consumers on-demand (up to partition count)
   - Tested: 10,000 transactions/minute sustained load

2. **Partition Strategy**
   - Producer: Key-based or round-robin partitioning
   - Processor: Round-robin alert distribution
   - Consumer: Automatic partition assignment
   - Result: Even load distribution across partitions

3. **High Throughput**
   - LZ4 compression (fast, 2-4x compression ratio)
   - Batch processing (32KB batches)
   - Large buffers (64MB producer buffer)
   - Optimized poll intervals (500 records/poll)

### Reliability & Monitoring

1. **Schema Evolution**
   - Avro schemas with backward compatibility
   - Schema Registry for version management
   - Automatic schema validation

2. **Real-Time Monitoring**
   - Streamlit dashboard with partition metrics
   - Kafka UI for topic/consumer inspection
   - Per-partition message counts
   - Consumer lag tracking

3. **Fault Tolerance**
   - Dockerized deployment with health checks
   - Consumer group rebalancing on failures
   - Idempotent producers (exactly-once semantics)
   - Automatic reconnection handling

## Data Flow

```
Transaction → High-Throughput Producer → Kafka Topic (3 partitions)
                                              ↓
                                    Stream Processor
                                    (Fraud Detection)
                                              ↓
                                    Fraud Alerts Topic (3 partitions)
                                              ↓
                                    ┌─────────┼─────────┐
                                    ↓         ↓         ↓
                              Consumer 1  Consumer 2  Consumer 3
                                (Part 0)    (Part 1)    (Part 2)
                                    └─────────┼─────────┘
                                              ↓
                                    Streamlit Dashboard
                                    (Real-time Metrics)
```

## Project Structure

```
fraud_detection_system/
├── docker-compose.yml          # Kafka infrastructure
├── requirements.txt            # Python dependencies
├── setup.py                    # Package setup
├── schemas/                    # Avro schemas
│   ├── fraud_v1.avsc
│   └── fraud_v2.avsc
├── src/                        # Core application
│   ├── high_throughput_producer.py    # Scalable producer (NEW)
│   ├── fraud_stream_processor.py      # Fraud detection engine
│   ├── scaled_consumer.py             # Scalable consumer (NEW)
│   ├── fraud_producer.py              # Legacy producer
│   ├── fraud_consumer.py              # Legacy consumer
│   ├── load_schema.py                 # Schema utilities
│   └── schema_registry_client.py      # Schema Registry client
├── utils/                      # Utilities
│   └── dashboard.py           # Streamlit dashboard
├── validation/                 # Testing
│   ├── validate_v1.py
│   └── validate_v2.py
├── scripts/                    # Automation scripts
│   ├── run_scalable_system.sh         # Main deployment script (NEW)
│   ├── production_load_test.sh        # Load testing (NEW)
│   ├── create_partitioned_topics.sh   # Topic setup (NEW)
│   ├── test_scaling.sh                # Scaling tests
│   ├── run.sh                         # Component launcher
│   └── validate_system.sh             # System validation
└── docs/                       # Documentation
    ├── README.md                      # This file
    ├── SCALABLE_DEPLOYMENT.md         # Deployment guide (NEW)
    ├── SCALING_QUICK_REFERENCE.md     # Quick commands
    ├── SCALING_TEST_RESULTS.md        # Performance results
    ├── QUICKSTART.md                  # Getting started
    ├── TROUBLESHOOTING.md             # Common issues
    └── ARCHITECTURE_DIAGRAMS.md       # Architecture details
```

## Setup Instructions

### Prerequisites
- **Python 3.8+** (tested on 3.9, 3.13)
- **Docker** and Docker Compose
- **4GB+ RAM** for Docker containers
- **macOS, Linux, or WSL2** (for shell scripts)

### Quick Setup

#### 1. Install Dependencies
```bash
# Install Python packages
pip install -r requirements.txt

# Verify installations
python3 --version
docker --version
docker-compose --version
```

#### 2. Start the Scalable System
```bash
# One command to start everything
./scripts/run_scalable_system.sh

# This will:
# - Start Docker services (Kafka, Zookeeper, Schema Registry, Kafka UI)
# - Create partitioned topics (3 partitions each)
# - Start fraud stream processor
# - Start 3 consumer instances
# - Launch Streamlit dashboard
```

#### 3. Verify System is Running
```bash
# Check Docker services
docker-compose ps

# Check consumer group
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:29092 \
  --describe --group fraud-alert-consumers-scaled

# View partition distribution
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:29092 --topic fraud-alerts
```

#### 4. Access Dashboards
- **Fraud Detection Dashboard**: http://localhost:8501
- **Kafka UI**: http://localhost:8080
- **Schema Registry**: http://localhost:8081

### Advanced Setup Options

#### Custom Consumer Count
```bash
# Start with 5 consumers (max useful: 3 due to partition count)
./scripts/run_scalable_system.sh --consumers 5
```

#### Skip Docker Startup
```bash
# If Docker is already running
./scripts/run_scalable_system.sh --skip-docker
```

#### No Dashboard Mode
```bash
# Start without Streamlit dashboard
./scripts/run_scalable_system.sh --no-dashboard
```

## Usage

### Running Load Tests

#### Default Load Test (10k/min for 60s)
```bash
./scripts/production_load_test.sh
```

#### Custom Load Test
```bash
# 20,000 transactions/minute for 2 minutes
./scripts/production_load_test.sh --tps 333 --duration 120

# Burst mode (as fast as possible)
./scripts/production_load_test.sh --mode burst --num-transactions 50000

# Round-robin partitioning
./scripts/production_load_test.sh --partitioning round-robin
```

#### Continuous Load Testing
```bash
# Run indefinitely at 10k/min
./scripts/production_load_test.sh --continuous

# Stop with Ctrl+C
```

### Manual Component Control

#### Start Individual Components
```bash
# Stream processor only
./scripts/run.sh processor

# Single consumer
./scripts/run.sh consumer

# Dashboard only
./scripts/run.sh dashboard

# High-throughput producer (100 TPS for 60s)
./scripts/run.sh producer --tps 100 --duration 60
```

#### Stop Services
```bash
# Stop all application components
pkill -9 -f fraud_stream_processor
pkill -9 -f scaled_consumer
pkill -9 -f streamlit

# Stop Docker services
docker-compose down

# Stop and remove all data
docker-compose down -v
```

### Monitoring Commands

#### Check Partition Distribution
```bash
# View messages per partition
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:29092 --topic fraud-alerts

# Example output:
# fraud-alerts:0:3736
# fraud-alerts:1:4106
# fraud-alerts:2:4933
```

#### Monitor Consumer Group
```bash
# View consumer group details
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:29092 \
  --describe --group fraud-alert-consumers-scaled

# Check for lag (should be 0 or very low)
```

#### View Logs
```bash
# Processor logs
tail -f /tmp/fraud_detection/processor.log

# Consumer logs
tail -f /tmp/fraud_detection/consumer_1.log
tail -f /tmp/fraud_detection/consumer_2.log
tail -f /tmp/fraud_detection/consumer_3.log

# Dashboard logs
tail -f /tmp/fraud_detection/dashboard.log
```

## Performance Metrics

### Tested Performance
- **Producer Burst**: 11,649 TPS
- **Producer Sustained**: 167+ TPS (configurable)
- **Processor Throughput**: 100+ TPS
- **Consumer Lag**: 0 (under normal load)
- **End-to-End Latency**: < 100ms (p99)
- **Success Rate**: 100%

### Scalability Limits
- **Current**: 3 partitions → max 3 effective consumers
- **Recommended**: 1 partition per 50k messages/day
- **Max Throughput**: Limited by broker I/O and network

## Documentation

### Quick References
- **[SCALABLE_DEPLOYMENT.md](./SCALABLE_DEPLOYMENT.md)** - Complete deployment guide
- **[SCALING_QUICK_REFERENCE.md](./SCALING_QUICK_REFERENCE.md)** - Command cheat sheet
- **[QUICKSTART.md](./QUICKSTART.md)** - Getting started guide

### Detailed Guides
- **[TROUBLESHOOTING.md](./TROUBLESHOOTING.md)** - Common issues and solutions
- **[TESTING_GUIDE.md](./TESTING_GUIDE.md)** - Testing procedures
- **[ARCHITECTURE_DIAGRAMS.md](./ARCHITECTURE_DIAGRAMS.md)** - System architecture

### Results & Analysis
- **[SCALING_TEST_RESULTS.md](./SCALING_TEST_RESULTS.md)** - Performance benchmarks
- **[TEST_RESULTS.md](./TEST_RESULTS.md)** - Validation results

## Troubleshooting

### Common Issues

**Dashboard shows 0 alerts**
- Cause: Alert queue not in session state
- Solution: Restart dashboard, verify queue is in `st.session_state`

**Alerts only in one partition**
- Cause: Key-based partitioning with limited key range
- Solution: Processor now uses round-robin (key=None)

**Consumer lag increasing**
- Cause: Processing can't keep up with production
- Solution: Add more consumers, increase partitions, optimize processing

**Bootstrap server errors**
- Use `localhost:9092` for external connections
- Use `localhost:29092` for internal Docker connections

See [TROUBLESHOOTING.md](./TROUBLESHOOTING.md) for more solutions.

## Production Checklist

Before deploying to production:

- [ ] Increase partitions based on throughput requirements
- [ ] Configure authentication (SASL/SSL)
- [ ] Set up monitoring and alerting
- [ ] Configure log retention policies
- [ ] Implement backup and disaster recovery
- [ ] Set up consumer lag monitoring
- [ ] Configure auto-scaling policies
- [ ] Document runbooks for operations team
- [ ] Perform load testing at expected peak
- [ ] Set up dead letter queues for failed messages

## Contributing

1. Fork the repository
2. Create feature branch: `git checkout -b feature/my-feature`
3. Make changes and test thoroughly
4. Run validation: `./scripts/validate_system.sh`
5. Commit: `git commit -am 'Add new feature'`
6. Push: `git push origin feature/my-feature`
7. Create Pull Request

## License

This project is provided as-is for educational and demonstration purposes.

## Support

For issues, questions, or contributions:
- Check documentation in `docs/` folder
- Review troubleshooting guide
- Examine test results for expected behavior

---

**Status**: Production-ready, horizontally scalable fraud detection system  
**Version**: 2.0 (Scalable Architecture)  
**Last Updated**: October 2025

3. Run the components:
```bash
# Terminal 1: Start the stream processor
python src/fraud_stream_processor.py

# Terminal 2: Start the consumer
python src/fraud_consumer.py

# Terminal 3: Start the producer
python src/fraud_producer.py

# Terminal 4: Start the dashboard
streamlit run utils/dashboard.py
```

Access the dashboard at: http://localhost:8501

## Project Structure
```
fraud_detection_system/
├── schemas/
│   ├── fraud_v1.avsc
│   └── fraud_v2.avsc
├── src/
│   ├── fraud_producer.py
│   ├── fraud_consumer.py
│   ├── fraud_stream_processor.py
│   ├── load_schema.py
│   └── schema_registry_client.py
├── utils/
│   └── dashboard.py
├── validation/
│   ├── validate_v1.py
│   └── validate_v2.py
├── docker-compose.yml
├── requirements.txt
└── docs/README.md
```

## Benefits

- **Zero Downtime Schema Updates** - Seamless schema evolution
- **Real-Time Fraud Detection** - Instant fraud pattern recognition
- **Scalable Architecture** - Horizontally scalable components
- **Fault-Tolerant** - Built-in redundancy and recovery

## License
MIT
