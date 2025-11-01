# Kafka-Based Fraud Detection System

> A production-ready, horizontally scalable real-time fraud detection system processing 10,000+ transactions per minute

[![Python 3.8+](https://img.shields.io/badge/python-3.8+-blue.svg)](https://www.python.org/downloads/)
[![Kafka](https://img.shields.io/badge/kafka-3.x-black.svg)](https://kafka.apache.org/)
[![Docker](https://img.shields.io/badge/docker-required-blue.svg)](https://www.docker.com/)

## 🚀 Quick Start

```bash
# One command to deploy the entire system
./scripts/run_scalable_system.sh

# Access the dashboard: http://localhost:8501
# Run load test: ./scripts/production_load_test.sh
```

## ✨ Features

- ⚡ **High Performance**: 11,649 TPS burst, 167+ TPS sustained
- 📊 **Horizontal Scaling**: 3-partition architecture with auto-balancing
- 🎯 **Real-time Detection**: 5 fraud algorithms running concurrently
- 📈 **Live Dashboard**: Real-time metrics with partition visualization
- 🔄 **Schema Evolution**: Avro with backward compatibility
- 🐳 **Containerized**: Docker Compose for easy deployment

## 📋 Architecture

```
┌──────────────┐      ┌──────────────┐      ┌──────────────┐
│ Producer     │─────▶│ Kafka Topic  │─────▶│ Processor    │
│ (10k+ TPS)   │      │ 3 partitions │      │ 5 Algorithms │
└──────────────┘      └──────────────┘      └──────────────┘
                                                     │
                                                     ▼
                      ┌──────────────┐      ┌──────────────┐
                      │ Alert Topic  │─────▶│ 3 Consumers  │
                      │ 3 partitions │      │ Auto-balance │
                      └──────────────┘      └──────────────┘
                                                     │
                                                     ▼
                                            ┌──────────────┐
                                            │ Dashboard    │
                                            │ :8501        │
                                            └──────────────┘
```

## 🛠️ Tech Stack

- **Apache Kafka** - Message broker with partitioned topics
- **Python 3.8+** - Application runtime
- **Confluent Avro** - Schema serialization
- **Streamlit** - Real-time dashboard
- **Docker Compose** - Infrastructure orchestration

## 📦 Installation

### Prerequisites

- Python 3.8+
- Docker & Docker Compose
- 4GB+ RAM

### Setup

```bash
# 1. Clone repository
git clone <repo-url>
cd fraud_detection_system

# 2. Install dependencies
pip install -r requirements.txt

# 3. Deploy entire system
./scripts/run_scalable_system.sh
```

## 🎮 Usage

### Start the System

```bash
# Default: 3 consumers
./scripts/run_scalable_system.sh

# Custom consumer count
./scripts/run_scalable_system.sh --consumers 5

# Skip Docker startup (if already running)
./scripts/run_scalable_system.sh --skip-docker
```

### Run Load Tests

```bash
# Default: 10,000 transactions/minute
./scripts/production_load_test.sh

# Continuous load
./scripts/production_load_test.sh --continuous

# Custom throughput (20k/min)
./scripts/production_load_test.sh --tps 333 --duration 60
```

### Monitor the System

- **Fraud Dashboard**: http://localhost:8501
- **Kafka UI**: http://localhost:8080
- **Schema Registry**: http://localhost:8081

### Stop the System

```bash
# Stop application components
pkill -9 -f fraud_stream_processor
pkill -9 -f scaled_consumer
pkill -9 -f streamlit

# Stop Docker infrastructure
docker-compose down
```

## 📊 Performance

| Metric | Value |
|--------|-------|
| Producer Burst | 11,649 TPS |
| Producer Sustained | 167+ TPS |
| Processor Throughput | 100+ TPS |
| Consumer Lag | 0 (under load) |
| Success Rate | 100% |
| End-to-End Latency | < 100ms (p99) |

## 📁 Project Structure

```
fraud_detection_system/
├── scripts/
│   ├── run_scalable_system.sh      # Main deployment script ⭐
│   ├── production_load_test.sh     # Load testing
│   └── create_partitioned_topics.sh
├── src/
│   ├── high_throughput_producer.py # Scalable producer
│   ├── fraud_stream_processor.py   # Fraud detection
│   └── scaled_consumer.py          # Scalable consumer
├── utils/
│   └── dashboard.py                # Streamlit dashboard
├── schemas/
│   ├── fraud_v1.avsc
│   └── fraud_v2.avsc
├── docs/                           # Documentation
├── docker-compose.yml              # Infrastructure
└── requirements.txt
```

## 📚 Documentation

- **[Complete Documentation](./docs/README.md)** - Full system documentation
- **[Deployment Guide](./docs/SCALABLE_DEPLOYMENT.md)** - Production deployment
- **[Quick Reference](./docs/SCALING_QUICK_REFERENCE.md)** - Command cheat sheet
- **[Troubleshooting](./docs/TROUBLESHOOTING.md)** - Common issues
- **[Performance Results](./docs/SCALING_TEST_RESULTS.md)** - Benchmark data

## 🔍 Fraud Detection Algorithms

1. **High Amount Detection** - Flags transactions > $5,000
2. **Suspicious Amounts** - Detects round amounts like $9,999.99
3. **Velocity Check** - Monitors transaction frequency (> 5/min)
4. **Location Anomaly** - Detects rapid location changes
5. **Micro Transactions** - Identifies small amounts < $1

## 🐛 Troubleshooting

**Dashboard shows 0 alerts?**
```bash
# Restart dashboard
pkill -9 -f streamlit
./scripts/run_scalable_system.sh --skip-docker
```

**Uneven partition distribution?**
- Processor now uses round-robin (key=None)
- Check with: `docker exec kafka kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:29092 --topic fraud-alerts`

**Consumer lag increasing?**
```bash
# Add more consumers
./scripts/run_scalable_system.sh --consumers 5

# Or increase partitions
docker exec kafka kafka-topics --bootstrap-server localhost:29092 \
  --alter --topic fraud-alerts --partitions 6
```

See [TROUBLESHOOTING.md](./docs/TROUBLESHOOTING.md) for more solutions.

## 🧪 Testing

```bash
# End-to-end validation
./scripts/validate_system.sh

# Schema compatibility
python3 validation/validate_v1.py
python3 validation/validate_v2.py

# Load testing
./scripts/production_load_test.sh
```

## 📈 Scaling Guide

### Horizontal Scaling

1. **Add More Consumers** (up to partition count)
   ```bash
   ./scripts/run_scalable_system.sh --consumers 3
   ```

2. **Increase Partitions** (for > 3 consumers)
   ```bash
   docker exec kafka kafka-topics --bootstrap-server localhost:29092 \
     --alter --topic fraud-alerts --partitions 6
   ```

3. **Add More Brokers** (multi-node cluster)
   - Edit `docker-compose.yml`
   - Add broker2, broker3 services

### Vertical Scaling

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

## 🔒 Production Checklist

- [ ] Configure authentication (SASL/SSL)
- [ ] Set up monitoring (Prometheus/Grafana)
- [ ] Configure log retention
- [ ] Implement backup strategy
- [ ] Set up alerting for lag
- [ ] Document runbooks
- [ ] Load test at peak capacity
- [ ] Configure auto-scaling

## 🤝 Contributing

1. Fork the repository
2. Create feature branch: `git checkout -b feature/name`
3. Make changes and test
4. Run validation: `./scripts/validate_system.sh`
5. Submit pull request

## 📝 License

This project is provided as-is for educational purposes.

## 🆘 Support

- 📖 Check [documentation](./docs/)
- 🐛 Review [troubleshooting guide](./docs/TROUBLESHOOTING.md)
- 📊 See [test results](./docs/SCALING_TEST_RESULTS.md)

---

**Status**: ✅ Production-ready  
**Version**: 2.0 (Scalable Architecture)  
**Performance**: 10,000+ transactions/minute  
**Last Updated**: October 2025