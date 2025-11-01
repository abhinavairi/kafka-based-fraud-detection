# 🚀 Quick Reference Guide

## Fraud Detection System with Streamlit Dashboard

---

## 🎯 Quick Start (One Command)

```sh
# Start everything
./scripts/run.sh all
```

Then in separate terminals:
```sh
./scripts/run.sh processor    # Terminal 2
./scripts/run.sh consumer     # Terminal 3
./scripts/run.sh producer     # Terminal 4
./scripts/run.sh dashboard    # Terminal 5 (optional)
```

---

## 📋 Command Reference

### Infrastructure
| `./scripts/run.sh producer` | Generate test transactions | Console status |
| `./scripts/run.sh consumer` | Start fraud alert consumer | Console alerts |
| `./scripts/run.sh producer` | Generate test transactions | Console status |
| `./scripts/run.sh dashboard` | Start Streamlit dashboard | http://localhost:8501 |
| `./scripts/run.sh stop` | Stop all Docker services | - |
| `./scripts/run.sh validate` | Validate schemas v1 & v2 | - |

### Application Components

| Command | Description | Output |
|---------|-------------|--------|
| `./scripts/run.sh producer` | Generate test transactions | Console status |
| `../scripts/run.sh consumer` | Start fraud alert consumer | Console alerts |
| `../scripts/run.sh producer` | Generate test transactions | Console status |
| `../scripts/run.sh dashboard` | Start Streamlit dashboard | http://localhost:8501 |

### Producer Options

```sh
# Custom transaction count
./scripts/run.sh producer --num-transactions 100

# High fraud rate (50%)
./scripts/run.sh producer --fraud-percentage 0.5

# Fast generation (0.5 second interval)
./scripts/run.sh producer --interval 0.5

# Use schema v2
./scripts/run.sh producer --schema-version v2

# Combined
./scripts/run.sh producer --num-transactions 50 --fraud-percentage 0.3 --interval 1 --schema-version v2
```

---

## 🌐 Access URLs

| Service | URL | Description |
|---------|-----|-------------|
| **Streamlit Dashboard** | http://localhost:8501 | Real-time fraud visualization |
| **Kafka UI** | http://localhost:8080 | Kafka topics and messages |
| **Schema Registry** | http://localhost:8081 | Avro schema management |

---

## 🔍 Quick Diagnostics

### Check if everything is running

```powershell
# Check Docker services
docker-compose ps

# Should show 4 services: kafka, zookeeper, schema-registry, kafka-ui
```

### Verify Kafka topics

```powershell
docker exec kafka kafka-topics --bootstrap-server localhost:29092 --list

# Should show: transactions, fraud-alerts
```

### Check message counts

```powershell
# Transactions topic
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:29092 --topic transactions

# Fraud alerts topic  
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:29092 --topic fraud-alerts
```

---

## 🐛 Common Issues & Solutions

### Issue: Streamlit not found

```powershell
# Solution: Install Streamlit
pip install --default-timeout=200 streamlit watchdog

# Or use Python module syntax
python -m streamlit run utils/dashboard.py
```

### Issue: Docker containers not starting

```powershell
# Solution: Clean restart
docker-compose down -v
docker-compose up -d
```

### Issue: Port already in use

```powershell
# Find process using port (e.g., 8501)
Get-NetTCPConnection -LocalPort 8501 | Select-Object OwningProcess

# Kill process
Stop-Process -Id <ProcessID>
```

### Issue: Schema Registry connection failed

```powershell
# Solution: Wait for services to initialize
Start-Sleep -Seconds 30

# Check Schema Registry logs
docker-compose logs schema-registry
```

---

## 📊 Dashboard Features

### Statistics (Top Cards)
- 📊 Total Alerts
- 🔴 High Risk (Score ≥70)
- 🟡 Medium Risk (Score 40-69)
- 🔵 Low Risk (Score <40)

### Charts (4 Interactive Visualizations)
1. **Fraud Score Timeline** - Real-time score tracking
2. **Amount Distribution** - Transaction value histogram
3. **Fraud Indicators** - Pie chart of detection reasons
4. **Top Users** - Bar chart of users with most alerts

### Data Table
- Shows last 10 alerts
- Color-coded by risk level
- Includes transaction details

### Sidebar
- Kafka configuration info
- Live statistics
- Manual refresh button
- Auto-refresh status (2 seconds)

---

## 🧪 Test Scenarios

### Basic Test (Low Fraud)

```powershell
../scripts/run.sh producer -NumTransactions 20 -FraudPercentage 0.1
```

### Stress Test (High Volume)

```powershell
../scripts/run.sh producer -NumTransactions 100 -FraudPercentage 0.4 -Interval 0.5
```

### Schema Evolution Test

```powershell
# Test v1
../scripts/run.sh producer -SchemaVersion v1 -NumTransactions 10

# Test v2
../scripts/run.sh producer -SchemaVersion v2 -NumTransactions 10
```

### Velocity Test (Rapid Transactions)

```powershell
../scripts/run.sh producer -NumTransactions 30 -Interval 0.3
```

---

## 📁 Important Files

| File | Purpose |
|------|---------|
| `utils/dashboard.py` | Streamlit dashboard implementation |
| `src/fraud_producer.py` | Transaction generator |
| `src/fraud_consumer.py` | Alert consumer |
| `src/fraud_stream_processor.py` | Fraud detection logic |
| `schemas/fraud_v1.avsc` | Schema version 1 |
| `schemas/fraud_v2.avsc` | Schema version 2 (backward compatible) |
| `docker-compose.yml` | Infrastructure definition |
| `requirements.txt` | Python dependencies |
| `scripts/run.sh` | Automation script |

---

## 💡 Pro Tips

### 1. Monitor in Real-Time
```sh
# Open Kafka UI to see messages flowing
open "http://localhost:8080"

# Open Streamlit dashboard
open "http://localhost:8501"
```

### 2. Generate Continuous Traffic
```sh
# Run in loop for continuous testing
while true; do
    python src/fraud_producer.py --num-transactions 10 --interval 1
    sleep 5
done
```

### 3. Export Alerts to File
```powershell
# Redirect consumer output
python src/fraud_consumer.py > fraud_alerts_$(Get-Date -Format 'yyyyMMdd_HHmmss').log
```

### 4. Check Logs
```powershell
# View all Docker logs
docker-compose logs -f

# View specific service logs
docker-compose logs -f kafka
docker-compose logs -f schema-registry
```

---

## 🎓 Learning Resources

### Kafka
- Topics, Partitions, Offsets
- Producers and Consumers
- Consumer Groups
- Schema Registry

### Avro
- Schema Definition
- Schema Evolution
- Backward Compatibility
- Serialization/Deserialization

### Streamlit
- Layouts and Columns
- Session State
- Charts (Plotly integration)
- Auto-refresh with `st.rerun()`

---

## 📞 Support

### Documentation Files
1. `docs/README.md` - Project overview
2. `docs/QUICKSTART.md` - Setup guide
3. `docs/TESTING_GUIDE.md` - Test scenarios
4. `docs/STREAMLIT_MIGRATION.md` - Dashboard migration details
5. `docs/COMPLETION_SUMMARY.md` - Final status

### Useful Commands
```sh
# Help
./scripts/run.sh help

# Check Python environment
python --version
pip list | grep -E "streamlit|kafka|plotly"

# Check Docker
docker --version
docker-compose --version
```

---

## ✅ System Status

### Current Configuration
- **Kafka**: localhost:9092
- **Schema Registry**: localhost:8081
- **Streamlit**: localhost:8501
- **Kafka UI**: localhost:8080

### Components Status
- ✅ Docker Services: Running
- ✅ Streamlit: Installed (v1.50.0)
- ✅ Schemas: Validated (v1 & v2)
- ✅ Documentation: Complete
- ✅ Tests: Passing

---

**Last Updated**: October 27, 2025  
**System Status**: 🟢 **ALL SYSTEMS GO**  
**Ready for**: Production Deployment
