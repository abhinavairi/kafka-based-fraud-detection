# 🔧 Troubleshooting Guide

## Common Issues and Solutions

---

## 🐛 Installation Issues

### Issue: Streamlit installation fails or times out

**Symptoms:**
```
ERROR: Could not install packages due to an EnvironmentError
```

**Solutions:**

1. **Increase timeout:**
```powershell
pip install --default-timeout=200 streamlit watchdog
```

2. **Install individually:**
```powershell
pip install streamlit
pip install watchdog
```

3. **Use Python module directly:**
```powershell
python -m pip install streamlit watchdog
```

4. **Clear pip cache:**
```powershell
pip cache purge
pip install streamlit
```

---

### Issue: "streamlit: command not found"

**Solution:**
```powershell
# Use Python module syntax instead
python -m streamlit run utils/dashboard.py
```

---

## 🐋 Docker Issues

### Issue: Docker services won't start

**Symptoms:**
```
ERROR: Cannot connect to the Docker daemon
```

**Solutions:**

1. **Start Docker Desktop:**
   - Open Docker Desktop application
   - Wait for it to fully start (whale icon should be steady)

2. **Restart Docker:**
   - Right-click Docker Desktop icon
   - Select "Restart Docker"

3. **Check Docker is running:**
```powershell
docker --version
docker ps
```

---

### Issue: Port conflicts (ports already in use)

**Symptoms:**
```
ERROR: Port 9092 is already allocated
```

**Solutions:**

1. **Find processes using ports:**
```powershell
# Check port 9092 (Kafka)
Get-NetTCPConnection -LocalPort 9092 -ErrorAction SilentlyContinue

# Check port 8080 (Kafka UI)
Get-NetTCPConnection -LocalPort 8080 -ErrorAction SilentlyContinue

# Check port 8501 (Streamlit)
Get-NetTCPConnection -LocalPort 8501 -ErrorAction SilentlyContinue
```

2. **Stop conflicting services:**
```powershell
# Stop and clean Docker
docker-compose down -v

# Kill specific process (if needed)
Stop-Process -Id <ProcessID> -Force
```

3. **Change ports in docker-compose.yml** (if needed)

---

### Issue: Containers keep restarting

**Symptoms:**
```
Restarting (1) Less than a second ago
```

**Solutions:**

1. **Check logs:**
```powershell
docker-compose logs kafka
docker-compose logs zookeeper
docker-compose logs schema-registry
```

2. **Increase wait time:**
```powershell
# Wait 60 seconds instead of 30
Start-Sleep -Seconds 60
```

3. **Clean restart:**
```powershell
docker-compose down -v
docker-compose up -d
Start-Sleep -Seconds 60
docker-compose ps
```

---

## 📊 Kafka Issues

### Issue: Schema Registry connection fails

**Symptoms:**
```
Failed to connect to Schema Registry
```

**Solutions:**

1. **Wait longer for services:**
```powershell
Start-Sleep -Seconds 60
```

2. **Verify Schema Registry is running:**
```powershell
docker-compose ps
# Should show schema-registry as "Up"
```

3. **Test Schema Registry directly:**
```powershell
Invoke-RestMethod -Uri "http://localhost:8081/subjects" -Method Get
```

4. **Check logs:**
```powershell
docker-compose logs schema-registry
```

---

### Issue: Topics not created

**Symptoms:**
```
No topics found
```

**Solutions:**

1. **Run producer to auto-create topics:**
```sh
./scripts/run.sh producer
```

2. **Manually create topics:**
```sh
docker exec kafka kafka-topics --create --topic transactions --bootstrap-server localhost:29092 --partitions 1 --replication-factor 1

docker exec kafka kafka-topics --create --topic fraud-alerts --bootstrap-server localhost:29092 --partitions 1 --replication-factor 1
```

3. **Verify topics:**
```sh
docker exec kafka kafka-topics --list --bootstrap-server localhost:29092
```

---

### Issue: No messages in topics

**Symptoms:**
- Producer runs but no alerts appear

**Solutions:**

1. **Check message count:**
```powershell
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:29092 --topic transactions
```

2. **Verify producer completed:**
```powershell
# Look for "All messages delivered!" in producer output
```

3. **Check consumer groups:**
```powershell
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:29092 --list
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:29092 --describe --group fraud-processor-group
```

---

## 🐍 Python Issues

### Issue: Module import errors

**Symptoms:**
```
ModuleNotFoundError: No module named 'streamlit'
```

**Solutions:**

1. **Install requirements:**
```powershell
pip install -r requirements.txt
```

2. **Verify installation:**
```powershell
pip list | Select-String "streamlit|kafka|plotly|pandas"
```

3. **Check Python version:**
```powershell
python --version
# Should be 3.8 or higher
```

---

### Issue: Avro serialization errors

**Symptoms:**
```
TypeError: Object of type bytes is not JSON serializable
```

**Solutions:**

1. **Verify Avro packages:**
```powershell
pip install --upgrade confluent-kafka[avro] avro-python3 fastavro
```

2. **Check schema files exist:**
```powershell
Test-Path schemas/fraud_v1.avsc
Test-Path schemas/fraud_v2.avsc
```

---

## 🎨 Dashboard Issues

### Issue: Dashboard shows no data

**Symptoms:**
- Dashboard loads but charts are empty

**Solutions:**

1. **Ensure producer has run:**
```powershell
../scripts/run.sh producer
```

2. **Check if alerts topic has messages:**
```powershell
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:29092 --topic fraud-alerts
```

3. **Verify consumer is running:**
```powershell
# Check Terminal 3 - should show consumer output
```

4. **Manually refresh dashboard:**
- Click "🔄 Refresh Now" button in sidebar

---

### Issue: Dashboard won't load

**Symptoms:**
```
Could not connect to http://localhost:8501
```

**Solutions:**

1. **Verify Streamlit is running:**
```powershell
Get-Process | Where-Object {$_.ProcessName -like "*streamlit*"}
```

2. **Check terminal for errors:**
- Look at Terminal 5 for error messages

3. **Try different port:**
```powershell
streamlit run utils/dashboard.py --server.port 8502
# Then access: http://localhost:8502
```

4. **Clear Streamlit cache:**
```powershell
Remove-Item -Recurse -Force "$env:USERPROFILE/.streamlit" -ErrorAction SilentlyContinue
```

---

### Issue: Dashboard auto-refresh not working

**Symptoms:**
- Dashboard loads but doesn't update

**Solution:**
```powershell
# This is expected - Streamlit auto-refresh works differently
# Data updates every 2 seconds automatically
# If not seeing updates, click "🔄 Refresh Now" in sidebar
```

---

## 🔄 Processing Issues

### Issue: No fraud alerts generated

**Symptoms:**
- Transactions processed but no alerts

**Solutions:**

1. **Increase fraud percentage:**
```powershell
../scripts/run.sh producer -FraudPercentage 0.8
```

2. **Check stream processor output:**
- Should show "🚨 FRAUD ALERT GENERATED" messages

3. **Verify fraud detection rules:**
```powershell
# Check src/fraud_stream_processor.py for rules
# Ensure thresholds are reasonable
```

---

### Issue: Consumer not receiving alerts

**Symptoms:**
- Stream processor shows alerts but consumer doesn't

**Solutions:**

1. **Check consumer is running:**
```powershell
# Terminal 3 should show "Waiting for fraud alerts..."
```

2. **Verify consumer group:**
```powershell
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:29092 --describe --group fraud-alert-consumers
```

3. **Reset consumer offset:**
```powershell
# Stop consumer (Ctrl+C)
# Delete consumer group
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:29092 --delete --group fraud-alert-consumers
# Restart consumer
../scripts/run.sh consumer
```

---

## 🔐 Permission Issues

### Issue: PowerShell execution policy error

**Symptoms:**
```
cannot be loaded because running scripts is disabled
```

**Solutions:**

1. **Temporarily bypass:**
```sh
# Use the POSIX script directly
./scripts/run.sh all
```

2. **Change policy (Admin required):**
```powershell
Set-ExecutionPolicy RemoteSigned -Scope CurrentUser
```

3. **Run commands individually:**
```sh
# Instead of using the PowerShell script, run commands directly
docker-compose up -d
python src/fraud_producer.py
```

---

## 🧹 Cleanup Issues

### Issue: Cannot remove Docker volumes

**Symptoms:**
```
Error response from daemon: volume is in use
```

**Solutions:**

1. **Stop all containers first:**
```powershell
docker-compose down
docker-compose down -v
```

2. **Force remove:**
```powershell
docker system prune -a --volumes
```

---

## 📝 Schema Issues

### Issue: Schema validation fails

**Symptoms:**
```
✗ Schema validation failed
```

**Solutions:**

1. **Check schema files exist:**
```powershell
dir schemas/
```

2. **Verify JSON format:**
```powershell
# Open schemas/fraud_v1.avsc and schemas/fraud_v2.avsc
# Ensure valid JSON syntax
```

3. **Manually test schema:**
```powershell
python validation/validate_v1.py
python validation/validate_v2.py
```

---

## 🌐 Network Issues

### Issue: Cannot access Kafka UI

**Symptoms:**
- http://localhost:8080 doesn't load

**Solutions:**

1. **Verify Kafka UI is running:**
```powershell
docker-compose ps kafka-ui
```

2. **Check logs:**
```powershell
docker-compose logs kafka-ui
```

3. **Wait longer:**
```powershell
# Kafka UI takes time to start
Start-Sleep -Seconds 60
```

4. **Restart just Kafka UI:**
```powershell
docker-compose restart kafka-ui
```

---

## 🚀 Performance Issues

### Issue: System running slow

**Solutions:**

1. **Check resource usage:**
```powershell
docker stats
```

2. **Reduce transaction frequency:**
```powershell
../scripts/run.sh producer -Interval 5
```

3. **Limit data retention in dashboard:**
- Default is 100 alerts (maxlen=100)
- This is usually sufficient

4. **Close unnecessary applications**

---

## 🆘 Emergency Reset

If everything fails, do a complete reset:

```powershell
# 1. Stop everything
docker-compose down -v

# 2. Clean Docker
docker system prune -a --volumes

# 3. Restart Docker Desktop
# Right-click Docker icon → Restart

# 4. Start fresh
docker-compose up -d
Start-Sleep -Seconds 60

# 5. Validate schemas
python validation/validate_v1.py
python validation/validate_v2.py

# 6. Start components
# Terminal 1: ../scripts/run.sh processor
# Terminal 2: ../scripts/run.sh consumer
# Terminal 3: ../scripts/run.sh producer
```

---

## 📞 Getting More Help

### Check Logs

```powershell
# All Docker logs
docker-compose logs

# Specific service
docker-compose logs kafka
docker-compose logs schema-registry
docker-compose logs kafka-ui

# Follow logs in real-time
docker-compose logs -f
```

### Verify System State

```powershell
# Run validation script
../scripts/validate_system.sh

# Check all components manually
docker-compose ps
pip list | Select-String "streamlit|kafka"
Test-Path schemas/fraud_v1.avsc
```

### Documentation

- **START_HERE.md** - Quick start guide
- **QUICKSTART.md** - Detailed setup
- **TESTING_GUIDE.md** - Test scenarios
- **QUICK_REFERENCE.md** - Command reference

---

## ✅ Still Having Issues?

1. Review error messages carefully
2. Check all prerequisites are met
3. Ensure Docker Desktop is running
4. Verify Python 3.8+ is installed
5. Check firewall isn't blocking ports
6. Try the Emergency Reset procedure above

---

**Last Updated**: October 27, 2025  
**For**: Fraud Detection System with Streamlit
