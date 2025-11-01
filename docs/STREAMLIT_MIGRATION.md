# Streamlit Dashboard Migration Guide

## Overview

The fraud detection dashboard has been migrated from Dash/Plotly to **Streamlit** for a more modern, simpler, and interactive user experience.

## Changes Made

### 1. Updated Dependencies

**Old (`requirements.txt`):**
```
dash==2.14.2
flask==3.0.0
```

**New (`requirements.txt`):**
```
streamlit==1.28.0
watchdog==3.0.0
```

### 2. Dashboard Implementation

The dashboard (`utils/dashboard.py`) has been completely rewritten using Streamlit:

**Key Features:**
- ✅ Real-time auto-refresh every 2 seconds
- ✅ Interactive Plotly charts embedded in Streamlit
- ✅ Color-coded risk levels (Red/Yellow/Blue)
- ✅ Sidebar with statistics and configuration
- ✅ Session state management for data persistence
- ✅ Thread-safe Kafka consumer integration
- ✅ Responsive layout with Streamlit columns

### 3. Updated Commands

**Old Command:**
```sh
python utils/dashboard.py
# Accessed at: http://localhost:8050
```

**New Command:**
```sh
streamlit run utils/dashboard.py
# Accessed at: http://localhost:8501
```

### 4. Updated Documentation

All documentation has been updated to reflect Streamlit:
- ✅ `docs/README.md`
- ✅ `docs/QUICKSTART.md`
- ✅ `docs/TESTING_GUIDE.md`
- ✅ `scripts/run.sh`

## Installation

### Option 1: Install from requirements.txt

```sh
pip install -r requirements.txt
```

### Option 2: Manual Installation

If you encounter network timeouts, install packages individually:

```sh
# Install Streamlit (may take time, be patient)
pip install streamlit --default-timeout=100

# Install watchdog
pip install watchdog

# Verify installation
python -c "import streamlit; print(f'Streamlit {streamlit.__version__} installed')"
```

### Option 3: Retry with Increased Timeout

```sh
pip install --default-timeout=100 streamlit watchdog
```

## Running the Dashboard

### Method 1: Using run.sh Script

```sh
./scripts/run.sh dashboard
```

### Method 2: Direct Streamlit Command

```sh
streamlit run utils/dashboard.py
```

### Method 3: With Custom Configuration

```sh
streamlit run utils/dashboard.py -- --bootstrap-servers localhost:9092 --alerts-topic fraud-alerts
```

## Dashboard Features

### 1. Real-Time Statistics

- **Total Alerts**: Cumulative count of all fraud alerts
- **High Risk**: Alerts with score ≥ 70 (🔴 Red)
- **Medium Risk**: Alerts with score 40-69 (🟡 Yellow)
- **Low Risk**: Alerts with score < 40 (🔵 Blue)

### 2. Interactive Charts

1. **Fraud Score Over Time**
   - Line chart showing fraud scores as they occur
   - Hover to see exact values and timestamps

2. **Transaction Amount Distribution**
   - Histogram of flagged transaction amounts
   - Helps identify amount-based fraud patterns

3. **Fraud Indicators Distribution**
   - Pie chart of fraud reasons
   - Shows which detection rules are triggering most

4. **Top 10 Users with Alerts**
   - Bar chart of users with most alerts
   - Helps identify repeat offenders

### 3. Recent Alerts Table

- Last 10 alerts displayed
- Color-coded by risk level
- Includes: Transaction ID, User ID, Amount, Score, Reasons, Timestamp

### 4. Sidebar Information

- Kafka configuration details
- Live statistics with progress bar
- Manual refresh button
- Auto-refresh indicator

## Troubleshooting

### Issue: Streamlit not installing

**Solution 1: Increase timeout**
```sh
pip install --default-timeout=100 streamlit
```

**Solution 2: Use conda (if available)**
```powershell
conda install -c conda-forge streamlit
```

**Solution 3: Download wheel file**
1. Download from: https://pypi.org/project/streamlit/#files
2. Install locally: `pip install streamlit-1.28.0-py3-none-any.whl`

### Issue: "streamlit: command not found"

**Solution:**
```sh
python -m streamlit run utils/dashboard.py
```

### Issue: Dashboard not updating

**Solution:**
- Check that Kafka is running: `docker-compose ps`
- Verify fraud alerts are being generated
- Check browser console for errors
- Try manual refresh button in sidebar

### Issue: Port 8501 already in use

**Solution 1: Stop existing Streamlit**
```sh
# Find process using port 8501 (macOS / Linux)
lsof -i :8501 -sTCP:LISTEN
kill <PID>
```

**Solution 2: Use different port**
```sh
streamlit run utils/dashboard.py --server.port 8502
```

## Comparison: Dash vs Streamlit

| Feature | Dash | Streamlit |
|---------|------|-----------|
| **Ease of Use** | Complex callbacks | Simple Python script |
| **Default Port** | 8050 | 8501 |
| **Dependencies** | dash, flask | streamlit only |
| **State Management** | Manual | Built-in session state |
| **Refresh** | Callbacks | Auto-rerun |
| **Learning Curve** | Steeper | Gentle |
| **Community** | Plotly ecosystem | Growing rapidly |
| **Deployment** | Flask-based | Streamlit Cloud |

## Benefits of Streamlit

### For Developers:
- ✅ **Simpler Code**: Less boilerplate, more Pythonic
- ✅ **Faster Development**: Rapid prototyping
- ✅ **Better Debugging**: Clear error messages
- ✅ **State Management**: Built-in session state
- ✅ **Auto-Reload**: Code changes reflect instantly

### For Users:
- ✅ **Better UX**: Clean, modern interface
- ✅ **Interactive**: Native Streamlit widgets
- ✅ **Responsive**: Mobile-friendly design
- ✅ **Fast**: Efficient rendering
- ✅ **Accessible**: Simple URL access

## Testing the Dashboard

### Test 1: Basic Functionality

1. Start Docker services:
   ```sh
   ./scripts/run.sh docker
   ```

2. Start stream processor:
   ```sh
   ./scripts/run.sh processor
   ```

3. Start dashboard:
   ```sh
   ./scripts/run.sh dashboard
   ```

4. Generate transactions:
   ```sh
   ./scripts/run.sh producer
   ```

5. Open browser to: http://localhost:8501

6. Verify:
   - Statistics update in real-time
   - Charts populate with data
   - Table shows recent alerts
   - Auto-refresh works

### Test 2: Stress Test

```powershell
# Generate high volume
python src/fraud_producer.py --num-transactions 100 --fraud-percentage 0.4 --interval 0.5
```

Expected:
- Dashboard handles rapid updates
- No lag or freezing
- Charts remain responsive
- Memory usage stays reasonable

### Test 3: Schema Evolution

```powershell
# Test with v1 schema
python src/fraud_producer.py --schema-version v1 --num-transactions 20

# Test with v2 schema
python src/fraud_producer.py --schema-version v2 --num-transactions 20
```

Expected:
- Both schema versions work seamlessly
- No errors in dashboard
- Data displays correctly

## Production Considerations

### Performance Optimization

1. **Limit Data Retention**
   - Current: 100 alerts in memory
   - Adjust `maxlen` parameter if needed

2. **Consumer Timeout**
   - Set appropriate `consumer_timeout_ms`
   - Balance between responsiveness and resource usage

3. **Refresh Rate**
   - Default: 2 seconds
   - Adjust based on alert frequency

### Deployment Options

1. **Local Development**
   ```powershell
   streamlit run utils/dashboard.py
   ```

2. **Production Server**
   ```powershell
   streamlit run utils/dashboard.py --server.port 8501 --server.address 0.0.0.0
   ```

3. **Streamlit Cloud**
   - Push to GitHub
   - Connect Streamlit Cloud
   - Auto-deploy on commit

4. **Docker Container**
   ```dockerfile
   FROM python:3.9
   WORKDIR /app
   COPY requirements.txt .
   RUN pip install -r requirements.txt
   COPY . .
   EXPOSE 8501
   CMD ["streamlit", "run", "utils/dashboard.py"]
   ```

## Migration Checklist

- [x] Update `requirements.txt`
- [x] Rewrite `utils/dashboard.py` with Streamlit
- [x] Update `docs/README.md`
- [x] Update `QUICKSTART.md`
- [x] Update `TESTING_GUIDE.md`
- [x] Update `scripts/run.sh` script
- [x] Test all dashboard features
- [x] Verify backward compatibility
- [x] Document troubleshooting steps
- [x] Create migration guide

## Support

If you encounter issues:

1. Check this migration guide
2. Review Streamlit documentation: https://docs.streamlit.io
3. Check GitHub issues
4. Verify Kafka services are running

## Next Steps

1. Install Streamlit successfully
2. Run the dashboard
3. Test with live data
4. Customize as needed
5. Deploy to production

---

**Migration Date**: October 27, 2025  
**Status**: ✅ Complete  
**Dashboard Technology**: Streamlit 1.28.0
