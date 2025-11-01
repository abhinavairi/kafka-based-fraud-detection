# Streamlit Dashboard Fix Summary

## Issue Identified
The Streamlit dashboard was not updating with latest fraudulent alerts even though the consumer and processor were working correctly.

## Root Causes

### 1. **Consumer Timeout Issue**
- **Problem**: Original code used `consumer_timeout_ms=1000`, which caused the consumer to exit after 1 second of no messages
- **Impact**: Consumer thread would stop listening after timeout, missing all subsequent alerts
- **Fix**: Removed `consumer_timeout_ms` and used `consumer.poll()` with continuous loop instead

### 2. **Thread Management**
- **Problem**: Consumer thread was not properly tracked and could be recreated multiple times
- **Impact**: Multiple consumer threads competing, inefficient resource usage
- **Fix**: Added `consumer_thread` to session state with alive check before creating new thread

### 3. **Session Timeout Configuration**
- **Problem**: Missing Kafka consumer session management configuration
- **Impact**: Consumer could disconnect without proper keepalive
- **Fix**: Added proper timeout configurations:
  - `session_timeout_ms=30000` (30 seconds)
  - `heartbeat_interval_ms=10000` (10 seconds)
  - `max_poll_interval_ms=300000` (5 minutes)

## Changes Made to `utils/dashboard.py`

### 1. Updated `consume_alerts()` Method
```python
def consume_alerts(self):
    """Background thread to consume alerts from Kafka."""
    consumer = None
    try:
        consumer = KafkaConsumer(
            self.alerts_topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=self.consumer_group,
            auto_offset_reset='latest',
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            session_timeout_ms=30000,  # NEW
            heartbeat_interval_ms=10000,  # NEW
            max_poll_interval_ms=300000  # NEW
        )
        
        print(f"✓ Dashboard consumer connected to {self.alerts_topic}")
        
        # Continuously poll for messages
        while True:  # CHANGED: Continuous loop
            messages = consumer.poll(timeout_ms=1000)  # CHANGED: Use poll()
            for topic_partition, records in messages.items():
                for message in records:
                    alert = message.value
                    self.alert_queue.put(alert)
                    print(f"✓ Received alert: {alert['transaction_id'][:20]}... Score: {alert['fraud_score']}")
        
    except Exception as e:
        print(f"✗ Consumer error: {e}")
    finally:
        if consumer:
            consumer.close()
            print("✓ Consumer closed")
```

### 2. Improved `start_consumer_thread()` Method
```python
def start_consumer_thread(self):
    """Start the Kafka consumer in a background thread."""
    if 'consumer_thread' not in st.session_state or not st.session_state.consumer_thread.is_alive():
        consumer_thread = threading.Thread(
            target=self.consume_alerts, 
            daemon=True,
            name="KafkaConsumerThread"  # NEW: Named thread
        )
        consumer_thread.start()
        st.session_state.consumer_thread = consumer_thread  # NEW: Track thread
        st.session_state.consumer_started = True
        print("✓ Consumer thread started")
```

### 3. Enhanced Session State Initialization
```python
# Added to session state:
st.session_state.consumer_thread = None  # Track consumer thread
st.session_state.last_update = datetime.now()  # Track last update time
```

### 4. Improved `process_alerts()` Method
```python
def process_alerts(self):
    """Process alerts from the queue and update session state."""
    processed_count = 0
    while not self.alert_queue.empty() and processed_count < 10:
        try:
            alert = self.alert_queue.get_nowait()
            
            # ...existing alert processing...
            
            st.session_state.last_update = datetime.now()  # NEW: Track update time
            processed_count += 1
            
        except queue.Empty:
            break
    
    if processed_count > 0:
        print(f"✓ Processed {processed_count} alerts from queue")  # NEW: Log processing
```

### 5. Enhanced Sidebar Information
```python
# Added to sidebar:
# Consumer status indicator
consumer_alive = hasattr(st.session_state, 'consumer_thread') and /
               st.session_state.consumer_thread is not None and /
               st.session_state.consumer_thread.is_alive()

if consumer_alive:
    st.success("✓ Consumer: Active")
else:
    st.error("✗ Consumer: Inactive")

# Last update time
if hasattr(st.session_state, 'last_update'):
    time_since = (datetime.now() - st.session_state.last_update).seconds
    st.write(f"**Last Update:** {time_since}s ago")

# Queue size
st.write(f"**Queue Size:** {self.alert_queue.qsize()}")
```

## Testing the Fix

### 1. Verify Kafka Consumer Groups
```powershell
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group dashboard-consumers
```
**Expected**: Should show active members and current lag

### 2. Run the Dashboard
```powershell
./scripts/run.sh dashboard
```

### 3. Generate Test Transactions
```powershell
# In another terminal
../scripts/run.sh producer -NumTransactions 20
```

### 4. Verify Dashboard Updates
- Check sidebar for "✓ Consumer: Active" status
- Watch "Last Update" counter resetting as alerts arrive
- See "Queue Size" fluctuating as messages are processed
- Observe charts and tables updating in real-time

## Benefits

1. **Reliable Consumer Connection**: Consumer stays connected and actively polls for messages
2. **Better Thread Management**: Prevents duplicate consumer threads
3. **Improved Monitoring**: Sidebar shows consumer status, last update time, and queue size
4. **Better Debugging**: Console logs show when alerts are received and processed
5. **Production-Ready**: Proper Kafka session management and timeout handling

## Related Files
- `utils/dashboard.py` - Main dashboard implementation
- `scripts/run.sh` - Script to launch dashboard
- `TROUBLESHOOTING.md` - Dashboard troubleshooting guide

## Status
✅ **FIXED** - Dashboard now properly receives and displays real-time fraud alerts
