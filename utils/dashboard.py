"""
Real-time Fraud Detection Dashboard using Streamlit.
"""
import json
import time
from datetime import datetime, timedelta
from collections import deque
import streamlit as st
import plotly.graph_objs as go
import plotly.express as px
from kafka import KafkaConsumer
import threading
import pandas as pd
import queue


class FraudDashboard:
    """Real-time dashboard for fraud detection monitoring."""
    
    def __init__(self,
                 bootstrap_servers='localhost:9092',
                 alerts_topic='fraud-alerts',
                 consumer_group='dashboard-consumers'):
        """
        Initialize the fraud dashboard.
        
        Args:
            bootstrap_servers: Kafka bootstrap servers
            alerts_topic: Topic to consume alerts from
            consumer_group: Consumer group ID
        """
        self.bootstrap_servers = bootstrap_servers
        self.alerts_topic = alerts_topic
        # Use a unique consumer group if the default group is used so the dashboard
        # doesn't pick up previously committed offsets and can consume existing alerts.
        if consumer_group == 'dashboard-consumers':
            try:
                unique_suffix = int(time.time())
                self.consumer_group = f"{consumer_group}-{unique_suffix}"
            except Exception:
                self.consumer_group = consumer_group
        else:
            self.consumer_group = consumer_group
        
        # Initialize session state if not exists
        if 'alerts' not in st.session_state:
            st.session_state.alerts = deque(maxlen=100)
            st.session_state.alert_times = deque(maxlen=100)
            st.session_state.fraud_scores = deque(maxlen=100)
            st.session_state.amounts = deque(maxlen=100)
            st.session_state.users = deque(maxlen=100)
            st.session_state.reasons = []
            st.session_state.total_alerts = 0
            st.session_state.high_risk_count = 0
            st.session_state.medium_risk_count = 0
            st.session_state.low_risk_count = 0
            st.session_state.consumer_started = False
            st.session_state.consumer_thread = None
            st.session_state.last_update = datetime.now()
            # Partition metrics
            st.session_state.partition_counts = {}
            st.session_state.num_partitions = 0
            # Thread-safe queue for alerts - MUST be in session_state!
            st.session_state.alert_queue = queue.Queue()
        
        # Use queue from session state (shared across dashboard instances)
        self.alert_queue = st.session_state.alert_queue
        
        # persistent trace for debug: record that __init__ ran
        try:
            with open('/tmp/dashboard_alerts.log', 'a') as f:
                f.write('INIT: FraudDashboard __init__ executed\n')
        except Exception:
            pass
    
    def consume_alerts(self):
        """Background thread to consume alerts from Kafka."""
        consumer = None
        try:
            # Use 'earliest' so dashboard can pick up alerts produced before the session started.
            consumer = KafkaConsumer(
                self.alerts_topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.consumer_group,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                session_timeout_ms=30000,
                heartbeat_interval_ms=10000,
                max_poll_interval_ms=300000
            )
            
            print(f"✓ Dashboard consumer connected to {self.alerts_topic}")
            
            # Get partition count
            partitions = consumer.partitions_for_topic(self.alerts_topic)
            if partitions:
                st.session_state.num_partitions = len(partitions)
                print(f"✓ Topic has {len(partitions)} partitions: {sorted(partitions)}")
            
            # Continuously poll for messages
            while True:
                messages = consumer.poll(timeout_ms=1000)
                for topic_partition, records in messages.items():
                    partition = topic_partition.partition
                    for message in records:
                        alert = message.value
                        alert['partition'] = partition  # Add partition info
                        self.alert_queue.put(alert)
                        # Write a persistent log entry so we can observe received alerts even
                        # if Streamlit stdout isn't captured by the server log.
                        try:
                            with open('/tmp/dashboard_alerts.log', 'a') as f:
                                f.write(f"RECEIVED: {alert.get('transaction_id','')}, score={alert.get('fraud_score')}\n")
                                f.flush()
                        except Exception:
                            pass
                        print(f"✓ Received alert: {alert['transaction_id'][:20]}... Score: {alert['fraud_score']}")
                
        except Exception as e:
            # Persist exception details for debugging
            try:
                import traceback
                with open('/tmp/dashboard_alerts.log', 'a') as f:
                    f.write('EXCEPTION in consume_alerts:\n')
                    traceback.print_exc(file=f)
            except Exception:
                pass
            print(f"✗ Consumer error: {e}")
        finally:
            if consumer:
                consumer.close()
                print("✓ Consumer closed")
    
    def process_alerts(self):
        """Process alerts from the queue and update session state."""
        processed_count = 0
        while not self.alert_queue.empty() and processed_count < 10:
            try:
                alert = self.alert_queue.get_nowait()
                
                # Track partition
                partition = alert.get('partition', 0)
                if partition not in st.session_state.partition_counts:
                    st.session_state.partition_counts[partition] = 0
                st.session_state.partition_counts[partition] += 1
                
                # Store alert data
                st.session_state.alerts.append(alert)
                st.session_state.alert_times.append(
                    datetime.fromtimestamp(alert['alert_time'] / 1000)
                )
                st.session_state.fraud_scores.append(alert['fraud_score'])
                st.session_state.amounts.append(alert['amount'])
                st.session_state.users.append(alert['user_id'])
                st.session_state.reasons.extend(alert['fraud_reasons'])
                
                # Update statistics
                st.session_state.total_alerts += 1
                if alert['fraud_score'] >= 70:
                    st.session_state.high_risk_count += 1
                elif alert['fraud_score'] >= 40:
                    st.session_state.medium_risk_count += 1
                else:
                    st.session_state.low_risk_count += 1
                
                st.session_state.last_update = datetime.now()
                processed_count += 1
                
            except queue.Empty:
                break
        
        if processed_count > 0:
            print(f"✓ Processed {processed_count} alerts from queue")
            # also persist processed counts for easier debugging
            try:
                with open('/tmp/dashboard_alerts.log', 'a') as f:
                    f.write(f"PROCESSED: {processed_count}, total_alerts={st.session_state.total_alerts}\n")
                    f.flush()
            except Exception:
                pass
    
    def start_consumer_thread(self):
        """Start the Kafka consumer in a background thread."""
        # Only start a new consumer thread if one isn't present or isn't alive
        thread_missing = ('consumer_thread' not in st.session_state)
        thread_none = (not thread_missing and st.session_state.consumer_thread is None)
        thread_dead = (not thread_missing and not thread_none and not st.session_state.consumer_thread.is_alive())

        if thread_missing or thread_none or thread_dead:
            try:
                with open('/tmp/dashboard_alerts.log', 'a') as f:
                    f.write('THREAD: starting consumer thread\n')
            except Exception:
                pass
            consumer_thread = threading.Thread(
                target=self.consume_alerts,
                daemon=True,
                name="KafkaConsumerThread"
            )
            consumer_thread.start()
            st.session_state.consumer_thread = consumer_thread
            st.session_state.consumer_started = True
            try:
                with open('/tmp/dashboard_alerts.log', 'a') as f:
                    f.write('THREAD: started consumer thread\n')
            except Exception:
                pass
            print("✓ Consumer thread started")
      
    def render_dashboard(self):
        """Render the Streamlit dashboard."""
        # persistent trace for debug: render called
        try:
            with open('/tmp/dashboard_alerts.log', 'a') as f:
                f.write('RENDER: render_dashboard called\n')
        except Exception:
            pass
        # Start consumer if not already started
        self.start_consumer_thread()
        
        # Process any new alerts
        self.process_alerts()
        
        # Page configuration
        st.set_page_config(
            page_title="Fraud Detection Dashboard",
            page_icon="🚨",
            layout="wide",
            initial_sidebar_state="expanded"
        )
        
        # Title
        st.title("🚨 Real-Time Fraud Detection Dashboard")
        st.markdown("---")
        
        # Statistics cards in columns
        col1, col2, col3, col4 = st.columns(4)
        
        with col1:
            st.metric(
                label="📊 Total Alerts",
                value=st.session_state.total_alerts,
                delta=None
            )
        
        with col2:
            st.metric(
                label="🔴 High Risk",
                value=st.session_state.high_risk_count,
                delta=None
            )
        
        with col3:
            st.metric(
                label="🟡 Medium Risk",
                value=st.session_state.medium_risk_count,
                delta=None
            )
        
        with col4:
            st.metric(
                label="🔵 Low Risk",
                value=st.session_state.low_risk_count,
                delta=None
            )
        
        st.markdown("---")
        
        # Partition Distribution Section
        if st.session_state.num_partitions > 0 and st.session_state.partition_counts:
            st.subheader(f"📊 Partition Distribution ({st.session_state.num_partitions} partitions)")
            
            # Show partition metrics in columns
            part_cols = st.columns(min(st.session_state.num_partitions, 6))
            for i in range(st.session_state.num_partitions):
                if i < len(part_cols):
                    with part_cols[i]:
                        count = st.session_state.partition_counts.get(i, 0)
                        percentage = (count / st.session_state.total_alerts * 100) if st.session_state.total_alerts > 0 else 0
                        st.metric(
                            label=f"Partition {i}",
                            value=f"{count:,}",
                            delta=f"{percentage:.1f}%"
                        )
            
            st.markdown("---")
        
        # Charts in two columns
        col1, col2 = st.columns(2)
        
        with col1:
            # Fraud score timeline
            st.subheader("📈 Fraud Score Over Time")
            if len(st.session_state.alert_times) > 0:
                timeline_fig = go.Figure()
                timeline_fig.add_trace(go.Scatter(
                    x=list(st.session_state.alert_times),
                    y=list(st.session_state.fraud_scores),
                    mode='lines+markers',
                    name='Fraud Score',
                    line=dict(color='#e74c3c', width=2),
                    marker=dict(size=8)
                ))
                timeline_fig.update_layout(
                    xaxis_title='Time',
                    yaxis_title='Fraud Score',
                    hovermode='closest',
                    height=300
                )
                st.plotly_chart(timeline_fig, use_container_width=True)
            else:
                st.info("Waiting for fraud alerts...")
        
        with col2:
            # Amount distribution
            st.subheader("💰 Transaction Amount Distribution")
            if len(st.session_state.amounts) > 0:
                amount_fig = go.Figure()
                amount_fig.add_trace(go.Histogram(
                    x=list(st.session_state.amounts),
                    nbinsx=20,
                    marker_color='#3498db'
                ))
                amount_fig.update_layout(
                    xaxis_title='Amount ($)',
                    yaxis_title='Frequency',
                    height=300
                )
                st.plotly_chart(amount_fig, use_container_width=True)
            else:
                st.info("Waiting for fraud alerts...")
        
        # Additional row for partition chart and fraud score distribution
        col3, col4 = st.columns(2)
        
        with col3:
            # Partition pie chart
            if st.session_state.partition_counts:
                st.subheader("🥧 Alerts by Partition")
                partition_labels = [f"Partition {p}" for p in sorted(st.session_state.partition_counts.keys())]
                partition_values = [st.session_state.partition_counts[p] for p in sorted(st.session_state.partition_counts.keys())]
                
                partition_fig = px.pie(
                    values=partition_values,
                    names=partition_labels,
                    title="Alert Distribution Across Partitions"
                )
                partition_fig.update_traces(textposition='inside', textinfo='percent+label')
                st.plotly_chart(partition_fig, use_container_width=True)
        
        with col4:
            # Fraud reasons pie chart
            st.subheader("🎯 Fraud Indicators Distribution")
            if len(st.session_state.reasons) > 0:
                reason_counts = pd.Series(st.session_state.reasons).value_counts()
                reasons_fig = go.Figure()
                reasons_fig.add_trace(go.Pie(
                    labels=[r.replace('_', ' ').title() for r in reason_counts.index],
                    values=reason_counts.values,
                    marker=dict(colors=['#e74c3c', '#f39c12', '#3498db', '#2ecc71', '#9b59b6'])
                ))
                reasons_fig.update_layout(height=300)
                st.plotly_chart(reasons_fig, use_container_width=True)
            else:
                st.info("Waiting for fraud alerts...")
        
        with col4:
            # Top users chart
            st.subheader("👥 Top 10 Users with Alerts")
            if len(st.session_state.users) > 0:
                user_counts = pd.Series(list(st.session_state.users)).value_counts().head(10)
                users_fig = go.Figure()
                users_fig.add_trace(go.Bar(
                    x=user_counts.index,
                    y=user_counts.values,
                    marker_color='#e74c3c'
                ))
                users_fig.update_layout(
                    xaxis_title='User ID',
                    yaxis_title='Alert Count',
                    height=300
                )
                st.plotly_chart(users_fig, use_container_width=True)
            else:
                st.info("Waiting for fraud alerts...")
        
        st.markdown("---")
        
        # Recent alerts table
        st.subheader("📋 Recent Alerts")
        if len(st.session_state.alerts) > 0:
            # Create DataFrame for recent alerts
            recent_alerts = list(st.session_state.alerts)[-10:]
            recent_alerts.reverse()  # Show most recent first
            
            table_data = []
            for alert in recent_alerts:
                table_data.append({
                    'Transaction ID': alert['transaction_id'][:20] + '...',
                    'User ID': alert['user_id'],
                    'Amount': f"${alert['amount']:.2f}",
                    'Score': alert['fraud_score'],
                    'Risk Level': self._get_risk_level(alert['fraud_score']),
                    'Reasons': ', '.join([r.replace('_', ' ').title() for r in alert['fraud_reasons']]),
                    'Time': datetime.fromtimestamp(alert['alert_time'] / 1000).strftime('%Y-%m-%d %H:%M:%S')
                })
            
            df = pd.DataFrame(table_data)
            
            # Style the dataframe
            def highlight_risk(row):
                if row['Score'] >= 70:
                    return ['background-color: #ffcccc'] * len(row)
                elif row['Score'] >= 40:
                    return ['background-color: #fff3cd'] * len(row)
                else:
                    return ['background-color: #d1ecf1'] * len(row)
            
            styled_df = df.style.apply(highlight_risk, axis=1)
            st.dataframe(styled_df, use_container_width=True, hide_index=True)
        else:
            st.info("No alerts yet. Waiting for fraud detection events...")
        
        # Sidebar with info
        with st.sidebar:
            st.header("⚙️ Dashboard Info")
            st.write(f"**Kafka Topic:** {self.alerts_topic}")
            st.write(f"**Bootstrap Server:** {self.bootstrap_servers}")
            st.write(f"**Consumer Group:** {self.consumer_group}")
            
            # Consumer status
            consumer_alive = (
                hasattr(st.session_state, 'consumer_thread') and
                st.session_state.consumer_thread is not None and
                st.session_state.consumer_thread.is_alive()
            )
            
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
            
            st.markdown("---")
            st.header("📊 Statistics")
            st.write(f"**Total Alerts:** {st.session_state.total_alerts}")
            st.write(f"**High Risk:** {st.session_state.high_risk_count}")
            st.write(f"**Medium Risk:** {st.session_state.medium_risk_count}")
            st.write(f"**Low Risk:** {st.session_state.low_risk_count}")
            
            if st.session_state.total_alerts > 0:
                high_pct = (st.session_state.high_risk_count / st.session_state.total_alerts) * 100
                st.progress(high_pct / 100)
                st.caption(f"High Risk: {high_pct:.1f}%")
            
            st.markdown("---")
            st.caption("🔄 Auto-refreshing every 2 seconds")
            
            if st.button("🔄 Refresh Now"):
                st.rerun()
    
    def _get_risk_level(self, score):
        """Get risk level based on fraud score."""
        if score >= 70:
            return "🔴 HIGH"
        elif score >= 40:
            return "🟡 MEDIUM"
        else:
            return "🔵 LOW"


def main():
    """Main function to run the dashboard."""
    import argparse
    
    # Parse command line arguments (for compatibility)
    parser = argparse.ArgumentParser(description='Fraud Detection Dashboard')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--alerts-topic', default='fraud-alerts',
                       help='Alerts topic name')
    parser.add_argument('--consumer-group', default='dashboard-consumers',
                       help='Consumer group ID')
    
    args, unknown = parser.parse_known_args()
    
    # Create and render dashboard
    dashboard = FraudDashboard(
        bootstrap_servers=args.bootstrap_servers,
        alerts_topic=args.alerts_topic,
        consumer_group=args.consumer_group
    )
    
    dashboard.render_dashboard()
    
    # Auto-refresh
    time.sleep(2)
    st.rerun()


if __name__ == "__main__":
    main()

