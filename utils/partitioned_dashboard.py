"""
Enhanced Fraud Detection Dashboard with Partition Metrics.
Shows real-time alerts distributed across Kafka partitions.
"""
import json
import time
from datetime import datetime, timedelta
from collections import deque, defaultdict
import streamlit as st
import plotly.graph_objs as go
import plotly.express as px
from kafka import KafkaConsumer, TopicPartition
import threading
import pandas as pd
import queue


class PartitionedFraudDashboard:
    """Enhanced dashboard with partition-level metrics."""
    
    def __init__(self,
                 bootstrap_servers='localhost:9092',
                 alerts_topic='fraud-alerts',
                 consumer_group='dashboard-consumers-partitioned'):
        """Initialize the partitioned fraud dashboard."""
        self.bootstrap_servers = bootstrap_servers
        self.alerts_topic = alerts_topic
        self.consumer_group = f"{consumer_group}-{int(time.time())}"
        
        # Initialize session state
        if 'alerts' not in st.session_state:
            st.session_state.alerts = deque(maxlen=1000)
            st.session_state.alert_times = deque(maxlen=1000)
            st.session_state.fraud_scores = deque(maxlen=1000)
            st.session_state.amounts = deque(maxlen=1000)
            st.session_state.users = deque(maxlen=1000)
            st.session_state.reasons = []
            st.session_state.partition_data = defaultdict(lambda: {
                'count': 0,
                'total_amount': 0,
                'high_risk': 0,
                'medium_risk': 0,
                'low_risk': 0,
                'last_alert_time': None
            })
            st.session_state.total_alerts = 0
            st.session_state.high_risk_count = 0
            st.session_state.medium_risk_count = 0
            st.session_state.low_risk_count = 0
            st.session_state.consumer_started = False
            st.session_state.consumer_thread = None
            st.session_state.last_update = datetime.now()
            st.session_state.start_time = datetime.now()
            st.session_state.num_partitions = 0
            # Thread-safe queue for alerts - MUST be in session_state!
            st.session_state.alert_queue = queue.Queue()
        
        # Use queue from session state
        self.alert_queue = st.session_state.alert_queue
                'low_risk': 0,
                'last_alert_time': None
            })
            st.session_state.total_alerts = 0
            st.session_state.high_risk_count = 0
            st.session_state.medium_risk_count = 0
            st.session_state.low_risk_count = 0
            st.session_state.consumer_started = False
            st.session_state.consumer_thread = None
            st.session_state.last_update = datetime.now()
            st.session_state.start_time = datetime.now()
            st.session_state.num_partitions = 0
    
    def consume_alerts(self):
        """Background thread to consume alerts from all partitions."""
        consumer = None
        try:
            # Open log file
            log_file = open('/tmp/dashboard_consumer.log', 'a', buffering=1)  # Line buffered
            log_file.write(f"=== Consumer thread starting at {datetime.now()} ===\n")
            
            consumer = KafkaConsumer(
                self.alerts_topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.consumer_group,
                auto_offset_reset='latest',  # Only consume NEW alerts after dashboard starts
                enable_auto_commit=True,
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                session_timeout_ms=30000,
                max_poll_records=500  # Process in larger batches
            )
            
            log_file.write(f"✓ Dashboard consumer connected to {self.alerts_topic}\n")
            log_file.flush()
            print(f"✓ Dashboard consumer connected to {self.alerts_topic}")
            
            # Get partition count
            partitions = consumer.partitions_for_topic(self.alerts_topic)
            if partitions:
                st.session_state.num_partitions = len(partitions)
                log_file.write(f"✓ Topic has {len(partitions)} partitions: {sorted(partitions)}\n")
                log_file.flush()
                print(f"✓ Topic has {len(partitions)} partitions: {sorted(partitions)}")
            
            # Continuously poll for messages
            while True:
                messages = consumer.poll(timeout_ms=1000)
                if messages:
                    for topic_partition, records in messages.items():
                        partition = topic_partition.partition
                        for message in records:
                            alert = message.value
                            alert['partition'] = partition  # Add partition info
                            self.alert_queue.put(alert)
                            log_file.write(f"[QUEUE] Added alert {alert['transaction_id'][:16]}... from P{partition} (queue size: {self.alert_queue.qsize()})\n")
                            log_file.flush()
                        
        except Exception as e:
            log_file.write(f"Consumer error: {e}\n")
            log_file.flush()
            print(f"Consumer error: {e}")
            import traceback
            traceback.print_exc()
        finally:
            log_file.close()
    
    def start_consumer_thread(self):
        """Start the background consumer thread."""
        if not st.session_state.consumer_started:
            thread = threading.Thread(target=self.consume_alerts, daemon=True)
            thread.start()
            st.session_state.consumer_thread = thread
            st.session_state.consumer_started = True
            print("✓ Consumer thread started")
    
    def process_alerts(self):
        """Process alerts from the queue."""
        processed = 0
        queue_size = self.alert_queue.qsize()
        if queue_size > 0:
            with open('/tmp/dashboard_consumer.log', 'a') as log:
                log.write(f"[PROCESS] Queue size: {queue_size}, processing up to 100 alerts\n")
        
        while not self.alert_queue.empty() and processed < 100:
            try:
                alert = self.alert_queue.get_nowait()
                partition = alert.get('partition', 0)
                
                # Update partition metrics
                partition_stats = st.session_state.partition_data[partition]
                partition_stats['count'] += 1
                partition_stats['total_amount'] += alert['amount']
                partition_stats['last_alert_time'] = datetime.now()
                
                # Categorize risk for partition stats
                score = alert['fraud_score']
                if score >= 70:
                    partition_stats['high_risk'] += 1
                    st.session_state.high_risk_count += 1
                elif score >= 40:
                    partition_stats['medium_risk'] += 1
                    st.session_state.medium_risk_count += 1
                else:
                    partition_stats['low_risk'] += 1
                    st.session_state.low_risk_count += 1
                
                # Update global metrics
                st.session_state.alerts.append(alert)
                st.session_state.alert_times.append(datetime.now())
                st.session_state.fraud_scores.append(score)
                st.session_state.amounts.append(alert['amount'])
                st.session_state.users.append(alert['user_id'])
                
                for reason in alert.get('fraud_reasons', []):
                    st.session_state.reasons.append(reason)
                
                st.session_state.total_alerts += 1
                st.session_state.last_update = datetime.now()
                processed += 1
                
            except queue.Empty:
                break
        
        # Log completion
        if processed > 0:
            with open('/tmp/dashboard_consumer.log', 'a') as log:
                log.write(f"[PROCESS] Processed {processed} alerts. Total in session: {st.session_state.total_alerts}\n")
    
    def render_dashboard(self):
        """Render the enhanced dashboard with partition metrics."""
        # Start consumer if not started
        self.start_consumer_thread()
        
        # Process new alerts
        self.process_alerts()
        
        # Page config
        st.set_page_config(
            page_title="Fraud Detection - Partitioned",
            page_icon="🚨",
            layout="wide"
        )
        
        st.title("🚨 Real-Time Fraud Detection Dashboard (Partitioned)")
        
        # Calculate metrics
        runtime = (datetime.now() - st.session_state.start_time).total_seconds()
        alerts_per_sec = st.session_state.total_alerts / runtime if runtime > 0 else 0
        
        # Top metrics row
        col1, col2, col3, col4, col5 = st.columns(5)
        
        with col1:
            st.metric("Total Alerts", f"{st.session_state.total_alerts:,}")
        
        with col2:
            st.metric("🔴 High Risk", st.session_state.high_risk_count)
        
        with col3:
            st.metric("🟡 Medium Risk", st.session_state.medium_risk_count)
        
        with col4:
            st.metric("🔵 Low Risk", st.session_state.low_risk_count)
        
        with col5:
            st.metric("Alerts/sec", f"{alerts_per_sec:.1f}")
        
        # Partition metrics row
        st.subheader(f"📊 Partition Distribution ({st.session_state.num_partitions} partitions)")
        
        if st.session_state.partition_data:
            part_cols = st.columns(min(st.session_state.num_partitions, 6))
            for i, (partition, stats) in enumerate(sorted(st.session_state.partition_data.items())):
                if i < len(part_cols):
                    with part_cols[i]:
                        st.metric(
                            f"Partition {partition}",
                            f"{stats['count']:,}",
                            delta=f"🔴{stats['high_risk']} 🟡{stats['medium_risk']} 🔵{stats['low_risk']}"
                        )
        
        # Charts
        col_left, col_right = st.columns(2)
        
        with col_left:
            # Partition distribution pie chart
            if st.session_state.partition_data:
                partition_counts = {f"P{p}": stats['count'] 
                                   for p, stats in st.session_state.partition_data.items()}
                fig_partition = px.pie(
                    values=list(partition_counts.values()),
                    names=list(partition_counts.keys()),
                    title="Alerts by Partition"
                )
                st.plotly_chart(fig_partition, use_container_width=True)
        
        with col_right:
            # Fraud score distribution
            if len(st.session_state.fraud_scores) > 0:
                fig_scores = px.histogram(
                    x=list(st.session_state.fraud_scores),
                    nbins=20,
                    title="Fraud Score Distribution",
                    labels={'x': 'Fraud Score', 'y': 'Count'}
                )
                st.plotly_chart(fig_scores, use_container_width=True)
        
        # Timeline chart
        if len(st.session_state.alert_times) > 0:
            # Group alerts by time windows
            df_timeline = pd.DataFrame({
                'time': list(st.session_state.alert_times),
                'score': list(st.session_state.fraud_scores)
            })
            df_timeline['minute'] = df_timeline['time'].dt.floor('10S')
            timeline_counts = df_timeline.groupby('minute').size().reset_index()
            timeline_counts.columns = ['Time', 'Alerts']
            
            fig_timeline = px.line(
                timeline_counts,
                x='Time',
                y='Alerts',
                title='Alerts Over Time (10-second intervals)',
                markers=True
            )
            st.plotly_chart(fig_timeline, use_container_width=True)
        
        # Recent alerts table
        st.subheader("📋 Recent Alerts")
        if len(st.session_state.alerts) > 0:
            recent = list(st.session_state.alerts)[-20:]
            df_alerts = pd.DataFrame([{
                'Partition': alert.get('partition', '?'),
                'Transaction ID': alert['transaction_id'][:16] + '...',
                'User': alert['user_id'],
                'Amount': f"${alert['amount']:.2f}",
                'Score': alert['fraud_score'],
                'Risk': self.get_risk_label(alert['fraud_score']),
                'Reasons': ', '.join(alert['fraud_reasons'][:2])
            } for alert in reversed(recent)])
            
            st.dataframe(df_alerts, use_container_width=True, height=400)
        
        # Sidebar
        with st.sidebar:
            st.header("⚙️ System Info")
            st.write(f"**Topic:** {self.alerts_topic}")
            st.write(f"**Partitions:** {st.session_state.num_partitions}")
            st.write(f"**Group:** {self.consumer_group[:30]}...")
            st.write(f"**Runtime:** {int(runtime)}s")
            st.write(f"**Last Update:** {st.session_state.last_update.strftime('%H:%M:%S')}")
            
            st.divider()
            
            # Auto-refresh toggle
            auto_refresh = st.checkbox("🔄 Auto-refresh (2s)", value=True)
            
            if st.button("🔄 Manual Refresh"):
                st.rerun()
        
        # Auto-refresh at bottom (only if enabled)
        if auto_refresh:
            time.sleep(2)
            st.rerun()
    
    def get_risk_label(self, score):
        """Get risk level label."""
        if score >= 70:
            return "🔴 HIGH"
        elif score >= 40:
            return "🟡 MEDIUM"
        else:
            return "🔵 LOW"


def main():
    """Main function to run the dashboard."""
    import argparse
    
    parser = argparse.ArgumentParser(description='Partitioned Fraud Detection Dashboard')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--alerts-topic', default='fraud-alerts',
                       help='Alerts topic name')
    parser.add_argument('--consumer-group', default='dashboard-consumers-partitioned',
                       help='Consumer group ID')
    
    args, unknown = parser.parse_known_args()
    
    dashboard = PartitionedFraudDashboard(
        bootstrap_servers=args.bootstrap_servers,
        alerts_topic=args.alerts_topic,
        consumer_group=args.consumer_group
    )
    
    dashboard.render_dashboard()


if __name__ == "__main__":
    main()
