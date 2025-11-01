"""
Scaled Fraud Consumer - Multiple instances share the same consumer group.
Automatically load-balances across partitions.
"""
import json
import time
import argparse
from datetime import datetime
from kafka import KafkaConsumer
from collections import deque
import threading


class ScaledFraudConsumer:
    """Consumer designed for horizontal scaling with partition assignment."""
    
    def __init__(self,
                 bootstrap_servers='localhost:9092',
                 topic='fraud-alerts',
                 consumer_group='fraud-alert-consumers-scaled',
                 consumer_id='consumer-1'):
        """
        Initialize the scaled fraud consumer.
        
        Args:
            bootstrap_servers: Kafka broker addresses
            topic: Topic to consume alerts from
            consumer_group: Consumer group ID (same for all scaled instances)
            consumer_id: Unique ID for this consumer instance
        """
        self.topic = topic
        self.consumer_group = consumer_group
        self.consumer_id = consumer_id
        self.alerts_buffer = deque(maxlen=1000)
        self.stats = {
            'total_alerts': 0,
            'high_risk_alerts': 0,
            'medium_risk_alerts': 0,
            'low_risk_alerts': 0,
            'total_amount_flagged': 0.0,
            'partition_counts': {},
            'start_time': time.time()
        }
        
        # Configure consumer for scaled operation
        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=consumer_group,
            client_id=consumer_id,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            auto_commit_interval_ms=5000,
            max_poll_records=500,  # Process in larger batches
            session_timeout_ms=30000,
            heartbeat_interval_ms=10000,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            key_deserializer=lambda x: x.decode('utf-8') if x else None
        )
        
        print(f"✓ Scaled Consumer initialized:")
        print(f"  Consumer ID: {consumer_id}")
        print(f"  Group ID: {consumer_group}")
        print(f"  Topic: {topic}")
        print(f"  Waiting for partition assignment...")
    
    def on_partition_assigned(self, consumer, partitions):
        """Callback when partitions are assigned to this consumer."""
        partition_ids = [p.partition for p in partitions]
        print(f"\n✓ Partitions assigned to {self.consumer_id}: {partition_ids}")
    
    def categorize_risk(self, fraud_score):
        """Categorize fraud score into risk levels."""
        if fraud_score >= 70:
            return 'HIGH'
        elif fraud_score >= 40:
            return 'MEDIUM'
        else:
            return 'LOW'
    
    def update_stats(self, alert, partition):
        """Update consumer statistics."""
        self.stats['total_alerts'] += 1
        self.stats['total_amount_flagged'] += alert['amount']
        
        # Track partition-level metrics
        if partition not in self.stats['partition_counts']:
            self.stats['partition_counts'][partition] = 0
        self.stats['partition_counts'][partition] += 1
        
        risk_level = self.categorize_risk(alert['fraud_score'])
        if risk_level == 'HIGH':
            self.stats['high_risk_alerts'] += 1
        elif risk_level == 'MEDIUM':
            self.stats['medium_risk_alerts'] += 1
        else:
            self.stats['low_risk_alerts'] += 1
    
    def process_alert(self, alert, partition):
        """Process a fraud alert."""
        self.update_stats(alert, partition)
        self.alerts_buffer.append(alert)
        
        # Print summary for high-risk alerts
        if alert['fraud_score'] >= 70:
            risk_level = self.categorize_risk(alert['fraud_score'])
            print(f"[{self.consumer_id}] P{partition} 🚨 {risk_level}: "
                  f"{alert['transaction_id'][:16]}... "
                  f"Score={alert['fraud_score']} "
                  f"Amount=${alert['amount']:.2f}")
    
    def print_stats(self):
        """Print current statistics."""
        elapsed = time.time() - self.stats['start_time']
        tps = self.stats['total_alerts'] / elapsed if elapsed > 0 else 0
        
        print(f"\n{'-'*70}")
        print(f"📊 Consumer Stats ({self.consumer_id})")
        print(f"{'-'*70}")
        print(f"Runtime:                {int(elapsed)}s")
        print(f"Total Alerts:           {self.stats['total_alerts']}")
        print(f"  - High Risk:          {self.stats['high_risk_alerts']}")
        print(f"  - Medium Risk:        {self.stats['medium_risk_alerts']}")
        print(f"  - Low Risk:           {self.stats['low_risk_alerts']}")
        print(f"Total Amount Flagged:   ${self.stats['total_amount_flagged']:.2f}")
        print(f"Avg Processing Rate:    {tps:.2f} alerts/sec")
        print(f"\nPartition Distribution:")
        for partition, count in sorted(self.stats['partition_counts'].items()):
            percentage = (count / self.stats['total_alerts'] * 100) if self.stats['total_alerts'] > 0 else 0
            print(f"  Partition {partition}: {count} ({percentage:.1f}%)")
        print(f"{'-'*70}\n")
    
    def run(self, print_interval=100):
        """
        Run the scaled consumer.
        
        Args:
            print_interval: Print statistics every N alerts
        """
        print(f"\n{'-'*70}")
        print(f"Scaled Fraud Alert Consumer Running ({self.consumer_id})")
        print(f"{'-'*70}\n")
        
        try:
            # Wait for partition assignment
            time.sleep(2)
            
            # Get assigned partitions
            partitions = self.consumer.assignment()
            if partitions:
                partition_ids = sorted([p.partition for p in partitions])
                print(f"✓ Consuming from partitions: {partition_ids}\n")
            
            alert_count = 0
            last_stat_print = 0
            
            for message in self.consumer:
                alert = message.value
                partition = message.partition
                
                # Process the alert
                self.process_alert(alert, partition)
                
                alert_count += 1
                
                # Print stats periodically
                if alert_count - last_stat_print >= print_interval:
                    self.print_stats()
                    last_stat_print = alert_count
                
        except KeyboardInterrupt:
            print(f"\n\n{self.consumer_id} interrupted by user")
        finally:
            # Print final stats
            self.print_stats()
            self.consumer.close()
            print(f"{self.consumer_id} shut down")
    
    def get_stats(self):
        """Get current statistics."""
        return self.stats.copy()


def main():
    parser = argparse.ArgumentParser(description='Scaled Fraud Detection Alert Consumer')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--topic', default='fraud-alerts',
                       help='Topic to consume alerts from')
    parser.add_argument('--consumer-group', default='fraud-alert-consumers-scaled',
                       help='Consumer group ID (same for all scaled instances)')
    parser.add_argument('--consumer-id', default='consumer-1',
                       help='Unique ID for this consumer instance')
    parser.add_argument('--stats-interval', type=int, default=100,
                       help='Print statistics every N alerts')
    
    args = parser.parse_args()
    
    consumer = ScaledFraudConsumer(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        consumer_group=args.consumer_group,
        consumer_id=args.consumer_id
    )
    
    consumer.run(print_interval=args.stats_interval)


if __name__ == "__main__":
    main()
