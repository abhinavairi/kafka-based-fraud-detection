"""
Fraud Consumer - Subscribes to fraud alerts and pushes them to monitoring dashboards.
"""
import json
import time
from datetime import datetime
from kafka import KafkaConsumer
from collections import deque


class FraudConsumer:
    """Consumer for fraud alerts that can push to dashboards or other systems."""
    
    def __init__(self,
                 bootstrap_servers='localhost:9092',
                 topic='fraud-alerts',
                 consumer_group='fraud-alert-consumers'):
        """
        Initialize the fraud consumer.
        
        Args:
            bootstrap_servers: Kafka broker addresses
            topic: Topic to consume alerts from
            consumer_group: Consumer group ID
        """
        self.topic = topic
        self.alerts_buffer = deque(maxlen=100)  # Store last 100 alerts
        self.stats = {
            'total_alerts': 0,
            'high_risk_alerts': 0,
            'medium_risk_alerts': 0,
            'low_risk_alerts': 0,
            'total_amount_flagged': 0.0
        }
        
        # Configure consumer
        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=consumer_group,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            key_deserializer=lambda x: x.decode('utf-8') if x else None
        )
        
        print("Fraud Alert Consumer initialized")
        print(f"Consuming from: {topic}")
        print(f"Consumer group: {consumer_group}")
    
    def categorize_risk(self, fraud_score):
        """
        Categorize fraud score into risk levels.
        
        Args:
            fraud_score: Fraud score (0-100)
            
        Returns:
            Risk level string
        """
        if fraud_score >= 70:
            return 'HIGH'
        elif fraud_score >= 40:
            return 'MEDIUM'
        else:
            return 'LOW'
    
    def update_stats(self, alert):
        """
        Update consumer statistics.
        
        Args:
            alert: Alert dictionary
        """
        self.stats['total_alerts'] += 1
        self.stats['total_amount_flagged'] += alert['amount']
        
        risk_level = self.categorize_risk(alert['fraud_score'])
        if risk_level == 'HIGH':
            self.stats['high_risk_alerts'] += 1
        elif risk_level == 'MEDIUM':
            self.stats['medium_risk_alerts'] += 1
        else:
            self.stats['low_risk_alerts'] += 1
    
    def process_alert(self, alert):
        """
        Process a fraud alert.
        
        Args:
            alert: Alert dictionary
        """
        # Update statistics
        self.update_stats(alert)
        
        # Add to buffer
        self.alerts_buffer.append(alert)
        
        # Categorize risk
        risk_level = self.categorize_risk(alert['fraud_score'])
        
        # Format timestamp
        alert_time = datetime.fromtimestamp(alert['alert_time'] / 1000)
        
        # Print alert
        print("/n" + "="*70)
        print(f"🚨 FRAUD ALERT RECEIVED - Risk Level: {risk_level}")
        print("="*70)
        print(f"Alert ID:        {alert['alert_id']}")
        print(f"Transaction ID:  {alert['transaction_id']}")
        print(f"User ID:         {alert['user_id']}")
        print(f"Amount:          ${alert['amount']:.2f}")
        print(f"Fraud Score:     {alert['fraud_score']}/100")
        print(f"Location:        {alert['location']}")
        print(f"Merchant:        {alert['merchant_id']}")
        print(f"Alert Time:      {alert_time.strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"/nFraud Indicators:")
        for reason in alert['fraud_reasons']:
            print(f"  • {reason.replace('_', ' ').title()}")
        print("="*70)
        
        # In a real system, you would:
        # 1. Send notification to security team
        # 2. Update dashboard in real-time
        # 3. Trigger automated response (e.g., block card)
        # 4. Log to database or analytics system
        # 5. Send email/SMS alerts
        
        # Simulate sending to dashboard (would be actual API call)
        self.send_to_dashboard(alert)
    
    def send_to_dashboard(self, alert):
        """
        Send alert to monitoring dashboard.
        
        Args:
            alert: Alert dictionary
        """
        # This would normally be an API call to your dashboard
        # For now, we'll just simulate it
        print(f"  → Alert sent to monitoring dashboard")
        
        # Could also write to a file for the dashboard to read
        # Or use WebSockets for real-time updates
    
    def print_stats(self):
        """Print current statistics."""
        print("/n" + "="*70)
        print("📊 FRAUD DETECTION STATISTICS")
        print("="*70)
        print(f"Total Alerts:           {self.stats['total_alerts']}")
        print(f"  - High Risk:          {self.stats['high_risk_alerts']}")
        print(f"  - Medium Risk:        {self.stats['medium_risk_alerts']}")
        print(f"  - Low Risk:           {self.stats['low_risk_alerts']}")
        print(f"Total Amount Flagged:   ${self.stats['total_amount_flagged']:.2f}")
        print("="*70 + "/n")
    
    def run(self, print_stats_interval=10):
        """
        Run the consumer.
        
        Args:
            print_stats_interval: Print statistics every N alerts
        """
        print("/n" + "="*70)
        print("Fraud Alert Consumer Running")
        print("="*70)
        print("Waiting for fraud alerts.../n")
        
        try:
            alert_count = 0
            for message in self.consumer:
                alert = message.value
                
                # Process the alert
                self.process_alert(alert)
                
                alert_count += 1
                
                # Print stats periodically
                if alert_count % print_stats_interval == 0:
                    self.print_stats()
                
        except KeyboardInterrupt:
            print("/n/nConsumer interrupted by user")
        finally:
            # Print final stats
            self.print_stats()
            self.consumer.close()
            print("Consumer shut down")
    
    def get_recent_alerts(self, count=10):
        """
        Get recent alerts.
        
        Args:
            count: Number of recent alerts to return
            
        Returns:
            List of recent alerts
        """
        return list(self.alerts_buffer)[-count:]
    
    def get_stats(self):
        """Get current statistics."""
        return self.stats.copy()


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description='Fraud Detection Alert Consumer')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--topic', default='fraud-alerts',
                       help='Topic to consume alerts from')
    parser.add_argument('--consumer-group', default='fraud-alert-consumers',
                       help='Consumer group ID')
    parser.add_argument('--stats-interval', type=int, default=10,
                       help='Print statistics every N alerts')
    
    args = parser.parse_args()
    
    consumer = FraudConsumer(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        consumer_group=args.consumer_group
    )
    
    consumer.run(print_stats_interval=args.stats_interval)
