"""
Fraud Stream Processor - Applies real-time fraud detection logic using Kafka Streams.
"""
import json
import time
from collections import defaultdict
from datetime import datetime, timedelta
from kafka import KafkaConsumer, KafkaProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField
from load_schema import SchemaLoader


class FraudStreamProcessor:
    """Stream processor for real-time fraud detection."""
    
    def __init__(self,
                 bootstrap_servers='localhost:9092',
                 schema_registry_url='http://localhost:8081',
                 input_topic='transactions',
                 output_topic='fraud-alerts',
                 consumer_group='fraud-processor-group'):
        """
        Initialize the fraud stream processor.
        
        Args:
            bootstrap_servers: Kafka broker addresses
            schema_registry_url: Schema Registry URL
            input_topic: Topic to consume transactions from
            output_topic: Topic to produce fraud alerts to
            consumer_group: Consumer group ID
        """
        self.bootstrap_servers = bootstrap_servers
        self.input_topic = input_topic
        self.output_topic = output_topic
        
        # State stores for stateful processing
        self.user_transaction_count = defaultdict(int)
        self.user_total_amount = defaultdict(float)
        self.user_last_location = {}
        self.user_transaction_times = defaultdict(list)
        
        # Fraud detection thresholds
        self.HIGH_AMOUNT_THRESHOLD = 5000.0
        self.MAX_TRANSACTIONS_PER_MINUTE = 5
        self.VELOCITY_WINDOW_SECONDS = 60
        self.SUSPICIOUS_AMOUNT = 9999.99
        
        # Configure Schema Registry client for deserialization
        schema_registry_conf = {'url': schema_registry_url}
        schema_registry_client = SchemaRegistryClient(schema_registry_conf)
        
        # Load schema for deserialization (try v2 first, fall back to v1)
        schema_loader = SchemaLoader()
        try:
            schema_dict = schema_loader.load_schema("fraud_v2.avsc")
        except:
            schema_dict = schema_loader.load_schema("fraud_v1.avsc")
        
        schema_str = json.dumps(schema_dict)
        
        self.avro_deserializer = AvroDeserializer(
            schema_registry_client,
            schema_str
        )
        
        # Configure consumer
        self.consumer = KafkaConsumer(
            input_topic,
            bootstrap_servers=bootstrap_servers,
            group_id=consumer_group,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            value_deserializer=lambda x: x  # We'll deserialize manually with Avro
        )
        
        # Configure producer for alerts with key-based partitioning
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,  # Enable key serialization
            compression_type='lz4',  # Add compression for better throughput
            linger_ms=10,  # Small batching for better throughput
            batch_size=32768  # 32KB batch size
        )
        
        print("Fraud Stream Processor initialized")
        print(f"Consuming from: {input_topic}")
        print(f"Producing alerts to: {output_topic}")
    
    def deserialize_transaction(self, message):
        """
        Deserialize a Kafka message using Avro.
        
        Args:
            message: Kafka message
            
        Returns:
            Deserialized transaction dictionary
        """
        try:
            transaction = self.avro_deserializer(
                message.value,
                SerializationContext(self.input_topic, MessageField.VALUE)
            )
            return transaction
        except Exception as e:
            print(f"Error deserializing message: {e}")
            return None
    
    def check_high_amount(self, transaction):
        """Check if transaction amount is unusually high."""
        return transaction['amount'] > self.HIGH_AMOUNT_THRESHOLD
    
    def check_suspicious_amount(self, transaction):
        """Check for suspicious round amounts."""
        return abs(transaction['amount'] - self.SUSPICIOUS_AMOUNT) < 0.01
    
    def check_velocity(self, transaction):
        """
        Check if user has too many transactions in a short time window.
        
        Args:
            transaction: Transaction dictionary
            
        Returns:
            True if velocity is suspicious
        """
        user_id = transaction['user_id']
        current_time = transaction['timestamp'] / 1000  # Convert to seconds
        
        # Add current transaction time
        self.user_transaction_times[user_id].append(current_time)
        
        # Remove old transactions outside the window
        window_start = current_time - self.VELOCITY_WINDOW_SECONDS
        self.user_transaction_times[user_id] = [
            t for t in self.user_transaction_times[user_id] 
            if t >= window_start
        ]
        
        # Check if count exceeds threshold
        count = len(self.user_transaction_times[user_id])
        return count > self.MAX_TRANSACTIONS_PER_MINUTE
    
    def check_location_change(self, transaction):
        """
        Check if transaction location is different from last known location.
        This could indicate card theft or account compromise.
        """
        user_id = transaction['user_id']
        current_location = transaction['location']
        
        if user_id in self.user_last_location:
            last_location = self.user_last_location[user_id]
            # Simple check: different countries or far locations
            is_suspicious = (
                last_location != current_location and
                any(keyword in last_location for keyword in ['UK', 'France', 'Japan', 'Australia', 'India']) and
                any(keyword in current_location for keyword in ['NY', 'CA', 'TX', 'IL'])
            )
            self.user_last_location[user_id] = current_location
            return is_suspicious
        else:
            self.user_last_location[user_id] = current_location
            return False
    
    def check_micro_transaction(self, transaction):
        """Check for micro-transactions which could be testing stolen cards."""
        return transaction['amount'] < 1.0
    
    def calculate_fraud_score(self, transaction, checks):
        """
        Calculate a fraud score based on multiple checks.
        
        Args:
            transaction: Transaction dictionary
            checks: Dictionary of check results
            
        Returns:
            Fraud score (0-100)
        """
        score = 0
        
        if checks['high_amount']:
            score += 40
        if checks['suspicious_amount']:
            score += 50
        if checks['velocity_check']:
            score += 30
        if checks['location_change']:
            score += 35
        if checks['micro_transaction']:
            score += 25
        
        return min(score, 100)  # Cap at 100
    
    def process_transaction(self, transaction):
        """
        Apply fraud detection logic to a transaction.
        
        Args:
            transaction: Transaction dictionary
            
        Returns:
            Fraud alert dictionary if fraudulent, None otherwise
        """
        # Run all fraud checks
        checks = {
            'high_amount': self.check_high_amount(transaction),
            'suspicious_amount': self.check_suspicious_amount(transaction),
            'velocity_check': self.check_velocity(transaction),
            'location_change': self.check_location_change(transaction),
            'micro_transaction': self.check_micro_transaction(transaction)
        }
        
        # Calculate fraud score
        fraud_score = self.calculate_fraud_score(transaction, checks)
        
        # Update state stores
        user_id = transaction['user_id']
        self.user_transaction_count[user_id] += 1
        self.user_total_amount[user_id] += transaction['amount']
        
        # Generate alert if fraud score is significant
        if fraud_score >= 30:
            alert = {
                'alert_id': f"alert_{transaction['transaction_id']}",
                'transaction_id': transaction['transaction_id'],
                'user_id': user_id,
                'amount': transaction['amount'],
                'timestamp': transaction['timestamp'],
                'fraud_score': fraud_score,
                'fraud_reasons': [k for k, v in checks.items() if v],
                'merchant_id': transaction['merchant_id'],
                'location': transaction['location'],
                'alert_time': int(time.time() * 1000)
            }
            return alert
        
        return None
    
    def produce_alert(self, alert):
        """
        Produce a fraud alert to the output topic with round-robin partitioning.
        Uses None as the key to distribute alerts evenly across all partitions.
        
        Args:
            alert: Alert dictionary
        """
        try:
            # Use None as the partition key for round-robin distribution across partitions
            self.producer.send(
                self.output_topic,
                key=None,  # Round-robin distribution for balanced partition load
                value=alert
            )
            print(f"/n🚨 FRAUD ALERT GENERATED:")
            print(f"  Transaction ID: {alert['transaction_id']}")
            print(f"  User ID: {alert['user_id']}")
            print(f"  Amount: ${alert['amount']:.2f}")
            print(f"  Fraud Score: {alert['fraud_score']}")
            print(f"  Reasons: {', '.join(alert['fraud_reasons'])}")
        except Exception as e:
            print(f"Error producing alert: {e}")
    
    def run(self):
        """Run the stream processor."""
        print("/n" + "="*60)
        print("Fraud Stream Processor Running")
        print("="*60)
        print("Waiting for transactions.../n")
        
        try:
            message_count = 0
            for message in self.consumer:
                message_count += 1
                
                # Deserialize transaction
                transaction = self.deserialize_transaction(message)
                
                if transaction is None:
                    continue
                
                print(f"/n[Message {message_count}] Processing transaction: {transaction['transaction_id']}")
                print(f"  User: {transaction['user_id']}, Amount: ${transaction['amount']:.2f}")
                
                # Process transaction for fraud
                alert = self.process_transaction(transaction)
                
                if alert:
                    self.produce_alert(alert)
                else:
                    print("  ✓ Transaction appears legitimate")
                
        except KeyboardInterrupt:
            print("/n/nStream processor interrupted by user")
        finally:
            self.consumer.close()
            self.producer.flush()
            self.producer.close()
            print("Stream processor shut down")


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description='Fraud Detection Stream Processor')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--schema-registry', default='http://localhost:8081',
                       help='Schema Registry URL')
    parser.add_argument('--input-topic', default='transactions',
                       help='Input topic name')
    parser.add_argument('--output-topic', default='fraud-alerts',
                       help='Output topic name')
    parser.add_argument('--consumer-group', default='fraud-processor-group',
                       help='Consumer group ID')
    
    args = parser.parse_args()
    
    processor = FraudStreamProcessor(
        bootstrap_servers=args.bootstrap_servers,
        schema_registry_url=args.schema_registry,
        input_topic=args.input_topic,
        output_topic=args.output_topic,
        consumer_group=args.consumer_group
    )
    
    processor.run()
