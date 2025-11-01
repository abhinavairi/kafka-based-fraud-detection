"""
High-Throughput Fraud Producer - Sends 10,000 transactions per minute.
Supports both key-based and round-robin partitioning strategies.
"""
import time
import random
import json
import argparse
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from confluent_kafka import Producer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src.load_schema import SchemaLoader


class HighThroughputProducer:
    """High-performance producer for scaled fraud detection testing."""
    
    def __init__(self,
                 bootstrap_servers='localhost:9092',
                 schema_registry_url='http://localhost:8081',
                 topic='transactions',
                 schema_version='v1',
                 partitioning_strategy='key-based'):
        """
        Initialize high-throughput producer.
        
        Args:
            bootstrap_servers: Kafka broker addresses
            schema_registry_url: Schema Registry URL
            topic: Kafka topic name
            schema_version: Schema version to use (v1 or v2)
            partitioning_strategy: 'key-based' (partition by user_id) or 'round-robin'
        """
        self.topic = topic
        self.schema_version = schema_version
        self.partitioning_strategy = partitioning_strategy
        self.messages_sent = 0
        self.messages_acked = 0
        self.errors = 0
        
        # Load schema
        schema_loader = SchemaLoader()
        schema_file = f"fraud_{schema_version}.avsc"
        schema_dict = schema_loader.load_schema(schema_file)
        schema_str = json.dumps(schema_dict)
        
        # Configure Schema Registry client
        schema_registry_conf = {'url': schema_registry_url}
        schema_registry_client = SchemaRegistryClient(schema_registry_conf)
        
        # Configure Avro serializer
        self.avro_serializer = AvroSerializer(
            schema_registry_client,
            schema_str,
            lambda obj, ctx: obj
        )
        
        # Configure Kafka producer with optimized settings for high throughput
        producer_conf = {
            'bootstrap.servers': bootstrap_servers,
            'client.id': 'high-throughput-producer',
            'compression.type': 'lz4',  # Fast compression
            'linger.ms': 10,  # Wait up to 10ms to batch messages
            'batch.size': 32768,  # 32KB batch size
            'queue.buffering.max.kbytes': 65536,  # 64MB buffer (in KB)
            'acks': 1,  # Leader acknowledgment only for speed
            'retries': 3,
            'max.in.flight.requests.per.connection': 5,
            'enable.idempotence': False  # Disabled for max throughput
        }
        self.producer = Producer(producer_conf)
        
        # Data pools for fast generation
        self.user_ids = [f"user_{i:04d}" for i in range(1, 501)]  # 500 users
        self.merchant_ids = [f"merchant_{i:03d}" for i in range(1, 101)]  # 100 merchants
        self.locations = [
            "New York, NY", "Los Angeles, CA", "Chicago, IL", 
            "Houston, TX", "Phoenix, AZ", "Philadelphia, PA",
            "San Antonio, TX", "San Diego, CA", "Dallas, TX",
            "San Jose, CA", "London, UK", "Paris, France",
            "Tokyo, Japan", "Sydney, Australia", "Mumbai, India"
        ]
        self.device_ids = [f"device_{i:05d}" for i in range(1, 1001)]
        self.card_types = ["credit", "debit"]
        
        print(f"High-Throughput Producer initialized")
        print(f"  Schema version: {schema_version}")
        print(f"  Partitioning strategy: {partitioning_strategy}")
        print(f"  Compression: lz4")
        print(f"  Batch size: 32KB")
        print(f"  Buffer: 64MB")
    
    def delivery_callback(self, err, msg):
        """Callback for message delivery reports."""
        if err is not None:
            self.errors += 1
        else:
            self.messages_acked += 1
    
    def generate_transaction(self, is_fraudulent=False):
        """
        Generate a transaction event quickly.
        
        Args:
            is_fraudulent: Whether to inject fraud patterns
            
        Returns:
            Transaction dictionary
        """
        transaction_id = f"txn_{int(time.time() * 1000)}_{random.randint(1000, 9999)}"
        user_id = random.choice(self.user_ids)
        
        # Generate amount based on fraud flag
        if is_fraudulent:
            fraud_type = random.choice(['high', 'suspicious', 'micro'])
            if fraud_type == 'high':
                amount = round(random.uniform(5000, 15000), 2)
            elif fraud_type == 'suspicious':
                amount = 9999.99
            else:  # micro
                amount = round(random.uniform(0.01, 0.99), 2)
        else:
            amount = round(random.uniform(10, 500), 2)
        
        transaction = {
            'transaction_id': transaction_id,
            'user_id': user_id,
            'amount': amount,
            'merchant_id': random.choice(self.merchant_ids),
            'location': random.choice(self.locations),
            'timestamp': int(time.time() * 1000)
        }
        
        # Add schema v2 fields if needed
        if self.schema_version == 'v2':
            transaction.update({
                'device_id': random.choice(self.device_ids),
                'ip_address': f"192.168.{random.randint(1,255)}.{random.randint(1,255)}",
                'card_type': random.choice(self.card_types)
            })
        
        return transaction, user_id
    
    def send_transaction(self, transaction, user_id):
        """
        Send a transaction to Kafka.
        
        Args:
            transaction: Transaction dictionary
            user_id: User ID for key-based partitioning
        """
        try:
            # Serialize value
            value = self.avro_serializer(
                transaction,
                SerializationContext(self.topic, MessageField.VALUE)
            )
            
            # Determine partition key based on strategy
            if self.partitioning_strategy == 'key-based':
                # Use user_id as key for consistent partitioning
                key = user_id.encode('utf-8')
            else:
                # Round-robin: no key (Kafka will distribute evenly)
                key = None
            
            # Send message
            self.producer.produce(
                topic=self.topic,
                key=key,
                value=value,
                on_delivery=self.delivery_callback
            )
            
            self.messages_sent += 1
            
            # Poll occasionally to handle callbacks
            if self.messages_sent % 100 == 0:
                self.producer.poll(0)
                
        except Exception as e:
            self.errors += 1
            print(f"Error sending transaction: {e}")
    
    def run_burst(self, num_transactions, fraud_percentage=0.3):
        """
        Send a burst of transactions as fast as possible.
        
        Args:
            num_transactions: Number of transactions to send
            fraud_percentage: Percentage of fraudulent transactions
        """
        start_time = time.time()
        
        for i in range(num_transactions):
            is_fraud = random.random() < fraud_percentage
            transaction, user_id = self.generate_transaction(is_fraud)
            self.send_transaction(transaction, user_id)
        
        # Flush remaining messages
        self.producer.flush()
        
        elapsed = time.time() - start_time
        tps = num_transactions / elapsed if elapsed > 0 else 0
        
        return elapsed, tps
    
    def run_sustained(self, target_tps, duration_seconds, fraud_percentage=0.3):
        """
        Send transactions at a sustained rate.
        
        Args:
            target_tps: Target transactions per second
            duration_seconds: How long to run
            fraud_percentage: Percentage of fraudulent transactions
        """
        print(f"\nStarting sustained load test:")
        print(f"  Target TPS: {target_tps}")
        print(f"  Duration: {duration_seconds} seconds")
        print(f"  Fraud %: {fraud_percentage * 100:.0f}%")
        print(f"  Partitioning: {self.partitioning_strategy}\n")
        
        start_time = time.time()
        interval = 1.0 / target_tps if target_tps > 0 else 0
        next_send_time = start_time
        
        transactions_sent = 0
        
        while (time.time() - start_time) < duration_seconds:
            current_time = time.time()
            
            if current_time >= next_send_time:
                is_fraud = random.random() < fraud_percentage
                transaction, user_id = self.generate_transaction(is_fraud)
                self.send_transaction(transaction, user_id)
                
                transactions_sent += 1
                next_send_time = next_send_time + interval
                
                # Print progress every second
                if transactions_sent % target_tps == 0:
                    elapsed = time.time() - start_time
                    actual_tps = transactions_sent / elapsed if elapsed > 0 else 0
                    print(f"  [{int(elapsed)}s] Sent: {transactions_sent}, "
                          f"TPS: {actual_tps:.0f}, "
                          f"Acked: {self.messages_acked}, "
                          f"Errors: {self.errors}")
            else:
                # Sleep a tiny bit to avoid busy waiting
                time.sleep(0.0001)
        
        # Final flush
        self.producer.flush()
        
        total_time = time.time() - start_time
        actual_tps = transactions_sent / total_time if total_time > 0 else 0
        
        print(f"\nLoad test complete:")
        print(f"  Total sent: {transactions_sent}")
        print(f"  Total acked: {self.messages_acked}")
        print(f"  Total errors: {self.errors}")
        print(f"  Duration: {total_time:.2f}s")
        print(f"  Average TPS: {actual_tps:.2f}")
        print(f"  Success rate: {(self.messages_acked/transactions_sent*100):.2f}%")


def main():
    parser = argparse.ArgumentParser(description='High-Throughput Fraud Detection Producer')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--schema-registry', default='http://localhost:8081',
                       help='Schema Registry URL')
    parser.add_argument('--topic', default='transactions',
                       help='Kafka topic name')
    parser.add_argument('--schema-version', default='v1', choices=['v1', 'v2'],
                       help='Schema version to use')
    parser.add_argument('--partitioning', default='key-based', 
                       choices=['key-based', 'round-robin'],
                       help='Partitioning strategy: key-based (by user_id) or round-robin')
    parser.add_argument('--mode', default='sustained', choices=['burst', 'sustained'],
                       help='Run mode: burst (send as fast as possible) or sustained (target TPS)')
    parser.add_argument('--num-transactions', type=int, default=10000,
                       help='Number of transactions (burst mode)')
    parser.add_argument('--tps', type=int, default=167,
                       help='Target transactions per second (sustained mode) - 167 TPS = 10k/min')
    parser.add_argument('--duration', type=int, default=60,
                       help='Duration in seconds (sustained mode)')
    parser.add_argument('--fraud-percentage', type=float, default=0.3,
                       help='Percentage of fraudulent transactions (0.0-1.0)')
    
    args = parser.parse_args()
    
    producer = HighThroughputProducer(
        bootstrap_servers=args.bootstrap_servers,
        schema_registry_url=args.schema_registry,
        topic=args.topic,
        schema_version=args.schema_version,
        partitioning_strategy=args.partitioning
    )
    
    if args.mode == 'burst':
        print(f"\nSending {args.num_transactions} transactions in burst mode...")
        elapsed, tps = producer.run_burst(args.num_transactions, args.fraud_percentage)
        print(f"\nBurst complete:")
        print(f"  Time: {elapsed:.2f}s")
        print(f"  TPS: {tps:.2f}")
        print(f"  Sent: {producer.messages_sent}")
        print(f"  Acked: {producer.messages_acked}")
        print(f"  Errors: {producer.errors}")
    else:
        producer.run_sustained(args.tps, args.duration, args.fraud_percentage)


if __name__ == "__main__":
    main()
