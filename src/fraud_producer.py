"""
Fraud Transaction Producer - Publishes transaction events to Kafka with Avro serialization.
"""
import time
import random
import json
from datetime import datetime
from confluent_kafka import Producer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from load_schema import SchemaLoader


class FraudProducer:
    """Produces transaction events with potential fraud patterns."""
    
    def __init__(self, 
                 bootstrap_servers='localhost:9092',
                 schema_registry_url='http://localhost:8081',
                 topic='transactions',
                 schema_version='v1'):
        """
        Initialize the fraud producer.
        
        Args:
            bootstrap_servers: Kafka broker addresses
            schema_registry_url: Schema Registry URL
            topic: Kafka topic name
            schema_version: Schema version to use (v1 or v2)
        """
        self.topic = topic
        self.schema_version = schema_version
        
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
            lambda obj, ctx: obj  # Object is already a dict
        )
        
        # Configure Kafka producer
        producer_conf = {
            'bootstrap.servers': bootstrap_servers,
            'client.id': 'fraud-producer',
            'enable.idempotence': True,  # For exactly-once semantics
            'acks': 'all',
            'retries': 3
        }
        self.producer = Producer(producer_conf)
        
        # Sample data pools
        self.user_ids = [f"user_{i:04d}" for i in range(1, 101)]
        self.merchant_ids = [f"merchant_{i:03d}" for i in range(1, 51)]
        self.locations = [
            "New York, NY", "Los Angeles, CA", "Chicago, IL", 
            "Houston, TX", "Phoenix, AZ", "Philadelphia, PA",
            "San Antonio, TX", "San Diego, CA", "Dallas, TX",
            "San Jose, CA", "London, UK", "Paris, France",
            "Tokyo, Japan", "Sydney, Australia", "Mumbai, India"
        ]
        self.device_ids = [f"device_{i:05d}" for i in range(1, 201)]
        self.ip_addresses = [f"192.168.{random.randint(1,255)}.{random.randint(1,255)}" 
                            for _ in range(100)]
        self.card_types = ["credit", "debit"]
        
        print(f"Fraud Producer initialized with schema version {schema_version}")
    
    def delivery_report(self, err, msg):
        """Callback for message delivery reports."""
        if err is not None:
            print(f'Message delivery failed: {err}')
        else:
            print(f'Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}')
    
    def generate_transaction(self, is_fraudulent=False):
        """
        Generate a transaction event.
        
        Args:
            is_fraudulent: Whether to inject fraud patterns
            
        Returns:
            Transaction dictionary
        """
        transaction_id = f"txn_{int(time.time() * 1000)}_{random.randint(1000, 9999)}"
        user_id = random.choice(self.user_ids)
        
        # Generate amount based on fraud flag
        if is_fraudulent:
            # Fraudulent transactions: very high amounts or unusual patterns
            amount = random.choice([
                random.uniform(5000, 15000),  # Unusually high
                random.uniform(0.01, 1.00),   # Micro-transactions
                9999.99,                       # Round suspicious amount
            ])
        else:
            # Normal transactions
            amount = round(random.uniform(10, 500), 2)
        
        transaction = {
            "transaction_id": transaction_id,
            "user_id": user_id,
            "amount": amount,
            "timestamp": int(time.time() * 1000),
            "merchant_id": random.choice(self.merchant_ids),
            "location": random.choice(self.locations)
        }
        
        # Add v2 schema fields if using v2
        if self.schema_version == 'v2':
            transaction["device_id"] = random.choice(self.device_ids)
            transaction["ip_address"] = random.choice(self.ip_addresses)
            transaction["card_type"] = random.choice(self.card_types)
        
        return transaction
    
    def produce_transaction(self, transaction):
        """
        Produce a transaction to Kafka.
        
        Args:
            transaction: Transaction dictionary
        """
        try:
            # Serialize the transaction
            serialized_value = self.avro_serializer(
                transaction,
                SerializationContext(self.topic, MessageField.VALUE)
            )
            
            # Produce to Kafka
            self.producer.produce(
                topic=self.topic,
                key=transaction['transaction_id'].encode('utf-8'),
                value=serialized_value,
                on_delivery=self.delivery_report
            )
            
            # Trigger delivery reports
            self.producer.poll(0)
            
        except Exception as e:
            print(f"Error producing transaction: {e}")
    
    def run(self, num_transactions=100, fraud_percentage=0.1, interval=1.0):
        """
        Run the producer to generate transactions.
        
        Args:
            num_transactions: Number of transactions to generate
            fraud_percentage: Percentage of fraudulent transactions (0.0-1.0)
            interval: Seconds between transactions
        """
        print(f"/nStarting to produce {num_transactions} transactions...")
        print(f"Fraud percentage: {fraud_percentage * 100}%")
        print(f"Interval: {interval} seconds/n")
        
        try:
            for i in range(num_transactions):
                # Determine if this transaction should be fraudulent
                is_fraudulent = random.random() < fraud_percentage
                
                # Generate and produce transaction
                transaction = self.generate_transaction(is_fraudulent)
                
                print(f"/n[{i+1}/{num_transactions}] Generating transaction:")
                print(f"  ID: {transaction['transaction_id']}")
                print(f"  User: {transaction['user_id']}")
                print(f"  Amount: ${transaction['amount']:.2f}")
                print(f"  Fraudulent: {is_fraudulent}")
                
                self.produce_transaction(transaction)
                
                # Wait before next transaction
                time.sleep(interval)
            
            # Wait for any outstanding messages to be delivered
            print("/nFlushing remaining messages...")
            self.producer.flush()
            print("All messages delivered!")
            
        except KeyboardInterrupt:
            print("/nProducer interrupted by user")
        finally:
            self.producer.flush()


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description='Fraud Detection Transaction Producer')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--schema-registry', default='http://localhost:8081',
                       help='Schema Registry URL')
    parser.add_argument('--topic', default='transactions',
                       help='Kafka topic name')
    parser.add_argument('--schema-version', default='v1', choices=['v1', 'v2'],
                       help='Schema version to use')
    parser.add_argument('--num-transactions', type=int, default=100,
                       help='Number of transactions to generate')
    parser.add_argument('--fraud-percentage', type=float, default=0.1,
                       help='Percentage of fraudulent transactions (0.0-1.0)')
    parser.add_argument('--interval', type=float, default=1.0,
                       help='Seconds between transactions')
    
    args = parser.parse_args()
    
    producer = FraudProducer(
        bootstrap_servers=args.bootstrap_servers,
        schema_registry_url=args.schema_registry,
        topic=args.topic,
        schema_version=args.schema_version
    )
    
    producer.run(
        num_transactions=args.num_transactions,
        fraud_percentage=args.fraud_percentage,
        interval=args.interval
    )
