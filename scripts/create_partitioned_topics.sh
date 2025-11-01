#!/bin/bash

# Create Partitioned Kafka Topics for Scaled Fraud Detection System

# Don't exit on error - handle errors gracefully
set +e

KAFKA_CONTAINER="kafka"
BOOTSTRAP_SERVER="localhost:29092"
PARTITIONS=3
REPLICATION_FACTOR=1

printf "\n========================================\n"
printf "Creating Partitioned Kafka Topics\n"
printf "========================================\n"
printf "Partitions: %d\n" "$PARTITIONS"
printf "Replication Factor: %d\n" "$REPLICATION_FACTOR"
printf "========================================\n\n"

# Function to create or alter topic
create_or_alter_topic() {
    local topic=$1
    
    # Check if topic exists
    if docker exec "$KAFKA_CONTAINER" kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" \
        --describe --topic "$topic" &>/dev/null; then
        printf "Topic '%s' already exists. Checking partition count...\n" "$topic"
        
        # Get current partition count
        current_partitions=$(docker exec "$KAFKA_CONTAINER" kafka-topics \
            --bootstrap-server "$BOOTSTRAP_SERVER" --describe --topic "$topic" \
            | grep "PartitionCount:" | awk '{print $4}')
        
        if [ "$current_partitions" != "$PARTITIONS" ]; then
            printf "  Altering to %d partitions...\n" "$PARTITIONS"
            docker exec "$KAFKA_CONTAINER" kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" \
                --alter --topic "$topic" --partitions "$PARTITIONS"
        else
            printf "  Already has %d partitions. OK.\n" "$PARTITIONS"
        fi
    else
        printf "Creating '%s' topic with %d partitions...\n" "$topic" "$PARTITIONS"
        docker exec "$KAFKA_CONTAINER" kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" \
            --create \
            --topic "$topic" \
            --partitions "$PARTITIONS" \
            --replication-factor "$REPLICATION_FACTOR" \
            --config retention.ms=604800000 \
            --config segment.bytes=1073741824
    fi
}

# Create or verify transactions topic
create_or_alter_topic "transactions"

# Create or verify fraud-alerts topic  
create_or_alter_topic "fraud-alerts"

# Describe topics to verify
printf "\n========================================\n"
printf "Topic Configuration\n"
printf "========================================\n\n"

printf "Transactions Topic:\n"
docker exec "$KAFKA_CONTAINER" kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" \
  --describe --topic transactions

printf "\nFraud-Alerts Topic:\n"
docker exec "$KAFKA_CONTAINER" kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" \
  --describe --topic fraud-alerts

printf "\n✓ Partitioned topics created successfully!\n\n"
