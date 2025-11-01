# Fraud Detection System - Visual Architecture

## System Components Diagram

```
┌─────────────────────────────────────────────────────────────────────────┐
│                    KAFKA-BASED FRAUD DETECTION SYSTEM                   │
└─────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────┐
│                         DOCKER INFRASTRUCTURE                            │
├─────────────────────────────────────────────────────────────────────────┤
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌────────────┐ │
│  │  Zookeeper   │  │    Kafka     │  │   Schema     │  │  Kafka UI  │ │
│  │   :2181      │──│   :9092      │──│  Registry    │  │   :8080    │ │
│  │              │  │              │  │   :8081      │  │            │ │
│  └──────────────┘  └──────────────┘  └──────────────┘  └────────────┘ │
└─────────────────────────────────────────────────────────────────────────┘
                                   │
                                   │ Network: fraud-detection-network
                                   ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                        APPLICATION LAYER                                 │
└─────────────────────────────────────────────────────────────────────────┘

    ┌─────────────────────┐
    │  FRAUD PRODUCER     │
    │  ===============    │
    │  fraud_producer.py  │
    │                     │
    │  • Generates txns   │
    │  • Avro serialize   │
    │  • Schema v1/v2     │
    │  • Fraud injection  │
    └──────────┬──────────┘
               │
               │ Produce messages
               ▼
    ┌─────────────────────┐
    │  KAFKA TOPIC        │
    │  'transactions'     │
    │  ===============    │
    │  • Partitioned      │
    │  • Replicated       │
    │  • Durable          │
    └──────────┬──────────┘
               │
               │ Consume messages
               ▼
    ┌─────────────────────────────────┐
    │  STREAM PROCESSOR               │
    │  ===========================    │
    │  fraud_stream_processor.py      │
    │                                 │
    │  FRAUD DETECTION RULES:         │
    │  ┌───────────────────────────┐  │
    │  │ 1. High Amount Check      │  │
    │  │    Amount > $5,000        │  │
    │  │    Score: +40             │  │
    │  ├───────────────────────────┤  │
    │  │ 2. Suspicious Amount      │  │
    │  │    Amount = $9,999.99     │  │
    │  │    Score: +50             │  │
    │  ├───────────────────────────┤  │
    │  │ 3. Velocity Check         │  │
    │  │    >5 txns/min            │  │
    │  │    Score: +30             │  │
    │  ├───────────────────────────┤  │
    │  │ 4. Location Change        │  │
    │  │    Geo impossible travel  │  │
    │  │    Score: +35             │  │
    │  ├───────────────────────────┤  │
    │  │ 5. Micro-transaction      │  │
    │  │    Amount < $1            │  │
    │  │    Score: +25             │  │
    │  └───────────────────────────┘  │
    │                                 │
    │  Fraud Score ≥ 30 → Alert       │
    └────────────┬────────────────────┘
                 │
                 │ Produce alerts
                 ▼
    ┌─────────────────────┐
    │  KAFKA TOPIC        │
    │  'fraud-alerts'     │
    │  ===============    │
    │  • JSON format      │
    │  • Alert metadata   │
    └──────────┬──────────┘
               │
               │ Fan-out to consumers
         ┌─────┴──────┐
         ▼            ▼
┌─────────────────┐  ┌─────────────────────┐
│ ALERT CONSUMER  │  │   DASHBOARD         │
│ ============    │  │   ===========       │
│fraud_consumer.py│  │  dashboard.py       │
│                 │  │                     │
│• Display alerts │  │ • Live stats        │
│• Risk category  │  │ • Fraud timeline    │
│• Statistics     │  │ • Amount dist.      │
│• Logging        │  │ • Top users         │
└─────────────────┘  │ • Recent alerts     │
                     │                     │
                     │ http://localhost:8050│
                     └─────────────────────┘
```

## Schema Evolution

```
┌─────────────────────────────────────────────────────────────────┐
│                       SCHEMA EVOLUTION                          │
└─────────────────────────────────────────────────────────────────┘

VERSION 1 (fraud_v1.avsc)           VERSION 2 (fraud_v2.avsc)
├─ transaction_id (string)          ├─ transaction_id (string)
├─ user_id (string)                 ├─ user_id (string)
├─ amount (double)                  ├─ amount (double)
├─ timestamp (long)                 ├─ timestamp (long)
├─ merchant_id (string)             ├─ merchant_id (string)
├─ location (string)                ├─ location (string)
                                    ├─ device_id (string, nullable) ◄─ NEW
                                    ├─ ip_address (string, nullable) ◄─ NEW
                                    └─ card_type (string, nullable) ◄─ NEW

                      ┌──────────────────┐
                      │  COMPATIBILITY   │
                      ├──────────────────┤
                      │ ✓ Backward       │
                      │ ✓ Forward        │
                      │ ✓ Full           │
                      └──────────────────┘
```

## Data Flow Sequence

```
1. TRANSACTION GENERATION
   ┌───────────────────────┐
   │ Producer generates    │
   │ transaction with      │
   │ optional fraud flags  │
   └───────────┬───────────┘
               │
               ▼
2. SERIALIZATION
   ┌───────────────────────┐
   │ Avro serialization    │
   │ with Schema Registry  │
   └───────────┬───────────┘
               │
               ▼
3. KAFKA INGESTION
   ┌───────────────────────┐
   │ Message written to    │
   │ 'transactions' topic  │
   └───────────┬───────────┘
               │
               ▼
4. STREAM PROCESSING
   ┌───────────────────────┐
   │ Read & deserialize    │
   │ Apply fraud rules     │
   │ Calculate score       │
   └───────────┬───────────┘
               │
               ▼
5. ALERT GENERATION (if score ≥ 30)
   ┌───────────────────────┐
   │ Create alert object   │
   │ Add fraud reasons     │
   │ Publish to alerts     │
   └───────────┬───────────┘
               │
               ▼
6. CONSUMPTION
   ┌───────────────────────┬───────────────────────┐
   │   Console Display     │   Dashboard Update    │
   │   fraud_consumer.py   │   dashboard.py        │
   └───────────────────────┴───────────────────────┘
```

## State Management

```
┌─────────────────────────────────────────────────────────┐
│         STREAM PROCESSOR STATE STORES                   │
├─────────────────────────────────────────────────────────┤
│                                                         │
│  user_transaction_count: Dict[user_id, count]          │
│  ├─ user_0001: 5                                       │
│  ├─ user_0002: 12                                      │
│  └─ user_0003: 3                                       │
│                                                         │
│  user_total_amount: Dict[user_id, total]               │
│  ├─ user_0001: $1,234.56                              │
│  ├─ user_0002: $8,901.23                              │
│  └─ user_0003: $456.78                                │
│                                                         │
│  user_last_location: Dict[user_id, location]           │
│  ├─ user_0001: "New York, NY"                         │
│  ├─ user_0002: "Los Angeles, CA"                      │
│  └─ user_0003: "Chicago, IL"                          │
│                                                         │
│  user_transaction_times: Dict[user_id, List[timestamp]]│
│  ├─ user_0001: [t1, t2, t3, t4, t5]                   │
│  ├─ user_0002: [t1, t2, ..., t12]                     │
│  └─ user_0003: [t1, t2, t3]                           │
│                                                         │
└─────────────────────────────────────────────────────────┘
```

## Monitoring Dashboard Layout

```
┌───────────────────────────────────────────────────────────────┐
│         🚨 REAL-TIME FRAUD DETECTION DASHBOARD                │
├───────────────────────────────────────────────────────────────┤
│                                                               │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐    │
│  │  Total   │  │   High   │  │  Medium  │  │   Low    │    │
│  │ Alerts   │  │   Risk   │  │   Risk   │  │   Risk   │    │
│  │   142    │  │    45    │  │    67    │  │    30    │    │
│  └──────────┘  └──────────┘  └──────────┘  └──────────┘    │
│                                                               │
│  ┌───────────────────────────┐  ┌──────────────────────┐    │
│  │ Fraud Score Timeline      │  │ Amount Distribution  │    │
│  │  100┤                     │  │   Frequency          │    │
│  │   75┤    •                │  │     │  █             │    │
│  │   50┤  •   •              │  │     │ ███            │    │
│  │   25┤ •  •  •             │  │     │█████           │    │
│  │    0└─────────────────    │  │     └────────────    │    │
│  │       Time →              │  │       Amount ($)     │    │
│  └───────────────────────────┘  └──────────────────────┘    │
│                                                               │
│  ┌───────────────────────────┐  ┌──────────────────────┐    │
│  │ Fraud Indicators          │  │ Top 10 Users         │    │
│  │                           │  │                      │    │
│  │   High Amount   35%       │  │  user_001  ████  12  │    │
│  │   Velocity      25%       │  │  user_005  ███   8   │    │
│  │   Location      20%       │  │  user_012  ██    5   │    │
│  │   Micro-txn     15%       │  │  user_023  █     3   │    │
│  │   Suspicious     5%       │  │  ...               │    │
│  └───────────────────────────┘  └──────────────────────┘    │
│                                                               │
│  ┌─────────────────────────────────────────────────────┐    │
│  │ Recent Alerts                                       │    │
│  ├──────────┬─────────┬────────┬───────┬─────────────┤    │
│  │ Txn ID   │ User    │ Amount │ Score │ Reasons     │    │
│  ├──────────┼─────────┼────────┼───────┼─────────────┤    │
│  │ txn_123  │ user_01 │ $7,500 │  85   │ High Amount │    │
│  │ txn_124  │ user_05 │  $0.50 │  45   │ Micro, Vel. │    │
│  │ txn_125  │ user_12 │ $9,999 │  90   │ Suspicious  │    │
│  └──────────┴─────────┴────────┴───────┴─────────────┘    │
│                                                               │
│  Auto-refresh: Every 2 seconds                               │
└───────────────────────────────────────────────────────────────┘
```

## File Relationships

```
fraud_detection_system/
│
├─ schemas/
│  ├─ fraud_v1.avsc ◄───────────┬─── Used by: load_schema.py
│  └─ fraud_v2.avsc ◄───────────┘
│
├─ src/
│  ├─ load_schema.py ◄──────────┬─── Used by: fraud_producer.py
│  │                             ├─── Used by: fraud_stream_processor.py
│  │                             └─── Used by: validation/*.py
│  │
│  ├─ schema_registry_client.py ◄─── Used by: validation/*.py
│  │
│  ├─ fraud_producer.py
│  │     │
│  │     ├─ Reads: schemas/*.avsc
│  │     ├─ Uses: load_schema.py
│  │     └─ Produces to: 'transactions' topic
│  │
│  ├─ fraud_stream_processor.py
│  │     │
│  │     ├─ Uses: load_schema.py
│  │     ├─ Consumes from: 'transactions' topic
│  │     └─ Produces to: 'fraud-alerts' topic
│  │
│  └─ fraud_consumer.py
│        │
│        └─ Consumes from: 'fraud-alerts' topic
│
├─ utils/
│  └─ dashboard.py
│       │
│       └─ Consumes from: 'fraud-alerts' topic
│
├─ validation/
│  ├─ validate_v1.py
│  │     │
│  │     ├─ Uses: load_schema.py
│  │     ├─ Uses: schema_registry_client.py
│  │     └─ Validates: fraud_v1.avsc
│  │
│  └─ validate_v2.py
│        │
│        ├─ Uses: load_schema.py
│        ├─ Uses: schema_registry_client.py
│        └─ Validates: fraud_v2.avsc + compatibility
│
├─ docker-compose.yml
│     │
│     └─ Defines: Kafka infrastructure
│
└─ scripts/run.sh
      │
      └─ Orchestrates: All components
```

## Technology Stack

```
┌─────────────────────────────────────────┐
│         TECHNOLOGY STACK                │
├─────────────────────────────────────────┤
│                                         │
│  MESSAGE BROKER                         │
│  ├─ Apache Kafka 7.5.0                 │
│  ├─ Zookeeper 7.5.0                    │
│  └─ Confluent Schema Registry 7.5.0    │
│                                         │
│  SERIALIZATION                          │
│  ├─ Apache Avro                        │
│  └─ JSON (for alerts)                  │
│                                         │
│  PYTHON LIBRARIES                       │
│  ├─ confluent-kafka[avro] 2.3.0        │
│  ├─ kafka-python 2.0.2                 │
│  ├─ avro-python3 1.10.2                │
│  ├─ fastavro 1.9.0                     │
│  └─ requests 2.31.0                    │
│                                         │
│  VISUALIZATION                          │
│  ├─ Dash 2.14.2                        │
│  ├─ Plotly 5.18.0                      │
│  ├─ Pandas 2.1.4                       │
│  └─ Flask 3.0.0                        │
│                                         │
│  INFRASTRUCTURE                         │
│  ├─ Docker Compose                     │
│  └─ Kafka UI (Provectus Labs)          │
│                                         │
│  DEVELOPMENT                            │
│  ├─ Python 3.8+                        │
│  └─ PowerShell (Windows)               │
│                                         │
└─────────────────────────────────────────┘
```
