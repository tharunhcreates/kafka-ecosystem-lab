# Kafka Ecosystem Lab

## 1. Project Overview

This repository contains two implementations of an end-to-end Kafka ecosystem:

1. **Confluent Cloud (CC):** Uses managed Confluent Cloud Kafka, Schema Registry, and ksqlDB, with locally hosted Python applications, Kafka Connect, Prometheus, and Grafana.
2. **Confluent Platform (CP):** Uses a locally deployed Confluent Platform environment through Docker Compose, including Kafka with KRaft, Schema Registry, Kafka Connect, ksqlDB, and Python Avro applications.

Both implementations demonstrate event production, consumption, schema management, stream processing, integration, and security.

The implementations are maintained separately so that their configurations, services, ports, and credentials do not interfere with each other.

### Project Objectives

- Connect Python applications to a Kafka cluster.
- Produce and consume real-time order events.
- Serialize and deserialize messages using Avro.
- Manage schemas using Confluent Schema Registry.
- Demonstrate schema evolution.
- Integrate Kafka Connect with a file-source connector.
- Process streaming data using ksqlDB.
- Monitor Kafka metrics using Prometheus and Grafana.
- Configure authentication and access control.
- Validate the implementation through automated and manual testing.
- Demonstrate the complete working ecosystem.

## 2. Architecture

### Architecture Components

| Component | Responsibility | Deployment |
|---|---|---|
| Confluent Cloud Kafka | Event streaming and message storage | Managed cloud |
| Confluent Schema Registry | Avro schema management and evolution | Managed cloud |
| Python Producer | Creates and publishes order events | Local Python |
| Python Consumer | Reads and deserializes order events | Local Python |
| Kafka Connect | Transfers file-based records into Kafka | Docker |
| ksqlDB | Stream processing and aggregation | Managed cloud |
| Prometheus | Collects Kafka metrics | Docker |
| Grafana | Visualizes monitoring metrics | Docker |

### Data Flow

1. The Python producer creates order events.
2. The Avro serializer validates and serializes events using Schema Registry.
3. The serialized events are published to the Confluent Cloud `orders` topic.
4. The Python consumer retrieves and deserializes the events.
5. ksqlDB reads the `orders` topic and performs stream processing.
6. Kafka Connect reads records from a local file and publishes them to the `connect-demo` topic.
7. Prometheus collects Confluent Cloud metrics through the Metrics API.
8. Grafana visualizes Kafka activity and monitoring information.

### Architecture Design Decision

This implementation uses Confluent Cloud rather than deploying a local Kafka broker.

Consequently, Kafka broker infrastructure, replication, and the underlying cluster management are handled by Confluent Cloud.

ZooKeeper, manual KRaft controller configuration, and local broker `server.properties` are therefore not part of this implementation.

Kafka Connect, Prometheus, and Grafana run locally through Docker Compose.

## 3. Technology Stack

- Apache Kafka
- Confluent Cloud
- Confluent Schema Registry
- Avro
- Python
- confluent-kafka
- Kafka Connect
- Docker
- Docker Compose
- ksqlDB
- Prometheus
- Grafana
- pytest
- Git
- Visual Studio Code

## 4. Project Structure

```text
kafka-ecosystem-lab/
│
├── config/
│   ├── __init__.py
│   ├── kafka_client/
│   │   ├── __init__.py
│   │   └── kafka_config.py
│   │
│   └── kafka-connect/
│       └── file-source.json
│
├── connect-data/
│   └── orders.txt
│
├── consumer/
│   ├── __init__.py
│   └── consumer.py
│
├── producer/
│   ├── __init__.py
│   └── producer.py
│
├── schemas/
│   └── order.avsc
│
├── scripts/
│   ├── register_schema.py
│   └── verify_connect_consumer.py
│
├── tests/
│   └── test_config.py
│
├── monitoring/
│   ├── prometheus/
│   │   ├── prometheus.yml
│   │   └── secrets/
│   │       ├── metrics_api_key
│   │       └── metrics_api_secret
│   │
│   └── grafana/
│       └── provisioning/
│
├── docker-compose.yml
├── requirements.txt
├── requirements-dev.txt
├── .env
├── .env.example
├── .gitignore
└── README.md
```

**Important:** `.env` and the Prometheus secret files are local configuration files. They are excluded from Git and must not be committed.

### Confluent Platform Implementation

The following directory contains the separate local Confluent Platform deployment:

```text
confluent-platform/
│
├── connect-data/
│   └── orders.txt
│
├── kafka-connect/
│   ├── file-source-cp.json
│   └── file-source-csv-cp.json
│
├── plugins/
│   └── connect-file/
│       └── connect-file-3.9.0.jar
│
├── security/
│   ├── kafka_server_jaas.conf.example
│   └── kafka_server_jaas.conf
│
├── .env.example
├── docker-compose.yml
└── README.md
```

The actual `.env` and `kafka_server_jaas.conf` contain local credentials and are excluded from Git.

### Prerequisites

- macOS or Linux
- Python 3
- Visual Studio Code
- Docker Desktop
- Docker Compose
- Git
- Confluent Cloud account

### Clone the Repository

Replace `<repository-url>` with the actual repository URL after publishing the project.

```bash
git clone <repository-url>
cd kafka-ecosystem-lab
```

If the project is already available locally, open its folder directly in Visual Studio Code.

### Create a Python Virtual Environment

```bash
python3 -m venv .venv
```

Activate the environment:

```bash
source .venv/bin/activate
```

### Install Dependencies

```bash
python -m pip install -r requirements.txt
python -m pip install -r requirements-dev.txt
```

### Verify Installation

```bash
python --version
python -m pip check
```

## 6. Configuration and Credentials

The project uses environment variables to keep application configuration separate from source code.

Create a local environment file:

```bash
cp .env.example .env
```

Update `.env` with the appropriate credentials and configuration values from Confluent Cloud.

### Main Configuration Variables

**Kafka application**

- `BOOTSTRAP_SERVER`
- `KAFKA_API_KEY`
- `KAFKA_API_SECRET`
- `KAFKA_TOPIC`
- `KAFKA_GROUP_ID`
- `SECURITY_PROTOCOL`
- `SASL_MECHANISM`

**Schema Registry**

- `SCHEMA_REGISTRY_URL`
- `SCHEMA_REGISTRY_API_KEY`
- `SCHEMA_REGISTRY_API_SECRET`

**Kafka Connect**

- `CONNECT_BOOTSTRAP_SERVER`
- `CONNECT_API_KEY`
- `CONNECT_API_SECRET`

**ksqlDB**

- `KSQLDB_CLUSTER_NAME`
- `KSQLDB_CLUSTER_ID`
- `KSQLDB_ENVIRONMENT_ID`
- `KSQLDB_ENDPOINT`
- `KSQLDB_API_KEY`
- `KSQLDB_API_SECRET`
- `KSQLDB_KAFKA_CLUSTER_ID`
- `KSQLDB_TOPIC_PREFIX`

**Monitoring**

- `MONITORING_SERVICE_ACCOUNT_ID`
- `CONFLUENT_METRICS_API_KEY`
- `CONFLUENT_METRICS_API_SECRET`
- `CONFLUENT_METRICS_API_URL`
- `CONFLUENT_KAFKA_CLUSTER_ID`

**Grafana**

- `GRAFANA_ADMIN_USER`
- `GRAFANA_ADMIN_PASSWORD`

The Prometheus Metrics API credentials are also stored in separate local files under:

```text
monitoring/prometheus/secrets/
```

Never commit `.env`, API credentials, private keys, or monitoring secret files to Git.

## 7. Kafka Cluster Configuration

The Kafka cluster is hosted on Confluent Cloud.

### Cluster Configuration

| Property | Value |
|---|---|
| Environment | kafka-ecosystem-lab |
| Cloud Provider | AWS |
| Region | Mumbai (`ap-south-1`) |
| Cluster ID | `lkc-o3779ky` |
| Topic | `orders` |
| Partitions | 3 |
| Replication Factor | 3 |

### Orders Topic

The `orders` topic is the primary topic used by the Python producer, Python consumer, and ksqlDB stream.

The topic stores order-related events such as:

- Order ID
- Customer name
- Amount
- Currency
- Order status
- Creation timestamp

A separate `connect-demo` topic is used for the Kafka Connect file-source demonstration.

### Internal Kafka Connect Topics

The Kafka Connect worker uses three internal topics:

| Topic | Purpose | Partitions |
|---|---|---|
| `connect-configs` | Stores connector configurations | 1 |
| `connect-offsets` | Stores source connector offsets | 3 |
| `connect-status` | Stores connector and task status | 3 |

These topics use compacted cleanup policies.

## 8. Security Configuration

Kafka clients communicate with Confluent Cloud using:

- Security protocol: `SASL_SSL`
- SASL mechanism: `PLAIN`
- API key authentication
- TLS-encrypted connections

Separate service accounts are configured for the application, Kafka Connect, and monitoring responsibilities.

### Kafka Application ACLs

The application service account has:

| Resource | Permissions |
|---|---|
| `orders` topic | READ, WRITE, DESCRIBE |
| `orders-consumer-group` | READ, DESCRIBE |

The retained cluster-level application permissions are:

- DESCRIBE
- IDEMPOTENT_WRITE

### Kafka Connect ACLs

The Kafka Connect service account has access to the internal Connect topics:

- `connect-configs`
- `connect-offsets`
- `connect-status`

It also has permissions for the `kafka-connect-cluster` consumer group and WRITE/DESCRIBE access to its destination topics.

### Monitoring Access

A separate monitoring service account is configured with the Confluent Cloud MetricsViewer role binding.

Prometheus uses its dedicated Metrics API credentials to retrieve Kafka metrics.

### Security Considerations and Limitations

This is a functional demonstration environment, not a production-hardened deployment.

The application service account retains broad Confluent Cloud administrative RBAC role bindings, including organization and environment administration. These permissions are retained in the current lab configuration.

The local Docker services are configured to bind their ports to all host interfaces:

- Grafana: `3000`
- Kafka Connect REST API: `8083`
- Prometheus: `9090`

The Kafka Connect REST API does not have authentication configured in this lab.

For production deployment, review administrative RBAC permissions, restrict network exposure, secure the Connect REST API, and use appropriately scoped service accounts and credentials.

## 9. Python Producer and Consumer

The Python producer and consumer are implemented using the Confluent Kafka Python client.

### 9.1 Producer

File:

```text
producer/producer.py
```

The producer:

1. Loads Kafka and Schema Registry configuration.
2. Reads the Avro schema.
3. Configures the Avro serializer.
4. Generates order events.
5. Serializes messages using Schema Registry.
6. Publishes events to the `orders` topic.
7. Reports delivery information, including partition and offset.

Schema auto-registration is disabled in the producer configuration so that the registered schema is used.

Run the producer:

```bash
python -m producer.producer
```

Expected result:

The producer successfully publishes an order event and displays its delivery information.

### 9.2 Consumer

File:

```text
consumer/consumer.py
```

The consumer:

1. Connects to the Confluent Cloud Kafka cluster.
2. Subscribes to the `orders` topic.
3. Uses the configured consumer group.
4. Deserializes Avro messages using Schema Registry.
5. Displays the received order information.
6. Commits processed message offsets.

The consumer uses manual offset commits after processing messages.

Run the consumer in a separate VS Code terminal:

```bash
python -m consumer.consumer
```

Expected result:

The consumer receives and displays order events published by the producer.

### 9.3 End-to-End Verification

Run the consumer in one terminal.

Run the producer in another terminal.

Verify that the consumer receives the newly generated order event.

This validates the complete Python-to-Kafka-to-Python message flow.

## 10. Schema Registry and Avro Schema Evolution

Confluent Schema Registry manages the Avro schemas used by the producer and consumer.

Schema file:

```text
schemas/order.avsc
```

### Schema Registration

The schema registration utility is:

```text
scripts/register_schema.py
```

The application uses the registered schema associated with the `orders` topic.

### Schema Evolution

Two versions of the `orders-value` subject were registered.

Version 1 contains the original order fields.

Version 2 introduces an optional `currency` field with a default value of `null`.

The field definition is:

```json
{
  "name": "currency",
  "type": ["null", "string"],
  "default": null
}
```

This demonstrates how a schema can evolve by adding an optional field while supporting backward-compatible reading of older records, subject to the configured compatibility policy.

The producer uses the registered schema instead of automatically registering a new schema for every application run.

## 11. Kafka Connect Integration

Kafka Connect is deployed locally using Docker Compose and connects to the managed Confluent Cloud Kafka cluster.

### Connector Configuration

Configuration file:

```text
config/kafka-connect/file-source.json
```

Connector type:

```text
FileStreamSourceConnector
```

The connector reads records from:

```text
/data/orders.txt
```

and publishes them to:

```text
connect-demo
```

The local directory is mounted into the Kafka Connect container through Docker Compose.

### Sample Input Data

File:

```text
connect-data/orders.txt
```

Sample records:

```text
order-101,Tharun,1499.50,INR
order-102,Alex,2500.00,INR
order-103,Sam,799.00,INR
```

### Start Kafka Connect

Start the Docker services:

```bash
docker compose up -d
```

Check the container status:

```bash
docker compose ps
```

### Verify Kafka Connect REST API

```bash
curl http://localhost:8083/
```

### Check Connector Status

```bash
curl http://localhost:8083/connectors/file-source-connect-demo/status
```

Expected result:

The connector and its task should report `RUNNING`.

### Verify Connector Messages

Run:

```bash
python scripts/verify_connect_consumer.py
```

The verification script consumes records from `connect-demo` and checks that the file-source connector successfully delivered them.

## 12. ksqlDB Stream Processing

Managed Confluent Cloud ksqlDB is used to process the order events stored in the Kafka `orders` topic.

The ksqlDB cluster is associated with the Confluent Cloud Kafka cluster.

### Verify the Stream

Open the Confluent Cloud ksqlDB Editor and execute:

```sql
SHOW STREAMS;
```

The configured stream is:

```text
ORDERS_STREAM
```

Inspect the stream:

```sql
DESCRIBE ORDERS_STREAM;
```

The stream includes order fields such as:

- ORDER_ID
- CUSTOMER_NAME
- AMOUNT
- CURRENCY
- STATUS
- CREATED_AT

### Read Streaming Events

```sql
SELECT *
FROM ORDERS_STREAM
EMIT CHANGES;
```

This query continuously displays incoming order events.

### Aggregate Orders by Currency

```sql
SELECT
    CURRENCY,
    COUNT(*) AS ORDER_COUNT,
    SUM(AMOUNT) AS TOTAL_AMOUNT
FROM ORDERS_STREAM
WHERE CURRENCY IS NOT NULL
GROUP BY CURRENCY
EMIT CHANGES;
```

This query demonstrates real-time aggregation by currency.

The output includes:

- Currency
- Number of orders
- Total order amount

**Note:** Execute these SQL statements in the Confluent Cloud ksqlDB Editor, not in the macOS terminal.

## 13. Monitoring with Prometheus and Grafana

Monitoring is implemented using Prometheus and Grafana.

Prometheus retrieves Kafka metrics from the Confluent Cloud Metrics API.

Grafana visualizes the metrics collected by Prometheus.

### Prometheus Configuration

File:

```text
monitoring/prometheus/prometheus.yml
```

The configuration includes:

- Scrape interval
- Metrics API endpoint
- Kafka cluster ID
- HTTPS connection
- Metrics API authentication

The monitoring credentials are stored in separate files under:

```text
monitoring/prometheus/secrets/
```

### Start Monitoring Services

```bash
docker compose up -d
```

### Prometheus Dashboard

Open:

```text
http://localhost:9090
```

Check the target status under:

```text
Status → Targets
```

The `confluent-cloud` target should report:

```text
UP
```

### Grafana Dashboard

Open:

```text
http://localhost:3000
```

Log in using the Grafana credentials configured for the environment.

The dashboard is named:

```text
Kafka Ecosystem Monitoring
```

### Dashboard Panels

The dashboard contains five monitoring panels:

1. Total Kafka Partitions
2. Total Active Kafka Connections
3. Kafka Consumer Lag
4. Kafka Request Rate by Client
5. Kafka Retained Data by Topic

These panels provide visibility into Kafka cluster activity and resource usage.

Metrics are retrieved from Confluent Cloud. Their values can change as the cluster and clients become active.

## 14. Testing and Validation

The project uses automated configuration testing and manual integration testing.

### 14.1 Automated Tests

The automated test file is:

```text
tests/test_config.py
```

It validates the Kafka client configuration, including:

- Bootstrap server availability
- Security protocol
- SASL mechanism
- API key availability
- API secret availability

Run:

```bash
python -m pytest -v
```

The current automated test suite contains one configuration test.

### 14.2 Dependency Validation

Run:

```bash
python -m pip check
```

Expected result:

```text
No broken requirements found.
```

### 14.3 Docker Compose Validation

Run:

```bash
docker compose config --quiet
```

No output indicates that the Compose configuration passed validation.

### 14.4 Container Validation

Run:

```bash
docker compose ps
```

Verify that Grafana, Prometheus, and Kafka Connect are running. Kafka Connect should report healthy.

### 14.5 Producer and Consumer Integration Test

1. Start the consumer.
2. Run the producer.
3. Verify that the consumer receives the new order event.

### 14.6 Kafka Connect Integration Test

1. Start Kafka Connect.
2. Check the connector status.
3. Execute the Connect verification script.
4. Confirm that the expected records are consumed from `connect-demo`.

### 14.7 ksqlDB Validation

Execute the stream inspection, event consumption, and aggregation queries in the Confluent Cloud ksqlDB Editor.

### 14.8 Monitoring Validation

1. Open Prometheus.
2. Confirm that the Confluent Cloud target is UP.
3. Open Grafana.
4. Confirm that the monitoring dashboard displays Kafka metrics.

### Validation Summary

The following checks have been completed during implementation:

| Validation | Result |
|---|---|
| Python configuration test | Passed |
| Python dependency check | Passed |
| Docker Compose configuration | Passed |
| Docker services | Running |
| Kafka producer | Passed |
| Kafka consumer | Passed |
| Avro serialization and deserialization | Passed |
| Kafka Connect connector | Running |
| Kafka Connect record verification | Passed |
| ksqlDB stream processing | Verified |
| Prometheus metrics collection | Target UP |
| Grafana dashboard | Created and populated |

The automated pytest suite currently contains one test. The other results represent manual integration and operational verification.

## 15. Starting the Complete Environment

### Step 1: Open the Project

Open the `kafka-ecosystem-lab` folder in Visual Studio Code.

### Step 2: Activate the Virtual Environment

```bash
source .venv/bin/activate
```

### Step 3: Start Docker Services

```bash
docker compose up -d
```

### Step 4: Verify Docker Services

```bash
docker compose ps
```

### Step 5: Start the Python Consumer

```bash
python -m consumer.consumer
```

Keep this terminal running.

### Step 6: Publish an Order Event

Open another VS Code terminal and run:

```bash
source .venv/bin/activate
python -m producer.producer
```

### Step 7: Verify Message Delivery

Check the consumer terminal and confirm that the newly published event is received.

### Step 8: Verify Kafka Connect

```bash
curl http://localhost:8083/connectors/file-source-connect-demo/status
```

### Step 9: Verify Monitoring

Open:

- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000`

### Step 10: Verify Stream Processing

Open the Confluent Cloud ksqlDB Editor and run the streaming and aggregation queries from Section 12.

## 16. Stopping the Environment

Stop the Docker services:

```bash
docker compose down
```

This stops the local containers while preserving named Docker volumes unless they are explicitly removed.

To remove containers and associated named volumes:

```bash
docker compose down -v
```

**Warning:** The `-v` option removes the named Docker volumes, including locally persisted monitoring data.

The managed Confluent Cloud cluster and its data are not deleted by these Docker commands.

## 17. Troubleshooting

### Kafka Authentication Failure

Check:

- Bootstrap server
- Kafka API key
- Kafka API secret
- Security protocol
- SASL mechanism
- Service account permissions

### Schema Registry Authentication Failure

Check:

- Schema Registry URL
- Schema Registry API key
- Schema Registry API secret
- Schema subject and registered schema

### Kafka Connect Not Starting

Check:

```bash
docker compose ps
docker compose logs kafka-connect
```

Verify:

- Kafka Connect API credentials
- Internal topic permissions
- Consumer group permissions
- Docker configuration
- Network connectivity

### Connector Not Running

Check the connector status:

```bash
curl http://localhost:8083/connectors/file-source-connect-demo/status
```

Inspect the Kafka Connect logs:

```bash
docker compose logs kafka-connect
```

### Prometheus Target Down

Check:

- Metrics API key
- Metrics API secret
- Metrics API URL
- Kafka cluster ID
- MetricsViewer role binding
- Prometheus configuration

Inspect Prometheus logs:

```bash
docker compose logs prometheus
```

### Grafana Dashboard Not Showing Metrics

Check:

- Grafana container status
- Prometheus container status
- Prometheus target status
- Grafana data source configuration
- Dashboard queries

## 18. Final Demonstration Plan

The project can be demonstrated through the following sequence.

### Part 1: Architecture and Cloud Setup

- Explain the Confluent Cloud Kafka cluster.
- Show the `orders` topic.
- Explain the managed Schema Registry and ksqlDB services.
- Explain why ZooKeeper and local KRaft configuration are not part of this managed deployment.

### Part 2: Producer and Consumer

- Open the Python producer and consumer in VS Code.
- Explain the Avro serialization process.
- Start the consumer.
- Run the producer.
- Show the order event arriving in the consumer.

### Part 3: Schema Registry

- Open Schema Registry.
- Show the `orders-value` subject.
- Demonstrate the registered schema versions.
- Explain the optional `currency` field introduced in version 2.

### Part 4: Kafka Connect

- Show the `orders.txt` input file.
- Explain the file-source connector.
- Show the connector status as RUNNING.
- Run the verification script.
- Demonstrate the records being delivered to `connect-demo`.

### Part 5: ksqlDB

- Open the Confluent Cloud ksqlDB Editor.
- Show the `ORDERS_STREAM`.
- Execute the streaming query.
- Execute the currency aggregation query.
- Explain how Kafka events are processed in real time.

### Part 6: Monitoring

- Open Prometheus.
- Show the Confluent Cloud target as UP.
- Open Grafana.
- Demonstrate the five Kafka monitoring panels.
- Explain the metrics displayed.

### Part 7: Testing and Security

- Run the pytest configuration test.
- Show the dependency and Docker Compose validation.
- Explain SASL_SSL, API key authentication, service accounts, and ACLs.
- Acknowledge the lab's administrative RBAC and local network exposure limitations.

## 20. Confluent Platform Implementation

This section documents the second implementation of the Kafka Ecosystem Lab using locally deployed Confluent Platform services.

Unlike the Confluent Cloud implementation, this environment runs Kafka and its supporting services locally using Docker Compose.

### 20.1 Architecture

The local Confluent Platform environment includes:

- Kafka broker using KRaft mode
- Confluent Schema Registry
- Kafka Connect
- FileStream source connectors
- ksqlDB
- Python Avro producer and consumer
- SASL/PLAIN authentication
- Kafka ACL authorization

### 20.2 Service Ports

| Component | Host Port |
|---|---:|
| Kafka | 9093 |
| Schema Registry | 8081 |
| Kafka Connect | 8084 |
| ksqlDB | 8088 |

### 20.3 Implementation Details

**Kafka and KRaft**

A single-node Kafka broker is deployed using KRaft, without requiring ZooKeeper.

**Schema Registry**

Schema Registry manages Avro schemas and supports schema validation and compatibility checks.

**Python Producer and Consumer**

Separate CP Python applications connect to the local Kafka broker using SASL/PLAIN and exchange Avro-serialized order events.

**Kafka Connect**

Two FileStream source connectors demonstrate ingestion using Avro and CSV data formats.

**ksqlDB**

ksqlDB connects to the local Kafka cluster, creates streams from Kafka topics, and executes streaming queries.

**Security**

The external Kafka listener uses SASL/PLAIN authentication. Kafka ACLs control application access to topics and consumer groups.

The current lab uses SASL_PLAINTEXT, which does not encrypt network traffic. The internal listener also uses PLAINTEXT. This configuration is intended for learning and demonstration, not production deployment.

### 20.4 Startup and Validation

The CP environment is managed independently from the Confluent Cloud implementation.

For complete setup instructions, configuration, startup commands, and validation procedures, refer to:

[Confluent Platform README](confluent-platform/README.md)

### 20.5 Demonstration Plan

The CP demonstration covers:

1. Start and verify the Kafka KRaft broker.
2. Verify Schema Registry and registered schemas.
3. Run the Python Avro producer and consumer.
4. Demonstrate Kafka Connect source connectors.
5. Create and query a ksqlDB stream.
6. Demonstrate SASL authentication.
7. Verify authorized and unauthorized Kafka operations.




## 19. Conclusion

The Kafka Ecosystem Lab demonstrates two approaches to building an end-to-end event-streaming platform.

**Confluent Cloud implementation:**
- Managed Kafka cluster
- Avro serialization and Schema Registry
- Kafka Connect integration
- ksqlDB stream processing
- Prometheus and Grafana monitoring
- SASL_SSL authentication and access control

**Confluent Platform implementation:**
- Local Kafka deployment using KRaft
- Schema Registry
- Kafka Connect source connectors
- ksqlDB stream processing
- Python Avro producer and consumer
- SASL/PLAIN authentication and Kafka ACL authorization

Both implementations provide practical experience with event production, consumption, schema management, integration, stream processing, and security.

The project demonstrates how the Kafka ecosystem can be deployed using both managed cloud services and a locally hosted Confluent Platform environment.

---

**Project:** Kafka Ecosystem Lab
**Development Environment:** Visual Studio Code
**Kafka Platforms:** Confluent Cloud and Confluent Platform
**Local Services:** Docker Compose
**Programming Language:** Python