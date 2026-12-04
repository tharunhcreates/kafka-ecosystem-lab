
# Confluent Platform - Kafka Ecosystem

## 1. Overview

This implementation deploys a local Confluent Platform
environment using Docker Compose.

The environment includes:
- Apache Kafka with KRaft
- Schema Registry
- Kafka Connect
- ksqlDB
- Python Avro producer and consumer
- SASL/PLAIN authentication
- Kafka ACL authorization

This implementation is maintained separately from
the Confluent Cloud implementation.

## 2. Architecture

```text
Kafka (KRaft)
    |
    +---- Schema Registry
    |
    +---- Kafka Connect
    |         |
    |         +---- FileStream Source (Avro)
    |         |
    |         +---- FileStream Source (CSV)
    |                   |
    |                   +---- Kafka Topics
    |
    +---- ksqlDB
    |
    +---- Python Avro Producer / Consumer
```

## 3. Technology Versions

| Component | Version |
|---|---|
| Confluent Platform | 7.9.11 |
| Kafka Connect FileStream plugin | 3.9.0 |
| confluent-kafka Python client | 2.16.2 |
| Python | See requirements.txt |

## 4. Services and Ports

| Service | Host Port |
|---|---:|
| Kafka SASL listener | 9093 |
| Schema Registry | 8081 |
| Kafka Connect | 8084 |
| ksqlDB | 8088 |

These ports are kept separate from the
Confluent Cloud lab's local services.

## 5. Security

The external Kafka listener uses SASL/PLAIN
with SASL_PLAINTEXT.

Kafka ACLs restrict application access to
authorized topics and consumer groups.

The internal listener uses PLAINTEXT.
The current single-node lab also configures
ANONYMOUS as a superuser.

This is a learning environment, not a
production-ready security configuration.

SASL_PLAINTEXT does not encrypt network traffic.
Production deployments should use TLS and
dedicated authenticated service identities.

## 6. Validation

The implementation has been validated for:
- Kafka KRaft startup
- Schema Registry schema registration
- Python Avro production and consumption
- Kafka Connect source connectors
- ksqlDB stream creation and querying
- SASL authentication
- ACL authorization and denied access

## 7. Demonstration

The demonstration should cover:
1. Kafka broker and service health
2. Schema Registry subjects
3. Python Avro producer and consumer
4. Kafka Connect source connectors
5. ksqlDB stream and query results
6. SASL authentication and ACL authorization
7. Denied access for an unauthorized application operation
