
import json
import os
from pathlib import Path
import sys

from dotenv import load_dotenv
from confluent_kafka import Consumer, KafkaException
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))
load_dotenv(PROJECT_ROOT / ".env")

from config.kafka_client.kafka_config import get_kafka_config

TOPIC = "orders"
GROUP_ID = "orders-consumer-group"


def main():
    registry_config = {
        "url": os.getenv("SCHEMA_REGISTRY_URL"),
        "basic.auth.user.info": (
            f"{os.getenv('SCHEMA_REGISTRY_API_KEY')}:"
            f"{os.getenv('SCHEMA_REGISTRY_API_SECRET')}"
        )
    }

    if not all(registry_config.values()):
        raise ValueError("Missing Schema Registry configuration")

    registry_client = SchemaRegistryClient(registry_config)

    avro_deserializer = AvroDeserializer(registry_client)

    config = get_kafka_config()
    config.update({
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False
    })

    consumer = Consumer(config)
    consumer.subscribe([TOPIC])

    print("Avro consumer started. Listening to orders...")

    try:
        while True:
            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                raise KafkaException(message.error())

            order = avro_deserializer(
                message.value(),
                SerializationContext(TOPIC, MessageField.VALUE)
            )

            print("\nAvro order received successfully!")
            print(json.dumps(order, indent=2))
            print(f"Partition: {message.partition()}")
            print(f"Offset: {message.offset()}")

            consumer.commit(message=message, asynchronous=False)

    except KeyboardInterrupt:
        print("\nAvro consumer stopped.")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
