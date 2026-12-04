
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

CP_ENV_FILE = PROJECT_ROOT / "confluent-platform" / ".env"
load_dotenv(CP_ENV_FILE, override=True)

from config.kafka_client.cp_kafka_config import get_cp_kafka_config

TOPIC = "topic-cp"
GROUP_ID = "cp-orders-consumer-group"


def main():

    registry_url = os.getenv("CP_SCHEMA_REGISTRY_URL")

    if not registry_url:
        raise ValueError("Missing CP_SCHEMA_REGISTRY_URL")

    registry_client = SchemaRegistryClient({
        "url": registry_url
    })

    avro_deserializer = AvroDeserializer(registry_client)

    config = get_cp_kafka_config()

    config.update({
        "group.id": GROUP_ID,
        "auto.offset.reset": "latest",
        "enable.auto.commit": False
    })

    consumer = Consumer(config)
    consumer.subscribe([TOPIC])

    print("CP Avro consumer starting...")

    try:
        # Wait until the topic partition is assigned.
        while not consumer.assignment():
            consumer.poll(0.5)

        print(f"Subscribed to {TOPIC}")
        print("Waiting for new Avro messages...")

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

            print("\nCP Avro order received successfully!")
            print(json.dumps(order, indent=2))
            print(f"Partition: {message.partition()}")
            print(f"Offset: {message.offset()}")

            consumer.commit(
                message=message,
                asynchronous=False
            )

    except KeyboardInterrupt:
        print("\nCP Avro consumer stopped.")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
