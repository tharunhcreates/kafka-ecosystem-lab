
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
import sys

from dotenv import load_dotenv
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

CP_ENV_FILE = PROJECT_ROOT / "confluent-platform" / ".env"
load_dotenv(CP_ENV_FILE, override=True)

from config.kafka_client.cp_kafka_config import get_cp_kafka_config

TOPIC = "topic-cp"


def delivery_report(err, message):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Avro message delivered successfully | "
            f"Topic: {message.topic()} | "
            f"Partition: {message.partition()} | "
            f"Offset: {message.offset()}"
        )


def main():

    registry_url = os.getenv("CP_SCHEMA_REGISTRY_URL")

    if not registry_url:
        raise ValueError("Missing CP_SCHEMA_REGISTRY_URL")

    registry_client = SchemaRegistryClient({
        "url": registry_url
    })

    schema_path = PROJECT_ROOT / "schemas" / "order.avsc"
    schema_string = schema_path.read_text(encoding="utf-8")

    avro_serializer = AvroSerializer(
        registry_client,
        schema_string,
        conf={"auto.register.schemas": False}
    )

    producer = Producer(get_cp_kafka_config())

    order = {
        "order_id": str(uuid.uuid4()),
        "customer_name": "Tharun",
        "amount": 1499.50,
        "currency": "INR",
        "status": "CREATED",
        "created_at": datetime.now(timezone.utc).isoformat()
    }

    try:
        serialized_order = avro_serializer(
            order,
            SerializationContext(TOPIC, MessageField.VALUE)
        )

        producer.produce(
            topic=TOPIC,
            key=order["order_id"],
            value=serialized_order,
            callback=delivery_report
        )

        print("Producing CP Avro order:")
        print(json.dumps(order, indent=2))

        remaining = producer.flush(timeout=15)

        if remaining:
            raise RuntimeError(
                f"{remaining} message(s) were not delivered"
            )

    finally:
        print("CP producer execution finished.")


if __name__ == "__main__":
    main()
