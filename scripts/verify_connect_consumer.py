
import os
from dotenv import load_dotenv
from confluent_kafka import Consumer, KafkaException

load_dotenv()

config = {
    "bootstrap.servers": os.getenv("BOOTSTRAP_SERVER"),
    "security.protocol": "SASL_SSL",
    "sasl.mechanism": "PLAIN",
    "sasl.username": os.getenv("KAFKA_API_KEY"),
    "sasl.password": os.getenv("KAFKA_API_SECRET"),
    "group.id": "connect-demo-verification",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
}

topic = "connect-demo"

consumer = Consumer(config)


expected = {
    "order-101,Tharun,1499.50,INR",
    "order-102,Alex,2500.00,INR",
    "order-103,Sam,799.00,INR",
}

received_records = set()

# Keep the existing consumer setup and subscribe call.
# Replace the existing polling loop with this:

try:
    consumer.subscribe([topic])

    for _ in range(10):
        message = consumer.poll(5.0)

        if message is None:
            continue

        if message.error():
            raise KafkaException(message.error())

        record = message.value().decode("utf-8")
        print("Received:", record)
        received_records.add(record)

finally:
    consumer.close()

missing = expected - received_records

if missing:
    raise AssertionError(f"Missing records: {missing}")

print(f"PASS: All {len(expected)} expected records received.")
