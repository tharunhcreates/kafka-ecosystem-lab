
import json
import os
from pathlib import Path

from dotenv import load_dotenv
from confluent_kafka.schema_registry import (
    SchemaRegistryClient,
    Schema
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

load_dotenv(PROJECT_ROOT / ".env")

SCHEMA_PATH = PROJECT_ROOT / "schemas" / "order.avsc"
SUBJECT = "orders-value"


def main():
    schema_url = os.getenv("SCHEMA_REGISTRY_URL")
    api_key = os.getenv("SCHEMA_REGISTRY_API_KEY")
    api_secret = os.getenv("SCHEMA_REGISTRY_API_SECRET")

    if not all([schema_url, api_key, api_secret]):
        raise ValueError("Missing Schema Registry environment variables")

    with open(SCHEMA_PATH, "r", encoding="utf-8") as file:
        schema_string = file.read()

    # Validate that the schema file contains valid JSON.
    json.loads(schema_string)

    registry_config = {
        "url": schema_url,
        "basic.auth.user.info": f"{api_key}:{api_secret}"
    }

    client = SchemaRegistryClient(registry_config)

    schema = Schema(
        schema_string,
        schema_type="AVRO"
    )

    schema_id = client.register_schema(
        subject_name=SUBJECT,
        schema=schema
    )

    print("Schema registered successfully!")
    print(f"Subject: {SUBJECT}")
    print(f"Schema ID: {schema_id}")


if __name__ == "__main__":
    main()
