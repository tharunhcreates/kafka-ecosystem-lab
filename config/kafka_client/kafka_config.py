
import os
from pathlib import Path
from dotenv import load_dotenv

# Locate the project root
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Load environment variables from project root
load_dotenv(PROJECT_ROOT / ".env")


def get_kafka_config():
    """Build authenticated Kafka client configuration."""

    required_variables = [
        "BOOTSTRAP_SERVER",
        "KAFKA_API_KEY",
        "KAFKA_API_SECRET",
    ]

    missing = [
        variable
        for variable in required_variables
        if not os.getenv(variable)
    ]

    if missing:
        raise ValueError(
            f"Missing environment variables: {', '.join(missing)}"
        )

    return {
        "bootstrap.servers": os.getenv("BOOTSTRAP_SERVER"),
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": os.getenv("KAFKA_API_KEY"),
        "sasl.password": os.getenv("KAFKA_API_SECRET"),
    }
