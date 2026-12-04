
import os
from pathlib import Path
from dotenv import load_dotenv

# Locate the project root
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Load CP-specific environment variables
CP_ENV_FILE = PROJECT_ROOT / "confluent-platform" / ".env"
load_dotenv(CP_ENV_FILE, override=True)


def get_cp_kafka_config():
    """Build authenticated Kafka client configuration for CP."""

    bootstrap_server = os.getenv("CP_BOOTSTRAP_SERVER")
    app_password = os.getenv("CP_KAFKA_APP_PASSWORD")

    if not bootstrap_server:
        raise ValueError("Missing CP_BOOTSTRAP_SERVER")

    if not app_password:
        raise ValueError("Missing CP_KAFKA_APP_PASSWORD")

    return {
        "bootstrap.servers": bootstrap_server,
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "app",
        "sasl.password": app_password,
    }
