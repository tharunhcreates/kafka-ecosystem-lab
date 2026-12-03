
from config.kafka_client.kafka_config import get_kafka_config


def test_kafka_configuration():
    """Verify that Kafka connection and security settings load correctly."""

    config = get_kafka_config()

    assert config["bootstrap.servers"], "Bootstrap server is missing"
    assert config["security.protocol"] == "SASL_SSL"
    assert config["sasl.mechanism"] == "PLAIN"
    assert config["sasl.username"], "Kafka API key is missing"
    assert config["sasl.password"], "Kafka API secret is missing"
