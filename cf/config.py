"""All settings come from environment variables. Secrets are never defaulted or logged."""
import os

PREFIX = os.getenv("CF_TOPIC_PREFIX", "enma_cf_")
TOPICS = {k: os.getenv(f"CF_TOPIC_{k.upper()}", PREFIX + k) for k in
          ("raw", "matched", "suspects", "dlq", "warnings", "incidents")}
TOPICS["v2x"] = os.getenv("CF_TOPIC_V2X", PREFIX + "v2x_out")
TOPICS["vms"] = os.getenv("CF_TOPIC_VMS", PREFIX + "vms_out")
TOPIC_KEYS = {v: k for k, v in TOPICS.items()}


def kafka_kwargs() -> dict:
    """kafka-python connection kwargs. KAFKA_SASL_PASSWORD must come from the environment."""
    pw = os.environ.get("KAFKA_SASL_PASSWORD")
    if not pw:
        raise SystemExit("KAFKA_SASL_PASSWORD is not set (use the SASL credential from Kafka Portal > Connection Details)")
    return {
        "bootstrap_servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "20.219.168.118:9093").split(","),
        "security_protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        "sasl_mechanism": os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
        "sasl_plain_username": os.getenv("KAFKA_SASL_USERNAME", "enma"),
        "sasl_plain_password": pw,
    }
