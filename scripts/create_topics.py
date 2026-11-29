"""Create the 8 Counterflow topics (if they don't exist). Creating them in the Kafka Portal UI works too.

  python scripts/create_topics.py [--replication 1]
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from kafka.admin import KafkaAdminClient, NewTopic  # noqa: E402
from kafka.errors import TopicAlreadyExistsError  # noqa: E402

from cf import config  # noqa: E402

RETENTION_MS = {"dlq": 86_400_000, "incidents": 86_400_000}  # others 6 h


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--replication", type=int, default=int(os.getenv("CF_REPLICATION", "1")))
    a = ap.parse_args()
    admin = KafkaAdminClient(client_id="enma_cf_admin", **config.kafka_kwargs())
    existing = set(admin.list_topics())
    for key, name in config.TOPICS.items():
        assert name.startswith("enma_"), name
        if name in existing:
            print(f"exists   {name}")
            continue
        t = NewTopic(name, num_partitions=1, replication_factor=a.replication,
                     topic_configs={"retention.ms": str(RETENTION_MS.get(key, 21_600_000))})
        try:
            admin.create_topics([t])
            print(f"created  {name}")
        except TopicAlreadyExistsError:
            print(f"exists   {name}")
    admin.close()


if __name__ == "__main__":
    main()
