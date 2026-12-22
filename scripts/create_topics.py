"""Create the Kafka topics. Safe to run many times."""

import logging

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from src.common.kafka_io import setup_logging
from src.common.topics import TOPICS
from src.config.settings import settings

log = logging.getLogger("topics")


def main() -> None:
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    topics = [
        NewTopic(name, num_partitions=partitions, replication_factor=1, config=config)
        for name, (partitions, config) in TOPICS.items()
    ]
    for name, future in admin.create_topics(topics, request_timeout=30).items():
        try:
            future.result()
            log.info("Created %s", name)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
            log.info("Already there: %s", name)


if __name__ == "__main__":
    setup_logging()
    main()
