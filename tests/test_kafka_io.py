import pytest
from confluent_kafka import KafkaError, KafkaException, TopicPartition

from src.common import kafka_io


class Consumer:
    """Gives these errors one after the other, then the good answer."""

    def __init__(self, *codes):
        self.codes = list(codes)

    def get_watermark_offsets(self, partition, timeout):
        if self.codes:
            raise KafkaException(KafkaError(self.codes.pop(0)))
        return 3, 10


@pytest.fixture(autouse=True)
def no_waiting(monkeypatch):
    monkeypatch.setattr(kafka_io.time, "sleep", lambda seconds: None)


def test_a_topic_that_is_not_ready_yet_is_asked_again():
    """Seen in the first run on GitHub, one second after the topics were created."""
    consumer = Consumer(KafkaError.NOT_LEADER_FOR_PARTITION, KafkaError.LEADER_NOT_AVAILABLE)
    assert kafka_io._first_and_next(consumer, TopicPartition("any", 0)) == (3, 10)


@pytest.mark.parametrize("codes", [[KafkaError.NOT_LEADER_FOR_PARTITION] * 10, [KafkaError.TOPIC_AUTHORIZATION_FAILED]])
def test_a_real_problem_is_not_hidden(codes):
    with pytest.raises(KafkaException):
        kafka_io._first_and_next(Consumer(*codes), TopicPartition("any", 0))
