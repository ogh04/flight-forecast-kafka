"""A small Kafka broker for the tests, without Docker.

librdkafka, the C library inside confluent-kafka, contains a test broker that speaks the real
Kafka protocol on a local port. Python has no function to start it with our own topics, so we
call the C functions directly. It is good for testing our code, but it is NOT a real Kafka 4.
"""

import ctypes
from pathlib import Path

import confluent_kafka
import pytest

PRODUCER = 0


def find_library() -> Path:
    package = Path(confluent_kafka.__file__).parent
    folders = (package.parent / "confluent_kafka.libs", package / ".dylibs", package)
    found = [file for folder in folders if folder.exists() for file in folder.glob("librdkafka*")]
    if not found:
        pytest.skip("librdkafka was not found on this computer")
    return found[0]


class KafkaTestBroker:
    def __init__(self, topics: dict[str, int]):
        self._lib = lib = ctypes.CDLL(str(find_library()))
        pointer, text, number = ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int
        for name, result, arguments in (
            ("rd_kafka_conf_new", pointer, []),
            ("rd_kafka_new", pointer, [number, pointer, text, ctypes.c_size_t]),
            ("rd_kafka_mock_cluster_new", pointer, [pointer, number]),
            ("rd_kafka_mock_cluster_bootstraps", text, [pointer]),
            ("rd_kafka_mock_topic_create", number, [pointer, text, number, number]),
            ("rd_kafka_mock_cluster_destroy", None, [pointer]),
            ("rd_kafka_destroy", None, [pointer]),
        ):
            function = getattr(lib, name)
            function.restype, function.argtypes = result, arguments

        self._handle = lib.rd_kafka_new(PRODUCER, lib.rd_kafka_conf_new(), None, 0)
        self._cluster = lib.rd_kafka_mock_cluster_new(self._handle, 1)
        for topic, partitions in topics.items():
            assert lib.rd_kafka_mock_topic_create(self._cluster, topic.encode(), partitions, 1) == 0
        self.address = lib.rd_kafka_mock_cluster_bootstraps(self._cluster).decode()

    def close(self) -> None:
        self._lib.rd_kafka_mock_cluster_destroy(self._cluster)
        self._lib.rd_kafka_destroy(self._handle)
