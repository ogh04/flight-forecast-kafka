"""One federated client. It keeps the data of its region and shares only model weights.

python -m src.fl.client.local_trainer europe
"""

import logging
import sys

import numpy as np
from confluent_kafka import Message, TopicPartition

from src.common.areas import FL_REGIONS
from src.common.kafka_io import (
    SafeProducer,
    TopicReader,
    from_json,
    make_consumer,
    poll_batch,
    setup_logging,
    stop_on_signal,
)
from src.common.snapshots import SnapshotAssembler
from src.common.topics import GLOBAL_MODEL, LOCAL_MODELS, PREDICTIONS, region_topic
from src.config.settings import settings
from src.fl.model_utils import MODEL_VERSION, Preparation, make_sample, make_samples, predict_proba, train
from src.fl.windows import Window, WindowBuilder, WindowStore


class FederatedClient:
    """The logic of a client, without Kafka, so that it is easy to test."""

    def __init__(self, region: str, store: WindowStore):
        self.region = region
        self.store = store
        self.assembler = SnapshotAssembler()
        self.builder = WindowBuilder(settings.window_seconds)
        self.model: dict | None = None  # the last global model
        self.answered: str | None = None  # the last model we trained from

    def add_message(self, message: dict) -> tuple[int | None, Window | None]:
        """Returns (time of the snapshot that just finished, window that just finished)."""
        snapshot = self.assembler.add(message)
        if snapshot is None:
            return None, None
        window = self.builder.add(*snapshot)
        if window and not self.store.save(window):
            window = None  # already known
        return snapshot[0], window

    def _training_samples(self) -> list:
        samples = make_samples(self.store.windows, self.region, settings.window_seconds, settings.horizon_windows)
        return [s for s in samples if s.traffic_later is not None]

    def make_update(self) -> dict | None:
        """Train from the global model. None if there is nothing new to do or not enough data."""
        if self.model is None or self.answered == self.model["model_id"]:
            return None
        samples = self._training_samples()
        if len(samples) < settings.min_train_samples:
            return None
        prepared = Preparation.fit(samples)
        weights, bias = train(prepared.X(samples), prepared.y(samples), self.model["weights"], self.model["bias"])
        self.answered = self.model["model_id"]
        return {
            "version": MODEL_VERSION,
            "client": self.region,
            "base_model": self.model["model_id"],
            "samples": len(samples),
            "weights": weights.tolist(),
            "bias": bias,
        }

    def predict(self, window: Window) -> dict | None:
        """Will the region be busy one hour after this window?"""
        samples = self._training_samples()
        if self.model is None or self.model["round"] == 0 or len(samples) < settings.min_train_samples:
            return None
        now = make_sample(
            self.store.windows, window.start, self.region, settings.window_seconds, settings.horizon_windows
        )
        if now is None:
            return None
        prepared = Preparation.fit(samples)
        probability = predict_proba(prepared.X([now]), np.array(self.model["weights"]), self.model["bias"])[0]
        return {
            "region": self.region,
            "window_start": window.start,
            "target_start": window.start + settings.horizon_windows * settings.window_seconds,
            "traffic_now": round(window.traffic, 1),
            "busy_limit": round(prepared.busy_limit, 1),
            "busy_probability": round(float(probability), 3),
            "model_round": self.model["round"],
        }


def run(region: str, stop) -> None:
    log = logging.getLogger(f"client-{region}")
    client = FederatedClient(region, WindowStore(settings.data_dir, region))
    producer = SafeProducer()
    flights = make_consumer(f"fl-client-{region}", [region_topic(region)])
    global_models = TopicReader(GLOBAL_MODEL)
    first_offset: dict[int, Message] = {}  # snapshot time -> its first message
    log.info("Started with %d stored windows", len(client.store.windows))

    try:
        while not stop.is_set():
            for message in poll_batch(flights, timeout=0.5):
                value = from_json(message.value())
                if value is None:
                    continue
                first_offset.setdefault(value["snapshot_time"], message)
                snapshot_time, window = client.add_message(value)
                if window:
                    log.info("Window saved: %.0f aircraft on average", window.traffic)
                    prediction = client.predict(window)
                    if prediction:
                        producer.send(PREDICTIONS, prediction, key=region)
                    # The open window exists only in memory. Commit up to its FIRST message, so
                    # that after a restart the whole window is read again.
                    flights.commit(offsets=[commit_position(first_offset[snapshot_time])], asynchronous=False)
                    first_offset = {t: m for t, m in first_offset.items() if t >= snapshot_time}

            for model in global_models.read():
                if model.get("version") == MODEL_VERSION:
                    client.model = model
            update = client.make_update()
            if update:
                producer.send(LOCAL_MODELS, update, key=region)
                log.info("Sent an update for round %d (%d samples)", client.model["round"], update["samples"])
            producer.flush()
    finally:
        flights.close()
        global_models.close()


def commit_position(message: Message) -> TopicPartition:
    """Kafka restarts exactly at the committed offset, so this message is read again."""
    return TopicPartition(message.topic(), message.partition(), message.offset())


if __name__ == "__main__":
    setup_logging()
    if len(sys.argv) != 2 or sys.argv[1] not in FL_REGIONS:
        sys.exit(f"Usage: python -m src.fl.client.local_trainer [{' | '.join(FL_REGIONS)}]")
    run(sys.argv[1], stop_on_signal())
