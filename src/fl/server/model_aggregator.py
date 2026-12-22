"""The federated server. It never sees flights, only the weights sent by the clients."""

import logging
import math
import time
from uuid import uuid4

from src.common.areas import FL_REGIONS
from src.common.kafka_io import (
    SafeProducer,
    from_json,
    make_consumer,
    poll_batch,
    read_last,
    setup_logging,
    stop_on_signal,
)
from src.common.topics import GLOBAL_MODEL, LOCAL_MODELS
from src.config.settings import settings
from src.fl.model_utils import FEATURES, MODEL_VERSION, federated_average, new_model

log = logging.getLogger("aggregator")


def make_model(round_number: int, weights, bias: float, clients: dict) -> dict:
    return {
        "version": MODEL_VERSION,
        "model_id": f"{round_number}-{uuid4().hex[:8]}",
        "round": round_number,
        "features": FEATURES,
        "weights": [float(w) for w in weights],
        "bias": float(bias),
        "clients": clients,  # client -> number of samples
        "created_at": int(time.time()),
    }


class Round:
    """Collect the updates of one round: at most one per client, all made from the same model."""

    def __init__(self, model: dict, clients: set[str], quorum: int, timeout: float):
        self.model = model
        self.clients = clients
        self.quorum = quorum
        self.timeout = timeout
        self.updates: dict[str, dict] = {}
        self._first_update_at: float | None = None

    def problem_with(self, update: dict) -> str | None:
        if update.get("version") != MODEL_VERSION:
            return "other model version"
        if update.get("client") not in self.clients:
            return "unknown client"
        if update.get("base_model") != self.model["model_id"]:
            return "made from an old model"
        if update["client"] in self.updates:
            return "this client already answered"
        if not isinstance(update.get("samples"), int) or update["samples"] <= 0:
            return "bad number of samples"
        weights = update.get("weights")
        numbers = [*weights, update.get("bias")] if isinstance(weights, list) else []
        if len(numbers) != len(FEATURES) + 1 or not all(
            isinstance(n, (int, float)) and math.isfinite(n) for n in numbers
        ):
            return "bad weights"
        return None

    def add(self, update: dict, now: float) -> bool:
        problem = self.problem_with(update)
        if problem:
            log.info("Ignored an update from %s: %s", update.get("client"), problem)
            return False
        self.updates[update["client"]] = update
        if self._first_update_at is None:
            self._first_update_at = now
        return True

    def is_ready(self, now: float) -> bool:
        """Everybody answered, or enough clients answered and we waited long enough."""
        if len(self.updates) == len(self.clients):
            return True
        return len(self.updates) >= self.quorum and now - self._first_update_at >= self.timeout

    def finish(self) -> dict:
        updates = list(self.updates.values())
        weights, bias = federated_average(updates)
        return make_model(self.model["round"] + 1, weights, bias, {u["client"]: u["samples"] for u in updates})


def run(stop) -> None:
    producer = SafeProducer()
    consumer = make_consumer("fl-aggregator", [LOCAL_MODELS])

    def publish(model: dict) -> Round:
        producer.send(GLOBAL_MODEL, model, key="global")
        producer.flush()
        log.info("Round %d published, clients: %s", model["round"], model["clients"])
        return Round(model, set(FL_REGIONS), settings.quorum, settings.round_timeout_seconds)

    # After a restart, continue from the last model instead of starting again from zero.
    saved = [m for m in read_last(GLOBAL_MODEL, 1) if m.get("version") == MODEL_VERSION]
    if saved:
        current = Round(saved[-1], set(FL_REGIONS), settings.quorum, settings.round_timeout_seconds)
        log.info("Continuing from round %d", saved[-1]["round"])
    else:
        current = publish(make_model(0, *new_model(), {}))

    try:
        while not stop.is_set():
            for message in poll_batch(consumer, timeout=0.5):
                update = from_json(message.value())
                if update:
                    current.add(update, time.monotonic())
            if current.is_ready(time.monotonic()):
                stop.wait(settings.round_seconds)
                current = publish(current.finish())
                # Commit only now: if we stop before this line, the updates are read again.
                consumer.commit(asynchronous=False)
    finally:
        consumer.close()


if __name__ == "__main__":
    setup_logging()
    run(stop_on_signal())
