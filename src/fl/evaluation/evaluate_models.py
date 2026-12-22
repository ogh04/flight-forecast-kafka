"""Honest evaluation: learn from the past, test on the future, compare with simple rules.

python -m src.fl.evaluation.evaluate_models

It replays the federated training on the stored windows of the live clients. In real life their files
are in different places. Reading them together is allowed only here, to compare the methods.
"""

import json
import logging
from datetime import UTC, datetime

import numpy as np

from src.common.areas import FL_REGIONS
from src.common.kafka_io import setup_logging
from src.config.settings import settings
from src.fl.model_utils import (
    ADAPT_PULL,
    ALONE_PULL,
    ROUND_PULL,
    Samples,
    error_percent,
    federated_average,
    make_samples,
    new_model,
    predict,
    train,
)
from src.fl.windows import Window, WindowStore

log = logging.getLogger("evaluation")

DAY = 86_400
ROUNDS = 30

MIN_TRAIN = 288
MIN_TEST = 144

Windows = dict[int, Window]


def split(samples: Samples, cut: int, gap: int) -> tuple[Samples, Samples]:
    """Train before the cut, test after it.

    The answer of a sample is the traffic one hour later, so the last hour before the cut is removed
    from the training. Otherwise the training would already see the test period.
    """
    return samples.where(samples.start + gap < cut), samples.where(samples.start >= cut)


def train_federated(
    clients: dict[str, Samples], rounds: int = ROUNDS, price: float = ROUND_PULL
) -> tuple[np.ndarray, float]:
    """The same steps as the live system, without Kafka."""
    weights, bias = new_model()
    for _ in range(rounds):
        updates = []
        for samples in clients.values():
            w, b = train(samples, weights, bias, price)
            updates.append({"weights": w, "bias": b, "samples": len(samples)})
        weights, bias = federated_average(updates)
    return weights, bias


def join(parts: list[Samples]) -> Samples:
    return Samples(*(np.concatenate([getattr(p, name) for p in parts]) for name in ("start", "X", "now", "later")))


def usual_change(samples: Samples) -> np.ndarray:
    """The best simple rule: in the next hour, the traffic changes as it usually does at this time."""
    return np.expm1(np.log1p(samples.now) + samples.X[:, 0])


def same_as_yesterday(samples: Samples, windows: Windows, horizon_seconds: int) -> np.ndarray:
    """The traffic 24 hours before the moment we predict. If it is unknown: the usual change."""
    past = [windows.get(int(start) + horizon_seconds - DAY) for start in samples.start]
    return np.array([w.traffic if w else other for w, other in zip(past, usual_change(samples), strict=True)])


def reason_to_refuse(past: Samples, future: Samples) -> str | None:
    if len(past) < MIN_TRAIN or len(future) < MIN_TEST:
        return f"not enough data: {len(past)} examples to learn, {len(future)} to test"
    return None


def compare(
    past: dict[str, Samples], future: dict[str, Samples], all_windows: dict[str, Windows], gap: int
) -> dict[str, dict[str, np.ndarray]]:
    """region -> method -> forecasts for the test period. Every model learns only from `past`."""
    if not past:
        return {}
    shared = train_federated(past)
    together = train(join(list(past.values())), *new_model(), ALONE_PULL)
    return {
        region: {
            "same_as_now": test.now,
            "same_as_yesterday": same_as_yesterday(test, all_windows[region], gap),
            "usual_change": usual_change(test),
            "alone": predict(test, *train(past[region], *new_model(), ALONE_PULL)),
            "shared": predict(test, *shared),
            "adapted": predict(test, *train(past[region], *shared, ADAPT_PULL)),
            "all_data_together": predict(test, *together),
        }
        for region, test in future.items()
    }


def evaluate(all_windows: dict[str, Windows], test_from: int | None = None) -> dict:
    """Error of each method in per cent, for each region. By default the last 30% of the time is the test."""
    seconds, horizon = settings.window_seconds, settings.horizon_windows
    gap = horizon * seconds
    samples = {region: make_samples(windows, seconds, horizon).known() for region, windows in all_windows.items()}
    if test_from is None:
        starts = np.sort(np.concatenate([s.start for s in samples.values()]))
        test_from = int(starts[int(len(starts) * 0.7)]) if len(starts) else 0

    regions, past, future = {}, {}, {}
    for region, all_samples in samples.items():
        before, after = split(all_samples, test_from, gap)
        reason = reason_to_refuse(before, after)
        if reason:
            regions[region] = {"status": "refused", "reason": reason}
        else:
            past[region], future[region] = before, after

    for region, forecasts in compare(past, future, all_windows, gap).items():
        test = future[region]
        regions[region] = {
            "status": "ok",
            "traffic": round(float(test.now.mean()), 1),
            "examples": [len(past[region]), len(test)],
            "error_percent": {name: round(error_percent(test.later, f), 2) for name, f in forecasts.items()},
        }

    return {
        "created_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "test_from": datetime.fromtimestamp(test_from, UTC).isoformat(),
        "horizon_seconds": gap,
        "regions": regions,
    }


def main() -> None:
    report = evaluate({region: WindowStore(settings.data_dir, region).windows for region in FL_REGIONS})
    settings.results_path.parent.mkdir(parents=True, exist_ok=True)
    settings.results_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    for region, result in report["regions"].items():
        log.info("%s: %s", region, result.get("error_percent") or f"no score, {result['reason']}")
    log.info("Saved in %s", settings.results_path)


if __name__ == "__main__":
    setup_logging()
    main()
