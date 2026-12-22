"""Honest evaluation: train on the past, test on the future, compare with simple rules.

python -m src.fl.evaluation.evaluate_models                                                    (live data)
python -m src.fl.evaluation.evaluate_models datasets/adsb_lol results/evaluation_history.json  (past days)

It replays the federated training on the stored windows. The training period, the "busy" limit
and the scaling never use the test period. In real life the three files would be in three
different places. Reading them together is allowed only here, to compare the methods.
"""

import json
import logging
import sys
from datetime import UTC, datetime
from pathlib import Path

import numpy as np

from src.common.areas import FL_REGIONS
from src.common.kafka_io import setup_logging
from src.config.settings import settings
from src.fl.model_utils import (
    Preparation,
    balanced_accuracy,
    federated_average,
    make_samples,
    new_model,
    predict_proba,
    train,
)
from src.fl.windows import WindowStore

log = logging.getLogger("evaluation")

TRAIN_SHARE = 0.7
ROUNDS = 30
MIN_TRAIN = 100
MIN_TEST = 50
MIN_PER_CLASS = 10  # with only one class in the test, 100% means nothing


def split(samples: list, cut: int, gap: int) -> tuple[list, list]:
    """Train before the cut, test after it.

    The label of a sample is the traffic one hour later, so the last hour before the cut is
    removed from the training. Otherwise the training would already see the test period.
    """
    return [s for s in samples if s.start + gap < cut], [s for s in samples if s.start >= cut]


def train_federated(clients: dict[str, tuple[np.ndarray, np.ndarray]], rounds: int = ROUNDS):
    """The same steps as the live system, without Kafka."""
    weights, bias = new_model()
    for _ in range(rounds):
        updates = []
        for X, y in clients.values():
            w, b = train(X, y, weights, bias)
            updates.append({"weights": w, "bias": b, "samples": len(y)})
        weights, bias = federated_average(updates)
    return weights, bias


def same_hour_yesterday(samples: list, windows: dict, target_after: int, busy_limit: float) -> np.ndarray:
    """A strong simple rule: the traffic we predict = the traffic 24 hours before that moment.

    If yesterday is missing we take the day before, up to one week, and then the traffic of now.
    """

    def guess(sample) -> float:
        for days in range(1, 8):
            window = windows.get(sample.start + target_after - days * 86_400)
            if window:
                return window.traffic
        return sample.traffic_now

    return np.array([guess(s) for s in samples]) > busy_limit


def reason_to_refuse(train_samples: list, test_samples: list, y_test: np.ndarray | None) -> str | None:
    if len(train_samples) < MIN_TRAIN or len(test_samples) < MIN_TEST:
        return f"not enough data: {len(train_samples)} training and {len(test_samples)} test windows"
    if y_test is not None and min(y_test.sum(), len(y_test) - y_test.sum()) < MIN_PER_CLASS:
        return "the test period is almost always busy or almost never busy"
    return None


def evaluate(all_windows: dict[str, dict]) -> dict:
    """all_windows: region -> {start: Window}."""
    seconds, horizon = settings.window_seconds, settings.horizon_windows
    results: dict[str, dict] = {}
    prepared: dict[str, tuple] = {}

    samples = {
        region: [s for s in make_samples(windows, region, seconds, horizon) if s.traffic_later is not None]
        for region, windows in all_windows.items()
    }
    starts = sorted(s.start for region in samples.values() for s in region)
    cut = starts[int(len(starts) * TRAIN_SHARE)] if starts else 0  # the same date for every region

    for region, region_samples in samples.items():
        past, future = split(region_samples, cut, horizon * seconds)
        reason = reason_to_refuse(past, future, None)
        if reason is None:
            preparation = Preparation.fit(past)
            y_test = preparation.y(future)
            reason = reason_to_refuse(past, future, y_test)
        if reason:
            results[region] = {"status": "refused", "reason": reason}
            continue
        prepared[region] = (preparation, past, future, y_test)

    if prepared:
        data = {r: (p.X(past), p.y(past)) for r, (p, past, _, _) in prepared.items()}
        federated = train_federated(data)
        everything = np.vstack([X for X, _ in data.values()]), np.concatenate([y for _, y in data.values()])
        central = train(*everything, *new_model(), epochs=ROUNDS * 20)

    for region, (preparation, past, future, y_test) in prepared.items():
        X_test = preparation.X(future)
        alone = train(*data[region], *new_model(), epochs=ROUNDS * 20)
        usual = float(np.mean(preparation.y(past)) >= 0.5)
        answers = {
            "federated": predict_proba(X_test, *federated) >= 0.5,
            "region_alone": predict_proba(X_test, *alone) >= 0.5,
            "centralized": predict_proba(X_test, *central) >= 0.5,
            "rule_same_as_now": np.array([s.traffic_now > preparation.busy_limit for s in future]),
            "rule_same_hour_yesterday": same_hour_yesterday(
                future, all_windows[region], horizon * seconds, preparation.busy_limit
            ),
            "rule_always_the_same": np.full(len(y_test), usual),
        }
        results[region] = {
            "status": "ok",
            "train_windows": len(past),
            "test_windows": len(future),
            "test_busy_share": round(float(y_test.mean()), 3),
            "busy_limit": round(preparation.busy_limit, 1),
            "balanced_accuracy": {
                name: round(balanced_accuracy(y_test, answer.astype(float)), 3) for name, answer in answers.items()
            },
        }

    return {
        "created_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "window_seconds": seconds,
        "horizon_seconds": horizon * seconds,
        "regions": results,
    }


def main(data: Path, output: Path) -> None:
    report = evaluate({region: WindowStore(data, region).windows for region in FL_REGIONS})
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2), encoding="utf-8")
    for region, result in report["regions"].items():
        log.info("%s: %s", region, result.get("balanced_accuracy") or f"no score, {result['reason']}")
    log.info("Saved in %s", output)


if __name__ == "__main__":
    setup_logging()
    if len(sys.argv) == 3:
        main(Path(sys.argv[1]), Path(sys.argv[2]))
    else:
        main(settings.data_dir, settings.results_path)
