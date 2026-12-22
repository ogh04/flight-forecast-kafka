"""The study of the web page: learn on November 2026, test on December 2026.

python -m scripts.run_study

All the choices (inputs, prices, rounds) were made on November. December was used once, at the end.
"""

import json
import logging
from datetime import UTC, datetime
from pathlib import Path

import numpy as np

from src.common.areas import NAMES, STUDY_REGIONS
from src.common.kafka_io import setup_logging
from src.config.settings import settings
from src.fl.evaluation.dataset import DATASET, REFUSED_DAYS, read_dataset
from src.fl.evaluation.evaluate_models import DAY, compare, split
from src.fl.evaluation.new_region import DAYS_OF_DATA, METHODS, evaluate_new_regions
from src.fl.model_utils import error_percent, make_samples

log = logging.getLogger("study")

OUTPUT = Path("web/data/results.json")
TEST_FROM = int(datetime(2026, 12, 1, tzinfo=UTC).timestamp())
REPLAY_DAY = int(datetime(2026, 12, 17, tzinfo=UTC).timestamp())
BROKEN_DAY = int(datetime(2026, 12, 18, tzinfo=UTC).timestamp())
RULES = ("same_as_now", "same_as_yesterday", "usual_change")
DRAWS = 5000


def interval(first: np.ndarray, second: np.ndarray, real: np.ndarray) -> list[float]:
    """Is the difference real or luck? 95% interval of (error of first - error of second), in points.

    Two moments of the same day look alike, so we draw whole days again and again, not single moments.
    Each table: one line per region, one column per day.
    """
    draw = np.random.default_rng(0).integers(0, real.shape[1], (DRAWS, real.shape[1]))
    total = real[:, draw].sum(axis=2)
    difference = 100 * (first[:, draw].sum(axis=2) - second[:, draw].sum(axis=2)) / total
    return [round(float(v), 2) for v in np.percentile(difference.mean(axis=0), [2.5, 97.5])]


def main() -> None:
    seconds, horizon = settings.window_seconds, settings.horizon_windows
    gap = horizon * seconds
    windows = read_dataset()
    samples = {region: make_samples(w, seconds, horizon).known() for region, w in windows.items()}
    past, future = {}, {}
    for region, all_samples in samples.items():
        past[region], future[region] = split(all_samples, TEST_FROM, gap)
    forecasts = compare(past, future, windows, gap)

    methods = list(forecasts["morocco"])
    rows, days = [], np.unique(future["morocco"].start // DAY)
    by_day = {name: np.zeros((len(windows), len(days))) for name in ("real", *methods)}
    for i, region in enumerate(windows):
        test = future[region]
        errors = {m: round(error_percent(test.later, forecasts[region][m]), 2) for m in methods}
        row = {"id": region, "name": NAMES[region], "traffic": round(float(test.now.mean()), 1), **errors}
        rows.append(row | {"best_rule": min(errors[rule] for rule in RULES)})
        for j, day in enumerate(days):
            today = test.start // DAY == day
            by_day["real"][i, j] = test.later[today].sum()
            for m in methods:
                by_day[m][i, j] = np.abs(test.later - forecasts[region][m])[today].sum()

    log.info("New regions: %d days of test, this takes about a minute", len(days))
    learners = evaluate_new_regions(windows, TEST_FROM, [int(d) * DAY for d in days], seconds, horizon)
    small = sorted(windows, key=lambda region: np.mean(past[region].now))[: len(windows) // 2]
    groups = {"average": list(windows), "small": small}
    new_region = {region: {"name": NAMES[region], **errors} for region, errors in learners.items()}
    for group, members in groups.items():
        name = "Average of the 18 regions" if group == "average" else "Average of the 9 smallest regions"
        new_region[group] = {
            "name": name,
            **{m: np.mean([learners[r][m] for r in members], axis=0).round(2).tolist() for m in METHODS},
        }

    replay = []
    for region, box in STUDY_REGIONS.items():
        target = {int(s) + gap: f for s, f in zip(future[region].start, forecasts[region]["adapted"], strict=True)}
        day = range(REPLAY_DAY, REPLAY_DAY + DAY, seconds)
        replay.append(
            {
                "id": region,
                "name": NAMES[region],
                "box": list(box),
                "actual": [windows[region][s].traffic for s in day],
                "forecast": [round(float(target[s]), 1) if s in target else None for s in day],
            }
        )

    world = read_dataset(DATASET, ("world",))["world"]
    broken = read_dataset(REFUSED_DAYS, ("world",))["world"]
    result = {
        "test": {
            "train_days": len(np.unique(past["morocco"].start // DAY)),
            "days": len(days),
            "refused_days": sorted({datetime.fromtimestamp(s, UTC).date().isoformat() for s in broken}),
            "forecasts": int(sum(len(test) for test in future.values())),
            "mean": {m: round(float(np.mean([row[m] for row in rows])), 2) for m in methods},
            "regions_where_adapted_wins": sum(row["adapted"] < row["best_rule"] for row in rows),
            "adapted_minus_usual_change": interval(by_day["adapted"], by_day["usual_change"], by_day["real"]),
            "adapted_minus_alone": interval(by_day["adapted"], by_day["alone"], by_day["real"]),
            "shared_minus_alone": interval(by_day["shared"], by_day["alone"], by_day["real"]),
            "regions": sorted(rows, key=lambda row: -row["traffic"]),
        },
        "new_region": {"days": list(DAYS_OF_DATA), "regions": new_region},
        "replay": {"date": datetime.fromtimestamp(REPLAY_DAY, UTC).date().isoformat(), "regions": replay},
        "broken_day": {
            "normal": [world[BROKEN_DAY - DAY + i * seconds].traffic for i in range(DAY // seconds)],
            "broken": [broken[BROKEN_DAY + i * seconds].traffic for i in range(DAY // seconds)],
        },
    }
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(json.dumps(result, separators=(",", ":")), encoding="utf-8")
    log.info("Average error: %s", result["test"]["mean"])
    log.info("Saved in %s", OUTPUT)


if __name__ == "__main__":
    setup_logging()
    main()
