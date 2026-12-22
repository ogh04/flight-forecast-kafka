"""How the settings were chosen: learn on 1-18 November, compare on 22-30 November. December is never read.

python -m scripts.november_choices

Three questions: the three prices for a region with a lot of data, the same prices for a region that
starts, and the settings of the stronger model.
"""

import logging
from datetime import UTC, datetime
from itertools import product

import numpy as np

from src.common.kafka_io import setup_logging
from src.config.settings import settings
from src.fl.evaluation.dataset import read_dataset
from src.fl.evaluation.evaluate_models import DAY, join, split, train_federated
from src.fl.evaluation.new_region import evaluate_new_regions, percent
from src.fl.evaluation.stronger_model import Trees, forecast_with_trees
from src.fl.model_utils import ALONE_PULL, Samples, error_percent, make_samples, new_model, predict, train

log = logging.getLogger("november")

LEARN_BEFORE = int(datetime(2026, 11, 19, tzinfo=UTC).timestamp())
TEST_FROM = int(datetime(2026, 11, 22, tzinfo=UTC).timestamp())
END = int(datetime(2026, 12, 1, tzinfo=UTC).timestamp())
PRICES = (1.0, 10.0, 30.0, 100.0, 300.0)
FEW_DAYS = (1, 2, 3)


def november() -> dict[str, dict]:
    return {
        region: {start: w for start, w in windows.items() if start < END} for region, windows in read_dataset().items()
    }


def average_error(tests: dict[str, Samples], forecasts: dict[str, np.ndarray]) -> float:
    return float(np.mean([error_percent(tests[region].later, f) for region, f in forecasts.items()]))


def main() -> None:
    seconds, horizon = settings.window_seconds, settings.horizon_windows
    windows = november()
    past, tests = {}, {}
    for region, w in windows.items():
        samples = make_samples(w, seconds, horizon).known()
        past[region] = split(samples, LEARN_BEFORE, horizon * seconds)[0]
        tests[region] = samples.where(samples.start >= TEST_FROM)

    log.info("1. A region with 18 days of data")
    for price in PRICES:
        alone = {r: predict(t, *train(past[r], *new_model(), price)) for r, t in tests.items()}
        log.info("   alone, price %3.0f: %.2f%%", price, average_error(tests, alone))
    for round_price in PRICES:
        shared = train_federated(past, price=round_price)
        error = average_error(tests, {r: predict(t, *shared) for r, t in tests.items()})
        log.info("   round price %3.0f, shared: %.2f%%", round_price, error)
        for price in PRICES:
            adapted = {r: predict(t, *train(past[r], *shared, price)) for r, t in tests.items()}
            log.info("      adapted, price %3.0f: %.2f%%", price, average_error(tests, adapted))

    log.info("2. A region that starts, with 1, 2 and 3 days of data")
    days = sorted({int(s) // DAY * DAY for s in tests["morocco"].start})
    for price in PRICES:
        learners = evaluate_new_regions(windows, LEARN_BEFORE, days, seconds, horizon, FEW_DAYS, (price, price))
        for method in ("alone", "adapted"):
            errors = [percent(learners[d], method).mean() for d in FEW_DAYS]
            log.info("   %-7s price %3.0f: %s", method, price, "  ".join(f"{e:.2f}%" for e in errors))

    log.info("3. The stronger model")
    everything = join(list(past.values()))
    ours = train(everything, *new_model(), ALONE_PULL)
    error = average_error(tests, {r: predict(t, *ours) for r, t in tests.items()})
    log.info("   our small model, all data together: %.2f%%", error)
    for choice in (Trees(*values) for values in product((40, 75, 150, 300), (0.03, 0.05, 0.1), (30, 60, 100))):
        together = average_error(tests, forecast_with_trees(everything, tests, choice))
        alone = {r: forecast_with_trees(past[r], {r: t}, choice)[r] for r, t in tests.items()}
        log.info("   %s: all data together %.2f%%, alone %.2f%%", choice, together, average_error(tests, alone))


if __name__ == "__main__":
    setup_logging()
    main()
