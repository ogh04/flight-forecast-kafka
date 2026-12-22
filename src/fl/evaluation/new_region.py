"""Does the shared model help a region that has just started to collect data?

For each test day, and for each region in turn, we pretend that this region started to record only a
few days before. The other regions trained the shared model without it. We compare on that day:
- alone: the region learns only from its own few days,
- adapted: the region starts from the model of the others and adapts it with its few days.

The other regions practise as beginners: they train with the same short memory as the new region.
"""

import numpy as np

from src.fl.evaluation.evaluate_models import (
    DAY,
    Windows,
    error_percent,
    train_federated,
    usual_change,
)
from src.fl.model_utils import ADAPT_PULL, ALONE_PULL, WEEK, make_samples, new_model, predict, train

DAYS_OF_DATA = (1, 2, 3, 5, 7, 14)
METHODS = ("same_as_now", "usual_change", "alone", "adapted")


def one_day(windows: Windows, day: int, days: int, shared: tuple, seconds: int, horizon: int) -> dict | None:
    """The forecasts of one region for one day, when it knows only the last `days` days."""
    gap = horizon * seconds
    known = {start: w for start, w in windows.items() if day - days * DAY <= start < day + DAY + gap}
    samples = make_samples(known, seconds, horizon, min(days, WEEK)).known()
    test = samples.where((samples.start >= day) & (samples.start < day + DAY))
    past = samples.where(samples.start + gap < day)
    if len(test) == 0:
        return None
    return {
        "real": test.later,
        "same_as_now": test.now,
        "usual_change": usual_change(test),
        "alone": predict(test, *train(past, *new_model(), ALONE_PULL)),
        "adapted": predict(test, *train(past, *shared, ADAPT_PULL)),
    }


def evaluate_new_regions(
    all_windows: dict[str, Windows], train_before: int, test_days: list[int], seconds: int, horizon: int
) -> dict[str, dict[str, list[float]]]:
    """region -> method -> error in per cent for each value of DAYS_OF_DATA."""
    result = {region: {method: [] for method in METHODS} for region in all_windows}
    for days in DAYS_OF_DATA:
        practice = {}
        for region, windows in all_windows.items():
            samples = make_samples(windows, seconds, horizon, min(days, WEEK)).known()
            practice[region] = samples.where(samples.start + horizon * seconds < train_before)
        for region, windows in all_windows.items():
            shared = train_federated({name: s for name, s in practice.items() if name != region})
            answers = [one_day(windows, day, days, shared, seconds, horizon) for day in test_days]
            answers = [answer for answer in answers if answer]
            real = np.concatenate([answer["real"] for answer in answers])
            for method in METHODS:
                guess = np.concatenate([answer[method] for answer in answers])
                result[region][method].append(round(error_percent(real, guess), 2))
    return result
