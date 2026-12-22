"""Does the shared model help a region that has just started to collect data?

For each test day, and for each region in turn, we pretend that this region started to record only a
few days before. The other regions trained the shared model without it. We compare on that day:
- alone: the region learns only from its own few days,
- with help: the region starts from the model of the others and adapts it with its few days.

There are two kinds of help:
- adapted: the other regions practise as beginners. They train with the same short memory as the new region.
- adapted_live: like the live system, which has only one shared model, trained with the memory of 7 days.
"""

import numpy as np

from src.fl.evaluation.evaluate_models import (
    DAY,
    Windows,
    train_federated,
    usual_change,
)
from src.fl.model_utils import ADAPT_PULL, ALONE_PULL, WEEK, make_samples, new_model, predict, train

DAYS_OF_DATA = (1, 2, 3, 5, 7, 14)
METHODS = ("same_as_now", "usual_change", "alone", "adapted", "adapted_live")
PRICES = (ALONE_PULL, ADAPT_PULL)


def one_day(
    windows: Windows, day: int, days: int, shared: dict[str, tuple], seconds: int, horizon: int, prices: tuple = PRICES
) -> dict | None:
    """The forecasts of one region for one day, when it knows only the last `days` days.

    With one day of data there is no example to learn from yet: "alone" can only repeat the present number.
    `shared`: name of the method -> shared model that the region receives.
    """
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
        "alone": predict(test, *train(past, *new_model(), prices[0])),
        **{name: predict(test, *train(past, *model, prices[1])) for name, model in shared.items()},
    }


def practice(all_windows: dict[str, Windows], memory: int, before: int, seconds: int, horizon: int) -> dict:
    """The examples of each region, made with this memory."""
    result = {}
    for region, windows in all_windows.items():
        samples = make_samples(windows, seconds, horizon, memory).known()
        result[region] = samples.where(samples.start + horizon * seconds < before)
    return result


def evaluate_new_regions(
    all_windows: dict[str, Windows],
    train_before: int,
    test_days: list[int],
    seconds: int,
    horizon: int,
    days_of_data: tuple = DAYS_OF_DATA,
    prices: tuple = PRICES,
) -> dict[int, dict[str, np.ndarray]]:
    """days of data -> method -> table of errors in aircraft: one line per region, one column per test day.

    The table "real" is the real traffic. A day that cannot be predicted has zero everywhere.
    """
    usual = practice(all_windows, WEEK, train_before, seconds, horizon)
    result = {}
    for days in days_of_data:
        beginner = practice(all_windows, min(days, WEEK), train_before, seconds, horizon)
        tables = {name: np.zeros((len(all_windows), len(test_days))) for name in ("real", *METHODS)}
        for i, (region, windows) in enumerate(all_windows.items()):
            shared = {
                method: train_federated({name: s for name, s in examples.items() if name != region})
                for method, examples in (("adapted", beginner), ("adapted_live", usual))
            }
            for j, day in enumerate(test_days):
                answer = one_day(windows, day, days, shared, seconds, horizon, prices)
                if answer:
                    tables["real"][i, j] = answer["real"].sum()
                    for method in METHODS:
                        tables[method][i, j] = np.abs(answer["real"] - answer[method]).sum()
        result[days] = tables
    return result


def percent(tables: dict[str, np.ndarray], method: str) -> np.ndarray:
    """The error of each region over all the test days."""
    return 100 * tables[method].sum(axis=1) / tables["real"].sum(axis=1)
