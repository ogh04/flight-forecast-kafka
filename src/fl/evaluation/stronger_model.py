"""A stronger model, to know what our small model loses. Used only in the study.

Gradient boosting builds many small decision trees, one after the other. It is one of the best methods for
this kind of table. But trees have no weights to average, so this model needs the data of all the regions
in one place. That is exactly what the federation wants to avoid.
"""

from dataclasses import dataclass

import numpy as np
from sklearn.ensemble import HistGradientBoostingRegressor

from src.fl.model_utils import Samples


@dataclass(frozen=True)
class Trees:
    trees: int
    speed: float  # how much each tree corrects the previous ones
    examples: int  # the minimum in one leaf


# Chosen on November 2026 only: python -m scripts.november_choices
# The best score, and with a tie the smaller number of trees.
TOGETHER = Trees(150, 0.03, 30)
ALONE = Trees(75, 0.05, 60)


def forecast_with_trees(past: Samples, tests: dict[str, Samples], choice: Trees) -> dict[str, np.ndarray]:
    """Learn from `past`, then forecast each test. Same inputs and same answer as our model."""
    model = HistGradientBoostingRegressor(
        max_iter=choice.trees,
        learning_rate=choice.speed,
        min_samples_leaf=choice.examples,
        early_stopping=False,  # it would hide a part of the examples, and need its own luck
        random_state=0,
    ).fit(past.X, past.y)
    return {
        region: np.maximum(np.expm1(np.log1p(test.now) + model.predict(test.X)), 0) for region, test in tests.items()
    }
