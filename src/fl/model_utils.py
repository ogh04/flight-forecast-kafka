"""The model: features, label, logistic regression and federated averaging. No Kafka here."""

from dataclasses import dataclass

import numpy as np

from src.common.areas import LOCAL_HOUR_OFFSET
from src.fl.windows import Window

MODEL_VERSION = "traffic-v2"  # updates from another version are refused
FEATURES = ["traffic", "trend", "on_ground_share", "hour_sin", "hour_cos"]
TREND_WINDOWS = 3  # compare with the traffic 30 minutes ago


@dataclass(frozen=True)
class Sample:
    """What we know at time t, and what the traffic really was one hour later."""

    start: int
    features: np.ndarray
    traffic_now: float
    traffic_later: float | None  # None when the future is not known yet


def make_sample(windows: dict[int, Window], start: int, region: str, seconds: int, horizon: int) -> Sample | None:
    """None if a window we need is missing. A gap is skipped, never replaced by zero."""
    now = windows.get(start)
    before = windows.get(start - TREND_WINDOWS * seconds)
    if now is None or before is None:
        return None
    target = start + horizon * seconds
    later = windows.get(target)
    # Local time of the hour we predict: the morning peak has the same meaning in each region.
    angle = 2 * np.pi * ((target / 3600 + LOCAL_HOUR_OFFSET[region]) % 24) / 24
    features = np.array([now.traffic, now.traffic - before.traffic, now.on_ground_share, np.sin(angle), np.cos(angle)])
    return Sample(start, features, now.traffic, later.traffic if later else None)


def make_samples(windows: dict[int, Window], region: str, seconds: int, horizon: int) -> list[Sample]:
    samples = (make_sample(windows, start, region, seconds, horizon) for start in sorted(windows))
    return [sample for sample in samples if sample is not None]


@dataclass(frozen=True)
class Preparation:
    """What a client learns from its own past: its normal values and its "busy" limit.

    It is computed from TRAINING data only. Using the test period here would be cheating.
    """

    mean: np.ndarray
    std: np.ndarray
    busy_limit: float

    @classmethod
    def fit(cls, samples: list[Sample]) -> "Preparation":
        X = np.array([s.features for s in samples])
        mean, std = X.mean(axis=0), X.std(axis=0)
        std[std < 1e-9] = 1.0  # a constant feature must not be divided by zero
        # Busy = more traffic than usual FOR THIS REGION. Each region has its own limit.
        return cls(mean, std, float(np.median([s.traffic_now for s in samples])))

    def X(self, samples: list[Sample]) -> np.ndarray:
        return (np.array([s.features for s in samples]) - self.mean) / self.std

    def y(self, samples: list[Sample]) -> np.ndarray:
        return np.array([s.traffic_later > self.busy_limit for s in samples], dtype=float)


def new_model() -> tuple[np.ndarray, float]:
    return np.zeros(len(FEATURES)), 0.0


def predict_proba(X: np.ndarray, weights: np.ndarray, bias: float) -> np.ndarray:
    return 1 / (1 + np.exp(-np.clip(X @ weights + bias, -500, 500)))


def train(X, y, weights, bias, epochs: int = 20, learning_rate: float = 0.5) -> tuple[np.ndarray, float]:
    """Logistic regression with gradient descent, starting from the weights we received."""
    weights = np.array(weights, dtype=float)
    for _ in range(epochs):
        error = predict_proba(X, weights, bias) - y
        weights -= learning_rate * (X.T @ error) / len(y)
        bias -= learning_rate * float(error.mean())
    return weights, bias


def federated_average(updates: list[dict]) -> tuple[np.ndarray, float]:
    """FedAvg: the average of the models. A client with more samples counts more."""
    samples = np.array([u["samples"] for u in updates], dtype=float)
    share = samples / samples.sum()
    weights = share @ np.array([u["weights"] for u in updates], dtype=float)
    return weights, float(share @ np.array([u["bias"] for u in updates], dtype=float))


def balanced_accuracy(y: np.ndarray, predicted: np.ndarray) -> float:
    """Average of "busy found" and "normal found". Always giving the same answer scores 0.5."""
    return float(np.mean([np.mean(predicted[y == value] == value) for value in (0, 1)]))
