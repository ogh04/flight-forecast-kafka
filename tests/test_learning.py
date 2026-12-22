import numpy as np
import pytest
from synthetic import constant, daily_cycle

from src.common.areas import FL_REGIONS
from src.config.settings import settings
from src.fl.client.local_trainer import FederatedClient
from src.fl.evaluation.evaluate_models import evaluate, same_hour_yesterday, split
from src.fl.model_utils import (
    FEATURES,
    MODEL_VERSION,
    Preparation,
    Sample,
    balanced_accuracy,
    federated_average,
    make_samples,
)
from src.fl.server.model_aggregator import Round, make_model
from src.fl.windows import Window, WindowStore


def update(client="europe", base="0-a", samples=100, weights=None, **changes):
    values = {
        "version": MODEL_VERSION,
        "client": client,
        "base_model": base,
        "samples": samples,
        "weights": weights or [1.0] * len(FEATURES),
        "bias": 0.0,
    }
    return values | changes


def new_round(quorum=2, timeout=60):
    model = make_model(0, np.zeros(len(FEATURES)), 0.0, {}) | {"model_id": "0-a"}
    return Round(model, set(FL_REGIONS), quorum, timeout)


# --- Federated averaging and rounds -----------------------------------------


def test_a_client_with_more_samples_counts_more():
    weights, bias = federated_average(
        [{"weights": [0.0], "bias": 0.0, "samples": 100}, {"weights": [4.0], "bias": 8.0, "samples": 300}]
    )
    assert (weights[0], bias) == (3.0, 6.0)


def test_one_client_cannot_answer_for_three():
    """In the old version, three updates of the same client completed a round."""
    current = new_round()
    assert current.add(update(), now=0)
    assert not current.add(update(), now=1)
    assert not current.add(update(), now=2)
    assert not current.is_ready(now=3)


@pytest.mark.parametrize(
    "bad",
    [
        {"base": "old"},
        {"client": "asia"},
        {"version": "v1"},
        {"samples": 0},
        {"weights": [1.0]},
        {"bias": float("nan")},
        {"bias": None},
    ],
)
def test_bad_updates_are_refused(bad):
    assert not new_round().add(update(**bad), now=0)


def test_a_round_ends_with_everybody_or_with_a_quorum_after_the_timeout():
    current = new_round(quorum=2, timeout=60)
    current.add(update("europe"), now=0)
    assert not current.is_ready(now=1000)  # one client is never enough
    current.add(update("america"), now=10)
    assert not current.is_ready(now=30)
    assert current.is_ready(now=60)  # the third client is silent, we continue
    assert current.finish()["round"] == 1
    current.add(update("africa_middle_east"), now=40)
    assert current.is_ready(now=41)


# --- Client -------------------------------------------------------------------


def test_the_client_trains_once_per_global_model(tmp_path):
    store = WindowStore(tmp_path, "europe")
    store.windows = daily_cycle("europe", days=2)
    client = FederatedClient("europe", store)
    assert client.make_update() is None  # no global model yet
    client.model = new_round().model
    first = client.make_update()
    assert first["samples"] >= settings.min_train_samples
    assert client.make_update() is None  # the same model is not trained twice
    assert new_round().add(first, now=0)


def test_the_client_shares_no_flight_and_no_window(tmp_path):
    store = WindowStore(tmp_path, "europe")
    store.windows = daily_cycle("europe", days=2)
    client = FederatedClient("europe", store)
    client.model = new_round().model
    assert set(client.make_update()) == {"version", "client", "base_model", "samples", "weights", "bias"}


def test_the_client_waits_when_it_has_too_little_data(tmp_path):
    store = WindowStore(tmp_path, "europe")
    store.windows = dict(list(daily_cycle("europe", days=1).items())[:30])
    client = FederatedClient("europe", store)
    client.model = new_round().model
    assert client.make_update() is None


# --- Samples and evaluation -----------------------------------------------------


def test_a_gap_is_skipped_not_filled_with_zero():
    windows = daily_cycle("europe", days=1)
    complete = len(make_samples(windows, "europe", 600, 6))
    del windows[600 * 50]
    samples = make_samples(windows, "europe", 600, 6)
    assert len(samples) == complete - 2  # as "now" and as "30 minutes ago"
    assert next(s for s in samples if s.start == 600 * 44).traffic_later is None


def test_training_never_sees_the_test_period():
    samples = make_samples(daily_cycle("europe", days=5), "europe", 600, 6)
    cut = 3 * 86_400
    past, future = split(samples, cut, gap=3600)
    assert max(s.start for s in past) + 3600 < cut <= min(s.start for s in future)

    changed = {t: w for t, w in daily_cycle("europe", days=5).items() if t < cut}
    past_only, _ = split(make_samples(changed, "europe", 600, 6), cut, gap=3600)
    assert Preparation.fit(past).busy_limit == Preparation.fit(past_only).busy_limit


def test_always_the_same_answer_scores_one_half():
    y = np.array([1.0] * 95 + [0.0] * 5)
    assert balanced_accuracy(y, np.ones(100)) == 0.5  # normal accuracy would say 95%


def test_no_score_for_a_sky_that_never_changes():
    """The old evaluation gave 1.0000 here."""
    report = evaluate({region: constant(region, days=10) for region in FL_REGIONS})
    assert {r["status"] for r in report["regions"].values()} == {"refused"}


def test_no_score_with_too_little_data():
    report = evaluate({region: daily_cycle(region, days=1) for region in FL_REGIONS})
    assert all("not enough data" in r["reason"] for r in report["regions"].values())
    assert evaluate({region: {} for region in FL_REGIONS})["regions"]["europe"]["status"] == "refused"


def test_the_model_learns_a_daily_cycle():
    """Synthetic traffic: this proves that the code can learn, not that real traffic is predictable."""
    report = evaluate({region: daily_cycle(region, days=10) for region in FL_REGIONS})
    for result in report["regions"].values():
        scores = result["balanced_accuracy"]
        assert scores["federated"] > scores["rule_same_as_now"] > scores["rule_always_the_same"] == 0.5
        assert abs(scores["federated"] - scores["centralized"]) < 0.05


def test_the_rule_of_yesterday_looks_exactly_24_hours_before_the_target():
    hour, day = 3600, 86_400
    windows = {start: Window(start, traffic, 0.0, 5) for start, traffic in [(hour, 90), (day, 10), (day + hour, 95)]}
    sample = Sample(day, np.zeros(len(FEATURES)), traffic_now=10, traffic_later=None)
    assert same_hour_yesterday([sample], windows, hour, busy_limit=50).tolist() == [True]  # 90, not 10
    del windows[hour]
    assert same_hour_yesterday([sample], windows, hour, busy_limit=50).tolist() == [False]  # unknown: same as now
