import numpy as np
import pytest
from synthetic import constant, daily_cycle

from scripts.november_choices import november
from scripts.run_study import TEST_FROM, interval
from src.common.areas import FL_REGIONS
from src.config.settings import settings
from src.fl.client.local_trainer import FederatedClient
from src.fl.evaluation.evaluate_models import evaluate, same_as_yesterday, split, train_federated
from src.fl.evaluation.new_region import one_day
from src.fl.evaluation.stronger_model import TOGETHER, forecast_with_trees
from src.fl.model_utils import FEATURES, MODEL_VERSION, error_percent, federated_average, make_samples, train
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
        {"weights": 5},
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


def new_client(folder, days: int, trained: bool = False) -> FederatedClient:
    store = WindowStore(folder, "europe")
    store.windows = daily_cycle("europe", days=days)
    client = FederatedClient("europe", store)
    client.model = new_round().model
    if trained:
        others = {r: make_samples(daily_cycle(r, days=9), 600, 6).known() for r in ("america", "africa_middle_east")}
        weights, bias = train_federated(others)
        client.model |= {"round": 7, "weights": weights.tolist(), "bias": bias}
    return client


def test_the_client_trains_once_per_global_model(tmp_path):
    client = new_client(tmp_path, days=2)
    first = client.make_update()
    assert first["samples"] >= settings.min_train_samples
    assert client.make_update() is None  # the same model is not trained twice
    assert new_round().add(first, now=0)
    client.model = None
    assert client.make_update() is None


def test_the_client_shares_no_flight_and_no_window(tmp_path):
    update = new_client(tmp_path, days=2).make_update()
    assert set(update) == {"version", "client", "base_model", "samples", "weights", "bias"}
    assert len(update["weights"]) == len(FEATURES)


def test_a_new_region_cannot_train_after_one_day_but_already_receives_a_forecast(tmp_path):
    client = new_client(tmp_path, days=1, trained=True)
    windows = client.store.windows
    windows |= {86_400 + s: Window(86_400 + s, windows[s].traffic, 6) for s in range(0, 3600, 600)}
    last = windows[max(windows)]
    assert client.make_update() is None  # too few examples
    forecast = client.predict(last)
    assert forecast["target_start"] == last.start + 3600
    tomorrow = windows[last.start + 3600 - 86_400].traffic  # the synthetic days look alike
    assert forecast["traffic_forecast"] == pytest.approx(tomorrow, rel=0.15)


def test_no_forecast_before_the_first_round(tmp_path):
    client = new_client(tmp_path, days=2)
    assert client.predict(client.store.windows[max(client.store.windows)]) is None


# --- Samples ------------------------------------------------------------------


def test_the_inputs_never_look_at_the_future():
    windows = daily_cycle("europe", days=9)
    now = 8 * 86_400
    changed = {s: Window(s, w.traffic * 3, 6) if s > now else w for s, w in windows.items()}
    first, second = make_samples(windows, 600, 6), make_samples(changed, 600, 6)
    known = first.start <= now
    assert known.sum() > 1000
    assert np.array_equal(first.X[known], second.X[known])
    assert not np.array_equal(first.X[~known], second.X[~known])  # the test itself can see a change


def test_a_gap_stays_unknown_and_is_not_zero():
    windows = daily_cycle("europe", days=3)
    complete = make_samples(windows, 600, 6)
    gap = 600 * 300
    del windows[gap]
    samples = make_samples(windows, 600, 6)
    assert gap not in samples.start
    assert gap + 1800 not in samples.start  # needed as "30 minutes ago"
    assert len(samples) == len(complete) - 2
    assert np.isnan(samples.later[samples.start == gap - 3600]).all()
    assert np.abs(samples.X).max() < 1  # a zero in the middle would give an enormous change


def test_a_short_memory_uses_only_the_last_days():
    windows = daily_cycle("europe", days=9)
    only_yesterday = make_samples(windows, 600, 6, memory=1)
    names = dict(zip(FEATURES, only_yesterday.X.T, strict=True))
    assert np.array_equal(names["usual_change"], names["change_yesterday"])
    assert np.array_equal(names["usual_change"], names["change_last_week"])


# --- Training -----------------------------------------------------------------


def test_the_price_decides_how_far_a_client_goes():
    samples = make_samples(daily_cycle("europe", days=9), 600, 6).known()
    received = np.full(len(FEATURES), 0.3)
    distance = [np.abs(train(samples, received, 0.0, pull)[0] - received).sum() for pull in (1, 100, 1e9)]
    assert distance[0] > distance[1] > distance[2]
    assert distance[2] == pytest.approx(0, abs=1e-4)


def test_no_example_changes_nothing():
    """A new region without any example uses the shared model as it is."""
    empty = make_samples({}, 600, 6)
    weights, bias = train(empty, np.arange(float(len(FEATURES))), 0.5, 100)
    assert (weights == np.arange(len(FEATURES))).all() and bias == 0.5


# --- Evaluation ---------------------------------------------------------------


def test_training_never_sees_the_test_period():
    samples = make_samples(daily_cycle("europe", days=5), 600, 6).known()
    cut = 3 * 86_400
    past, future = split(samples, cut, gap=3600)
    assert past.start.max() + 3600 < cut <= future.start.min()


def test_no_score_with_too_little_data():
    report = evaluate({region: daily_cycle(region, days=1) for region in FL_REGIONS})
    assert all("not enough data" in r["reason"] for r in report["regions"].values())
    assert evaluate({region: {} for region in FL_REGIONS})["regions"]["europe"]["status"] == "refused"


def test_no_score_when_only_the_training_is_too_short():
    windows = {region: daily_cycle(region, days=5) for region in FL_REGIONS}
    report = evaluate(windows, test_from=2 * 86_400)  # one day to learn, three days to test
    assert {r["status"] for r in report["regions"].values()} == {"refused"}


def test_the_model_learns_a_daily_cycle():
    """Synthetic traffic: this proves that the code can learn, not that real traffic is predictable."""
    report = evaluate({region: daily_cycle(region, days=14, noise=0.03) for region in FL_REGIONS})
    for result in report["regions"].values():
        error = result["error_percent"]
        assert error["adapted"] < error["usual_change"] < error["same_as_now"]
        assert abs(error["adapted"] - error["all_data_together"]) < 0.5


def test_a_constant_sky_has_no_error_to_correct():
    """The first version of the project gave a perfect score here. Now the simple rule is perfect too."""
    report = evaluate({region: constant(region, days=10) for region in FL_REGIONS})
    for result in report["regions"].values():
        assert result["error_percent"]["same_as_now"] == result["error_percent"]["adapted"] == 0


def test_the_rule_of_yesterday_looks_exactly_24_hours_before_the_target():
    windows = daily_cycle("europe", days=3)
    samples = make_samples(windows, 600, 6).known()
    expected = [windows[int(s) + 3600 - 86_400].traffic for s in samples.start]
    assert same_as_yesterday(samples, windows, 3600).tolist() == expected


def test_the_new_region_never_uses_its_older_days():
    windows = {region: daily_cycle(region, days=12) for region in FL_REGIONS}
    day = 10 * 86_400
    model = train_federated({r: make_samples(w, 600, 6).known() for r, w in windows.items() if r != "europe"})
    shared = {"adapted": model}
    changed = {s: w if s >= day - 2 * 86_400 else Window(s, 1.0, 6) for s, w in windows["europe"].items()}
    first, second = (one_day(w, day, 2, shared, 600, 6) for w in (windows["europe"], changed))
    assert all(np.array_equal(first[name], second[name]) for name in first)
    assert len(first["real"]) == 144


def test_the_interval_knows_when_a_difference_is_luck():
    rng = np.random.default_rng(1)
    real = np.full((3, 20), 1000.0)
    same = interval(rng.normal(50, 10, real.shape), rng.normal(50, 10, real.shape), real)
    better = interval(rng.normal(30, 5, real.shape), rng.normal(50, 5, real.shape), real)
    assert same[0] < 0 < same[1]
    assert better[1] < 0


def test_the_settings_are_chosen_without_december():
    windows = november()
    assert len(windows) == 18
    assert max(max(w) for w in windows.values()) < TEST_FROM


def test_the_stronger_model_learns_and_gives_the_same_answer_twice():
    samples = make_samples(daily_cycle("europe", days=14, noise=0.03), 600, 6).known()
    past, test = split(samples, 10 * 86_400, gap=3600)
    first, second = (forecast_with_trees(past, {"europe": test}, TOGETHER)["europe"] for _ in range(2))
    assert np.array_equal(first, second)
    assert error_percent(test.later, first) < error_percent(test.later, test.now) / 2
