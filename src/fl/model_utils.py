import numpy as np


FEATURE_SIZE = 8

SUPPORTED_MODEL_TASKS = {
    "airspace_next_window_traffic_prediction",
    "air_traffic_density_prediction",
}


def safe_float(value, default=0.0):
    try:
        if value is None:
            return default
        return float(value)
    except Exception:
        return default


def sigmoid(z):
    z = np.clip(z, -500, 500)
    return 1 / (1 + np.exp(-z))


def predict_proba(X, weights, bias):
    X = np.array(X, dtype=float)
    weights = np.array(weights, dtype=float)
    return sigmoid(np.dot(X, weights) + float(bias))


def predict(X, weights, bias, threshold=0.5):
    probabilities = predict_proba(X, weights, bias)
    return (probabilities >= threshold).astype(int)


def evaluate_accuracy(X, y, weights, bias):
    if len(y) == 0:
        return 0.0

    preds = predict(X, weights, bias)
    return float(np.mean(preds == np.array(y, dtype=int)))


def train_logistic_regression(
    X,
    y,
    weights=None,
    bias=0.0,
    epochs=60,
    learning_rate=0.15
):
    """
    Binary logistic regression trained locally by each federated client.

    Target:
    0 = next window low / normal traffic
    1 = next window high traffic
    """

    X = np.array(X, dtype=float)
    y = np.array(y, dtype=float)

    if X.ndim == 1:
        X = X.reshape(1, -1)

    if len(y) == 0:
        if weights is None:
            weights = np.zeros(FEATURE_SIZE, dtype=float)

        return np.array(weights, dtype=float), float(bias), 0.0

    if weights is None:
        weights = np.zeros(FEATURE_SIZE, dtype=float)

    weights = np.array(weights, dtype=float)
    bias = float(bias)

    n_samples = X.shape[0]

    for _ in range(int(epochs)):
        probabilities = predict_proba(X, weights, bias)
        error = probabilities - y

        dw = np.dot(X.T, error) / n_samples
        db = np.mean(error)

        weights -= learning_rate * dw
        bias -= learning_rate * db

    accuracy = evaluate_accuracy(X, y, weights, bias)

    return weights, bias, accuracy


def build_window_summary(events):
    """
    Convert a list of flight events inside one time window into traffic statistics.

    This summary is used for:
    - local federated training
    - centralized evaluation
    - dashboard airspace prediction
    """

    if not events:
        return {
            "event_count": 0,
            "unique_aircraft": 0,
            "avg_speed": 0.0,
            "avg_altitude": 0.0,
            "max_speed": 0.0,
            "max_altitude": 0.0,
            "on_ground_ratio": 0.0,
            "high_speed_ratio": 0.0,
        }

    speeds = np.array(
        [safe_float(e.get("velocity", 0)) for e in events],
        dtype=float
    )

    altitudes = np.array(
        [safe_float(e.get("altitude", 0)) for e in events],
        dtype=float
    )

    aircraft_ids = set()

    for event in events:
        aircraft_id = (
            event.get("icao24")
            or event.get("callsign")
            or event.get("flight_id")
            or "Unknown"
        )
        aircraft_ids.add(str(aircraft_id))

    on_ground_values = np.array(
        [1.0 if bool(e.get("on_ground", False)) else 0.0 for e in events],
        dtype=float
    )

    # Same threshold used in dashboard prediction
    high_speed_values = np.array(
        [1.0 if safe_float(e.get("velocity", 0)) >= 800 else 0.0 for e in events],
        dtype=float
    )

    event_count = len(events)

    return {
        "event_count": int(event_count),
        "unique_aircraft": int(len(aircraft_ids)),
        "avg_speed": float(np.mean(speeds)) if event_count else 0.0,
        "avg_altitude": float(np.mean(altitudes)) if event_count else 0.0,
        "max_speed": float(np.max(speeds)) if event_count else 0.0,
        "max_altitude": float(np.max(altitudes)) if event_count else 0.0,
        "on_ground_ratio": float(np.mean(on_ground_values)) if event_count else 0.0,
        "high_speed_ratio": float(np.mean(high_speed_values)) if event_count else 0.0,
    }


def summary_to_features(summary):
    """
    Convert traffic-window statistics into scaled ML features.

    IMPORTANT:
    This scaling must match the dashboard prediction scaling.
    """

    return np.array([
        safe_float(summary.get("event_count")) / 100.0,
        safe_float(summary.get("unique_aircraft")) / 100.0,
        safe_float(summary.get("avg_speed")) / 1000.0,
        safe_float(summary.get("avg_altitude")) / 15000.0,
        safe_float(summary.get("max_speed")) / 1200.0,
        safe_float(summary.get("max_altitude")) / 15000.0,
        safe_float(summary.get("on_ground_ratio")),
        safe_float(summary.get("high_speed_ratio")),
    ], dtype=float)


def traffic_threshold_for_region(region="global"):
    """
    Threshold used to define high traffic.

    For the new task:
    current airspace window features -> next window traffic label

    These thresholds are simple and explainable for an academic demo.
    """

    region = str(region).lower()

    thresholds = {
        "global": 30,

        # Federated clients
        "europe": 20,
        "america": 18,
        "north_america": 18,
        "africa_middle_east": 12,

        # Dashboard airspaces
        "france": 12,
        "morocco": 6,
        "spain": 10,
        "germany": 12,
        "united_kingdom": 12,
    }

    return thresholds.get(region, 15)


def create_traffic_label(summary, region="global"):
    """
    Create label for next-window traffic density prediction.

    0 = next window low / normal traffic
    1 = next window high traffic

    The label is applied to the target window.
    In local_trainer.py:
    X = previous window features
    y = current window label

    So the model learns:
    window_t -> window_t+1
    """

    event_count = safe_float(summary.get("event_count"))
    unique_aircraft = safe_float(summary.get("unique_aircraft"))
    high_speed_ratio = safe_float(summary.get("high_speed_ratio"))

    threshold = traffic_threshold_for_region(region)

    if event_count >= threshold:
        return 1

    if unique_aircraft >= threshold * 0.80:
        return 1

    if high_speed_ratio >= 0.35 and event_count >= max(5, threshold * 0.50):
        return 1

    return 0