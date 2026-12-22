import argparse
import json
import time
from datetime import datetime
from pathlib import Path

import numpy as np
from kafka import KafkaConsumer
from neo4j import GraphDatabase

from src.fl.model_utils import (
    train_logistic_regression,
    build_window_summary,
    summary_to_features,
    create_traffic_label,
    evaluate_accuracy,
    SUPPORTED_MODEL_TASKS
)


NEO4J_URI = "bolt://localhost:7687"
NEO4J_USERNAME = "neo4j"
NEO4J_PASSWORD = "password123"


AIRSPACE_ZONES = {
    "france": {
        "lat_min": 41.0,
        "lat_max": 51.5,
        "lon_min": -5.5,
        "lon_max": 9.5
    },
    "morocco": {
        "lat_min": 27.0,
        "lat_max": 36.5,
        "lon_min": -13.5,
        "lon_max": -1.0
    },
    "spain": {
        "lat_min": 35.0,
        "lat_max": 44.5,
        "lon_min": -10.0,
        "lon_max": 4.5
    },
    "germany": {
        "lat_min": 47.0,
        "lat_max": 55.5,
        "lon_min": 5.5,
        "lon_max": 15.5
    },
    "united_kingdom": {
        "lat_min": 49.0,
        "lat_max": 61.0,
        "lon_min": -8.5,
        "lon_max": 2.0
    },
    "europe": {
        "lat_min": 35.0,
        "lat_max": 72.0,
        "lon_min": -25.0,
        "lon_max": 45.0
    },
    "north_america": {
        "lat_min": 25.0,
        "lat_max": 60.0,
        "lon_min": -130.0,
        "lon_max": -50.0
    },
    "america": {
        "lat_min": -60.0,
        "lat_max": 75.0,
        "lon_min": -170.0,
        "lon_max": -30.0
    },
    "africa_middle_east": {
        "lat_min": -35.0,
        "lat_max": 40.0,
        "lon_min": -20.0,
        "lon_max": 65.0
    }
}


def is_inside_airspace(event, zone):
    latitude = float(event.get("latitude", 0) or 0)
    longitude = float(event.get("longitude", 0) or 0)

    return (
        zone["lat_min"] <= latitude <= zone["lat_max"]
        and zone["lon_min"] <= longitude <= zone["lon_max"]
    )


def belongs_to_region(flight, region):
    """
    Evaluation filtering.

    Important:
    We use latitude/longitude to evaluate traffic by current airspace.
    We do NOT use origin_country as the main criterion because origin_country
    is the aircraft registration country, not the current airspace.
    """

    if region == "global":
        return True

    zone = AIRSPACE_ZONES.get(region)

    if zone is None:
        return True

    return is_inside_airspace(flight, zone)


def parse_datetime(value):
    if not value:
        return None

    try:
        return datetime.fromisoformat(str(value))
    except Exception:
        return None


def fetch_events_from_neo4j(limit=5000):
    driver = GraphDatabase.driver(
        NEO4J_URI,
        auth=(NEO4J_USERNAME, NEO4J_PASSWORD)
    )

    query = """
    MATCH (e:FlightEvent)
    RETURN
        e.flight_id AS flight_id,
        e.timestamp AS timestamp,
        e.processed_at AS processed_at,
        e.icao24 AS icao24,
        e.callsign AS callsign,
        e.origin_country AS origin_country,
        e.latitude AS latitude,
        e.longitude AS longitude,
        e.altitude AS altitude,
        e.velocity AS velocity,
        e.heading AS heading,
        e.vertical_rate AS vertical_rate,
        e.on_ground AS on_ground,
        e.data_source AS data_source,
        e.data_quality AS data_quality
    ORDER BY e.processed_at ASC
    LIMIT $limit
    """

    events = []

    with driver.session() as session:
        result = session.run(query, limit=limit)

        for record in result:
            item = dict(record)
            item["_dt"] = (
                parse_datetime(item.get("processed_at"))
                or parse_datetime(item.get("timestamp"))
            )

            if item["_dt"] is not None:
                events.append(item)

    driver.close()
    return events


def build_dataset(events, region="global", window_seconds=30):
    """
    Build dataset for next-window prediction.

    Logic:
    - Build ordered traffic windows.
    - For each window:
        features = current window features
        label = current window traffic density
    - Dataset sample:
        X = previous window features
        y = current window label

    Therefore, the model is evaluated as:
        window_t -> window_t+1
    """

    regional_events = [
        event for event in events
        if belongs_to_region(event, region)
    ]

    regional_events = sorted(regional_events, key=lambda x: x["_dt"])

    if len(regional_events) < 5:
        return np.array([]), np.array([])

    windows = []
    current_window = []
    window_start = regional_events[0]["_dt"]

    for event in regional_events:
        delta = (event["_dt"] - window_start).total_seconds()

        if delta <= window_seconds:
            current_window.append(event)
        else:
            windows.append(current_window)
            current_window = [event]
            window_start = event["_dt"]

    if current_window:
        windows.append(current_window)

    X = []
    y = []

    previous_features = None

    for window_events in windows:
        summary = build_window_summary(window_events)
        features = summary_to_features(summary)
        label = create_traffic_label(summary, region)

        if previous_features is not None:
            X.append(previous_features)
            y.append(label)

        previous_features = features

    return np.array(X, dtype=float), np.array(y, dtype=float)


def load_latest_global_model():
    consumer = KafkaConsumer(
        "fl.global.model",
        bootstrap_servers="localhost:9092",
        group_id=f"evaluation-reader-{int(time.time())}",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        api_version=(2, 8, 0),
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        consumer_timeout_ms=3000
    )

    latest_model = None

    for message in consumer:
        model = message.value

        if model.get("task") in SUPPORTED_MODEL_TASKS:
            latest_model = model

    consumer.close()
    return latest_model


def train_test_split_time_ordered(X, y, train_ratio=0.7):
    if len(y) < 4:
        return None

    split_index = int(len(y) * train_ratio)

    if split_index <= 0 or split_index >= len(y):
        return None

    X_train = X[:split_index]
    y_train = y[:split_index]
    X_test = X[split_index:]
    y_test = y[split_index:]

    return X_train, y_train, X_test, y_test


def evaluate_region(region, events, global_model, window_seconds):
    X, y = build_dataset(
        events=events,
        region=region,
        window_seconds=window_seconds
    )

    result = {
        "region": region,
        "samples": int(len(y)),
        "federated_global_accuracy": None,
        "centralized_baseline_accuracy": None,
        "comment": ""
    }

    if len(y) < 4:
        result["comment"] = "Not enough next-window traffic samples for reliable evaluation."
        return result

    split = train_test_split_time_ordered(X, y)

    if split is None:
        result["comment"] = "Not enough train/test data after time-ordered split."
        return result

    X_train, y_train, X_test, y_test = split

    # Evaluate latest federated global model
    if global_model is not None:
        global_weights = np.array(global_model["weights"], dtype=float)
        global_bias = float(global_model["bias"])

        fed_accuracy = evaluate_accuracy(
            X_test,
            y_test,
            global_weights,
            global_bias
        )

        result["federated_global_accuracy"] = round(float(fed_accuracy), 4)

    # Train centralized baseline on the same region/airspace dataset
    centralized_weights, centralized_bias, _ = train_logistic_regression(
        X=X_train,
        y=y_train,
        weights=None,
        bias=0.0,
        epochs=80,
        learning_rate=0.15
    )

    centralized_accuracy = evaluate_accuracy(
        X_test,
        y_test,
        centralized_weights,
        centralized_bias
    )

    result["centralized_baseline_accuracy"] = round(float(centralized_accuracy), 4)
    result["comment"] = "Next-window evaluation completed."

    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--window-seconds", type=int, default=30)
    parser.add_argument("--limit", type=int, default=5000)
    args = parser.parse_args()

    print("=" * 70)
    print("📊 Federated Learning Model Evaluation")
    print("Task: Airspace Next-Window Traffic Prediction")
    print("=" * 70)

    print("📥 Loading latest global model from Kafka topic: fl.global.model")
    global_model = load_latest_global_model()

    if global_model:
        print(f"✅ Global model loaded: round {global_model.get('global_round')}")
        print(f"Task: {global_model.get('task')}")
        print(f"Aggregation: {global_model.get('aggregation_method')}")
        print(f"Total samples used in last global round: {global_model.get('total_samples')}")
    else:
        print("⚠️ No global model found yet. Run FL aggregator and clients first.")

    print("\n📥 Loading stored flight events from Neo4j")
    events = fetch_events_from_neo4j(limit=args.limit)
    print(f"✅ Loaded {len(events)} events from Neo4j")

    regions = [
        "global",
        "europe",
        "america",
        "africa_middle_east",
        "france",
        "morocco",
        "spain",
        "germany",
        "united_kingdom"
    ]

    evaluation_results = {
        "timestamp": datetime.now().isoformat(),
        "task": "airspace_next_window_traffic_prediction",
        "prediction_type": "current_airspace_window_to_next_window_density",
        "window_seconds": args.window_seconds,
        "total_events_loaded": len(events),
        "global_model_round": global_model.get("global_round") if global_model else None,
        "results": []
    }

    print("\n" + "=" * 70)
    print("📈 Evaluation Results")
    print("=" * 70)

    for region in regions:
        region_result = evaluate_region(
            region=region,
            events=events,
            global_model=global_model,
            window_seconds=args.window_seconds
        )

        evaluation_results["results"].append(region_result)

        print(f"\nRegion/Airspace: {region}")
        print(f"Samples: {region_result['samples']}")
        print(f"Federated global accuracy: {region_result['federated_global_accuracy']}")
        print(f"Centralized baseline accuracy: {region_result['centralized_baseline_accuracy']}")
        print(f"Comment: {region_result['comment']}")

    Path("results").mkdir(exist_ok=True)

    output_path = Path("results/fl_evaluation_results.json")
    output_path.write_text(
        json.dumps(evaluation_results, indent=4),
        encoding="utf-8"
    )

    print("\n" + "=" * 70)
    print(f"✅ Evaluation saved to: {output_path}")
    print("=" * 70)


if __name__ == "__main__":
    main()