import json
import sys
import time
from datetime import datetime

import numpy as np
from kafka import KafkaConsumer, KafkaProducer

from src.fl.model_utils import (
    FEATURE_SIZE,
    build_window_summary,
    summary_to_features,
    create_traffic_label,
    traffic_threshold_for_region,
    train_logistic_regression
)


MODEL_TASK = "airspace_next_window_traffic_prediction"


class FederatedTrafficClient:
    def __init__(self, client_id, region="global", window_seconds=20, batch_samples=4):
        self.client_id = client_id
        self.region = region
        self.window_seconds = int(window_seconds)
        self.batch_samples = int(batch_samples)

        self.data_consumer = KafkaConsumer(
            "flights.filtered",
            bootstrap_servers="localhost:9092",
            group_id=f"fl-traffic-client-{client_id}",
            auto_offset_reset="latest",
            enable_auto_commit=True,
            api_version=(2, 8, 0),
            value_deserializer=lambda x: json.loads(x.decode("utf-8"))
        )

        self.global_model_consumer = KafkaConsumer(
            "fl.global.model",
            bootstrap_servers="localhost:9092",
            group_id=f"fl-global-model-reader-{client_id}",
            auto_offset_reset="latest",
            enable_auto_commit=True,
            api_version=(2, 8, 0),
            value_deserializer=lambda x: json.loads(x.decode("utf-8"))
        )

        self.producer = KafkaProducer(
            bootstrap_servers="localhost:9092",
            api_version=(2, 8, 0),
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )

        self.local_model_topic = "fl.local.models"

        self.weights = np.zeros(FEATURE_SIZE, dtype=float)
        self.bias = 0.0

        self.current_window_events = []
        self.window_start_time = time.time()

        # Next-window learning:
        # X = previous window traffic statistics
        # y = current window traffic label
        # Therefore, the model learns: window_t -> window_t+1
        self.previous_window_features = None

        self.X_buffer = []
        self.y_buffer = []

        self.local_round = 0
        self.completed_windows = 0

    def belongs_to_region(self, flight):
        """
        Federated client selection by geographic region.

        We use latitude/longitude as the main indicator of where the aircraft is currently located.
        origin_country is kept only as a fallback because OpenSky origin_country means aircraft registration country,
        not necessarily the current airspace.
        """

        latitude = float(flight.get("latitude", 0) or 0)
        longitude = float(flight.get("longitude", 0) or 0)
        country = str(flight.get("origin_country", "")).lower()

        europe_countries = {
            "france", "germany", "spain", "italy", "united kingdom",
            "romania", "netherlands", "belgium", "switzerland",
            "portugal", "austria", "poland", "ireland", "luxembourg"
        }

        america_countries = {
            "united states", "canada", "mexico", "brazil", "argentina"
        }

        africa_middle_east_countries = {
            "morocco", "egypt", "qatar", "united arab emirates",
            "uae", "saudi arabia", "algeria", "tunisia",
            "jordan", "kuwait"
        }

        if self.region == "europe":
            return (35 <= latitude <= 72 and -25 <= longitude <= 45) or country in europe_countries

        if self.region == "america":
            return (-60 <= latitude <= 75 and -170 <= longitude <= -30) or country in america_countries

        if self.region == "africa_middle_east":
            return (-35 <= latitude <= 40 and -20 <= longitude <= 65) or country in africa_middle_east_countries

        return True

    def update_from_global_model(self):
        """
        Read the latest global model if available.
        This allows the local client to continue training from the latest federated global model.
        """

        try:
            messages = self.global_model_consumer.poll(timeout_ms=100)

            latest_model = None

            for _, records in messages.items():
                for record in records:
                    model = record.value

                    if model.get("task") in {
                        "airspace_next_window_traffic_prediction",
                        "air_traffic_density_prediction"
                    }:
                        latest_model = model

            if latest_model:
                self.weights = np.array(latest_model["weights"], dtype=float)
                self.bias = float(latest_model["bias"])

                print(
                    f"🌍 {self.client_id} updated from global model "
                    f"round {latest_model.get('global_round')}"
                )

        except Exception:
            pass

    def finalize_current_window(self):
        """
        Build one local traffic window.

        Training logic:
        - previous_window_features = features of window_t
        - label = traffic label of current window_t+1

        So the training sample becomes:
        X = window_t features
        y = window_t+1 traffic label

        This is the core of Airspace Next-Window Traffic Prediction.
        """

        summary = build_window_summary(self.current_window_events)
        features = summary_to_features(summary)
        label = create_traffic_label(summary, self.region)

        self.completed_windows += 1

        print("\n" + "-" * 70)
        print(f"🪟 Window completed by {self.client_id}")
        print("-" * 70)
        print("Task: Airspace Next-Window Traffic Prediction")
        print(f"Region: {self.region}")
        print(f"Window number: {self.completed_windows}")
        print(f"Events in current/target window: {summary['event_count']}")
        print(f"Unique aircraft: {summary['unique_aircraft']}")
        print(f"Avg speed: {summary['avg_speed']:.2f} km/h")
        print(f"Avg altitude: {summary['avg_altitude']:.2f} m")
        print(f"Traffic threshold: {traffic_threshold_for_region(self.region)}")
        print(f"Target label: {label} ({'HIGH' if label == 1 else 'LOW/NORMAL'})")
        print("-" * 70 + "\n")

        if self.previous_window_features is not None:
            self.X_buffer.append(self.previous_window_features)
            self.y_buffer.append(label)

            print(
                f"📚 Next-window training sample created: "
                f"{len(self.y_buffer)}/{self.batch_samples}"
            )

        self.previous_window_features = features
        self.current_window_events = []
        self.window_start_time = time.time()

        if len(self.y_buffer) >= self.batch_samples:
            self.train_and_send_update()

    def train_and_send_update(self):
        self.update_from_global_model()

        X = np.array(self.X_buffer, dtype=float)
        y = np.array(self.y_buffer, dtype=float)

        self.weights, self.bias, accuracy = train_logistic_regression(
            X=X,
            y=y,
            weights=self.weights,
            bias=self.bias,
            epochs=60,
            learning_rate=0.15
        )

        self.local_round += 1

        update = {
            "timestamp": datetime.now().isoformat(),
            "task": MODEL_TASK,
            "model_type": "logistic_regression",
            "prediction_type": "current_airspace_window_to_next_window_density",
            "client_id": self.client_id,
            "region": self.region,
            "local_round": self.local_round,
            "window_seconds": self.window_seconds,
            "samples": len(self.y_buffer),
            "weights": self.weights.tolist(),
            "bias": float(self.bias),
            "accuracy": round(float(accuracy), 4),
            "feature_definition": [
                "event_count_scaled",
                "unique_aircraft_scaled",
                "avg_speed_scaled",
                "avg_altitude_scaled",
                "max_speed_scaled",
                "max_altitude_scaled",
                "on_ground_ratio",
                "high_speed_ratio"
            ],
            "label_definition": "1 = next window high traffic, 0 = next window low/normal traffic"
        }

        self.producer.send(self.local_model_topic, value=update)
        self.producer.flush()

        print("\n" + "=" * 70)
        print(f"🤖 LOCAL NEXT-WINDOW MODEL UPDATE SENT BY {self.client_id}")
        print("=" * 70)
        print("Task: airspace next-window traffic prediction")
        print(f"Region: {self.region}")
        print(f"Local round: {self.local_round}")
        print(f"Training samples: {len(self.y_buffer)}")
        print(f"Local accuracy: {accuracy:.4f}")
        print(f"Sent to Kafka topic: {self.local_model_topic}")
        print("=" * 70 + "\n")

        self.X_buffer = []
        self.y_buffer = []

    def run(self):
        print("=" * 70)
        print(f"🤖 Federated Traffic Client started: {self.client_id}")
        print("=" * 70)
        print(f"Region: {self.region}")
        print("Task: Airspace Next-Window Traffic Prediction")
        print(f"Window size: {self.window_seconds} seconds")
        print(f"Training batch samples: {self.batch_samples}")
        print("📡 Reading clean flight data from: flights.filtered")
        print("📤 Sending local model parameters to: fl.local.models")
        print("=" * 70 + "\n")

        try:
            for message in self.data_consumer:
                flight = message.value

                now = time.time()

                if now - self.window_start_time >= self.window_seconds:
                    self.finalize_current_window()

                if self.belongs_to_region(flight):
                    self.current_window_events.append(flight)

        except KeyboardInterrupt:
            print(f"\n🛑 Federated client stopped: {self.client_id}")

            if self.current_window_events or self.previous_window_features is not None:
                self.finalize_current_window()

        finally:
            self.data_consumer.close()
            self.global_model_consumer.close()
            self.producer.close()


if __name__ == "__main__":
    client_id = sys.argv[1] if len(sys.argv) > 1 else "client_1"
    region = sys.argv[2] if len(sys.argv) > 2 else "global"
    window_seconds = int(sys.argv[3]) if len(sys.argv) > 3 else 20
    batch_samples = int(sys.argv[4]) if len(sys.argv) > 4 else 4

    client = FederatedTrafficClient(
        client_id=client_id,
        region=region,
        window_seconds=window_seconds,
        batch_samples=batch_samples
    )

    client.run()