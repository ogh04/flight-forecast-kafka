import json
import sys
from datetime import datetime

import numpy as np
from kafka import KafkaConsumer, KafkaProducer


MODEL_TASK = "airspace_next_window_traffic_prediction"

SUPPORTED_TASKS = {
    "airspace_next_window_traffic_prediction",
    "air_traffic_density_prediction",
}


class FederatedModelAggregator:
    def __init__(self, expected_updates=3):
        self.expected_updates = int(expected_updates)

        self.consumer = KafkaConsumer(
            "fl.local.models",
            bootstrap_servers="localhost:9092",
            group_id="fl-traffic-aggregator-group",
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

        self.global_model_topic = "fl.global.model"
        self.buffer = []
        self.global_round = 0

    def aggregate_models(self):
        total_samples = sum(max(1, int(update.get("samples", 1))) for update in self.buffer)

        if total_samples == 0:
            return None

        weighted_weights = None
        weighted_bias = 0.0
        client_metrics = []

        for update in self.buffer:
            samples = max(1, int(update.get("samples", 1)))
            factor = samples / total_samples

            weights = np.array(update["weights"], dtype=float)
            bias = float(update["bias"])

            if weighted_weights is None:
                weighted_weights = weights * factor
            else:
                weighted_weights += weights * factor

            weighted_bias += bias * factor

            client_metrics.append({
                "client_id": update.get("client_id", "unknown"),
                "region": update.get("region", "unknown"),
                "samples": samples,
                "accuracy": update.get("accuracy"),
                "local_round": update.get("local_round")
            })

        self.global_round += 1

        return {
            "timestamp": datetime.now().isoformat(),
            "task": MODEL_TASK,
            "model_type": "logistic_regression",
            "prediction_type": "current_airspace_window_to_next_window_density",
            "global_round": self.global_round,
            "aggregation_method": "FedAvg",
            "participating_clients": len(self.buffer),
            "total_samples": int(total_samples),
            "weights": weighted_weights.tolist(),
            "bias": float(weighted_bias),
            "client_metrics": client_metrics,
            "label_definition": "1 = next window high traffic, 0 = next window low/normal traffic"
        }

    def send_global_model(self, global_model):
        self.producer.send(self.global_model_topic, value=global_model)
        self.producer.flush()

        print("\n" + "=" * 70)
        print("🌍 GLOBAL AIRSPACE NEXT-WINDOW MODEL UPDATED")
        print("=" * 70)
        print(f"Task: {global_model['task']}")
        print(f"Prediction type: {global_model['prediction_type']}")
        print(f"Global round: {global_model['global_round']}")
        print(f"Aggregation method: {global_model['aggregation_method']}")
        print(f"Participating clients: {global_model['participating_clients']}")
        print(f"Total samples: {global_model['total_samples']}")
        print(f"Sent to Kafka topic: {self.global_model_topic}")
        print("\nClient metrics:")

        for metric in global_model["client_metrics"]:
            print(
                f" - {metric['client_id']} | "
                f"Region: {metric['region']} | "
                f"Samples: {metric['samples']} | "
                f"Accuracy: {metric['accuracy']}"
            )

        print("=" * 70 + "\n")

    def run(self):
        print("=" * 70)
        print("🌍 Federated Model Aggregator started")
        print("=" * 70)
        print("Task: Airspace Next-Window Traffic Prediction")
        print("📡 Reading local model parameters from: fl.local.models")
        print("📤 Sending global model to: fl.global.model")
        print(f"Waiting for {self.expected_updates} local updates per global round")
        print("=" * 70 + "\n")

        try:
            for message in self.consumer:
                update = message.value

                if update.get("task") not in SUPPORTED_TASKS:
                    print(
                        f"⚠️ Ignored unsupported model task: "
                        f"{update.get('task', 'unknown')}"
                    )
                    continue

                self.buffer.append(update)

                print(
                    f"📥 Local model received from {update.get('client_id', 'unknown')} | "
                    f"Region: {update.get('region', 'unknown')} | "
                    f"Samples: {update.get('samples')} | "
                    f"Accuracy: {update.get('accuracy')}"
                )

                if len(self.buffer) >= self.expected_updates:
                    global_model = self.aggregate_models()

                    if global_model:
                        self.send_global_model(global_model)

                    self.buffer = []

        except KeyboardInterrupt:
            print("\n🛑 Federated aggregator stopped")

        finally:
            self.consumer.close()
            self.producer.close()


if __name__ == "__main__":
    expected_updates = int(sys.argv[1]) if len(sys.argv) > 1 else 3

    aggregator = FederatedModelAggregator(expected_updates=expected_updates)
    aggregator.run()