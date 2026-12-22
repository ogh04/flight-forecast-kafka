import json
from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer


class FlightFilterConsumer:
    def __init__(self):
        self.consumer = KafkaConsumer(
            "flights.raw",
            bootstrap_servers="localhost:9092",
            group_id="flight-filter-group",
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

        self.output_topic = "flights.filtered"
        self.processed_count = 0
        self.valid_count = 0
        self.invalid_count = 0

    def is_valid_flight(self, flight):
        latitude = flight.get("latitude")
        longitude = flight.get("longitude")
        altitude = flight.get("altitude")
        velocity = flight.get("velocity")

        if latitude is None or longitude is None:
            return False, "Missing coordinates"

        if not (-90 <= float(latitude) <= 90):
            return False, "Invalid latitude"

        if not (-180 <= float(longitude) <= 180):
            return False, "Invalid longitude"

        if altitude is None:
            return False, "Missing altitude"

        if velocity is None:
            return False, "Missing velocity"

        if float(velocity) < 0:
            return False, "Negative velocity"

        return True, "Valid flight"

    def clean_flight(self, flight):
        return {
            "flight_id": flight.get("flight_id"),
            "processed_at": datetime.now().isoformat(),
            "timestamp": flight.get("timestamp"),

            "icao24": flight.get("icao24", "Unknown"),
            "callsign": flight.get("callsign") or "Unknown",
            "origin_country": flight.get("origin_country", "Unknown"),

            "longitude": round(float(flight.get("longitude")), 6),
            "latitude": round(float(flight.get("latitude")), 6),
            "altitude": round(float(flight.get("altitude", 0) or 0), 2),
            "velocity": round(float(flight.get("velocity", 0) or 0), 2),
            "heading": round(float(flight.get("heading", 0) or 0), 2),
            "vertical_rate": round(float(flight.get("vertical_rate", 0) or 0), 2),

            "on_ground": bool(flight.get("on_ground", False)),
            "data_source": flight.get("data_source", "unknown"),
            "data_quality": "clean"
        }

    def run(self):
        print("=" * 70)
        print("🧹 Flight Filter Consumer started")
        print("📡 Reading from Kafka topic: flights.raw")
        print("📤 Sending clean data to Kafka topic: flights.filtered")
        print("=" * 70 + "\n")

        try:
            for message in self.consumer:
                flight = message.value
                self.processed_count += 1

                is_valid, reason = self.is_valid_flight(flight)

                if is_valid:
                    clean_flight = self.clean_flight(flight)
                    self.producer.send(self.output_topic, value=clean_flight)
                    self.producer.flush()
                    self.valid_count += 1

                    print(
                        f"✅ Clean flight sent: "
                        f"{clean_flight['callsign']} | "
                        f"{clean_flight['origin_country']} | "
                        f"Alt: {clean_flight['altitude']}m | "
                        f"Speed: {clean_flight['velocity']}km/h | "
                        f"Source: {clean_flight['data_source']}"
                    )

                else:
                    self.invalid_count += 1
                    print(f"❌ Invalid flight skipped: {reason}")

                if self.processed_count % 20 == 0:
                    print("\n" + "-" * 70)
                    print("🧹 FILTERING STATS")
                    print(f"Processed: {self.processed_count}")
                    print(f"Valid: {self.valid_count}")
                    print(f"Invalid: {self.invalid_count}")
                    print("-" * 70 + "\n")

        except KeyboardInterrupt:
            print("\n🛑 Filter consumer stopped")
            print(f"Processed: {self.processed_count}")
            print(f"Valid: {self.valid_count}")
            print(f"Invalid: {self.invalid_count}")

        finally:
            self.consumer.close()
            self.producer.close()


if __name__ == "__main__":
    consumer = FlightFilterConsumer()
    consumer.run()