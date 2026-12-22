import json
from kafka import KafkaConsumer, KafkaProducer
from collections import defaultdict
from datetime import datetime


class FlightAnalyticsConsumer:
    def __init__(self):
        # Consumer reads raw flight events
        self.consumer = KafkaConsumer(
            "flights.raw",
            bootstrap_servers="localhost:9092",
            group_id="flight-analytics-group",
            auto_offset_reset="latest",
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode("utf-8"))
        )

        # Producer sends analytics results to another Kafka topic
        self.producer = KafkaProducer(
            bootstrap_servers="localhost:9092",
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )

        self.analytics_topic = "flights.analytics"

        self.total_flights = 0
        self.total_altitude = 0.0
        self.total_speed = 0.0
        self.on_ground_count = 0

        self.country_count = defaultdict(int)
        self.callsign_count = defaultdict(int)

        self.max_altitude = {
            "callsign": "Unknown",
            "altitude": 0,
            "country": "Unknown"
        }

        self.max_speed = {
            "callsign": "Unknown",
            "velocity": 0,
            "country": "Unknown"
        }

    def process_flight(self, flight):
        callsign = flight.get("callsign", "Unknown")
        country = flight.get("origin_country", "Unknown")
        altitude = float(flight.get("altitude", 0) or 0)
        velocity = float(flight.get("velocity", 0) or 0)
        on_ground = bool(flight.get("on_ground", False))

        self.total_flights += 1
        self.total_altitude += altitude
        self.total_speed += velocity

        self.country_count[country] += 1
        self.callsign_count[callsign] += 1

        if on_ground:
            self.on_ground_count += 1

        if altitude > self.max_altitude["altitude"]:
            self.max_altitude = {
                "callsign": callsign,
                "altitude": altitude,
                "country": country
            }

        if velocity > self.max_speed["velocity"]:
            self.max_speed = {
                "callsign": callsign,
                "velocity": velocity,
                "country": country
            }

    def build_analytics_result(self):
        avg_altitude = self.total_altitude / self.total_flights
        avg_speed = self.total_speed / self.total_flights

        top_country = max(self.country_count, key=self.country_count.get)
        top_callsign = max(self.callsign_count, key=self.callsign_count.get)

        return {
            "timestamp": datetime.now().isoformat(),
            "total_flight_events": self.total_flights,
            "average_altitude_m": round(avg_altitude, 2),
            "average_speed_kmh": round(avg_speed, 2),
            "on_ground_count": self.on_ground_count,
            "top_country": {
                "country": top_country,
                "count": self.country_count[top_country]
            },
            "top_callsign": {
                "callsign": top_callsign,
                "count": self.callsign_count[top_callsign]
            },
            "fastest_flight": self.max_speed,
            "highest_altitude_flight": self.max_altitude
        }

    def print_dashboard(self, analytics):
        print("\n" + "=" * 70)
        print("📊 REAL-TIME FLIGHT ANALYTICS")
        print("=" * 70)
        print(f"🕐 Time: {analytics['timestamp']}")
        print(f"✈️ Total flight events: {analytics['total_flight_events']}")
        print(f"🌍 Top country: {analytics['top_country']['country']} ({analytics['top_country']['count']} events)")
        print(f"📡 Top callsign: {analytics['top_callsign']['callsign']} ({analytics['top_callsign']['count']} events)")
        print(f"⬆️ Average altitude: {analytics['average_altitude_m']} m")
        print(f"⚡ Average speed: {analytics['average_speed_kmh']} km/h")
        print(f"🛬 On ground count: {analytics['on_ground_count']}")

        print("\n🚀 Fastest flight:")
        print(
            f"   {analytics['fastest_flight']['callsign']} | "
            f"{analytics['fastest_flight']['velocity']:.2f} km/h | "
            f"{analytics['fastest_flight']['country']}"
        )

        print("\n🏔️ Highest altitude flight:")
        print(
            f"   {analytics['highest_altitude_flight']['callsign']} | "
            f"{analytics['highest_altitude_flight']['altitude']:.2f} m | "
            f"{analytics['highest_altitude_flight']['country']}"
        )

        print("=" * 70 + "\n")

    def send_analytics_to_kafka(self, analytics):
        self.producer.send(self.analytics_topic, value=analytics)
        self.producer.flush()
        print(f"✅ Analytics sent to Kafka topic: {self.analytics_topic}")

    def run(self):
        print("=" * 70)
        print("📊 Flight Analytics Consumer started")
        print("📡 Reading from Kafka topic: flights.raw")
        print("📤 Sending analytics to Kafka topic: flights.analytics")
        print("=" * 70 + "\n")

        try:
            for message in self.consumer:
                flight = message.value
                self.process_flight(flight)

                if self.total_flights % 20 == 0:
                    analytics = self.build_analytics_result()
                    self.print_dashboard(analytics)
                    self.send_analytics_to_kafka(analytics)

        except KeyboardInterrupt:
            print("\n🛑 Analytics consumer stopped")
            if self.total_flights > 0:
                analytics = self.build_analytics_result()
                self.print_dashboard(analytics)
                self.send_analytics_to_kafka(analytics)

        finally:
            self.consumer.close()
            self.producer.close()


if __name__ == "__main__":
    consumer = FlightAnalyticsConsumer()
    consumer.run()