import json
from kafka import KafkaConsumer

from src.db.neo4j_handler import Neo4jHandler


class Neo4jFlightConsumer:
    def __init__(self):
        self.consumer = KafkaConsumer(
            "flights.filtered",
            bootstrap_servers="localhost:9092",
            group_id="neo4j-storage-group",
            auto_offset_reset="latest",
            enable_auto_commit=True,
            api_version=(2, 8, 0),
            value_deserializer=lambda x: json.loads(x.decode("utf-8"))
        )

        self.neo4j = Neo4jHandler(
            uri="bolt://localhost:7687",
            username="neo4j",
            password="password123"
        )

        self.saved_count = 0

    def run(self):
        print("=" * 70)
        print("🗄️ Neo4j Storage Consumer started")
        print("📡 Reading from Kafka topic: flights.filtered")
        print("💾 Saving clean flight data into Neo4j")
        print("🧭 Required for airspace prediction: latitude + longitude")
        print("=" * 70 + "\n")

        self.neo4j.create_constraints()
        print("✅ Neo4j constraints checked/created\n")

        try:
            for message in self.consumer:
                flight = message.value

                self.neo4j.save_flight_event(flight)
                self.saved_count += 1

                print(
                    f"✅ Saved to Neo4j: "
                    f"{flight.get('callsign', 'Unknown')} | "
                    f"{flight.get('origin_country', 'Unknown')} | "
                    f"Lat: {flight.get('latitude')} | "
                    f"Lon: {flight.get('longitude')} | "
                    f"Alt: {flight.get('altitude')}m | "
                    f"Speed: {flight.get('velocity')}km/h | "
                    f"Source: {flight.get('data_source', 'unknown')}"
                )

                if self.saved_count % 20 == 0:
                    print("\n" + "-" * 70)
                    print(f"📊 Total flight events saved in Neo4j: {self.saved_count}")
                    print("-" * 70 + "\n")

        except KeyboardInterrupt:
            print("\n🛑 Neo4j consumer stopped")
            print(f"Total saved events: {self.saved_count}")

        finally:
            self.consumer.close()
            self.neo4j.close()


if __name__ == "__main__":
    consumer = Neo4jFlightConsumer()
    consumer.run()