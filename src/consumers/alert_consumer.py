import json
from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer


class FlightAlertConsumer:
    def __init__(self):
        self.consumer = KafkaConsumer(
            "flights.raw",
            bootstrap_servers="localhost:9092",
            group_id="flight-alert-group",
            auto_offset_reset="latest",
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode("utf-8"))
        )

        self.producer = KafkaProducer(
            bootstrap_servers="localhost:9092",
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )

        self.alert_topic = "flights.alerts"
        self.alert_count = 0

    def detect_alerts(self, flight):
        alerts = []

        callsign = flight.get("callsign", "Unknown")
        country = flight.get("origin_country", "Unknown")
        altitude = float(flight.get("altitude", 0) or 0)
        velocity = float(flight.get("velocity", 0) or 0)
        latitude = flight.get("latitude")
        longitude = flight.get("longitude")
        on_ground = bool(flight.get("on_ground", False))

        if latitude is None or longitude is None:
            alerts.append({
                "type": "MISSING_POSITION",
                "severity": "HIGH",
                "message": "Flight has missing latitude or longitude"
            })

        if velocity > 1000:
            alerts.append({
                "type": "HIGH_SPEED",
                "severity": "MEDIUM",
                "message": f"Flight speed is very high: {velocity:.2f} km/h"
            })

        if altitude > 13000:
            alerts.append({
                "type": "HIGH_ALTITUDE",
                "severity": "MEDIUM",
                "message": f"Flight altitude is very high: {altitude:.2f} m"
            })

        if altitude < 500 and velocity > 100 and not on_ground:
            alerts.append({
                "type": "LOW_ALTITUDE_AIRBORNE",
                "severity": "HIGH",
                "message": f"Flight is airborne at low altitude: {altitude:.2f} m"
            })

        final_alerts = []

        for alert in alerts:
            final_alerts.append({
                "alert_id": f"ALERT-{datetime.now().timestamp()}",
                "timestamp": datetime.now().isoformat(),
                "flight_id": flight.get("flight_id"),
                "icao24": flight.get("icao24"),
                "callsign": callsign,
                "origin_country": country,
                "latitude": latitude,
                "longitude": longitude,
                "altitude": altitude,
                "velocity": velocity,
                "on_ground": on_ground,
                "alert_type": alert["type"],
                "severity": alert["severity"],
                "message": alert["message"]
            })

        return final_alerts

    def send_alert(self, alert):
        self.producer.send(self.alert_topic, value=alert)
        self.producer.flush()
        self.alert_count += 1

        print("\n" + "=" * 70)
        print("🚨 REAL-TIME FLIGHT ALERT")
        print("=" * 70)
        print(f"Type: {alert['alert_type']}")
        print(f"Severity: {alert['severity']}")
        print(f"Callsign: {alert['callsign']}")
        print(f"Country: {alert['origin_country']}")
        print(f"Altitude: {alert['altitude']:.2f} m")
        print(f"Speed: {alert['velocity']:.2f} km/h")
        print(f"Message: {alert['message']}")
        print(f"✅ Sent to Kafka topic: {self.alert_topic}")
        print("=" * 70 + "\n")

    def run(self):
        print("=" * 70)
        print("🚨 Flight Alert Consumer started")
        print("📡 Reading from Kafka topic: flights.raw")
        print("📤 Sending alerts to Kafka topic: flights.alerts")
        print("=" * 70 + "\n")

        try:
            processed_count = 0

            for message in self.consumer:
                  flight = message.value
                  processed_count += 1

                  if processed_count % 20 == 0:
                       print(f"✅ Processed {processed_count} flights, no alert yet...")

                  alerts = self.detect_alerts(flight)

                  for alert in alerts:
                       self.send_alert(alert)

        except KeyboardInterrupt:
            print("\n🛑 Alert consumer stopped")
            print(f"Total alerts generated: {self.alert_count}")

        finally:
            self.consumer.close()
            self.producer.close()


if __name__ == "__main__":
    consumer = FlightAlertConsumer()
    consumer.run()