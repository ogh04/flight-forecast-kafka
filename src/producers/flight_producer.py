import json
import time
import random
import requests
from datetime import datetime
from kafka import KafkaProducer
import uuid
import os


# =========================
# OpenSky OAuth2 Config
# =========================

OPENSKY_TOKEN_URL = (
    "https://auth.opensky-network.org/auth/realms/opensky-network/"
    "protocol/openid-connect/token"
)

OPENSKY_STATES_URL = "https://opensky-network.org/api/states/all"


# =========================
# Producer Config
# =========================

MIN_FLIGHTS_PER_BATCH = 20
MAX_FLIGHTS_PER_BATCH = 50
REQUEST_SLEEP_SECONDS = 30


class FlightProducer:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers="localhost:9092",
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )

        self.topic = "flights.raw"

        # Token cache
        self.opensky_token = None
        self.token_expires_at = 0

        # Read credentials at runtime, not at module import time
        self.opensky_client_id = self._read_env("OPENSKY_CLIENT_ID")
        self.opensky_client_secret = self._read_env("OPENSKY_CLIENT_SECRET")

        print("OpenSky Client ID found:", bool(self.opensky_client_id))
        print("OpenSky Client Secret found:", bool(self.opensky_client_secret))

    # =========================
    # Environment Utilities
    # =========================

    def _read_env(self, name):
        value = os.getenv(name)
        if value is None:
            return None

        value = value.strip()

        if value == "":
            return None

        return value

    # =========================
    # OpenSky Authentication
    # =========================

    def get_opensky_token(self):
        """
        Get OpenSky OAuth2 access token using client credentials.
        The token is cached to avoid requesting a new token every cycle.
        """

        if not self.opensky_client_id or not self.opensky_client_secret:
            return None

        current_time = time.time()

        # Reuse token if still valid
        if self.opensky_token and current_time < self.token_expires_at:
            return self.opensky_token

        try:
            response = requests.post(
                OPENSKY_TOKEN_URL,
                data={
                    "grant_type": "client_credentials",
                    "client_id": self.opensky_client_id,
                    "client_secret": self.opensky_client_secret,
                },
                timeout=20
            )

            response.raise_for_status()
            token_data = response.json()

            self.opensky_token = token_data.get("access_token")
            expires_in = int(token_data.get("expires_in", 1800))

            # Refresh token 60 seconds before expiration
            self.token_expires_at = current_time + expires_in - 60

            print("✅ OpenSky authentication successful")
            return self.opensky_token

        except Exception as e:
            print(f"⚠️ OpenSky authentication error: {e}")
            return None

    # =========================
    # Fetch Real Data
    # =========================

    def fetch_real_flights(self):
        """Fetch real flight data from OpenSky API."""
        try:
            headers = {}

            token = self.get_opensky_token()

            if token:
                headers["Authorization"] = f"Bearer {token}"
                access_mode = "opensky_api_authenticated"
                print("🔐 Using authenticated OpenSky API access")
            else:
                access_mode = "opensky_api_anonymous"
                print("⚠️ OpenSky credentials not found or authentication failed. Using anonymous access.")

            response = requests.get(
                OPENSKY_STATES_URL,
                headers=headers,
                timeout=30
            )

            if response.status_code == 200:
                data = response.json()
                states = data.get("states", [])

                if not states:
                    print("⚠️ OpenSky returned no states.")
                    return []

                # Keep only states with valid coordinates
                valid_states = [
                    state for state in states
                    if state[5] is not None and state[6] is not None
                ]

                if not valid_states:
                    print("⚠️ OpenSky returned states, but no valid coordinates.")
                    return []

                # Random sampling instead of taking the first flights
                if len(valid_states) > MAX_FLIGHTS_PER_BATCH:
                    batch_size = random.randint(
                        MIN_FLIGHTS_PER_BATCH,
                        MAX_FLIGHTS_PER_BATCH
                    )
                    selected_states = random.sample(valid_states, batch_size)
                else:
                    selected_states = valid_states

                flights = []

                for state in selected_states:
                    velocity_ms = state[9] if state[9] is not None else 0
                    velocity_kmh = velocity_ms * 3.6

                    flight = {
                        "flight_id": str(uuid.uuid4()),
                        "timestamp": datetime.now().isoformat(),
                        "icao24": state[0],
                        "callsign": state[1].strip() if state[1] else "Unknown",
                        "origin_country": state[2],
                        "longitude": state[5],
                        "latitude": state[6],
                        "altitude": state[7] if state[7] is not None else 0,
                        "velocity": velocity_kmh,
                        "heading": state[10] if state[10] is not None else 0,
                        "on_ground": bool(state[8]),
                        "vertical_rate": state[11] if len(state) > 11 and state[11] is not None else 0,
                        "data_source": access_mode
                    }

                    flights.append(flight)

                return flights

            elif response.status_code == 429:
                retry_after = response.headers.get(
                    "X-Rate-Limit-Retry-After-Seconds",
                    "900"
                )

                try:
                    retry_after_seconds = int(retry_after)
                except ValueError:
                    retry_after_seconds = 900

                print("🚫 OpenSky API rate limit reached: 429 Too Many Requests")
                print(f"⏳ Retry after seconds: {retry_after_seconds}")
                print("⚠️ Returning fallback data for this cycle. Producer will sleep normally after sending fallback.")
                return []

            else:
                print(f"API error: {response.status_code}")
                return []

        except Exception as e:
            print(f"Error fetching flights: {e}")
            return []

    # =========================
    # Fallback Sample Data
    # =========================

    def generate_sample_flight(self):
        """Generate fallback sample flight data if OpenSky fails."""
        callsigns = [
            "RYR92XM", "BAW456", "AFR789", "DLH431",
            "SWR78", "RAM123", "QTR56", "UAE203"
        ]

        countries = [
            "France", "Germany", "UK", "Spain", "Italy",
            "Morocco", "UAE", "Qatar", "United States", "Canada"
        ]

        return {
            "flight_id": str(uuid.uuid4()),
            "timestamp": datetime.now().isoformat(),
            "icao24": "".join([random.choice("0123456789ABCDEF") for _ in range(6)]),
            "callsign": random.choice(callsigns),
            "origin_country": random.choice(countries),
            "longitude": random.uniform(-120, 45),
            "latitude": random.uniform(20, 60),
            "altitude": random.uniform(3000, 12500),
            "velocity": random.uniform(350, 980),
            "heading": random.uniform(0, 360),
            "on_ground": random.choice([False, False, False, True]),
            "vertical_rate": random.uniform(-10, 10),
            "data_source": "sample_generated_fallback"
        }

    # =========================
    # Run Producer
    # =========================

    def run(self):
        """Run the producer."""
        print("=" * 70)
        print("🛫 Starting Flight Data Producer...")
        print("📡 Fetching global real-time flight data from OpenSky API")
        print("🔁 Batch mode: random 20–50 flights per cycle")
        print(f"⏱️ Sleep between requests: {REQUEST_SLEEP_SECONDS} seconds")
        print("=" * 70 + "\n")

        while True:
            try:
                flights = self.fetch_real_flights()

                if not flights:
                    print("⚠️ No real data available, using sample fallback data...")
                    flights = [self.generate_sample_flight() for _ in range(5)]

                for flight in flights:
                    self.producer.send(self.topic, value=flight)

                    print(
                        f"✈️ Sent: {flight['callsign']:10} | "
                        f"Alt: {flight['altitude']:7.0f}m | "
                        f"Speed: {flight['velocity']:7.0f}km/h | "
                        f"Country: {flight['origin_country']} | "
                        f"Source: {flight.get('data_source', 'unknown')}"
                    )

                self.producer.flush()

                print(
                    f"\n✅ Sent {len(flights)} flights at "
                    f"{datetime.now().strftime('%H:%M:%S')}"
                )
                print("-" * 70 + "\n")

                time.sleep(REQUEST_SLEEP_SECONDS)

            except KeyboardInterrupt:
                print("\n🛑 Producer stopped by user")
                break

            except Exception as e:
                print(f"❌ Error: {e}")
                time.sleep(10)

        self.producer.close()
        print("Producer closed.")


if __name__ == "__main__":
    producer = FlightProducer()
    producer.run()
