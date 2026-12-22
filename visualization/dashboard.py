import json
import time
from pathlib import Path

import numpy as np
import pandas as pd
import streamlit as st

try:
    from streamlit_autorefresh import st_autorefresh
except ImportError:
    st_autorefresh = None
from kafka import KafkaConsumer
from neo4j import GraphDatabase


st.set_page_config(
    page_title="Flight Intelligence Dashboard",
    page_icon="✈️",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
        .main { background-color: #f8fafc; }
        .block-container { padding-top: 1.2rem; padding-bottom: 2rem; }
        .hero-box {
            background: linear-gradient(135deg, #0f172a 0%, #1e3a8a 58%, #0284c7 100%);
            padding: 28px 32px; border-radius: 22px; color: white;
            margin-bottom: 22px; box-shadow: 0px 10px 28px rgba(15, 23, 42, 0.20);
        }
        .hero-title { font-size: 34px; font-weight: 800; margin-bottom: 6px; }
        .hero-subtitle { font-size: 16px; opacity: 0.92; }
        .section-note {
            background-color: #ffffff; border: 1px solid #e5e7eb; border-left: 5px solid #2563eb;
            padding: 14px 18px; border-radius: 14px; margin-bottom: 18px; color: #334155;
        }
        .status-ok { color: #15803d; font-weight: 700; }
        .status-warning { color: #b45309; font-weight: 700; }
        .status-danger { color: #b91c1c; font-weight: 700; }
        div[data-testid="stMetricValue"] { font-size: 28px; font-weight: 800; }
        div[data-testid="stMetricLabel"] { font-size: 14px; color: #475569; }
        .stTabs [data-baseweb="tab-list"] { gap: 8px; }
        .stTabs [data-baseweb="tab"] {
            background-color: #ffffff; border-radius: 12px; padding: 10px 18px; border: 1px solid #e5e7eb;
        }
        .stTabs [aria-selected="true"] {
            background-color: #dbeafe; border: 1px solid #3b82f6; color: #1d4ed8; font-weight: 700;
        }
    </style>
    """,
    unsafe_allow_html=True,
)


NEO4J_URI = "bolt://localhost:7687"
NEO4J_USERNAME = "neo4j"
NEO4J_PASSWORD = "password123"
EVALUATION_PATH = Path("results/fl_evaluation_results.json")


SUPPORTED_MODEL_TASKS = {
    "airspace_next_window_traffic_prediction",
    "air_traffic_density_prediction",
}

AIRSPACE_ZONES = {
    "France Airspace": {
        "lat_min": 41.0,
        "lat_max": 51.5,
        "lon_min": -5.5,
        "lon_max": 9.5
    },
    "Morocco Airspace": {
        "lat_min": 27.0,
        "lat_max": 36.5,
        "lon_min": -13.5,
        "lon_max": -1.0
    },
    "Spain Airspace": {
        "lat_min": 35.0,
        "lat_max": 44.5,
        "lon_min": -10.0,
        "lon_max": 4.5
    },
    "Germany Airspace": {
        "lat_min": 47.0,
        "lat_max": 55.5,
        "lon_min": 5.5,
        "lon_max": 15.5
    },
    "United Kingdom Airspace": {
        "lat_min": 49.0,
        "lat_max": 61.0,
        "lon_min": -8.5,
        "lon_max": 2.0
    },
    "Europe Airspace": {
        "lat_min": 35.0,
        "lat_max": 72.0,
        "lon_min": -25.0,
        "lon_max": 45.0
    },
    "North America Airspace": {
        "lat_min": 25.0,
        "lat_max": 60.0,
        "lon_min": -130.0,
        "lon_max": -50.0
    },
    "Africa / Middle East Airspace": {
        "lat_min": -35.0,
        "lat_max": 40.0,
        "lon_min": -20.0,
        "lon_max": 65.0
    },
}


def safe_float(value, default=0.0):
    try:
        if value is None:
            return default
        return float(value)
    except Exception:
        return default


def build_window_summary_df(df):
    if df.empty:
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

    velocity = pd.to_numeric(df["velocity"], errors="coerce").fillna(0)
    altitude = pd.to_numeric(df["altitude"], errors="coerce").fillna(0)
    on_ground = df["on_ground"].fillna(False).astype(bool)

    return {
        "event_count": int(len(df)),
        "unique_aircraft": int(df["icao24"].nunique()) if "icao24" in df.columns else int(len(df)),
        "avg_speed": float(velocity.mean()),
        "avg_altitude": float(altitude.mean()),
        "max_speed": float(velocity.max()),
        "max_altitude": float(altitude.max()),
        "on_ground_ratio": float(on_ground.mean()),
        "high_speed_ratio": float((velocity >= 800).mean()),
    }


def summary_to_scaled_features(summary):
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


def get_airspace_events(zone, limit):
    query = f"""
    MATCH (e:FlightEvent)
    WHERE e.latitude IS NOT NULL
      AND e.longitude IS NOT NULL
      AND e.latitude >= {zone["lat_min"]}
      AND e.latitude <= {zone["lat_max"]}
      AND e.longitude >= {zone["lon_min"]}
      AND e.longitude <= {zone["lon_max"]}
    RETURN 
        e.flight_id AS flight_id,
        e.icao24 AS icao24,
        e.callsign AS callsign,
        e.origin_country AS origin_country,
        e.latitude AS latitude,
        e.longitude AS longitude,
        e.altitude AS altitude,
        e.velocity AS velocity,
        e.heading AS heading,
        e.on_ground AS on_ground,
        e.data_source AS data_source,
        e.processed_at AS processed_at
    ORDER BY e.processed_at DESC
    LIMIT {int(limit)}
    """

    return query_to_dataframe(query)


class Neo4jDashboardClient:
    def __init__(self):
        self.driver = GraphDatabase.driver(
            NEO4J_URI,
            auth=(NEO4J_USERNAME, NEO4J_PASSWORD),
        )

    def close(self):
        self.driver.close()

    def run_query(self, query):
        with self.driver.session() as session:
            result = session.run(query)
            return [record.data() for record in result]


@st.cache_resource
def get_client():
    return Neo4jDashboardClient()


def query_to_dataframe(query):
    try:
        client = get_client()
        data = client.run_query(query)
        return pd.DataFrame(data)
    except Exception as e:
        st.error(f"Neo4j query failed: {e}")
        return pd.DataFrame()


def check_neo4j_connection():
    try:
        df = query_to_dataframe("RETURN 1 AS status")
        return not df.empty
    except Exception:
        return False


def sigmoid(z):
    z = np.clip(z, -500, 500)
    return 1 / (1 + np.exp(-z))


def load_latest_global_model_for_dashboard():
    try:
        consumer = KafkaConsumer(
            "fl.global.model",
            bootstrap_servers="localhost:9092",
            group_id=f"dashboard-prediction-reader-{int(time.time())}",
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            api_version=(2, 8, 0),
            value_deserializer=lambda x: json.loads(x.decode("utf-8")),
            consumer_timeout_ms=2500,
        )

        latest_model = None

        for message in consumer:
            model = message.value
            if model.get("task") in SUPPORTED_MODEL_TASKS:
                latest_model = model

        consumer.close()
        return latest_model

    except Exception as e:
        return {"error": str(e)}


def load_evaluation_results():
    if not EVALUATION_PATH.exists():
        return None

    try:
        with open(EVALUATION_PATH, "r", encoding="utf-8") as file:
            return json.load(file)
    except Exception as e:
        st.error(f"Could not read evaluation file: {e}")
        return None


with st.sidebar:
    st.title("🛫 Control Panel")
    st.caption("Flight Intelligence Platform")

    if st.button("🔄 Refresh Dashboard", use_container_width=True):
        st.rerun()

    st.markdown("---")
    st.subheader("Auto Refresh")

    auto_refresh = st.checkbox("Enable auto-refresh", value=True)

    refresh_interval = st.selectbox(
        "Refresh interval",
        options=[1, 30, 60, 120],
        index=0,
        format_func=lambda x: "Instant / 1 second" if x == 1 else f"{x} seconds"
    )

    if auto_refresh:
        if st_autorefresh is not None:
            st_autorefresh(
                interval=refresh_interval * 1000,
                key="dashboard_auto_refresh"
            )
        else:
            st.warning(
                "Auto-refresh package is not installed. Run: "
                "pip install streamlit-autorefresh"
            )

    st.markdown("---")
    st.subheader("System Status")

    neo4j_status = check_neo4j_connection()

    if neo4j_status:
        st.markdown('<span class="status-ok">● Neo4j Connected</span>', unsafe_allow_html=True)
    else:
        st.markdown('<span class="status-danger">● Neo4j Not Available</span>', unsafe_allow_html=True)

    evaluation_data_sidebar = load_evaluation_results()

    if evaluation_data_sidebar:
        st.markdown('<span class="status-ok">● Evaluation File Found</span>', unsafe_allow_html=True)
    else:
        st.markdown('<span class="status-warning">● Evaluation Missing</span>', unsafe_allow_html=True)

    st.markdown("---")
    st.subheader("Stack")
    st.write("Apache Kafka")
    st.write("OpenSky API")
    st.write("Neo4j Graph DB")
    st.write("Streamlit")
    st.write("Federated Learning")

    st.markdown("---")
    st.info(
        "Kafka handles real-time streaming. Neo4j stores historical events. "
        "Federated Learning trains local regional models and aggregates them with FedAvg."
    )


st.markdown(
    """
    <div class="hero-box">
        <div class="hero-title">✈️ Real-Time Flight Intelligence Platform</div>
        <div class="hero-subtitle">
            End-to-end Big Data pipeline using Apache Kafka, OpenSky API, Neo4j, Streamlit and Federated Learning.
        </div>
    </div>
    """,
    unsafe_allow_html=True,
)


total_events_df = query_to_dataframe("""
MATCH (e:FlightEvent)
RETURN count(e) AS total_events
""")

total_aircraft_df = query_to_dataframe("""
MATCH (a:Aircraft)
RETURN count(a) AS total_aircraft
""")

total_countries_df = query_to_dataframe("""
MATCH (c:Country)
RETURN count(c) AS total_countries
""")

avg_stats_df = query_to_dataframe("""
MATCH (e:FlightEvent)
RETURN 
    round(avg(e.velocity), 2) AS average_speed,
    round(avg(e.altitude), 2) AS average_altitude
""")

total_events = int(total_events_df["total_events"].iloc[0]) if not total_events_df.empty else 0
total_aircraft = int(total_aircraft_df["total_aircraft"].iloc[0]) if not total_aircraft_df.empty else 0
total_countries = int(total_countries_df["total_countries"].iloc[0]) if not total_countries_df.empty else 0
average_speed = avg_stats_df["average_speed"].iloc[0] if not avg_stats_df.empty else 0
average_altitude = avg_stats_df["average_altitude"].iloc[0] if not avg_stats_df.empty else 0


tab_overview, tab_map, tab_analytics, tab_fl, tab_prediction = st.tabs(
    [
        "📊 Overview",
        "🗺️ Map & Live Events",
        "📈 Analytics",
        "🤖 Federated Learning",
        "🧠 Airspace Prediction",
    ]
)


with tab_overview:
    st.subheader("📊 Platform Overview")

    st.markdown(
        """
        <div class="section-note">
        This page summarizes the current state of the real-time flight data pipeline.
        The metrics below are loaded from Neo4j, which stores cleaned flight events produced through Kafka.
        </div>
        """,
        unsafe_allow_html=True,
    )

    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("✈️ Flight Events", total_events)
    with col2:
        st.metric("🛩️ Aircraft", total_aircraft)
    with col3:
        st.metric("🌍 Countries", total_countries)
    with col4:
        st.metric("⚡ Avg Speed km/h", average_speed)

    col5, col6, col7 = st.columns(3)
    with col5:
        st.metric("⬆️ Avg Altitude m", average_altitude)
    with col6:
        st.metric("🗄️ Storage", "Neo4j")
    with col7:
        st.metric("📡 Stream", "Kafka")

    st.markdown("---")
    left_col, right_col = st.columns(2)

    with left_col:
        st.markdown("### 📡 Data Source Distribution")
        source_df = query_to_dataframe("""
        MATCH (e:FlightEvent)
        RETURN coalesce(e.data_source, "unknown") AS data_source, count(e) AS total
        ORDER BY total DESC
        """)
        if not source_df.empty:
            st.bar_chart(source_df.set_index("data_source"))
            st.dataframe(source_df, use_container_width=True)
        else:
            st.info("No data source information available yet.")

    with right_col:
        st.markdown("### 🧩 Architecture Summary")
        st.markdown(
            """
            1. **OpenSky API** provides real-time flight observations.  
            2. **Kafka Producer** publishes events to `flights.raw`.  
            3. **Consumers** filter, analyze, alert and store data.  
            4. **Neo4j** stores cleaned flight events as a graph.  
            5. **Streamlit** provides visualization and model interaction.  
            6. **Federated Learning** trains regional clients and aggregates with FedAvg.
            """
        )


with tab_map:
    st.subheader("🗺️ Latest Flight Positions")
    map_df = query_to_dataframe("""
    MATCH (e:FlightEvent)
    WHERE e.latitude IS NOT NULL AND e.longitude IS NOT NULL
    RETURN 
        e.latitude AS lat,
        e.longitude AS lon,
        e.callsign AS callsign,
        e.origin_country AS country,
        e.altitude AS altitude,
        e.velocity AS velocity,
        e.data_source AS data_source,
        e.processed_at AS processed_at
    ORDER BY e.processed_at DESC
    LIMIT 500
    """)

    if not map_df.empty:
        map_df["lat"] = pd.to_numeric(map_df["lat"], errors="coerce")
        map_df["lon"] = pd.to_numeric(map_df["lon"], errors="coerce")
        map_df = map_df.dropna(subset=["lat", "lon"])
        st.map(map_df[["lat", "lon"]])
        st.dataframe(map_df, use_container_width=True)
    else:
        st.info("No flight positions available yet.")

    st.markdown("---")
    st.subheader("🕐 Latest Stored Flight Events")
    latest_df = query_to_dataframe("""
    MATCH (e:FlightEvent)
    RETURN 
        e.callsign AS callsign,
        e.origin_country AS country,
        e.altitude AS altitude_m,
        e.velocity AS speed_kmh,
        e.heading AS heading,
        e.on_ground AS on_ground,
        e.data_source AS data_source,
        e.processed_at AS processed_at
    ORDER BY processed_at DESC
    LIMIT 30
    """)
    if not latest_df.empty:
        st.dataframe(latest_df, use_container_width=True)
    else:
        st.info("No flight events stored yet.")


with tab_analytics:
    st.subheader("📈 Real-Time Analytics")
    st.caption("Analytical views built from cleaned flight events stored in Neo4j.")
    left_col, right_col = st.columns(2)

    with left_col:
        st.markdown("### 🌍 Top Countries by Flight Events")
        countries_df = query_to_dataframe("""
        MATCH (e:FlightEvent)
        RETURN e.origin_country AS country, count(e) AS total_events
        ORDER BY total_events DESC
        LIMIT 10
        """)
        if not countries_df.empty:
            st.bar_chart(countries_df.set_index("country"))
            st.dataframe(countries_df, use_container_width=True)
        else:
            st.info("No country data available yet.")

    with right_col:
        st.markdown("### 🛩️ Top Aircraft by Event Count")
        aircraft_df = query_to_dataframe("""
        MATCH (a:Aircraft)-[:HAS_EVENT]->(e:FlightEvent)
        RETURN 
            a.icao24 AS aircraft_icao24,
            a.last_callsign AS last_callsign,
            count(e) AS total_events
        ORDER BY total_events DESC
        LIMIT 10
        """)
        if not aircraft_df.empty:
            st.dataframe(aircraft_df, use_container_width=True)
        else:
            st.info("No aircraft data available yet.")

    st.markdown("---")
    left_col, right_col = st.columns(2)

    with left_col:
        st.markdown("### 🚀 Fastest Flights")
        fastest_df = query_to_dataframe("""
        MATCH (e:FlightEvent)
        RETURN 
            e.callsign AS callsign,
            e.origin_country AS country,
            e.velocity AS speed_kmh,
            e.altitude AS altitude_m,
            e.data_source AS data_source
        ORDER BY speed_kmh DESC
        LIMIT 10
        """)
        if not fastest_df.empty:
            st.dataframe(fastest_df, use_container_width=True)
        else:
            st.info("No speed data available yet.")

    with right_col:
        st.markdown("### 🏔️ Highest Altitude Flights")
        highest_df = query_to_dataframe("""
        MATCH (e:FlightEvent)
        RETURN 
            e.callsign AS callsign,
            e.origin_country AS country,
            e.altitude AS altitude_m,
            e.velocity AS speed_kmh,
            e.data_source AS data_source
        ORDER BY altitude_m DESC
        LIMIT 10
        """)
        if not highest_df.empty:
            st.dataframe(highest_df, use_container_width=True)
        else:
            st.info("No altitude data available yet.")


with tab_fl:
    st.subheader("🤖 Federated Learning Evaluation")
    st.caption(
        "This is the real model evaluation. It compares the global federated model "
        "against a centralized baseline using historical data stored in Neo4j."
    )
    evaluation_data = load_evaluation_results()

    if evaluation_data:
        global_model_round = evaluation_data.get("global_model_round", "N/A")
        window_seconds = evaluation_data.get("window_seconds", "N/A")
        total_events_loaded = evaluation_data.get("total_events_loaded", 0)
        evaluation_timestamp = evaluation_data.get("timestamp", "N/A")

        col1, col2, col3, col4 = st.columns(4)
        with col1:
            st.metric("🌍 Global Model Round", global_model_round)
        with col2:
            st.metric("🪟 Window Seconds", window_seconds)
        with col3:
            st.metric("📦 Events Used", total_events_loaded)
        with col4:
            st.metric("🧠 Task", "Traffic Density")

        st.caption(f"Last evaluation timestamp: {evaluation_timestamp}")
        results = evaluation_data.get("results", [])

        if results:
            eval_df = pd.DataFrame(results)
            st.markdown("### 📊 Federated vs Centralized Model Comparison")
            st.dataframe(eval_df, use_container_width=True)
            chart_columns = ["region", "federated_global_accuracy", "centralized_baseline_accuracy"]

            if all(col in eval_df.columns for col in chart_columns):
                chart_df = eval_df[chart_columns].copy().dropna()
                if not chart_df.empty:
                    chart_df = chart_df.set_index("region")
                    st.bar_chart(chart_df)
                else:
                    st.warning("Accuracy values are not available yet. Run evaluation after collecting more data.")

            st.markdown("### 🧾 Interpretation")
            st.info(
                "The federated model is trained by regional clients that send only model parameters to Kafka. "
                "The centralized baseline is trained on historical data stored in Neo4j. "
                "The comparison shows the effect of data volume and regional distribution on model quality."
            )
        else:
            st.warning("Evaluation file exists, but no evaluation results were found.")
    else:
        st.warning("No Federated Learning evaluation results found yet.")
        st.code("python -m src.fl.evaluation.evaluate_models --window-seconds 10", language="bash")


with tab_prediction:
    st.subheader("🧠 Airspace Next-Window Traffic Prediction")
    st.caption(
        "This module predicts the next traffic-window density for a selected airspace. "
        "It uses the latest real flight events stored in Neo4j and the latest global federated model from Kafka."
    )

    st.info(
        "The prediction is based on the aircraft current geographic position "
        "using latitude and longitude, not on the aircraft origin country."
    )

    global_model = load_latest_global_model_for_dashboard()

    if isinstance(global_model, dict) and "error" in global_model:
        st.error(f"Could not load global model from Kafka: {global_model['error']}")

    elif global_model is None:
        st.warning(
            "No Federated Global Model found yet. "
            "Run the FL aggregator and the 3 clients first until you get a global model."
        )

        st.code(
            """
python -m src.fl.server.model_aggregator 3

python -m src.fl.client.local_trainer client_1 europe 10 50
python -m src.fl.client.local_trainer client_2 america 10 50
python -m src.fl.client.local_trainer client_3 africa_middle_east 10 50
            """,
            language="bash",
        )

    else:
        st.success(
            f"Global model loaded successfully | "
            f"Round: {global_model.get('global_round', 'N/A')} | "
            f"Aggregation: {global_model.get('aggregation_method', 'FedAvg')} | "
            f"Task: {global_model.get('task', 'unknown')}"
        )

        col1, col2 = st.columns(2)

        with col1:
            selected_airspace = st.selectbox(
                "Choose Airspace",
                list(AIRSPACE_ZONES.keys()),
                index=0
            )

        with col2:
            latest_events_limit = st.slider(
                "Latest flight events used",
                min_value=20,
                max_value=300,
                value=100,
                step=20
            )

        zone = AIRSPACE_ZONES[selected_airspace]
        airspace_df = get_airspace_events(zone, latest_events_limit)

        st.markdown("### Current Airspace Window")

        if airspace_df.empty:
            st.warning(
                "No recent flight events found inside this airspace. "
                "Try another airspace or collect more data."
            )

        else:
            summary = build_window_summary_df(airspace_df)
            features = summary_to_scaled_features(summary)

            col1, col2, col3, col4 = st.columns(4)

            with col1:
                st.metric("Events", summary["event_count"])

            with col2:
                st.metric("Unique Aircraft", summary["unique_aircraft"])

            with col3:
                st.metric("Avg Speed km/h", round(summary["avg_speed"], 2))

            with col4:
                st.metric("Avg Altitude m", round(summary["avg_altitude"], 2))

            col5, col6, col7, col8 = st.columns(4)

            with col5:
                st.metric("Max Speed km/h", round(summary["max_speed"], 2))

            with col6:
                st.metric("Max Altitude m", round(summary["max_altitude"], 2))

            with col7:
                st.metric("On-ground Ratio", round(summary["on_ground_ratio"], 3))

            with col8:
                st.metric("High-speed Ratio", round(summary["high_speed_ratio"], 3))

            if st.button("Predict Next Traffic Window", type="primary"):
                try:
                    weights = np.array(global_model["weights"], dtype=float)
                    bias = float(global_model["bias"])

                    if len(features) != len(weights):
                        st.error(
                            f"Feature size mismatch. "
                            f"The model expects {len(weights)} features, "
                            f"but the dashboard generated {len(features)} features."
                        )

                    else:
                        probability = sigmoid(np.dot(features, weights) + bias)
                        prediction = 1 if probability >= 0.5 else 0

                        st.markdown("### Prediction Result")

                        if prediction == 1:
                            st.error(
                                f"🚨 Next window prediction for {selected_airspace}: HIGH TRAFFIC"
                            )
                        else:
                            st.success(
                                f"✅ Next window prediction for {selected_airspace}: LOW / NORMAL TRAFFIC"
                            )

                        st.metric("Prediction Probability", round(float(probability), 4))

                        st.caption(
                            "0 = Low / Normal next-window traffic | "
                            "1 = High next-window traffic."
                        )

                except Exception as e:
                    st.error(f"Prediction failed: {e}")

            st.markdown("### Latest Events in Selected Airspace")
            st.dataframe(airspace_df, use_container_width=True)


st.markdown("---")
st.caption("Built with Apache Kafka, OpenSky API, Python, Neo4j, Streamlit and Federated Learning.")
