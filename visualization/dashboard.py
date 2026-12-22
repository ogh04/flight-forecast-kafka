"""The dashboard: it only reads. Run it from the project folder with: streamlit run visualization/dashboard.py"""

import json
import sys
import time
from pathlib import Path

import pandas as pd
import streamlit as st

# Streamlit puts only the folder of this file on the path, and `src` is one level above.
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.common.areas import AIRSPACES, FL_REGIONS  # noqa: E402
from src.common.kafka_io import read_last  # noqa: E402
from src.common.topics import ALERTS, GLOBAL_MODEL, PREDICTIONS  # noqa: E402
from src.config.settings import settings  # noqa: E402
from src.db.neo4j_handler import Neo4jHandler  # noqa: E402
from src.db.reader import WORLD, FlightReader  # noqa: E402

REFRESH_SECONDS = 60  # OpenSky gives us a new picture every few minutes, so 1 second was useless
OLD_DATA_SECONDS = 45 * 60
REGION_NAMES = {"europe": "Europe", "america": "America", "africa_middle_east": "Africa / Middle East"}
METHODS = {
    "federated": "Federated model",
    "region_alone": "Model of the region alone",
    "centralized": "Centralized model",
    "rule_same_as_now": "Simple rule: same as now",
    "rule_same_hour_yesterday": "Simple rule: same hour yesterday",
    "rule_always_the_same": "Simple rule: always the same answer",
}

STYLE = """
<style>
    .block-container { padding-top: 4.5rem; padding-bottom: 2rem; }
    .hero-box {
        background: linear-gradient(135deg, #0f172a 0%, #1e3a8a 58%, #0284c7 100%);
        padding: 28px 32px; border-radius: 22px; color: white;
        margin-bottom: 22px; box-shadow: 0 10px 28px rgba(15, 23, 42, 0.20);
    }
    .hero-title { font-size: 34px; font-weight: 800; margin-bottom: 6px; }
    .hero-subtitle { font-size: 16px; opacity: 0.92; }
    div[data-testid="stMetricValue"] { font-size: 28px; font-weight: 800; }
</style>
"""
HERO = """
<div class="hero-box">
    <div class="hero-title">✈️ Real-Time Flight Intelligence Platform</div>
    <div class="hero-subtitle">OpenSky, Apache Kafka, Neo4j and Federated Learning</div>
</div>
"""


# ---------------------------------------------------------------- data


@st.cache_resource
def get_reader() -> FlightReader:
    return FlightReader(Neo4jHandler().driver)


@st.cache_data(ttl=REFRESH_SECONDS / 2, show_spinner=False)
def latest_traffic() -> dict | None:
    return get_reader().latest_traffic()


@st.cache_data(ttl=REFRESH_SECONDS / 2, show_spinner=False)
def traffic_since(since: int) -> list[dict]:
    return get_reader().traffic_since(since)


@st.cache_data(ttl=REFRESH_SECONDS / 2, show_spinner=False)
def aircraft_now(snapshot_time: int, area: str) -> pd.DataFrame:
    aircraft = pd.DataFrame(get_reader().aircraft_now(snapshot_time, AIRSPACES.get(area, WORLD)))
    return aircraft.round({"altitude_m": 0, "speed_kmh": 0})


@st.cache_data(ttl=REFRESH_SECONDS / 2, show_spinner=False)
def last_messages(topic: str, count: int) -> list[dict]:
    return read_last(topic, count)


def load_evaluation() -> dict | None:
    if not settings.results_path.exists():
        return None
    return json.loads(settings.results_path.read_text(encoding="utf-8"))


def clock(seconds: int) -> str:
    return time.strftime("%d %b %H:%M UTC", time.gmtime(seconds))


def show_number(value, unit: str = "") -> str:
    return "unknown" if value is None else f"{value:,.0f}{unit}"


# ---------------------------------------------------------------- tabs


def show_overview(traffic: dict) -> None:
    columns = st.columns(4)
    columns[0].metric("✈️ In the air now", show_number(traffic["airborne"]))
    columns[1].metric("🛬 On the ground", show_number(traffic["on_ground"]))
    columns[2].metric("⚡ Average speed", show_number(traffic.get("average_speed_kmh"), " km/h"))
    columns[3].metric("⬆️ Average altitude", show_number(traffic.get("average_altitude_m"), " m"))

    st.markdown("### Aircraft in the air, last 24 hours")
    history = pd.DataFrame(traffic_since(traffic["time"] - 86_400))
    history["time"] = pd.to_datetime(history["time"], unit="s")
    st.line_chart(history.set_index("time")[list(FL_REGIONS)].rename(columns=REGION_NAMES), y_label="aircraft")
    st.caption("Each aircraft is counted once, in the region where it is flying. Times are in UTC.")


def show_map(traffic: dict) -> None:
    area = st.selectbox("Airspace", [*AIRSPACES, "World"])
    aircraft = aircraft_now(traffic["time"], area)
    if aircraft.empty:
        st.info(f"No aircraft seen over {area} in the last snapshot.")
        return
    st.map(aircraft, latitude="latitude", longitude="longitude", size=20 if area == "World" else 3000)
    st.markdown(f"### {len(aircraft):,} aircraft over {area}")
    st.dataframe(aircraft.sort_values("callsign"), hide_index=True)


def show_analytics(traffic: dict) -> None:
    aircraft = aircraft_now(traffic["time"], "World")
    if aircraft.empty:
        st.info("No aircraft in the last snapshot.")
        return
    flying = aircraft[~aircraft["on_ground"].astype(bool)]
    left, right = st.columns(2)
    with left:
        st.markdown("### 🌍 Countries with most aircraft in the air")
        st.bar_chart(flying["country"].value_counts().head(10), horizontal=True, sort=False)
        st.caption("Country where the aircraft is registered, not where it is flying.")
    with right:
        st.markdown("### 🚨 Last alerts")
        alerts = pd.DataFrame(last_messages(ALERTS, 50))
        if alerts.empty:
            st.success("No alert.")
        else:
            alerts["time"] = alerts["time"].map(clock)
            st.dataframe(alerts[::-1][["time", "severity", "callsign", "message"]], hide_index=True)

    columns = ["callsign", "country", "speed_kmh", "altitude_m"]
    left, right = st.columns(2)
    with left:
        st.markdown("### 🚀 Fastest now")
        st.dataframe(flying.dropna(subset="speed_kmh").nlargest(10, "speed_kmh")[columns], hide_index=True)
    with right:
        st.markdown("### 🏔️ Highest now")
        st.dataframe(flying.dropna(subset="altitude_m").nlargest(10, "altitude_m")[columns], hide_index=True)


def show_learning() -> None:
    models = last_messages(GLOBAL_MODEL, 1)
    if models:
        model = models[-1]
        clients = ", ".join(f"{REGION_NAMES[name]} ({n:,} samples)" for name, n in model["clients"].items())
        st.metric("🌍 Round of the global model", model["round"])
        st.caption(f"Last update sent by: {clients}" if clients else "No client has enough data to train yet.")
    else:
        st.info("The aggregator has not published a model yet.")

    st.markdown("### Is the model useful?")
    evaluation = load_evaluation()
    if evaluation is None:
        st.warning("No evaluation yet. Collect a few days of data, then run:")
        st.code("docker compose run --rm evaluate", language="bash")
        return

    scores = {}
    for region, result in evaluation["regions"].items():
        if result["status"] == "ok":
            scores[REGION_NAMES[region]] = {METHODS[m]: s for m, s in result["balanced_accuracy"].items()}
        else:
            st.warning(f"{REGION_NAMES[region]}: no score, {result['reason']}.")
    if scores:
        st.dataframe(pd.DataFrame(scores).T.style.format("{:.0%}"))
        st.caption(
            "Balanced accuracy on days the model has never seen. 50% is what you get without looking at the data. "
            "The model is useful only where it is better than the simple rules."
        )
    st.caption(f"Evaluated on {evaluation['created_at'][:10]}.")


def show_prediction() -> None:
    minutes = settings.horizon_windows * settings.window_seconds // 60
    st.caption(f"Question: {minutes} minutes from now, will the region be busier than its usual level (its median)?")
    latest = {p["region"]: p for p in last_messages(PREDICTIONS, 50)}
    if not latest:
        needed = settings.min_train_samples + settings.horizon_windows
        hours = needed * settings.window_seconds / 3600
        st.info(f"No prediction yet. A client needs about {hours:.0f} hours of data before it starts to learn.")
        return
    for column, region in zip(st.columns(len(FL_REGIONS)), FL_REGIONS, strict=True):
        with column, st.container(border=True):
            st.markdown(f"#### {REGION_NAMES[region]}")
            prediction = latest.get(region)
            if prediction is None:
                st.write("Not enough data yet.")
                continue
            busy = prediction["busy_probability"] >= 0.5
            st.markdown("🔴 **Busy**" if busy else "🟢 **Normal**")
            st.metric("Probability of busy", f"{prediction['busy_probability']:.0%}")
            st.write(f"Now: {prediction['traffic_now']:,.0f} aircraft. Busy above {prediction['busy_limit']:,.0f}.")
            st.caption(f"For {clock(prediction['target_start'])}, model of round {prediction['model_round']}")


# ---------------------------------------------------------------- page


def show(tab, content, *arguments) -> None:
    """A problem in one tab must not hide the others."""
    with tab:
        try:
            content(*arguments)
        except Exception as error:
            st.error(f"This part is not available: {error}")


@st.fragment(run_every=REFRESH_SECONDS)
def show_page() -> None:
    try:
        traffic = latest_traffic()
    except Exception as error:
        st.error(f"Neo4j is not available: {error}")
        return
    if traffic is None:
        st.info("No data yet. The first snapshot arrives a few seconds after the producer starts.")
        return

    age = time.time() - traffic["time"]
    if age > OLD_DATA_SECONDS:
        st.warning(f"Old data: the last picture of the sky is from {clock(traffic['time'])}. Check the producer.")
    else:
        st.caption(f"● Live. Last picture of the sky: {clock(traffic['time'])} ({age // 60:.0f} min ago).")

    overview, live_map, analytics, learning, prediction = st.tabs(
        ["📊 Overview", "🗺️ Map", "📈 Analytics", "🤖 Federated Learning", "🧠 Prediction"]
    )
    show(overview, show_overview, traffic)
    show(live_map, show_map, traffic)
    show(analytics, show_analytics, traffic)
    show(learning, show_learning)
    show(prediction, show_prediction)


st.set_page_config(page_title="Flight Intelligence Dashboard", page_icon="✈️", layout="wide")
st.markdown(STYLE + HERO, unsafe_allow_html=True)
show_page()
