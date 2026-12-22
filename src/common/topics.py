"""Kafka topics: names, number of partitions and how long the messages are kept."""

RAW = "flights.raw"
FILTERED = "flights.filtered"
DEAD_LETTER = "flights.dead-letter"
ANALYTICS = "flights.analytics"
ALERTS = "flights.alerts"
LOCAL_MODELS = "fl.local.models"
GLOBAL_MODEL = "fl.global.model"
PREDICTIONS = "fl.predictions"


def region_topic(region: str) -> str:
    """Each federated client reads only the topic of its own region."""
    return f"flights.region.{region}"


HOUR_MS = 3_600_000
SHORT = {"retention.ms": str(6 * HOUR_MS)}
LONG = {"retention.ms": str(7 * 24 * HOUR_MS)}
LATEST_ONLY = {"cleanup.policy": "compact"}  # keep the last message of each key

# name -> (partitions, configuration)
TOPICS = {
    RAW: (3, SHORT),
    FILTERED: (3, SHORT),
    DEAD_LETTER: (1, LONG),
    ANALYTICS: (1, LONG),
    ALERTS: (1, LONG),
    LOCAL_MODELS: (1, LONG),
    GLOBAL_MODEL: (1, LATEST_ONLY),
    PREDICTIONS: (1, LONG),
    # One partition per region topic: it has one reader, and the order stays simple.
    region_topic("europe"): (1, SHORT),
    region_topic("america"): (1, SHORT),
    region_topic("africa_middle_east"): (1, SHORT),
}
