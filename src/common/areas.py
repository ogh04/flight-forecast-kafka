"""Geographic areas. Only the position of the aircraft counts, never its country of registration."""

from typing import NamedTuple


class Box(NamedTuple):
    lat_min: float
    lat_max: float
    lon_min: float
    lon_max: float

    def contains(self, latitude: float, longitude: float) -> bool:
        return self.lat_min <= latitude < self.lat_max and self.lon_min <= longitude < self.lon_max


# Regions of the federated clients. They must NOT overlap: one aircraft belongs to one client.
FL_REGIONS = {
    "europe": Box(36, 72, -25, 45),
    "america": Box(-60, 75, -170, -30),
    "africa_middle_east": Box(-35, 36, -20, 65),
}

# Hours to add to UTC to get the local time where most of the region's traffic is.
LOCAL_HOUR_OFFSET = {"europe": 1, "america": -6, "africa_middle_east": 3}

# Airspaces of the dashboard. These are display filters, so they may overlap.
AIRSPACES = {
    "Morocco": Box(27, 36.5, -13.5, -1),
    "Spain": Box(35, 44.5, -10, 4.5),
    "France": Box(41, 51.5, -5.5, 9.5),
    "Germany": Box(47, 55.5, 5.5, 15.5),
    "United Kingdom": Box(49, 61, -8.5, 2),
}


def region_of(latitude: float, longitude: float) -> str | None:
    """The federated region that contains this position, or None (for example Asia)."""
    for name, box in FL_REGIONS.items():
        if box.contains(latitude, longitude):
            return name
    return None


def in_dashboard_airspace(latitude: float, longitude: float) -> bool:
    return any(box.contains(latitude, longitude) for box in AIRSPACES.values())
