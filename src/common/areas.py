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

# The study uses 18 smaller regions, to have more clients and stronger conclusions. No overlap either.
STUDY_REGIONS = {
    "morocco": Box(27, 36, -14, -1),
    "iberia": Box(36, 44, -10, 3),
    "france": Box(44, 51, -5, 8),
    "british_isles": Box(51, 60, -11, 2),
    "central_europe": Box(47, 55, 8, 19),
    "italy": Box(36, 47, 8, 19),
    "turkey": Box(35, 42, 26, 45),
    "gulf": Box(20, 31, 44, 60),
    "scandinavia": Box(55, 71, 4, 30),
    "us_east": Box(25, 48, -85, -66),
    "us_central": Box(25, 48, -105, -85),
    "us_west": Box(30, 48, -125, -105),
    "brazil": Box(-34, -5, -60, -35),
    "india": Box(8, 30, 70, 90),
    "japan_korea": Box(30, 45, 126, 146),
    "australia": Box(-44, -25, 135, 155),
    "east_china": Box(20, 42, 105, 123),
    "southeast_asia": Box(-10, 20, 95, 120),
}

NAMES = {
    "europe": "Europe",
    "america": "America",
    "africa_middle_east": "Africa and Middle East",
    "morocco": "Morocco",
    "iberia": "Spain and Portugal",
    "france": "France",
    "british_isles": "Britain and Ireland",
    "central_europe": "Central Europe",
    "italy": "Italy",
    "turkey": "Turkey",
    "gulf": "Gulf",
    "scandinavia": "Scandinavia",
    "us_east": "US East",
    "us_central": "US Central",
    "us_west": "US West",
    "brazil": "Brazil",
    "india": "India",
    "japan_korea": "Japan and Korea",
    "australia": "East Australia",
    "east_china": "East China",
    "southeast_asia": "Southeast Asia",
}

# Airspaces where the database keeps the history of each flight. They may overlap.
AIRSPACES = {
    "Morocco": Box(27, 36.5, -13.5, -1),
    "Spain": Box(35, 44.5, -10, 4.5),
    "France": Box(41, 51.5, -5.5, 9.5),
    "Germany": Box(47, 55.5, 5.5, 15.5),
    "United Kingdom": Box(49, 61, -8.5, 2),
}


def region_of(latitude: float, longitude: float, regions: dict[str, Box] = FL_REGIONS) -> str | None:
    """The region that contains this position, or None."""
    for name, box in regions.items():
        if box.contains(latitude, longitude):
            return name
    return None


def keeps_history(latitude: float, longitude: float) -> bool:
    return any(box.contains(latitude, longitude) for box in AIRSPACES.values())
