"""The exact form of the messages in flights.raw. What is not described here cannot enter the platform.

The other programs use flight["on_ground"] or flight["type"] without fear, because the filter
checked everything before them.
"""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError

Number = Annotated[float, Field(allow_inf_nan=False)]


class Flight(BaseModel):
    model_config = ConfigDict(strict=True)  # the text "5" is not the number 5

    type: Literal["flight"]
    flight_id: str = Field(min_length=1)
    icao24: str = Field(min_length=1)
    snapshot_time: int = Field(gt=0)
    position_time: int | None
    callsign: str | None
    origin_country: str
    latitude: Annotated[Number, Field(ge=-90, le=90)] | None
    longitude: Annotated[Number, Field(ge=-180, le=180)] | None
    altitude: Number | None
    on_ground: bool
    velocity: Annotated[Number, Field(ge=0)] | None
    heading: Number | None
    vertical_rate: Number | None
    squawk: str | None


class SnapshotEnd(BaseModel):
    model_config = ConfigDict(strict=True)

    type: Literal["snapshot_end"]
    snapshot_time: int = Field(gt=0)
    partition: int = Field(ge=0)
    partitions: int = Field(gt=0)


_checker = TypeAdapter(Annotated[Flight | SnapshotEnd, Field(discriminator="type")])


def find_error(message: dict | None) -> str | None:
    """Why this message is broken, or None if it is correct. The text goes to the dead letter topic."""
    if message is None:
        return "not a JSON object"
    try:
        _checker.validate_python(message)
    except ValidationError as error:
        first = error.errors(include_url=False, include_context=False, include_input=False)[0]
        # The place looks like ("flight", "latitude", ...): keep only the name of the field.
        field = first["loc"][1] if len(first["loc"]) > 1 else "type"
        return f"{field}: {first['msg']}"
    return None
