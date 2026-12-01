"""The synthetic reefer fleet: one trip = six refrigerated containers on Indian highway lanes.

Every value here is synthetic demo data. Each trip gets fresh shipment IDs so the
anomaly model (partitioned by shipment_id) starts clean on every loop.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Shipment:
    container_id: str
    product: str
    category: str  # VACCINE | BIOLOGIC | INSULIN | PLASMA | PRODUCE
    units: int
    cargo_value_usd: float
    min_temp_c: float
    max_temp_c: float
    setpoint_c: float
    origin: str
    destination: str
    trip_hours: float
    nearest_hub: str
    hub_detour_hours: float
    scenario: str  # NORMAL | COMPRESSOR_FAILURE | DOOR_EVENT


FLEET: tuple[Shipment, ...] = (
    Shipment(
        "REEFER-0042",
        "Influenza vaccine",
        "VACCINE",
        48_000,
        1_900_000,
        2.0,
        8.0,
        5.0,
        "Hyderabad",
        "Delhi",
        26.0,
        "Nagpur cold-chain hub",
        1.5,
        "COMPRESSOR_FAILURE",
    ),
    Shipment(
        "REEFER-0017",
        "Insulin pens",
        "INSULIN",
        22_000,
        640_000,
        2.0,
        8.0,
        5.0,
        "Ahmedabad",
        "Bengaluru",
        30.0,
        "Pune cold-chain hub",
        2.0,
        "DOOR_EVENT",
    ),
    Shipment(
        "REEFER-0108",
        "Oncology monoclonal antibody",
        "BIOLOGIC",
        3_200,
        3_200_000,
        2.0,
        8.0,
        5.0,
        "Visakhapatnam",
        "Mumbai",
        22.0,
        "Hyderabad cold-chain hub",
        1.0,
        "NORMAL",
    ),
    Shipment(
        "REEFER-0230",
        "Frozen blood plasma",
        "PLASMA",
        1_800,
        410_000,
        -30.0,
        -18.0,
        -25.0,
        "Chennai",
        "Kolkata",
        28.0,
        "Vijayawada cold-chain hub",
        1.2,
        "NORMAL",
    ),
    Shipment(
        "REEFER-0311",
        "Rotavirus vaccine",
        "VACCINE",
        60_000,
        1_150_000,
        2.0,
        8.0,
        5.0,
        "Pune",
        "Lucknow",
        24.0,
        "Bhopal cold-chain hub",
        1.8,
        "NORMAL",
    ),
    Shipment(
        "REEFER-0505",
        "Fresh blueberries",
        "PRODUCE",
        9_000,
        38_000,
        0.0,
        4.0,
        1.5,
        "Shimla",
        "Mumbai",
        32.0,
        "Jaipur cold store",
        2.5,
        "NORMAL",
    ),
)


def shipment_id(trip: int, index: int) -> str:
    """Unique per trip, so every loop gives the anomaly model a fresh partition."""
    return f"SHP-T{trip:03d}-{index + 1:02d}"
