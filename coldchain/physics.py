"""Reefer thermal model with injected failures. Pure functions, no Kafka: unit-testable.

Timeline per trip (seconds since trip start, defaults in config):
  0 .. FAULT_START          all containers nominal (anomaly model warms up: 12 x 10s windows)
  FAULT_START               REEFER-0042 compressor starts degrading -> current draw creeps up
  FAULT_START + TEMP_LAG    cooling can no longer keep up -> cargo temperature starts rising
  ~FAULT_START + 390        temperature crosses the 8 C limit (excursion, cargo compromised)
  DOOR_START              REEFER-0017 door opened for DOOR_SECONDS (decoy: transient, recovers)

The point the demo makes: compressor current is a LEADING signal. It goes anomalous
minutes before the temperature does, which is the window an operator needs to act.
"""

from __future__ import annotations

import math
import random

from coldchain.fleet import Shipment

AMPS_BASELINE = 7.5
AMPS_NOISE = 0.15
TEMP_NOISE = 0.10
AMPS_FAULT_SLOPE = 0.010  # extra amps per second once the compressor degrades
TEMP_FAULT_COEF = 3.3e-5  # extra degC = coef * seconds_since_cooling_loss^2


def reading(
    s: Shipment,
    t: float,
    rng: random.Random,
    *,
    fault_start: float,
    temp_lag: float,
    door_start: float,
    door_seconds: float,
) -> dict:
    """One sensor reading for shipment `s` at `t` seconds into the trip."""
    # Gentle compressor duty cycle so the series is not a flat line.
    cycle = 0.12 * math.sin(2 * math.pi * t / 180.0)
    temp = s.setpoint_c + cycle + rng.gauss(0, TEMP_NOISE)
    amps = AMPS_BASELINE + rng.gauss(0, AMPS_NOISE)
    door_open = False

    if s.scenario == "COMPRESSOR_FAILURE" and t >= fault_start:
        amps += AMPS_FAULT_SLOPE * (t - fault_start)
        if t >= fault_start + temp_lag:
            temp += TEMP_FAULT_COEF * (t - fault_start - temp_lag) ** 2

    if s.scenario == "DOOR_EVENT" and t >= door_start:
        since = t - door_start
        if since < door_seconds:
            door_open = True
            temp += 1.6 * since / door_seconds  # warm air rushes in
            amps += 0.6  # compressor works harder
        else:
            temp += 1.6 * math.exp(-(since - door_seconds) / 25.0)  # recovers once closed

    return {
        "temp_c": round(temp, 3),
        "setpoint_c": s.setpoint_c,
        "compressor_amps": round(amps, 3),
        "door_open": door_open,
        "ambient_c": round(34.0 + 2.0 * math.sin(2 * math.pi * t / 600.0) + rng.gauss(0, 0.3), 2),
        "humidity_pct": round(min(98.0, max(60.0, 82.0 + rng.gauss(0, 2.0))), 1),
    }


def hours_to_destination(s: Shipment, t: float, trip_seconds: float) -> float:
    """Remaining trip hours, counting down across the simulated trip."""
    progress = min(1.0, t / trip_seconds) * 0.6  # demo covers the first 60% of the haul
    return round(s.trip_hours * (1 - progress), 2)
