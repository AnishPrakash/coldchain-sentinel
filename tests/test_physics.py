"""The demo only works if the compressor signal leads the temperature signal. Pin that down."""

import random
import statistics

from coldchain import simulator as sim
from coldchain.fleet import FLEET
from coldchain.physics import reading

KW = dict(fault_start=sim.FAULT_START, temp_lag=sim.TEMP_LAG, door_start=sim.DOOR_START, door_seconds=sim.DOOR_SECONDS)


def _windows(name, field, seconds=sim.TRIP_SECONDS):
    s = next(x for x in FLEET if x.container_id == name)
    rng = random.Random(7)
    vals = [reading(s, t, rng, **KW)[field] for t in range(seconds)]
    return [statistics.mean(vals[i : i + 10]) for i in range(0, seconds, 10)]


def _first_breakout(series, train=12, k=6.0):
    """Crude stand-in for ML_DETECT_ANOMALIES: first window far above the training band."""
    base = series[:train]
    mu, sd = statistics.mean(base), statistics.pstdev(base) or 1e-6
    return next((i * 10 for i, v in enumerate(series) if i >= train and v > mu + k * sd), None)


def test_compressor_leads_temperature_by_minutes():
    amps_t = _first_breakout(_windows("REEFER-0042", "compressor_amps"))
    temp_t = _first_breakout(_windows("REEFER-0042", "temp_c"))
    assert amps_t is not None and temp_t is not None
    assert sim.FAULT_START <= amps_t < sim.FAULT_START + 60
    assert temp_t - amps_t >= 90


def test_excursion_happens_inside_the_trip():
    temps = _windows("REEFER-0042", "temp_c")
    breach = next(i * 10 for i, v in enumerate(temps) if v > 8.0)
    assert sim.FAULT_START + sim.TEMP_LAG < breach < sim.TRIP_SECONDS - 60


def test_door_event_recovers_and_never_breaches():
    temps = _windows("REEFER-0017", "temp_c")
    assert max(temps) < 8.0
    assert temps[-1] < 5.6


def test_nominal_containers_stay_in_range():
    for s in FLEET:
        if s.scenario == "NORMAL":
            rng = random.Random(1)
            ts = [reading(s, t, rng, **KW)["temp_c"] for t in range(sim.TRIP_SECONDS)]
            assert s.min_temp_c < min(ts) and max(ts) < s.max_temp_c
