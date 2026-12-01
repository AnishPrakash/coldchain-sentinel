"""``reefer-sim`` — stream synthetic reefer telemetry + shipment manifests to Confluent Cloud.

Credentials come from .env (a copy of the quickstart credential card, see README).

Topics (create them first with sql/01 and sql/02 — the producer serializes
against the schemas Flink registered, like the race simulator does):
  reefer_telemetry   append, 1 reading / second / container
  shipment_manifest  upsert keyed by shipment_id, every MANIFEST_EVERY seconds

  uv run reefer-sim                # loop trips forever
  uv run reefer-sim --once         # one trip (~12 min)
  uv run reefer-sim --dry-run      # print readings, no Kafka (works offline)
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
from datetime import datetime, timezone

from coldchain import config, physics
from coldchain.fleet import FLEET, shipment_id

TELEMETRY_TOPIC = "reefer_telemetry"
MANIFEST_TOPIC = "shipment_manifest"

TICK_SECONDS = 1.0
MANIFEST_EVERY = 5  # seconds; keeps the versioned side's watermark moving for the temporal join
FAULT_START = 180  # >= 12 windows x 10s so ML_DETECT_ANOMALIES has trained
TEMP_LAG = 90
DOOR_START = 330
DOOR_SECONDS = 25
TRIP_SECONDS = 720  # 12 minutes; excursion on REEFER-0042 lands around t=570s
RESTART_DELAY = 20


def _now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def build_events(trip: int, t: float, rng: random.Random) -> tuple[list[dict], list[dict]]:
    """(telemetry rows, manifest rows) for every container at trip-second t."""
    ts = _now_ms()
    telemetry, manifests = [], []
    for i, s in enumerate(FLEET):
        sid = shipment_id(trip, i)
        r = physics.reading(
            s, t, rng, fault_start=FAULT_START, temp_lag=TEMP_LAG, door_start=DOOR_START, door_seconds=DOOR_SECONDS
        )
        telemetry.append({"shipment_id": sid, "container_id": s.container_id, "event_time": ts, **r})
        manifests.append(
            {
                "shipment_id": sid,
                "container_id": s.container_id,
                "product": s.product,
                "category": s.category,
                "units": s.units,
                "cargo_value_usd": float(s.cargo_value_usd),
                "min_temp_c": s.min_temp_c,
                "max_temp_c": s.max_temp_c,
                "origin": s.origin,
                "destination": s.destination,
                "hours_to_destination": physics.hours_to_destination(s, t, TRIP_SECONDS),
                "nearest_hub": s.nearest_hub,
                "hub_detour_hours": s.hub_detour_hours,
                "event_time": ts,
            }
        )
    return telemetry, manifests


class KafkaSink:
    """Avro producer that serializes against the latest schemas Flink registered (no auto-register)."""

    def __init__(self, card: dict):
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroSerializer
        from confluent_kafka.serialization import MessageField, SerializationContext

        self._ctx, self._field = SerializationContext, MessageField
        sr = SchemaRegistryClient(
            {
                "url": card["F1_SCHEMA_REGISTRY_URL"],
                "basic.auth.user.info": f"{card['F1_SR_API_KEY']}:{card['F1_SR_API_SECRET']}",
            }
        )
        self._ser = AvroSerializer(
            sr, schema_str=None, conf={"auto.register.schemas": False, "use.latest.version": True}
        )
        bootstrap = card["F1_KAFKA_BOOTSTRAP"].split("://", 1)[-1]
        self._p = Producer(
            {
                "bootstrap.servers": bootstrap,
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN",
                "sasl.username": card["F1_KAFKA_API_KEY"],
                "sasl.password": card["F1_KAFKA_API_SECRET"],
                "linger.ms": 20,
            }
        )
        # Flink registers a single-column PRIMARY KEY either as a primitive or a one-field record.
        key_schema = json.loads(sr.get_latest_version(f"{MANIFEST_TOPIC}-key").schema.schema_str)
        self._key_field = (
            key_schema["fields"][0]["name"]
            if isinstance(key_schema, dict) and key_schema.get("type") == "record"
            else None
        )

    def telemetry(self, rows: list[dict]) -> None:
        ctx = self._ctx(TELEMETRY_TOPIC, self._field.VALUE)
        for row in rows:
            self._p.produce(TELEMETRY_TOPIC, key=row["shipment_id"].encode(), value=self._ser(row, ctx))
        self._p.poll(0)

    def manifests(self, rows: list[dict]) -> None:
        kctx = self._ctx(MANIFEST_TOPIC, self._field.KEY)
        vctx = self._ctx(MANIFEST_TOPIC, self._field.VALUE)
        for row in rows:
            key = {self._key_field: row["shipment_id"]} if self._key_field else row["shipment_id"]
            self._p.produce(MANIFEST_TOPIC, key=self._ser(key, kctx), value=self._ser(row, vctx))
        self._p.poll(0)

    def flush(self) -> None:
        self._p.flush(10)


class PrintSink:
    def telemetry(self, rows):
        for r in rows:
            if r["container_id"] in ("REEFER-0042", "REEFER-0017"):
                print(
                    f"  {r['container_id']}  temp={r['temp_c']:6.2f}C  amps={r['compressor_amps']:5.2f}"
                    f"  door={'OPEN' if r['door_open'] else 'shut'}"
                )

    def manifests(self, rows):
        pass

    def flush(self):
        pass


def run_trip(sink, trip: int, rng: random.Random, fast: bool = False) -> None:
    print(f"\n=== Trip {trip}: {len(FLEET)} containers, shipment IDs SHP-T{trip:03d}-01..{len(FLEET):02d} ===")
    start = time.monotonic()
    for step in range(int(TRIP_SECONDS / TICK_SECONDS)):
        t = step * TICK_SECONDS
        telemetry, manifests = build_events(trip, t, rng)
        if step % MANIFEST_EVERY == 0:
            sink.manifests(manifests)  # manifest first, so the temporal join has a version to match
        sink.telemetry(telemetry)
        if step % 30 == 0:
            sink.flush()
            print(f"t={int(t):4d}s  {_phase(t)}")
        if not fast:
            time.sleep(max(0.0, start + (step + 1) * TICK_SECONDS - time.monotonic()))
    sink.flush()


def _phase(t: float) -> str:
    if t < FAULT_START:
        return "nominal (anomaly model warming up)"
    if t < FAULT_START + TEMP_LAG:
        return "REEFER-0042 compressor degrading (temperature still in range)"
    if DOOR_START <= t < DOOR_START + DOOR_SECONDS:
        return "REEFER-0017 door OPEN (decoy)"
    return "REEFER-0042 cargo warming"


def main() -> None:
    parser = argparse.ArgumentParser(description="Synthetic reefer fleet -> Confluent Cloud")
    parser.add_argument("--env", help="credentials file (default: .env in the repo root)")
    parser.add_argument("--once", action="store_true", help="run a single trip")
    parser.add_argument("--dry-run", action="store_true", help="print readings instead of producing")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    if args.dry_run:
        sink = PrintSink()
    else:
        card = config.load("kafka", path=args.env)
        try:
            sink = KafkaSink(card)
        except Exception as exc:  # most often: tables not created yet, so no registered schema
            sys.exit(
                f"Could not set up the producer: {exc}\n"
                "Create the source tables first:\n"
                "  uv run reefer-sql --file sql/01-source-reefer-telemetry.sql\n"
                "  uv run reefer-sql --file sql/02-source-shipment-manifest.sql"
            )

    trip = 1
    try:
        while True:
            run_trip(sink, trip, rng, fast=args.dry_run)
            if args.once or args.dry_run:
                break
            trip += 1
            time.sleep(RESTART_DELAY)
    except KeyboardInterrupt:
        sink.flush()
        print("\nSimulator stopped.")


if __name__ == "__main__":
    main()
