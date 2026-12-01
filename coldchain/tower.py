"""``reefer-tower`` — a live control-tower console that reads Lightning Tables directly.

No consumer, no database: the app asks Confluent for the current state of the fleet with
Lightning Queries (SQL over HTTPS) every few seconds. Enable Lightning Tables on
`reefer_state` and `cold_chain_decisions` first.

  uv run reefer-tower              # refresh every 5s
  uv run reefer-tower --once       # print one snapshot and exit
"""

from __future__ import annotations

import argparse
import base64
import json
import time
import urllib.error
import urllib.request

from rich.console import Console, Group
from rich.live import Live
from rich.panel import Panel
from rich.table import Table

from coldchain import config

console = Console()


class Lightning:
    def __init__(self, card: dict):
        key, secret = card["F1_RTCE_API_KEY"], card["F1_RTCE_API_SECRET"]
        self.url = f"https://sql.{card['F1_REGION']}.aws.confluent.cloud/query/v1alpha1"
        self.auth = "Basic " + base64.b64encode(f"{key}:{secret}".encode()).decode()
        self.env, self.cluster = card["F1_ENVIRONMENT_ID"], card["F1_CLUSTER_ID"]

    def query(self, sql: str) -> list[dict]:
        body = json.dumps({"catalog_name": self.env, "database_name": self.cluster, "query": sql}).encode()
        req = urllib.request.Request(
            self.url, data=body, method="POST", headers={"Authorization": self.auth, "Content-Type": "application/json"}
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            result = json.loads(resp.read()).get("result", {})
        cols = [c["name"].lower() for c in result.get("schema", {}).get("columns", [])]
        return [dict(zip(cols, row, strict=False)) for row in result.get("data", [])]


def _latest_per_container(rows: list[dict]) -> list[dict]:
    seen: dict[str, dict] = {}
    for r in rows:  # rows arrive newest first
        seen.setdefault(r["container_id"], r)
    return sorted(seen.values(), key=lambda r: r["container_id"])


def _flag(on) -> str:
    return "[bold red]YES[/]" if str(on).lower() == "true" else "[dim]no[/]"


def snapshot(lt: Lightning):
    state = _latest_per_container(
        lt.query(
            "SELECT container_id, product, ts, temp_c, max_temp_c, headroom_c, compressor_amps, door_opened, "
            "anomaly_compressor, anomaly_temp, excursion FROM `reefer_state` ORDER BY ts DESC LIMIT 120"
        )
    )
    decisions = lt.query(
        "SELECT container_id, ts, action, value_at_risk_usd, minutes_to_excursion, nearest_hub, driver_instruction "
        "FROM `cold_chain_decisions` ORDER BY ts DESC LIMIT 60"
    )
    latest_decision = {d["container_id"]: d for d in reversed(decisions)}  # newest wins

    fleet = Table(title="Fleet - live state (Lightning: reefer_state)", expand=True)
    for col in (
        "Container",
        "Cargo",
        "Temp C",
        "Limit",
        "Headroom",
        "Amps",
        "Door",
        "Compressor anom.",
        "Temp anom.",
        "Excursion",
        "Agent action",
    ):
        fleet.add_column(col)
    at_risk = 0
    for r in state:
        d = latest_decision.get(r["container_id"], {})
        action = d.get("action") or "-"
        if action == "REROUTE NOW":
            at_risk += int(d.get("value_at_risk_usd") or 0)
        style = {"REROUTE NOW": "bold red", "INSPECT AT HUB": "yellow"}.get(action, "green")
        fleet.add_row(
            r["container_id"],
            r["product"],
            str(r["temp_c"]),
            str(r["max_temp_c"]),
            str(r["headroom_c"]),
            str(r["compressor_amps"]),
            "OPEN" if str(r["door_opened"]) == "1" else "shut",
            _flag(r["anomaly_compressor"]),
            _flag(r["anomaly_temp"]),
            _flag(r["excursion"]),
            f"[{style}]{action}[/]",
        )

    log = Table(title="Agent decisions (Lightning: cold_chain_decisions)", expand=True)
    for col in ("Time", "Container", "Action", "Value at risk", "Min to excursion", "Hub", "Driver instruction"):
        log.add_column(col)
    for d in decisions[:8]:
        log.add_row(
            str(d["ts"])[11:19],
            d["container_id"],
            d["action"] or "-",
            f"${int(d['value_at_risk_usd'] or 0):,}",
            str(d["minutes_to_excursion"]),
            d["nearest_hub"],
            d["driver_instruction"] or "",
        )

    header = Panel(
        f"[bold]Cargo value under REROUTE orders: [red]${at_risk:,}[/][/]   containers tracked: {len(state)}",
        title="Cold-Chain Control Tower",
    )
    return Group(header, fleet, log)


def main() -> None:
    parser = argparse.ArgumentParser(description="Cold-chain control tower over Lightning Tables")
    parser.add_argument("--env", help="credentials file (default: .env in the repo root)")
    parser.add_argument("--every", type=float, default=5.0, help="refresh interval, seconds")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()

    card = config.load("lightning", path=args.env)
    lt = Lightning(card)
    try:
        if args.once:
            console.print(snapshot(lt))
            return
        with Live(snapshot(lt), console=console, refresh_per_second=1, screen=False) as live:
            while True:
                time.sleep(args.every)
                try:
                    live.update(snapshot(lt))
                except urllib.error.URLError as exc:  # keep the screen up through a transient error
                    console.print(f"[yellow]Lightning query failed, retrying: {exc}[/]")
    except urllib.error.HTTPError as exc:
        raise SystemExit(
            f"Lightning query failed: HTTP {exc.code} {exc.read().decode(errors='replace')[:400]}"
        ) from None
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
