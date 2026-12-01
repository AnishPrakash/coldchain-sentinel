"""``reefer-sql`` — submit Flink SQL to your compute pool from the terminal (Flink Statements REST API).

  uv run reefer-sql --file sql/01-source-reefer-telemetry.sql sql/02-source-shipment-manifest.sql
  uv run reefer-sql --exec "SHOW TABLES"
  uv run reefer-sql --stop coldchain-122189029-3
  uv run reefer-sql --exec "SELECT container_id, ts, anomaly_compressor FROM reefer_state" --rows 30

CREATE / INSERT / ALTER / DROP statements are left running. SELECT / SHOW / DESCRIBE print up to
--rows rows and are then deleted so they stop using the compute pool.
A statement ends at a line that ends with ';' (do not end a line inside a string with ';').
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import requests
from rich.console import Console
from rich.table import Table

from coldchain import config

console = Console()
KEEP = ("CREATE", "INSERT", "DROP", "ALTER")
DONE = {"COMPLETED", "FAILED", "STOPPED"}


def strip_comments(sql: str) -> str:
    """Drop leading `--` comment lines (only to classify / decide emptiness)."""
    lines = sql.strip().splitlines()
    while lines and (not lines[0].strip() or lines[0].strip().startswith("--")):
        lines.pop(0)
    return "\n".join(lines).strip()


def split_statements(text: str) -> list[str]:
    out, buf = [], []
    for line in text.splitlines():
        buf.append(line)
        s = line.strip()
        if s.endswith(";") and not s.startswith("--"):
            sql = strip_comments("\n".join(buf)).rstrip(";").strip()
            buf = []
            if sql:
                out.append(sql)
    tail = strip_comments("\n".join(buf)).rstrip(";").strip()
    if tail:
        out.append(tail)
    return out


class Flink:
    def __init__(self, env: dict[str, str]):
        self.base = (
            f"{env['F1_FLINK_REST_ENDPOINT'].rstrip('/')}/sql/v1/organizations/{env['F1_ORGANIZATION_ID']}"
            f"/environments/{env['F1_ENVIRONMENT_ID']}/statements"
        )
        self.auth = (env["F1_FLINK_API_KEY"], env["F1_FLINK_API_SECRET"])
        self.pool, self.catalog, self.db = env["F1_COMPUTE_POOL_ID"], env["F1_CATALOG"], env["F1_DATABASE"]
        self._n = 0

    def submit(self, sql: str) -> str:
        self._n += 1
        name = f"coldchain-{int(time.time() * 1000) % 10**9}-{self._n}"
        body = {
            "name": name,
            "spec": {
                "statement": sql,
                "compute_pool_id": self.pool,
                "properties": {"sql.current-catalog": self.catalog, "sql.current-database": self.db},
            },
        }
        r = requests.post(self.base, json=body, auth=self.auth, timeout=30)
        if r.status_code >= 400:
            raise RuntimeError(f"submit failed ({r.status_code}): {r.text[:800]}")
        return name

    def wait(self, name: str, timeout: int = 180) -> dict:
        deadline, st = time.time() + timeout, {}
        while time.time() < deadline:
            st = requests.get(f"{self.base}/{name}", auth=self.auth, timeout=30).json()
            if st.get("status", {}).get("phase") in DONE | {"RUNNING"}:
                return st
            time.sleep(2)
        return st

    def rows(self, name: str, limit: int, timeout: int = 90):
        url, seen, idle, deadline = f"{self.base}/{name}/results", 0, 0, time.time() + timeout
        while seen < limit and time.time() < deadline:
            page = requests.get(url, auth=self.auth, timeout=30).json()
            data = (page.get("results") or {}).get("data") or []
            for item in data:
                yield item.get("row")
                seen += 1
                if seen >= limit:
                    return
            idle = 0 if data else idle + 1
            if seen and idle >= 6:
                return
            url = (page.get("metadata") or {}).get("next")
            if not url:
                return
            time.sleep(0.5 if data else 1.0)

    def delete(self, name: str) -> None:
        try:
            requests.delete(f"{self.base}/{name}", auth=self.auth, timeout=30)
        except requests.RequestException:
            pass


def run(flink: Flink, sql: str, limit: int) -> bool:
    keyword = strip_comments(sql).split(None, 1)[0].upper() if strip_comments(sql) else ""
    first_line = strip_comments(sql).splitlines()[0][:90]
    console.print(f"[cyan]>[/cyan] {first_line}")
    try:
        name = flink.submit(sql)
    except RuntimeError as e:
        console.print(f"[red]{e}[/red]")
        return False
    st = flink.wait(name)
    phase = st.get("status", {}).get("phase", "UNKNOWN")
    if phase == "FAILED":
        detail = st["status"].get("detail", "")
        console.print(f"[red]FAILED:[/red] {detail[:1500]}")
        if "already exists" in detail.lower():
            console.print("[yellow]The object already exists. That is fine if you are re-running.[/yellow]")
            return True
        return False
    cols = [c["name"] for c in st.get("status", {}).get("traits", {}).get("schema", {}).get("columns", [])]
    if keyword in KEEP or not cols:
        console.print(f"[green]{phase}[/green]  statement: {name}" + ("  (left running)" if keyword in KEEP else ""))
        return True
    table, n = Table(*cols), 0
    try:
        for row in flink.rows(name, limit):
            table.add_row(*[str(v) for v in (row or [])])
            n += 1
    except KeyboardInterrupt:
        pass
    finally:
        flink.delete(name)
    console.print(table if n else "[yellow]no rows yet (streaming query may still be warming up)[/yellow]")
    return True


def main() -> None:
    p = argparse.ArgumentParser(description="Run Flink SQL against your Confluent compute pool")
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--file", nargs="+", help="one or more .sql files, run in order")
    g.add_argument("--exec", help="a single statement")
    g.add_argument("--stop", nargs="+", metavar="NAME", help="stop and delete running statements by name")
    p.add_argument("--rows", type=int, default=25, help="max rows to print for a SELECT")
    p.add_argument("--env", help="credentials file (default: .env in the repo root)")
    a = p.parse_args()

    flink = Flink(config.load("flink", path=a.env))
    if a.stop:
        for name in a.stop:
            r = requests.delete(f"{flink.base}/{name}", auth=flink.auth, timeout=30)
            ok = r.status_code < 300 or r.status_code == 404
            console.print(f"{'[green]stopped[/green]' if ok else '[red]failed[/red]'} {name} ({r.status_code})")
        return
    if a.exec:
        sys.exit(0 if run(flink, a.exec, a.rows) else 1)
    for f in a.file:
        text = Path(f).read_bytes().decode("utf-8-sig")
        for sql in split_statements(text):
            if not run(flink, sql, a.rows):
                console.print(f"[red]Stopped in {f}. Fix the error above and re-run this file.[/red]")
                sys.exit(1)


if __name__ == "__main__":
    main()
