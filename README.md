# Cold-Chain Sentinel

**Real-time spoilage prevention for refrigerated pharma shipments, built on Confluent Intelligence.**
Flink detects a failing reefer compressor from its current draw *minutes before* the cargo warms up, a Streaming Agent decides what dispatch should do, and Lightning Tables serve the live answer to a control-tower app.

![Cold-Chain Control Tower reading Lightning Tables](docs/tower.png)

*Control tower during a live run: $1.9M of influenza vaccine under a REROUTE order to the Nagpur hub, a door-open event on an insulin container correctly cleared as CONTINUE, and a single noisy reading on a produce container sent to INSPECT AT HUB instead of a costly diversion.*

**Stream Lineage screenshot:** [Google Drive](https://drive.google.com/drive/folders/10PwF_mvV7LJMjbSaC1EOP7MoxzfUNG-h?usp=sharing)

---

## The problem

Vaccines, insulin and biologics must stay between 2 °C and 8 °C for their whole journey. When a refrigerated container (reefer) fails on the road, the cargo is lost the moment it leaves that range: it has to be quarantined and destroyed, and the patients it was meant for wait for a replacement batch.

Most cold-chain monitoring alarms on **temperature**. Temperature is a *lagging* signal: by the time the cargo air crosses 8 °C, the compressor has usually been failing for a while and there is nothing left to save. What dispatch actually needs is:

1. an early signal, while the cargo is still in range,
2. a decision, not just an alarm (divert? where? or is this a false alarm?), and
3. a live view of what is at risk *right now*, across the whole fleet.

## What it does

| | |
|---|---|
| **Detects early** | Runs `ML_DETECT_ANOMALIES` on the compressor's **current draw** (a leading signal) and on cargo temperature, per shipment, in 10-second windows. |
| **Decides** | A Streaming Agent (`reefer_dispatch_agent`, Claude hosted in Confluent) turns every flagged window into an action (**REROUTE NOW / INSPECT AT HUB / CONTINUE**), a value at risk, minutes to excursion and a one-line driver instruction. |
| **Filters false alarms** | Door-open events and small noisy blips are recognised and *not* escalated, so drivers are not diverted for nothing. |
| **Serves live state** | `reefer_state` and `cold_chain_decisions` are Lightning Tables; the `reefer-tower` console queries them directly over HTTPS, with no consumer and no extra database. |

## Measured results (two live trips on Confluent Cloud)

| Event | Trip 1 | Trip 2 |
|---|---|---|
| First compressor anomaly → agent: INSPECT AT HUB | 10:52:10 | 11:04:40 |
| Agent: **REROUTE NOW** to Nagpur hub, cargo still in range | 10:52:30 | 11:04:50 |
| Door-open decoy on insulin container → agent: CONTINUE, check seal | 10:54:30–10:54:50 (3/3 windows) | 11:06:50–11:07:10 (3/3 windows) |
| Temperature excursion (> 8 °C), cargo lost | 10:58:30 | ~11:10:40 |
| **Warning lead time before loss** | **~6 min** | **~6 min** |

- A temperature-only alarm would have fired at the excursion, when the cargo was already compromised. This pipeline issued the reroute **about 6 minutes earlier**, while the vaccine was still at 5 °C.
- The agent only runs on windows that raised a signal: roughly **30 agent calls for ~900 windows** across the two trips (≈3%), which keeps LLM cost and alert noise low.
- 0 false REROUTE orders after the decision policy fix (door events and blips were routed to CONTINUE / INSPECT).

> The demo compresses a real failure (hours) into ~10 minutes so it can be watched live. The fault physics are synthetic; the pipeline, models and agent run for real on Confluent Cloud.

## Architecture

```mermaid
flowchart LR
  R["Reefer sensors<br/>(reefer-sim)"] -->|reefer_telemetry<br/>1 reading/s/container| K[(Kafka + Schema Registry)]
  M["Shipment system<br/>(reefer-sim)"] -->|shipment_manifest<br/>upsert by shipment_id| K
  K --> J["Flink SQL<br/>temporal join + 10s tumbling windows"]
  J --> A["ML_DETECT_ANOMALIES<br/>compressor_amps + temp_c"]
  A -->|reefer_state| S[(Topic + Lightning Table)]
  S -->|only flagged windows| G["Streaming Agent<br/>reefer_dispatch_agent<br/>AI_RUN_AGENT"]
  G -->|cold_chain_decisions| D[(Topic + Lightning Table)]
  S --> T["reefer-tower<br/>Lightning Queries"]
  D --> T
```

| Layer | Confluent feature | Object |
|---|---|---|
| Ingest | Kafka, Schema Registry (Avro) | `reefer_telemetry` (append), `shipment_manifest` (upsert) |
| Enrich | Flink temporal join (`FOR SYSTEM_TIME AS OF`) + `TUMBLE` windows | `reefer_state` |
| Detect | `ML_DETECT_ANOMALIES` (ARIMA) on two signals + a hard range check | `anomaly_compressor`, `anomaly_temp`, `excursion` |
| Decide | Streaming Agent on Confluent-hosted Claude (`CREATE AGENT`, `AI_RUN_AGENT`) | `reefer_dispatch_agent` → `cold_chain_decisions` |
| Serve | Lightning Tables + Lightning Queries | `reefer-tower` |

### Why three detection layers

| Layer | Signal | Role |
|---|---|---|
| `anomaly_compressor` | Compressor current outside its learned band | **Early warning.** Fires at the *onset* of a failure, while the cargo is still cold. The ARIMA model adapts to a sustained new level, so it flags the change, not the whole drift. That is the point of layer 2. |
| Streaming Agent | Anomaly flags + context (cargo, value, hub, ETA, door) | **Decision.** Turns a flag into an action with a value at risk, and explains door events and noise away. Once it has ordered a reroute, the tower keeps showing it. |
| `excursion` | Peak temperature outside the manifest range | **Confirmation of loss.** Deterministic; triggers quarantine. |

### Agent decision policy (first matching rule wins)

| # | Condition | Action |
|---|---|---|
| 1 | `excursion = true` | REROUTE NOW to nearest hub for quarantine, minutes to excursion = 0 |
| 2 | `door_opened = 1` | CONTINUE, driver confirms the door is latched and sealed |
| 3 | `anomaly_compressor` and current ≥ 7.8 A | REROUTE NOW if the hub detour is shorter than the remaining trip, else INSPECT AT HUB |
| 4 | `anomaly_compressor` and current < 7.8 A | INSPECT AT HUB (early or noisy signal) |
| 5 | `anomaly_temp` with no door event | INSPECT AT HUB |
| 6 | otherwise | CONTINUE |

The agent may never order a reroute unless rule 1 or rule 3 matched. Full prompt: [`sql/04-agent.sql`](sql/04-agent.sql).

## Demo scenario (synthetic fleet)

Six containers on Indian highway lanes: influenza vaccine, insulin pens, an oncology monoclonal antibody, frozen blood plasma, rotavirus vaccine and fresh blueberries. Each trip lasts 12 minutes and gets fresh shipment IDs, so every trip starts a clean anomaly model.

| Trip time | Injected event | Expected system response |
|---|---|---|
| 0:00–3:00 | All nominal | Anomaly models train (12 windows) |
| 3:00 | REEFER-0042 compressor starts degrading (vaccine still 5 °C) | `anomaly_compressor` → INSPECT, then REROUTE NOW to Nagpur |
| 4:30 | REEFER-0042 cooling can no longer keep up | Temperature begins to climb |
| 5:30 | REEFER-0017 door opened for 25 s (decoy) | `anomaly_temp` + door → CONTINUE, check seal |
| ~9:30 | REEFER-0042 crosses 8 °C | `excursion` → REROUTE NOW for quarantine |

## Run it

### Prerequisites
- A Confluent Cloud environment with a Flink compute pool, Schema Registry and the `llm_textgen_model` model. This project reuses the environment created by Confluent's [quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse) deploy (Agentic Pit Decisions lab).
- Python via [uv](https://docs.astral.sh/uv/).

### Steps
```bash
git clone https://github.com/AnishPrakash/coldchain-sentinel.git
cd coldchain-sentinel

# 1. Credentials (gitignored). Copy the card the quickstart deploy wrote:
cp ../quickstart-streamhouse/tmp/agentic-pit-decisions-card.env .env

# 2. Install and test
uv sync
uv run pytest                                   # 7 passed

# 3. Source tables (registers the Avro schemas the producer uses)
uv run reefer-sql --file sql/01-source-reefer-telemetry.sql sql/02-source-shipment-manifest.sql

# 4. Start the fleet (terminal 1, leave running)
uv run reefer-sim

# 5. State + anomalies, agent, decisions
uv run reefer-sql --file sql/03-reefer-state.sql sql/04-agent.sql sql/05-cold-chain-decisions.sql

# 6. Confluent Cloud > Topics > enable Lightning Tables on reefer_state and cold_chain_decisions

# 7. Control tower (terminal 2)
uv run reefer-tower
```

### Commands

| Command | What it does |
|---|---|
| `uv run reefer-sim` | Produces telemetry (1/s/container) and manifests (every 5 s) as Avro. `--once` runs one trip, `--dry-run` prints readings offline. |
| `uv run reefer-sql --file a.sql b.sql` | Submits SQL files to the Flink compute pool through the Statements REST API. |
| `uv run reefer-sql --exec "SELECT ..."` | Runs one statement and prints the rows, then deletes the probe. |
| `uv run reefer-sql --stop <statement-name>` | Stops a running statement. |
| `uv run reefer-tower` | Live console over Lightning Queries (`--once` for a single snapshot). |

### Useful queries
- [`sql/06-verify.sql`](sql/06-verify.sql): raw feed, windows + anomaly flags, the compressor-leads-temperature view, agent decisions.
- [`sql/07-lightning-queries.sql`](sql/07-lightning-queries.sql): Lightning Queries, for example every open reroute order:

```sql
SELECT container_id, product, action, value_at_risk_usd, minutes_to_excursion, nearest_hub, driver_instruction
FROM `cold_chain_decisions` WHERE action = 'REROUTE NOW' ORDER BY ts DESC LIMIT 20
```

## Data model

**`reefer_telemetry`** (append, 1 Hz per container): `shipment_id`, `container_id`, `temp_c`, `setpoint_c`, `compressor_amps`, `door_open`, `ambient_c`, `humidity_pct`, `event_time`

**`shipment_manifest`** (upsert, PK `shipment_id`): `product`, `category`, `units`, `cargo_value_usd`, `min_temp_c`, `max_temp_c`, `origin`, `destination`, `hours_to_destination`, `nearest_hub`, `hub_detour_hours`, `event_time`

**`reefer_state`** (10 s windows): averaged sensors, `peak_temp_c`, `door_opened`, manifest context, `anomaly_compressor`, `anomaly_temp`, `excursion`, `headroom_c`

**`cold_chain_decisions`**: the state columns plus `action`, `value_at_risk_usd`, `minutes_to_excursion`, `driver_instruction`, `condition_summary`, `reasoning`, `raw_response`

## Repository layout

```
coldchain/
  fleet.py        synthetic fleet (6 refrigerated containers, cargo, lanes, hubs)
  physics.py      reefer thermal model + injected compressor failure and door-open decoy
  simulator.py    reefer-sim: Avro producer for reefer_telemetry and shipment_manifest
  sql_runner.py   reefer-sql: Flink Statements REST client
  tower.py        reefer-tower: control-tower console over Lightning Queries
  config.py       reads .env
sql/
  01-02           source tables
  03              reefer_state: temporal join, windows, ML_DETECT_ANOMALIES x2, excursion
  04              reefer_dispatch_agent (CREATE AGENT)
  05              cold_chain_decisions (AI_RUN_AGENT on flagged windows only)
  06-07           verification and Lightning queries
tests/            leading-signal timing, SQL statement splitting
docs/tower.png    control tower screenshot
```

## Limitations

- Sensor data and failure physics are synthetic and time-compressed.
- The agent sees one window at a time; it estimates minutes to excursion from temperature headroom rather than a fitted trend.
- Hub capacity and transfer slots are not modelled yet; the agent always picks the manifest's nearest hub.

## Production path

- **Ingest:** real reefer telematics through a source connector (for example IBM MQ, MQTT or HTTP) instead of the simulator.
- **Context:** join hub capacity, driver hours and road ETAs into the agent's input so it picks the best hub, not just the nearest.
- **Act:** write `cold_chain_decisions` back to the transport management system and the driver app, and open a quality-assurance case automatically on every excursion.
- **History:** land `reefer_state` in Tableflow / Iceberg for lane-level failure analytics and model retraining.

## Credits

Producer and Flink patterns adapted from Confluent's [quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse) (Apache-2.0).
