# <Project name> — real-time cold-chain sentinel on Confluent Intelligence

> One-line pitch: <write yours>

<!-- Put the Stream Lineage screenshot here: docs/cold-chain/lineage.png -->

## The problem
<!-- WRITE THIS YOURSELF. Who loses what, how often, why current alarms are too late.
     Use one real, sourced figure and link it. -->

## What it does
<!-- 3 bullets in your words: detect early, decide, act -->

## Architecture

```mermaid
flowchart LR
  R[Reefer sensors\nreefer-sim] -->|reefer_telemetry| T[(Kafka)]
  M[Shipment system\nreefer-sim] -->|shipment_manifest upsert| T
  T --> J[Flink: temporal join\n10s windows]
  J --> A[ML_DETECT_ANOMALIES\ncompressor amps + temp]
  A -->|reefer_state| S[(Kafka + Lightning Table)]
  S -->|only flagged windows| G[Streaming Agent\nreefer_dispatch_agent\nAI_RUN_AGENT]
  G -->|cold_chain_decisions| D[(Kafka + Lightning Table)]
  S --> C[reefer-tower\nLightning Queries]
  D --> C
```

| Layer | Confluent feature | Object |
|---|---|---|
| Ingest | Kafka + Schema Registry (Avro) | `reefer_telemetry`, `shipment_manifest` |
| Enrich | Flink temporal join + tumbling windows | `reefer_state` |
| Detect | `ML_DETECT_ANOMALIES` (two signals) | `anomaly_compressor`, `anomaly_temp` |
| Decide | Streaming Agent on Confluent-hosted Claude | `reefer_dispatch_agent` → `cold_chain_decisions` |
| Serve | Lightning Tables + Lightning Queries | `reefer-tower` console |

## Why it is different
<!-- Your words: leading signal (compressor current) vs lagging signal (temperature);
     agent only wakes on signals; decision is an instruction, not an alarm. -->

## Demo scenario (synthetic data)
| Time | What happens | What the system does |
|---|---|---|
| 0–3 min | 6 containers nominal | anomaly models train (12 windows) |
| ~3 min | REEFER-0042 compressor starts failing, temperature still in range | `anomaly_compressor` → agent: REROUTE NOW to Nagpur hub |
| ~5.5 min | REEFER-0017 door opened 25 s (decoy) | `anomaly_temp` + door → agent: CONTINUE, driver checks seal |
| ~6 min | REEFER-0042 temperature starts climbing | `anomaly_temp` fires minutes after the compressor did |
| ~9.5 min | REEFER-0042 exceeds 8 °C | `excursion` → quarantine |

## Run it
Prerequisites: Confluent Cloud environment created by the Confluent `quickstart-streamhouse` deploy (Agentic Pit Decisions lab), which provides the Flink compute pool, Schema Registry and the `llm_textgen_model` model. Python via `uv`.

```bash
cp ../quickstart-streamhouse/tmp/agentic-pit-decisions-card.env .env   # credentials (gitignored)
uv sync
uv run reefer-sql --file sql/01-source-reefer-telemetry.sql sql/02-source-shipment-manifest.sql
uv run reefer-sim                                   # terminal 1, leave running
uv run reefer-sql --file sql/03-reefer-state.sql sql/04-agent.sql sql/05-cold-chain-decisions.sql
# Enable Lightning Tables on reefer_state and cold_chain_decisions (Confluent Cloud > Topics)
uv run reefer-tower                                 # terminal 2
```

## Repository layout
```
coldchain/
  fleet.py        synthetic fleet (6 refrigerated containers)
  physics.py      reefer thermal model + injected compressor failure and door-open decoy
  simulator.py    reefer-sim: Avro producer for reefer_telemetry and shipment_manifest
  sql_runner.py   reefer-sql: submits sql/*.sql through the Flink Statements REST API
  tower.py        reefer-tower: control-tower console over Lightning Queries
  config.py       reads .env
sql/              01-02 sources, 03 state + anomalies, 04 agent, 05 decisions, 06 verify, 07 Lightning
tests/            leading-signal timing, SQL file splitting
```

## Measured results
<!-- Fill from YOUR run: minutes between first compressor anomaly and excursion,
     cargo value flagged, number of agent calls vs windows processed. -->

## Production path
<!-- e.g. IBM MQ / telematics gateway source connector, hub-capacity table joined into the agent,
     watsonx.data for history, write-back to a TMS. Your words. -->

## Credits
Producer and Flink patterns adapted from Confluent quickstart-streamhouse (Apache-2.0).
