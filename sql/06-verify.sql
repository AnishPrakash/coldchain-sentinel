-- Run these one at a time in the SQL workspace (click Stop when done to free the compute pool).

-- 1. Raw feed is arriving
SELECT container_id, temp_c, compressor_amps, door_open, event_time FROM `reefer_telemetry`;

-- 2. Windows + anomaly flags (a row per container every 10s; flags stay false for the first ~2 min while the model trains)
SELECT container_id, ts, temp_c, compressor_amps, door_opened, anomaly_compressor, anomaly_temp, excursion, headroom_c
FROM `reefer_state`;

-- 3. The lead time: compressor anomaly fires minutes before the temperature one
SELECT container_id, ts, temp_c, compressor_amps, anomaly_compressor, anomaly_temp, excursion
FROM `reefer_state` WHERE container_id = 'REEFER-0042';

-- 4. Agent decisions
SELECT container_id, ts, action, value_at_risk_usd, minutes_to_excursion, driver_instruction, reasoning
FROM `cold_chain_decisions`;
