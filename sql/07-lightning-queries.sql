-- Lightning Queries (enable Lightning Tables on reefer_state and cold_chain_decisions first).
-- Lightning: max 200 rows, no GROUP BY / COUNT / OFFSET. WHERE supports = < <= > >= IN LIKE.

-- Control tower: every open reroute order, newest first
SELECT container_id, product, action, value_at_risk_usd, minutes_to_excursion, nearest_hub, driver_instruction
FROM `cold_chain_decisions` WHERE action = 'REROUTE NOW' ORDER BY ts DESC LIMIT 20

-- Was the door alarm on REEFER-0017 a real problem?
SELECT ts, action, condition_summary, reasoning FROM `cold_chain_decisions`
WHERE container_id = 'REEFER-0017' ORDER BY ts DESC LIMIT 5

-- Live state of one container
SELECT ts, temp_c, compressor_amps, anomaly_compressor, anomaly_temp, excursion, headroom_c
FROM `reefer_state` WHERE container_id = 'REEFER-0042' ORDER BY ts DESC LIMIT 10
