-- cold_chain_decisions: the agent runs only on windows that raised a signal (cheaper, quieter), parsed into columns.
CREATE TABLE `cold_chain_decisions` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  rs.shipment_id, rs.container_id, rs.ts, rs.product, rs.category, rs.cargo_value_usd,
  rs.temp_c, rs.max_temp_c, rs.compressor_amps, rs.door_opened,
  rs.anomaly_compressor, rs.anomaly_temp, rs.excursion, rs.nearest_hub,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Action:\*{0,2}\s*([^\n]+)', 1)) AS action,
  CAST(REGEXP_EXTRACT(CAST(response AS STRING), 'Value At Risk USD:\*{0,2}\s*\$?([0-9]+)', 1) AS BIGINT) AS value_at_risk_usd,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), 'Minutes To Excursion:\*{0,2}\s*([^\n]+)', 1)) AS minutes_to_excursion,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), 'Driver Instruction:\*{0,2}\s*([^\n]+)', 1)) AS driver_instruction,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), 'Condition Summary:\*{0,2}\s*([^\n]+)', 1)) AS condition_summary,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), 'Reasoning:\*{0,2}\s*([\s\S]+?)$', 1)) AS reasoning,
  CAST(response AS STRING) AS raw_response
FROM `reefer_state` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ rs,
LATERAL TABLE(AI_RUN_AGENT(
  `reefer_dispatch_agent`,
  CONCAT(
    'CONTAINER ', rs.container_id, ' | shipment ', rs.shipment_id, '\n',
    'Cargo: ', rs.product, ' (', rs.category, '), ', CAST(rs.units AS STRING), ' units, value USD ', CAST(CAST(rs.cargo_value_usd AS BIGINT) AS STRING), '\n',
    'Lane: ', rs.origin, ' -> ', rs.destination, ' | hours_to_destination: ', CAST(rs.hours_to_destination AS STRING), '\n',
    'Nearest hub: ', rs.nearest_hub, ' | hub_detour_hours: ', CAST(rs.hub_detour_hours AS STRING), '\n',
    '\nSENSORS (10s window):\n',
    '  temp_c: ', CAST(rs.temp_c AS STRING), ' (peak ', CAST(rs.peak_temp_c AS STRING), ') allowed ', CAST(rs.min_temp_c AS STRING), ' to ', CAST(rs.max_temp_c AS STRING), ' | headroom_c: ', CAST(rs.headroom_c AS STRING), '\n',
    '  compressor_amps: ', CAST(rs.compressor_amps AS STRING), ' | door_opened: ', CAST(rs.door_opened AS STRING), '\n',
    '  ambient_c: ', CAST(rs.ambient_c AS STRING), ' | humidity_pct: ', CAST(rs.humidity_pct AS STRING), '\n',
    '\nSIGNALS:\n',
    '  anomaly_compressor: ', CAST(rs.anomaly_compressor AS STRING), '\n',
    '  anomaly_temp: ', CAST(rs.anomaly_temp AS STRING), '\n',
    '  excursion: ', CAST(rs.excursion AS STRING)
  ),
  MAP['debug', 'true']
))
WHERE rs.anomaly_compressor OR rs.anomaly_temp OR rs.excursion;
