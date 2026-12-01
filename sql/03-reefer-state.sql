-- reefer_state: 10-second windows per shipment, enriched with the manifest, with two anomaly detectors:
--   anomaly_compressor  compressor current above its learned band (LEADING signal)
--   anomaly_temp        cargo temperature above its learned band
--   excursion           hard breach of the manifest's allowed range (cargo compromised)
CREATE TABLE `reefer_state` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
WITH enriched AS (
  SELECT
    t.shipment_id, t.container_id, t.event_time,
    t.temp_c, t.setpoint_c, t.compressor_amps, t.door_open, t.ambient_c, t.humidity_pct,
    m.product, m.category, m.units, m.cargo_value_usd, m.min_temp_c, m.max_temp_c,
    m.origin, m.destination, m.hours_to_destination, m.nearest_hub, m.hub_detour_hours
  FROM `reefer_telemetry` t
  JOIN `shipment_manifest` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ FOR SYSTEM_TIME AS OF t.event_time AS m
    ON t.shipment_id = m.shipment_id
),
windowed AS (
  SELECT
    window_start, window_end, window_time, shipment_id,
    MAX(container_id) AS container_id,
    AVG(temp_c) AS temp_c, MAX(temp_c) AS peak_temp_c, MAX(setpoint_c) AS setpoint_c,
    AVG(compressor_amps) AS compressor_amps,
    MAX(CASE WHEN door_open THEN 1 ELSE 0 END) AS door_opened,
    AVG(ambient_c) AS ambient_c, AVG(humidity_pct) AS humidity_pct,
    MAX(product) AS product, MAX(category) AS category, MAX(units) AS units,
    MAX(cargo_value_usd) AS cargo_value_usd, MAX(min_temp_c) AS min_temp_c, MAX(max_temp_c) AS max_temp_c,
    MAX(origin) AS origin, MAX(destination) AS destination, MIN(hours_to_destination) AS hours_to_destination,
    MAX(nearest_hub) AS nearest_hub, MAX(hub_detour_hours) AS hub_detour_hours
  FROM TABLE(TUMBLE(TABLE enriched, DESCRIPTOR(event_time), INTERVAL '10' SECOND))
  GROUP BY window_start, window_end, window_time, shipment_id
),
anomaly AS (
  SELECT *,
    ML_DETECT_ANOMALIES(compressor_amps, window_time,
      JSON_OBJECT('minTrainingSize' VALUE 12, 'maxTrainingSize' VALUE 60, 'confidencePercentage' VALUE 99.9, 'enableStl' VALUE FALSE))
      OVER (PARTITION BY shipment_id ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS amps_result,
    ML_DETECT_ANOMALIES(temp_c, window_time,
      JSON_OBJECT('minTrainingSize' VALUE 12, 'maxTrainingSize' VALUE 60, 'confidencePercentage' VALUE 99.9, 'enableStl' VALUE FALSE))
      OVER (PARTITION BY shipment_id ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS temp_result
  FROM windowed
)
SELECT
  shipment_id, container_id, window_end AS ts,
  product, category, units, cargo_value_usd, origin, destination,
  ROUND(temp_c, 2) AS temp_c, ROUND(peak_temp_c, 2) AS peak_temp_c, setpoint_c, min_temp_c, max_temp_c,
  ROUND(compressor_amps, 2) AS compressor_amps, door_opened,
  ROUND(ambient_c, 1) AS ambient_c, ROUND(humidity_pct, 1) AS humidity_pct,
  hours_to_destination, nearest_hub, hub_detour_hours,
  CASE WHEN amps_result.is_anomaly AND amps_result.actual_value > amps_result.upper_bound THEN true ELSE false END AS anomaly_compressor,
  CASE WHEN temp_result.is_anomaly AND temp_result.actual_value > temp_result.upper_bound THEN true ELSE false END AS anomaly_temp,
  CASE WHEN peak_temp_c > max_temp_c OR temp_c < min_temp_c THEN true ELSE false END AS excursion,
  ROUND(max_temp_c - temp_c, 2) AS headroom_c
FROM anomaly;
