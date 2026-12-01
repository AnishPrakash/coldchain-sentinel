-- Reefer telemetry: one reading per container per second (append-only).
CREATE TABLE IF NOT EXISTS `reefer_telemetry` (
  `shipment_id` STRING COMMENT 'Trip-unique shipment ID, join key to shipment_manifest',
  `container_id` STRING COMMENT 'Physical refrigerated container',
  `temp_c` DOUBLE COMMENT 'Cargo air temperature, Celsius',
  `setpoint_c` DOUBLE COMMENT 'Reefer unit setpoint, Celsius',
  `compressor_amps` DOUBLE COMMENT 'Compressor current draw, amps (leading failure signal)',
  `door_open` BOOLEAN COMMENT 'Door sensor',
  `ambient_c` DOUBLE COMMENT 'Outside air temperature, Celsius',
  `humidity_pct` DOUBLE COMMENT 'Relative humidity inside the box',
  `event_time` TIMESTAMP(3) COMMENT 'Sensor reading time',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '2' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);
