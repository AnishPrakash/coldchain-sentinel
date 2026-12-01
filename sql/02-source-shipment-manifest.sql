-- Shipment manifest: the latest version per shipment (upsert), the versioned side of the temporal join.
CREATE TABLE IF NOT EXISTS `shipment_manifest` (
  `shipment_id` STRING COMMENT 'Trip-unique shipment ID',
  `container_id` STRING COMMENT 'Physical refrigerated container',
  `product` STRING COMMENT 'Cargo description',
  `category` STRING COMMENT 'VACCINE | BIOLOGIC | INSULIN | PLASMA | PRODUCE',
  `units` INT COMMENT 'Doses / packs / units on board',
  `cargo_value_usd` DOUBLE COMMENT 'Declared cargo value, USD',
  `min_temp_c` DOUBLE COMMENT 'Lowest allowed temperature, Celsius',
  `max_temp_c` DOUBLE COMMENT 'Highest allowed temperature, Celsius',
  `origin` STRING COMMENT 'Origin city',
  `destination` STRING COMMENT 'Destination city',
  `hours_to_destination` DOUBLE COMMENT 'Remaining driving hours',
  `nearest_hub` STRING COMMENT 'Nearest cold-chain hub that can re-ice / transfer cargo',
  `hub_detour_hours` DOUBLE COMMENT 'Hours to reach that hub',
  `event_time` TIMESTAMP(3) COMMENT 'Manifest update time',
  -- 1 ms like race_standings: every row of a batch shares one timestamp, and rows equal to the watermark count as late.
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND,
  PRIMARY KEY (`shipment_id`) NOT ENFORCED
) DISTRIBUTED BY (`shipment_id`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);
