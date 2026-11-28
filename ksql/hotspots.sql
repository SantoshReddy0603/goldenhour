-- Optional, not deployed on Condense (needs a KSQL node). Replace PREFIX with the team topic prefix (e.g. wake-up-neo_).
-- Stream over the enriched telemetry topic.
CREATE STREAM IF NOT EXISTS enriched (
  vehicle_id VARCHAR,
  ts BIGINT,
  lat DOUBLE,
  lon DOUBLE,
  speed_kmph DOUBLE,
  harsh VARCHAR,
  zone VARCHAR,
  cell VARCHAR
) WITH (
  KAFKA_TOPIC = 'PREFIX.telemetry.enriched',
  VALUE_FORMAT = 'JSON',
  TIMESTAMP = 'ts'
);

-- Harsh events per geohash-6 cell in 5 minute tumbling windows.
CREATE TABLE IF NOT EXISTS hotspots WITH (
  KAFKA_TOPIC = 'PREFIX.hotspots',
  VALUE_FORMAT = 'JSON'
) AS
SELECT
  cell,
  WINDOWSTART AS window_start,
  WINDOWEND AS window_end,
  COUNT(*) AS harsh_count,
  LATEST_BY_OFFSET(lat) AS lat,
  LATEST_BY_OFFSET(lon) AS lon
FROM enriched
WINDOW TUMBLING (SIZE 5 MINUTES)
WHERE harsh IS NOT NULL
GROUP BY cell
EMIT CHANGES;
