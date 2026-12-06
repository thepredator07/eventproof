-- Where each receipt came from, so ordering and causality evidence does not rely on row order alone.
ALTER TABLE processed_events ADD COLUMN kafka_partition INT;
ALTER TABLE processed_events ADD COLUMN kafka_offset BIGINT;
