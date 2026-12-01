CREATE TABLE IF NOT EXISTS warehouse.received_events (
    event_id uuid PRIMARY KEY,
    event_type text,
    event_time timestamp,
    payload text,
    kafka_partition int,
    kafka_offset bigint
);
