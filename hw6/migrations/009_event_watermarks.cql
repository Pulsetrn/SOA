CREATE TABLE IF NOT EXISTS warehouse.event_watermarks (
    entity_type text,
    entity_id text,
    event_time timestamp,
    PRIMARY KEY ((entity_type, entity_id))
);
