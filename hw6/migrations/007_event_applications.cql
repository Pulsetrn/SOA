CREATE TABLE IF NOT EXISTS warehouse.event_applications (
    event_id uuid PRIMARY KEY,
    plan text,
    applied boolean
);
