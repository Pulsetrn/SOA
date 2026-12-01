CREATE TABLE IF NOT EXISTS warehouse.orders_by_id (
    order_id text PRIMARY KEY,
    status text,
    allocations text
);
