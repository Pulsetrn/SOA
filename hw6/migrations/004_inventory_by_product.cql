CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text,
    zone_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    order_reserved_quantity bigint,
    total_available bigint STATIC,
    total_reserved bigint STATIC,
    PRIMARY KEY (product_id, zone_id)
);
