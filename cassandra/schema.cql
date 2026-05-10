CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {
  'class': 'NetworkTopologyStrategy',
  'dc1': 3
}
AND durable_writes = true;

USE warehouse;

CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity int,
    reserved_quantity int,
    last_updated timestamp,
    last_event_id text,
    last_event_version bigint,
    supplier_id text,
    PRIMARY KEY ((product_id, zone_id))
) WITH comment = 'Inventory state per product per zone - main state table';

CREATE TABLE IF NOT EXISTS inventory_by_product (
    product_id text,
    zone_id text,
    available_quantity int,
    reserved_quantity int,
    last_updated timestamp,
    supplier_id text,
    PRIMARY KEY (product_id, zone_id)
) WITH CLUSTERING ORDER BY (zone_id ASC)
AND comment = 'Inventory grouped by product - denormalized for product queries';

CREATE TABLE IF NOT EXISTS inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity int,
    reserved_quantity int,
    last_updated timestamp,
    supplier_id text,
    PRIMARY KEY (zone_id, product_id)
) WITH CLUSTERING ORDER BY (product_id ASC)
AND comment = 'Inventory grouped by zone - denormalized for zone queries';

CREATE TABLE IF NOT EXISTS orders (
    order_id text,
    status text,
    created_at timestamp,
    completed_at timestamp,
    last_updated timestamp,
    PRIMARY KEY (order_id)
) WITH comment = 'Order state tracking';

CREATE TABLE IF NOT EXISTS order_items (
    order_id text,
    product_id text,
    zone_id text,
    quantity int,
    PRIMARY KEY (order_id, product_id)
) WITH comment = 'Order line items';

CREATE TABLE IF NOT EXISTS processed_events (
    event_id text,
    event_type text,
    processed_at timestamp,
    partition int,
    offset bigint,
    PRIMARY KEY (event_id)
) WITH default_time_to_live = 604800
AND comment = 'Idempotency tracking - stores processed event IDs';

CREATE TABLE IF NOT EXISTS event_history (
    product_id text,
    event_timestamp timestamp,
    event_id text,
    event_type text,
    zone_id text,
    quantity int,
    event_version bigint,
    PRIMARY KEY (product_id, event_timestamp)
) WITH CLUSTERING ORDER BY (event_timestamp DESC)
AND comment = 'Event audit log per product';

CREATE INDEX IF NOT EXISTS idx_orders_status ON orders (status);

DESCRIBE KEYSPACE warehouse;
