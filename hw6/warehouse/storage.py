import json
import logging
from collections import namedtuple
from datetime import timezone
from uuid import UUID

from cassandra import ConsistencyLevel
from cassandra.query import BatchStatement, BatchType, SimpleStatement

from .contract import event_from_json, event_json
from .domain import (
    ORDER_EVENTS,
    InvalidEvent,
    Stock,
    ordering_keys,
    plan_event,
    validate_event,
)

# CQL timestamps use microseconds. The single Kafka partition orders every state write.
WRITE_TIMESTAMP_BASE = 1_700_000_000_000_000
BACKFILL = "project_block_1_events"
BACKFILL_WATERMARKS = "initialize_event_watermarks"
Order = namedtuple("Order", ["status", "allocations"])


def applied_plan_keys(plan):
    keys = {("product", stock[0]) for stock in plan["stock"]}
    if plan["order"] is not None:
        keys.add(("order", plan["order"][0]))
    return sorted(keys)


class Warehouse:
    def __init__(self, session, on_write_error=None):
        self.session = session
        self.on_write_error = on_write_error
        self.select_product = self.prepare("""
            SELECT zone_id, available_quantity, reserved_quantity, order_reserved_quantity
            FROM warehouse.inventory_by_product WHERE product_id = ?
        """)
        self.select_order = self.prepare("""
            SELECT status, allocations FROM warehouse.orders_by_id WHERE order_id = ?
        """)
        self.select_application = self.prepare("""
            SELECT plan, applied FROM warehouse.event_applications WHERE event_id = ?
        """)
        self.create_application = self.prepare("""
            INSERT INTO warehouse.event_applications (event_id, plan, applied)
            VALUES (?, ?, false) IF NOT EXISTS
        """)
        self.create_application.serial_consistency_level = ConsistencyLevel.LOCAL_SERIAL
        self.mark_applied = self.prepare("""
            UPDATE warehouse.event_applications SET applied = true WHERE event_id = ?
        """)
        self.select_watermark = self.prepare("""
            SELECT event_time FROM warehouse.event_watermarks WHERE entity_type = ? AND entity_id = ?
        """)
        self.write_watermark = self.prepare("""
            INSERT INTO warehouse.event_watermarks (entity_type, entity_id, event_time)
            VALUES (?, ?, ?) USING TIMESTAMP ?
        """)
        self.select_migration = self.prepare(
            "SELECT name FROM warehouse.data_migrations WHERE name = ?"
        )
        self.complete_migration = self.prepare(
            "INSERT INTO warehouse.data_migrations (name) VALUES (?)"
        )
        self.write_pair = self.prepare("""
            INSERT INTO warehouse.inventory_by_product_zone
            (product_id, zone_id, available_quantity, reserved_quantity)
            VALUES (?, ?, ?, ?) USING TIMESTAMP ?
        """)
        self.write_product = self.prepare("""
            INSERT INTO warehouse.inventory_by_product
            (product_id, zone_id, available_quantity, reserved_quantity,
             order_reserved_quantity, total_available, total_reserved)
            VALUES (?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?
        """)
        self.write_zone = self.prepare("""
            INSERT INTO warehouse.inventory_by_zone
            (zone_id, product_id, available_quantity, reserved_quantity)
            VALUES (?, ?, ?, ?) USING TIMESTAMP ?
        """)
        self.write_order = self.prepare("""
            INSERT INTO warehouse.orders_by_id (order_id, status, allocations)
            VALUES (?, ?, ?) USING TIMESTAMP ?
        """)
        self.write_history = self.prepare("""
            INSERT INTO warehouse.received_events
            (event_id, event_type, event_time, payload, kafka_partition, kafka_offset, supplier_id)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """)

    def prepare(self, cql):
        statement = self.session.prepare(cql)
        statement.consistency_level = ConsistencyLevel.QUORUM
        return statement

    def execute_write(self, statement, params=None):
        try:
            return self.session.execute(statement, params)
        except Exception:
            if self.on_write_error is not None:
                self.on_write_error()
            raise

    def product(self, product_id):
        return {
            row.zone_id: Stock(
                row.available_quantity,
                row.reserved_quantity,
                row.order_reserved_quantity,
            )
            for row in self.session.execute(self.select_product, (product_id,))
        }

    def order(self, order_id):
        row = self.session.execute(self.select_order, (order_id,)).one()
        if row is not None:
            return Order(row.status, json.loads(row.allocations))
        return None

    def is_stale(self, key, timestamp):
        row = self.session.execute(self.select_watermark, key).one()
        return row is not None and timestamp <= row.event_time.replace(
            tzinfo=timezone.utc
        )

    def draft_plan(self, event, offset, check_event_time):
        validate_event(event)
        order = (
            self.order(event["order_id"])
            if event["event_type"] in ORDER_EVENTS
            else None
        )
        keys = ordering_keys(event, order) if check_event_time else []
        stale = any(self.is_stale(key, event["timestamp"]) for key in keys)
        if stale:
            plan = {"stock": [], "order": None, "watermarks": [], "result": "Stale"}
        else:
            plan = plan_event(event, self.product, order)
            plan.update(watermarks=keys, result="Processed")
        plan.update(event=event_json(event), offset=offset)
        return plan

    def write(self, event_id, plan):
        offset = plan["offset"]
        timestamp = WRITE_TIMESTAMP_BASE + offset
        batch = BatchStatement(
            batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM
        )
        for stock in plan["stock"]:
            product_id, zone_id, available, reserved, *_ = stock
            batch.add(
                self.write_pair, (product_id, zone_id, available, reserved, timestamp)
            )
            batch.add(self.write_product, (*stock, timestamp))
            batch.add(
                self.write_zone, (zone_id, product_id, available, reserved, timestamp)
            )
        if plan["order"] is not None:
            order_id, status, allocations = plan["order"]
            batch.add(
                self.write_order, (order_id, status, json.dumps(allocations), timestamp)
            )

        event = event_from_json(plan["event"])
        # Avro decoding retains the writer schema's fields. V1 omits supplier_id.
        supplier_id = None
        if event["event_type"] == "PRODUCT_RECEIVED" and "supplier_id" in event:
            supplier_id = event["supplier_id"]
        for key in plan["watermarks"]:
            batch.add(self.write_watermark, (*key, event["timestamp"], timestamp))
        batch.add(
            self.write_history,
            (
                event_id,
                event["event_type"],
                event["timestamp"],
                plan["event"],
                0,
                offset,
                supplier_id,
            ),
        )
        self.execute_write(batch)

    def apply(self, event, partition, offset, *, check_event_time=True):
        if partition != 0:
            raise RuntimeError("Warehouse writes require one Kafka partition")
        try:
            event_id = UUID(event["event_id"])
        except (KeyError, ValueError, TypeError, AttributeError) as error:
            raise InvalidEvent("event_id must be a UUID") from error

        application = self.session.execute(self.select_application, (event_id,)).one()
        if application is None:
            plan = self.draft_plan(event, offset, check_event_time)
            claim = self.execute_write(
                self.create_application, (event_id, json.dumps(plan))
            )
            if not claim.was_applied:
                application = self.session.execute(
                    self.select_application, (event_id,)
                ).one()
                if application is None:
                    raise RuntimeError(
                        f"Saved plan for event {event_id} is unavailable"
                    )
        if application is not None:
            if application.applied:
                return "Duplicate"
            # A previous attempt may have partially written. Replay the exact values.
            plan = json.loads(application.plan)
            if "watermarks" not in plan:
                timestamp = event_from_json(plan["event"])["timestamp"]
                plan["watermarks"] = [
                    key
                    for key in applied_plan_keys(plan)
                    if not self.is_stale(key, timestamp)
                ]

        self.write(event_id, plan)
        self.execute_write(self.mark_applied, (event_id,))
        return plan.get("result", "Processed")

    def backfill_archived_events(self):
        if self.session.execute(self.select_migration, (BACKFILL,)).one() is not None:
            return 0

        query = SimpleStatement(
            "SELECT payload, kafka_partition, kafka_offset FROM warehouse.received_events",
            consistency_level=ConsistencyLevel.QUORUM,
        )
        rows = sorted(self.session.execute(query), key=lambda row: row.kafka_offset)
        restored = 0
        for row in rows:
            try:
                self.apply(
                    event_from_json(row.payload),
                    row.kafka_partition,
                    row.kafka_offset,
                    check_event_time=False,
                )
            except InvalidEvent as error:
                logging.warning(
                    "Archived event at offset %s was skipped: %s",
                    row.kafka_offset,
                    error,
                )
            else:
                restored += 1

        self.session.execute(self.complete_migration, (BACKFILL,))
        return restored

    def backfill_watermarks(self):
        if (
            self.session.execute(self.select_migration, (BACKFILL_WATERMARKS,)).one()
            is not None
        ):
            return 0

        query = SimpleStatement(
            "SELECT plan, applied FROM warehouse.event_applications",
            consistency_level=ConsistencyLevel.QUORUM,
        )
        watermarks = {}
        for row in self.session.execute(query):
            if not row.applied:
                continue
            plan = json.loads(row.plan)
            event_time = event_from_json(plan["event"])["timestamp"]
            for key in applied_plan_keys(plan):
                previous_time, previous_offset = watermarks.get(
                    key, (event_time, plan["offset"])
                )
                watermarks[key] = (
                    max(previous_time, event_time),
                    max(previous_offset, plan["offset"]),
                )

        for key, (event_time, offset) in watermarks.items():
            self.session.execute(
                self.write_watermark, (*key, event_time, WRITE_TIMESTAMP_BASE + offset)
            )
        self.session.execute(self.complete_migration, (BACKFILL_WATERMARKS,))
        return len(watermarks)
