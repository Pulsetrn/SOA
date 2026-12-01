import json
import logging
from collections import namedtuple
from uuid import UUID

from cassandra import ConsistencyLevel
from cassandra.query import BatchStatement, BatchType, SimpleStatement

from .contract import event_from_json, event_json
from .domain import InvalidEvent, Stock, plan_event

# CQL timestamps use microseconds. The single Kafka partition orders every state write.
WRITE_TIMESTAMP_BASE = 1_700_000_000_000_000
BACKFILL = "project_block_1_events"
Order = namedtuple("Order", ["status", "allocations"])


class Warehouse:
    def __init__(self, session):
        self.session = session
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
            (event_id, event_type, event_time, payload, kafka_partition, kafka_offset)
            VALUES (?, ?, ?, ?, ?, ?)
        """)

    def prepare(self, cql):
        statement = self.session.prepare(cql)
        statement.consistency_level = ConsistencyLevel.QUORUM
        return statement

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
        batch.add(
            self.write_history,
            (
                event_id,
                event["event_type"],
                event["timestamp"],
                plan["event"],
                0,
                offset,
            ),
        )
        self.session.execute(batch)

    def apply(self, event, partition, offset):
        if partition != 0:
            raise RuntimeError("Warehouse writes require one Kafka partition")
        try:
            event_id = UUID(event["event_id"])
        except (KeyError, ValueError, TypeError) as error:
            raise InvalidEvent("event_id must be a UUID") from error

        application = self.session.execute(self.select_application, (event_id,)).one()
        if application is None:
            plan = plan_event(event, self.product, self.order)
            plan.update(event=event_json(event), offset=offset)
            claim = self.session.execute(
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

        self.write(event_id, plan)
        self.session.execute(self.mark_applied, (event_id,))
        return "Processed"

    def backfill_archived_events(self):
        check = self.prepare(
            "SELECT name FROM warehouse.data_migrations WHERE name = ?"
        )
        if self.session.execute(check, (BACKFILL,)).one() is not None:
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
                    event_from_json(row.payload), row.kafka_partition, row.kafka_offset
                )
            except InvalidEvent as error:
                logging.warning(
                    "Archived event at offset %s was skipped: %s",
                    row.kafka_offset,
                    error,
                )
            else:
                restored += 1

        done = self.prepare("INSERT INTO warehouse.data_migrations (name) VALUES (?)")
        self.session.execute(done, (BACKFILL,))
        return restored
