from dataclasses import dataclass
from datetime import datetime


class InvalidEvent(ValueError):
    pass


ORDER_EVENTS = {"ORDER_CREATED", "ORDER_COMPLETED"}
STOCK_EVENTS = {
    "PRODUCT_RECEIVED",
    "PRODUCT_SHIPPED",
    "PRODUCT_MOVED",
    "PRODUCT_RESERVED",
    "PRODUCT_RELEASED",
    "INVENTORY_COUNTED",
}


def identifier(value, field):
    if not isinstance(value, str) or not value.strip():
        raise InvalidEvent(f"{field} must be a non-empty string")
    return value


def quantity(value, field="quantity", minimum=1):
    if type(value) is not int or value < minimum:
        raise InvalidEvent(f"{field} must be an integer >= {minimum}")
    return value


def validate_event(event):
    if not isinstance(event, dict):
        raise InvalidEvent("An event must be an Avro record")
    timestamp = event.get("timestamp")
    if not isinstance(timestamp, datetime) or timestamp.utcoffset() is None:
        raise InvalidEvent("timestamp must be an Avro timestamp with a timezone")

    kind = event.get("event_type")
    if not isinstance(kind, str) or kind not in ORDER_EVENTS | STOCK_EVENTS:
        raise InvalidEvent(f"Unsupported event_type: {kind!r}")
    try:
        if kind in ORDER_EVENTS:
            identifier(event["order_id"], "order_id")
            if kind == "ORDER_CREATED":
                if not isinstance(event["items"], list) or not event["items"]:
                    raise InvalidEvent("An order must contain at least one item")
                for item in event["items"]:
                    identifier(item["product_id"], "product_id")
                    quantity(item["quantity"])
                    if item["zone_id"] is not None:
                        identifier(item["zone_id"], "zone_id")
        else:
            identifier(event["product_id"], "product_id")
            if kind == "PRODUCT_RECEIVED" and event.get("supplier_id") is not None:
                identifier(event["supplier_id"], "supplier_id")
            if kind == "PRODUCT_MOVED":
                source = identifier(event["from_zone_id"], "from_zone_id")
                target = identifier(event["to_zone_id"], "to_zone_id")
                if source == target:
                    raise InvalidEvent("Source and target zones must differ")
            else:
                identifier(event["zone_id"], "zone_id")
            if kind == "INVENTORY_COUNTED":
                quantity(event["counted_quantity"], "counted_quantity", minimum=0)
            else:
                quantity(event["quantity"])
    except (KeyError, TypeError) as error:
        raise InvalidEvent(f"Invalid fields for {kind}: {error}") from error


def ordering_keys(event, existing_order):
    kind = event["event_type"]
    if kind not in ORDER_EVENTS:
        return [("product", event["product_id"])]
    if kind == "ORDER_CREATED":
        products = {item["product_id"] for item in event["items"]}
    elif existing_order is not None:
        products = {line[0] for line in existing_order.allocations}
    else:
        products = set()
    return [
        ("order", event["order_id"]),
        *(("product", sku) for sku in sorted(products)),
    ]


@dataclass(frozen=True)
class Stock:
    available: int = 0
    reserved: int = 0
    order_reserved: int = 0


class StockChanges:
    def __init__(self, read_product):
        self.read_product = read_product
        self.products = {}
        self.changed = set()

    def zones(self, product_id):
        if product_id not in self.products:
            self.products[product_id] = self.read_product(product_id)
        return self.products[product_id]

    def update(
        self,
        product_id,
        zone_id,
        *,
        available=0,
        reserved=0,
        order_reserved=0,
        counted=None,
    ):
        zones = self.zones(product_id)
        previous = zones.get(zone_id, Stock())
        next_stock = Stock(
            previous.available + available if counted is None else counted,
            previous.reserved + reserved,
            previous.order_reserved + order_reserved,
        )
        if next_stock.available < 0:
            raise InvalidEvent(
                f"Insufficient available stock for {product_id} in {zone_id}"
            )
        if not 0 <= next_stock.order_reserved <= next_stock.reserved:
            raise InvalidEvent(
                f"Insufficient matching reservation for {product_id} in {zone_id}"
            )
        zones[zone_id] = next_stock
        self.changed.add((product_id, zone_id))

    def rows(self):
        rows = []
        totals = {
            product_id: (
                sum(stock.available for stock in zones.values()),
                sum(stock.reserved for stock in zones.values()),
            )
            for product_id, zones in self.products.items()
        }
        for product_id, zone_id in sorted(self.changed):
            stock = self.products[product_id][zone_id]
            rows.append(
                (
                    product_id,
                    zone_id,
                    stock.available,
                    stock.reserved,
                    stock.order_reserved,
                    *totals[product_id],
                )
            )
        return rows


def reserve_order(event, changes, existing):
    if existing is not None:
        raise InvalidEvent(f"Order {event['order_id']} already exists")
    allocations = []
    # Allocate explicit zones first, so flexible items cannot consume their stock.
    for item in sorted(event["items"], key=lambda item: item["zone_id"] is None):
        product_id = item["product_id"]
        remaining = item["quantity"]
        if item["zone_id"] is None:
            candidates = sorted(changes.zones(product_id))
        else:
            candidates = [item["zone_id"]]

        for zone_id in candidates:
            available = changes.zones(product_id).get(zone_id, Stock()).available
            take = min(available, remaining)
            if take:
                changes.update(
                    product_id,
                    zone_id,
                    available=-take,
                    reserved=take,
                    order_reserved=take,
                )
                allocations.append((product_id, zone_id, take))
                remaining -= take
            if remaining == 0:
                break
        if remaining:
            raise InvalidEvent(
                f"Insufficient available stock for {product_id} in order {event['order_id']}"
            )
    return allocations


def change_order(event, changes, existing):
    order_id = event["order_id"]
    if event["event_type"] == "ORDER_CREATED":
        return (order_id, "CREATED", reserve_order(event, changes, existing))
    if existing is None or existing.status != "CREATED":
        raise InvalidEvent(f"Order {order_id} must have status CREATED")

    for product_id, zone_id, units in existing.allocations:
        changes.update(product_id, zone_id, reserved=-units, order_reserved=-units)
    return (order_id, "COMPLETED", existing.allocations)


def change_inventory(event, changes):
    kind = event["event_type"]
    product_id = event["product_id"]
    if kind == "PRODUCT_MOVED":
        source = event["from_zone_id"]
        target = event["to_zone_id"]
        units = event["quantity"]
        changes.update(product_id, source, available=-units)
        changes.update(product_id, target, available=units)
        return

    zone_id = event["zone_id"]
    if kind == "INVENTORY_COUNTED":
        changes.update(product_id, zone_id, counted=event["counted_quantity"])
        return

    units = event["quantity"]
    available, reserved = {
        "PRODUCT_RECEIVED": (units, 0),
        "PRODUCT_SHIPPED": (-units, 0),
        "PRODUCT_RESERVED": (-units, units),
        "PRODUCT_RELEASED": (units, -units),
    }[kind]
    changes.update(product_id, zone_id, available=available, reserved=reserved)


def plan_event(event, read_product, existing_order):
    changes = StockChanges(read_product)
    order = None
    if event["event_type"] in ORDER_EVENTS:
        order = change_order(event, changes, existing_order)
    else:
        change_inventory(event, changes)
    return {"stock": changes.rows(), "order": order}
