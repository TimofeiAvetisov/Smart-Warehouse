import json
from collections import defaultdict
from pathlib import Path

from cassandra import ConsistencyLevel, DriverException
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT, NoHostAvailable
from cassandra.query import BatchStatement, BatchType

from events import EVENT_TYPES, InvalidEvent
from monitor import WRITE_ERRORS

CASSANDRA_ERRORS = (DriverException, NoHostAvailable)
QUANTITY_CHANGES = {
    "PRODUCT_RECEIVED": (1, 0),
    "PRODUCT_SHIPPED": (-1, 0),
    "PRODUCT_RESERVED": (-1, 1),
    "PRODUCT_RELEASED": (1, -1),
}


def required(data, field):
    value = data[field]
    if not value:
        raise InvalidEvent(f"Missing {field}")
    return value


def quantity(value, minimum=1):
    if value is None or value < minimum:
        raise InvalidEvent(f"Invalid quantity: {value} (minimum {minimum})")
    return value


class Store:
    def __init__(self, session):
        self.session = session
        for path in sorted(Path(__file__).with_name("migrations").glob("*.cql")):
            for statement in path.read_text(encoding="utf-8").split(";"):
                if statement.strip():
                    session.execute(statement)

        session.set_keyspace("warehouse")
        self.read_zone = session.prepare(
            "SELECT available_quantity, reserved_quantity FROM inventory_by_product_zone "
            "WHERE product_id = ? AND zone_id = ?"
        )
        self.read_product = session.prepare(
            "SELECT total_available, total_reserved, last_event_time FROM inventory_by_product WHERE product_id = ?"
        )
        self.read_order = session.prepare(
            "SELECT status, items, last_event_time FROM orders WHERE order_id = ?"
        )
        self.read_event = session.prepare(
            "SELECT status, plan FROM processed_events WHERE event_id = ?"
        )
        self.save_event = session.prepare(
            "INSERT INTO processed_events "
            "(event_id, event_type, product_id, event_timestamp, schema_version, supplier_id, status, plan) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
        )
        self.finish_event = session.prepare(
            "UPDATE processed_events SET status = 'APPLIED', plan = null WHERE event_id = ?"
        )
        self.write_product_zone = session.prepare(
            "INSERT INTO inventory_by_product_zone "
            "(product_id, zone_id, available_quantity, reserved_quantity) VALUES (?, ?, ?, ?)"
        )
        self.write_zone_product = session.prepare(
            "INSERT INTO inventory_by_zone "
            "(product_id, zone_id, available_quantity, reserved_quantity) VALUES (?, ?, ?, ?)"
        )
        self.write_product = session.prepare(
            "INSERT INTO inventory_by_product "
            "(product_id, total_available, total_reserved, last_event_time) VALUES (?, ?, ?, ?)"
        )
        self.write_order = session.prepare(
            "INSERT INTO orders (order_id, status, items, last_event_time) VALUES (?, ?, ?, ?)"
        )

    def health(self):
        self.session.execute(self.read_event, ("health-probe",), timeout=2)

    def write(self, statement, values=None):
        try:
            self.session.execute(statement, values)
        except CASSANDRA_ERRORS:
            WRITE_ERRORS.inc()
            raise

    def apply(self, event, version):
        event_id = required(event, "event_id")
        saved = self.session.execute(self.read_event, (event_id,)).one()
        if saved and saved.status != "PENDING":
            return "duplicate"

        if saved:
            plan = json.loads(saved.plan)
        else:
            plan = self.plan(event)
            supplier = event["supplier_id"] if version == 2 and event["event_type"] == "PRODUCT_RECEIVED" else None
            self.write(self.save_event, (
                event_id, event["event_type"], event["product_id"], event["timestamp"], version, supplier,
                "PENDING" if plan else "IGNORED", json.dumps(plan) if plan else None,
            ))
            if plan is None:
                return "stale"

        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        for row in plan["zones"]:
            batch.add(self.write_product_zone, row)
            batch.add(self.write_zone_product, row)
        for row in plan["products"]:
            batch.add(self.write_product, row)
        if plan["order"]:
            order_id, status, items, timestamp = plan["order"]
            batch.add(self.write_order, (order_id, status, [tuple(item) for item in items], timestamp))
        self.write(batch)
        self.write(self.finish_event, (event_id,))
        return "applied"

    def plan(self, event):
        kind = event["event_type"]
        timestamp = event["timestamp"]
        if kind not in EVENT_TYPES:
            raise InvalidEvent(f"Unknown event type: {kind}")

        deltas = defaultdict(lambda: [0, 0])
        order_update = None
        if kind in ("ORDER_CREATED", "ORDER_COMPLETED"):
            order_id = required(event, "order_id")
            order = self.session.execute(self.read_order, (order_id,)).one()
            if order and timestamp <= order.last_event_time:
                return None
            if kind == "ORDER_CREATED":
                if order:
                    raise InvalidEvent(f"Order already exists: {order_id}")
                items = [
                    (required(item, "product_id"), required(item, "zone_id"), quantity(item["quantity"]))
                    for item in event["items"]
                ]
                if not items:
                    raise InvalidEvent("Order has no items")
                for product, zone, amount in items:
                    deltas[product, zone][0] -= amount
                    deltas[product, zone][1] += amount
                order_update = (order_id, "CREATED", items, timestamp)
            else:
                if not order or order.status != "CREATED":
                    raise InvalidEvent(f"Order is not open: {order_id}")
                for product, zone, amount in order.items:
                    deltas[product, zone][1] -= amount
                order_update = (order_id, "COMPLETED", order.items, timestamp)
        else:
            product = required(event, "product_id")
            if kind == "PRODUCT_MOVED":
                amount = quantity(event["quantity"])
                deltas[product, required(event, "from_zone_id")][0] -= amount
                deltas[product, required(event, "to_zone_id")][0] += amount
            elif kind == "INVENTORY_COUNTED":
                deltas[product, required(event, "zone_id")][0] = quantity(event["counted_quantity"], minimum=0)
            else:
                amount = quantity(event["quantity"])
                available, reserved = QUANTITY_CHANGES[kind]
                deltas[product, required(event, "zone_id")] = [available * amount, reserved * amount]

        products = {}
        for product, _ in deltas:
            if product not in products:
                row = self.session.execute(self.read_product, (product,)).one()
                if row and timestamp <= row.last_event_time:
                    return None
                products[product] = [row.total_available, row.total_reserved] if row else [0, 0]

        zones = []
        for (product, zone), (available_delta, reserved_delta) in deltas.items():
            row = self.session.execute(self.read_zone, (product, zone)).one()
            available, reserved = row if row else (0, 0)
            if kind == "INVENTORY_COUNTED":
                available_delta -= available
            available += available_delta
            reserved += reserved_delta
            zones.append((product, zone, available, reserved))
            products[product][0] += available_delta
            products[product][1] += reserved_delta

        totals = [(product, *amounts, timestamp) for product, amounts in products.items()]
        return {"zones": zones, "products": totals, "order": order_update}


def connect():
    return Cluster(
        ["cassandra-1", "cassandra-2", "cassandra-3"],
        execution_profiles={EXEC_PROFILE_DEFAULT: ExecutionProfile(
            consistency_level=ConsistencyLevel.QUORUM,
        )},
    )
