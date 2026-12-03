import argparse
import json
from time import time
from urllib.request import Request, urlopen
from uuid import uuid4

ZONE_A = "ZONE-A"
ZONE_B = "ZONE-B"


def inventory(kind, sku, quantity, **fields):
    return {"event_type": kind, "product_id": sku, "zone_id": ZONE_A, "quantity": quantity, **fields}


def order(kind, order_id, items=None):
    return {"event_type": kind, "order_id": order_id, "items": items or []}


def scenarios():
    noon = 1775044800000
    item = {"product_id": "SKU-001", "zone_id": ZONE_A, "quantity": 15}
    duplicate = inventory(
        "PRODUCT_RECEIVED", "SKU-002", 50, event_id="demo-duplicate", timestamp=noon,
    )
    monitor_sku = f"SKU-MON-{uuid4().hex[:8]}"
    monitor_order = f"ORDER-{monitor_sku}"
    monitor_item = {"product_id": monitor_sku, "zone_id": ZONE_A, "quantity": 5}

    return {
        "basic": [
            inventory("PRODUCT_RECEIVED", "SKU-001", 100),
            inventory("PRODUCT_RESERVED", "SKU-001", 30),
            inventory("PRODUCT_MOVED", "SKU-001", 20, from_zone_id=ZONE_A, to_zone_id=ZONE_B),
            inventory("PRODUCT_SHIPPED", "SKU-001", 10),
            order("ORDER_CREATED", "ORDER-001", [item]),
            order("ORDER_COMPLETED", "ORDER-001"),
        ],
        "duplicate": [duplicate.copy(), duplicate.copy()],
        "consistency": [inventory("PRODUCT_RECEIVED", "SKU-003", 100)],
        "late": [
            inventory("PRODUCT_RECEIVED", "SKU-004", 100, timestamp=noon),
            inventory("PRODUCT_SHIPPED", "SKU-004", 20, timestamp=noon + 300_000),
            inventory("PRODUCT_RECEIVED", "SKU-004", 50, timestamp=noon + 120_000),
        ],
        "dlq": [
            inventory("PRODUCT_SHIPPED", "SKU-005", -5),
            inventory("PRODUCT_RECEIVED", "SKU-005", 20),
        ],
        "cluster": [
            inventory("PRODUCT_RECEIVED", "SKU-006", 200),
            inventory("PRODUCT_SHIPPED", "SKU-006", 50),
        ],
        "monitor": [
            inventory("PRODUCT_RECEIVED", monitor_sku, 100),
            inventory("PRODUCT_RESERVED", monitor_sku, 10),
            inventory("PRODUCT_RELEASED", monitor_sku, 10),
            inventory("PRODUCT_MOVED", monitor_sku, 20, from_zone_id=ZONE_A, to_zone_id=ZONE_B),
            inventory("PRODUCT_SHIPPED", monitor_sku, 10),
            inventory("INVENTORY_COUNTED", monitor_sku, None, counted_quantity=50),
            order("ORDER_CREATED", monitor_order, [monitor_item]),
            order("ORDER_COMPLETED", monitor_order),
            inventory("PRODUCT_RECEIVED", monitor_sku, 15),
            inventory("PRODUCT_SHIPPED", monitor_sku, 5),
        ],
        "evolution": [
            inventory("PRODUCT_RECEIVED", "SKU-008", 25, schema_version=1),
            inventory("PRODUCT_RECEIVED", "SKU-008", 15, schema_version=2, supplier_id="SUP-001"),
        ],
    }


def main():
    timestamp = int(time() * 1000)
    all_scenarios = scenarios()
    parser = argparse.ArgumentParser()
    parser.add_argument("scenario", choices=all_scenarios)
    parser.add_argument("step", type=int, nargs="?")
    args = parser.parse_args()
    for step, event in enumerate(all_scenarios[args.scenario], start=1):
        if args.step is not None and args.step != step:
            continue
        event.setdefault("timestamp", timestamp + step)
        request = Request(
            "http://localhost:8080/events", data=json.dumps(event).encode(),
            headers={"Content-Type": "application/json"},
        )
        with urlopen(request, timeout=10) as response:
            print(response.read().decode())


if __name__ == "__main__":
    main()
