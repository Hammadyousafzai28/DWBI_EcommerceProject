"""
Standalone Shopper Event Generator using Python Faker (en_PK locale).
Generates realistic multi-step e-commerce sessions:
    product_view -> (maybe) add_to_cart -> (maybe) checkout_start -> (maybe) purchase

Usage:
    python generator/faker_generator.py --count 40 --rate 5
"""
import argparse
import json
import random
import time
import urllib.request
import uuid
from collections import Counter
from datetime import datetime, timezone

try:
    import faker as _fk
    from faker import Faker

    FAKE = Faker("en_PK") if "en_PK" in _fk.config.AVAILABLE_LOCALES else Faker()
except ImportError:
    FAKE = None

CATALOG = [
    ("P-101", "Wireless Mechanical Keyboard", "Peripherals", 8500),
    ("P-102", "Noise-Cancelling Headphones", "Audio", 14500),
    ("P-103", "USB-C 4K Multiport Hub", "Accessories", 4200),
    ("P-104", "Ergonomic Gaming Mouse", "Peripherals", 5800),
    ("P-105", "27-inch IPS Monitor", "Displays", 52000),
    ("P-106", "Laptop Cooling Stand", "Accessories", 2900),
    ("P-107", "Bluetooth Smart Speaker", "Audio", 9900),
    ("P-108", "1080p HD Webcam", "Peripherals", 6700),
    ("P-109", "Smart Fitness Watch Pro", "Wearables", 11500),
    ("P-110", "1TB Portable NVMe SSD", "Storage", 18900),
    ("P-111", "65W GaN Fast Charger", "Accessories", 4800),
    ("P-112", "True Wireless Earbuds ANC", "Audio", 7900),
]

CITIES = [
    "Lahore", "Karachi", "Islamabad", "Rawalpindi", "Faisalabad",
    "Multan", "Peshawar", "Quetta", "Sialkot", "Gujranwala", "Hyderabad",
]
CITY_WEIGHTS = [28, 24, 14, 8, 8, 6, 5, 2, 2, 2, 1]


def make_customer():
    cid = "FK-" + uuid.uuid4().hex[:8].upper()
    name = FAKE.name() if FAKE else f"Shopper {cid[-4:]}"
    email = (FAKE.email() if FAKE else f"{cid.lower()}@example.pk")
    city = random.choices(CITIES, CITY_WEIGHTS)[0]
    return cid, name, email, city


def build_session(store_key: str):
    cid, name, email, city = make_customer()
    prod = random.choice(CATALOG)
    qty = random.choices([1, 2, 3], [75, 20, 5])[0]
    events = []

    def mk(etype, oid=""):
        return {
            "event_id": "FK-" + uuid.uuid4().hex[:12].upper(),
            "event_type": etype,
            "store_key": store_key,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "product_id": prod[0],
            "product_name": prod[1],
            "category": prod[2],
            "unit_price": prod[3],
            "quantity": qty if etype == "purchase" else 1,
            "customer_id": cid,
            "customer_name": name,
            "customer_email": email,
            "city": city,
            "order_id": oid,
            "source": "faker-cli",
        }

    events.append(mk("product_view"))
    if random.random() < 0.55:
        events.append(mk("add_to_cart"))
        if random.random() < 0.65:
            events.append(mk("checkout_start"))
            if random.random() < 0.60:
                events.append(mk("purchase", oid="FKORD-" + uuid.uuid4().hex[:6].upper()))
    return events


def post_batch(url: str, batch: list):
    req = urllib.request.Request(
        url,
        data=json.dumps(batch).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def main():
    ap = argparse.ArgumentParser(description="ShopPulse Faker Shopper Generator")
    ap.add_argument("--url", default="http://localhost:8080/api/event", help="Ingestion endpoint URL")
    ap.add_argument("--store-key", default="sim_generator_key", help="Channel store_key")
    ap.add_argument("--count", type=int, default=30, help="Total events to send")
    ap.add_argument("--rate", type=float, default=6.0, help="Approx events per second")
    args = ap.parse_args()

    print(f"Faker active: {bool(FAKE)} | Target: {args.url} | Sending ~{args.count} events...")
    summary = Counter()
    sent = 0
    revenue = 0.0

    while sent < args.count:
        session = build_session(args.store_key)
        res = post_batch(args.url, session)
        for item in res:
            summary[item.get("status", "unknown")] += 1
            revenue += float(item.get("amount") or 0)
        sent += len(session)
        time.sleep(max(0.05, len(session) / max(args.rate, 0.5)))

    print(f"Done! Sent {sent} events | Results: {dict(summary)} | Revenue loaded: PKR {revenue:,.0f}")


if __name__ == "__main__":
    main()
