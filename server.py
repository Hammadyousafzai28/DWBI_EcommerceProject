"""
ShopPulse Analytics - Real-Time E-Commerce Analytics Using Serverless Data Warehousing
Local working prototype (Python standard library; `faker` optional).

    python server.py
        http://localhost:8080   BI dashboard + ingestion API + JS plugin
        http://localhost:5500   BazaarPK demo online store (uses the plugin)

Pipeline (cloud equivalent in brackets):
  Sources: BazaarPK store (JS plugin) | Daraz Open Platform API connector |
           WooCommerce plugin | Shopify pixel | Faker generator
  -> Ingestion  POST /api/event                       [Cloud Pub/Sub]
  -> ETL: validate, de-duplicate, auto-register dims  [Cloud Functions / Dataflow]
  -> Star schema warehouse (SQLite)                   [BigQuery]
  -> Live BI dashboard + SQL console                  [Looker Studio]
"""
import json
import os
import random
import re
import sqlite3
import sys
import threading
import time
import uuid
from collections import deque
from datetime import datetime, timedelta
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)
from connectors.daraz import DEFAULT_LIVE_URL, DarazClient, DarazSync  # noqa: E402
from connectors.daraz_mock import MockDaraz  # noqa: E402
from connectors.notifier import EmailNotifier  # noqa: E402
from connectors.llm import LLMAnalyst  # noqa: E402

try:
    from faker import Faker
    import faker as _fk
    FAKE = Faker("en_PK") if "en_PK" in _fk.config.AVAILABLE_LOCALES else Faker()
except ImportError:
    FAKE = None

DB_PATH = os.path.join(BASE, "warehouse.db")
PORT = int(os.environ.get("PORT", 8080))
STORE_PORT = int(os.environ.get("STORE_PORT", 5500))

PRODUCTS = [  # id, name, category, price (PKR), opening stock
    ("P-101", "Wireless Mechanical Keyboard", "Peripherals", 8500, 40),
    ("P-102", "Noise-Cancelling Headphones", "Audio", 14500, 30),
    ("P-103", "USB-C 4K Multiport Hub", "Accessories", 4200, 60),
    ("P-104", "Ergonomic Gaming Mouse", "Peripherals", 5800, 22),
    ("P-105", "27-inch IPS Monitor", "Displays", 52000, 14),
    ("P-106", "Laptop Cooling Stand", "Accessories", 2900, 70),
    ("P-107", "Bluetooth Smart Speaker", "Audio", 9900, 30),
    ("P-108", "1080p HD Webcam", "Peripherals", 6700, 28),
]
PRODUCT_WEIGHTS = [14, 16, 10, 13, 5, 9, 8, 7]
LOCATIONS = [("Lahore", "Punjab"), ("Karachi", "Sindh"), ("Islamabad", "ICT"), ("Rawalpindi", "Punjab"),
             ("Faisalabad", "Punjab"), ("Multan", "Punjab"), ("Peshawar", "Khyber Pakhtunkhwa"),
             ("Quetta", "Balochistan"), ("Sialkot", "Punjab"), ("Gujranwala", "Punjab"), ("Hyderabad", "Sindh")]
CITY_WEIGHTS = [28, 24, 14, 8, 8, 6, 5, 2, 2, 2, 1]
REAL_CITIES = [c for c, _ in LOCATIONS]
CHANNELS = [  # code, name, platform, api key
    ("WEB", "BazaarPK Online Store", "Custom website - JS plugin", "bzpk_demo_7f3a9c"),
    ("DARAZ", "Daraz Marketplace", "Daraz Open Platform API", "daraz_connector_internal"),
    ("WOO", "WooCommerce Store", "WordPress / WooCommerce plugin", "woo_demo_4b21e8"),
    ("SHOPIFY", "Shopify Store", "Shopify custom web pixel", "shpfy_demo_9d07c2"),
    ("SIM", "Python Faker Generator", "Shopper simulator", "sim_generator_key"),
]
CHANNEL_CODES = [c[0] for c in CHANNELS]
EVENT_TYPES = ("product_view", "add_to_cart", "checkout_start", "purchase")
TABLES = ["Fact_Sales", "Dim_Customer", "Dim_Product", "Dim_DateTime", "Dim_Location", "Dim_Channel",
          "Stg_Events", "ETL_Rejects"]
SEG_RANK = {"New": 0, "Returning": 1, "VIP": 2}
LOW_STOCK = 10

# Daraz connector config (mock by default; set DARAZ_MODE=live + credentials for the real API)
DARAZ_MODE = os.environ.get("DARAZ_MODE", "mock").lower()
MOCK_CREDS = ("501234", "mock_app_secret_demo_only", "50000600a1bDemoAccessToken")

lock = threading.RLock()
db = None
CUSTOMERS = []
RECENT = deque(maxlen=80)
LATENCY = deque(maxlen=200)
PLUGINS = {}  # channel_code -> last hello from a JS plugin
STATS = {"received": 0, "loaded": 0, "duplicates": 0, "rejected": 0, "streaming": True,
         "orders_seq": 10000, "started": datetime.now().isoformat(timespec="seconds")}
MOCK = None
SYNC = None
NOTIFIER = EmailNotifier()
BOOTING = True

SCHEMA = """
CREATE TABLE Dim_Customer (
    customer_key INTEGER PRIMARY KEY, customer_id TEXT UNIQUE NOT NULL,
    customer_name TEXT, segment TEXT, email TEXT);
CREATE TABLE Dim_Product (
    product_key INTEGER PRIMARY KEY, product_id TEXT UNIQUE NOT NULL,
    product_name TEXT, category TEXT, unit_price REAL, stock_qty INTEGER);
CREATE TABLE Dim_Location (
    location_key INTEGER PRIMARY KEY, city TEXT UNIQUE NOT NULL, province TEXT, country TEXT);
CREATE TABLE Dim_DateTime (
    datetime_key INTEGER PRIMARY KEY, full_ts TEXT, date TEXT, hour INTEGER,
    day_name TEXT, month_name TEXT, is_weekend INTEGER);
CREATE TABLE Dim_Channel (
    channel_key INTEGER PRIMARY KEY, channel_code TEXT UNIQUE NOT NULL,
    channel_name TEXT, platform TEXT, api_key TEXT UNIQUE);
CREATE TABLE Fact_Sales (
    sales_key INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL, line_no INTEGER,
    customer_key INTEGER REFERENCES Dim_Customer(customer_key),
    product_key  INTEGER REFERENCES Dim_Product(product_key),
    datetime_key INTEGER REFERENCES Dim_DateTime(datetime_key),
    location_key INTEGER REFERENCES Dim_Location(location_key),
    channel_key  INTEGER REFERENCES Dim_Channel(channel_key),
    quantity INTEGER, unit_price REAL, total_amount REAL);
CREATE TABLE Stg_Events (
    event_id TEXT PRIMARY KEY, event_type TEXT, product_id TEXT, customer_id TEXT, city TEXT,
    quantity INTEGER, event_ts TEXT, source TEXT, channel_code TEXT, order_id TEXT);
CREATE TABLE ETL_Rejects (
    reject_id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT, channel_code TEXT,
    reason TEXT, payload TEXT, rejected_at TEXT);
CREATE INDEX ix_fact_dt ON Fact_Sales(datetime_key);
CREATE INDEX ix_fact_ch ON Fact_Sales(channel_key);
CREATE INDEX ix_fact_order ON Fact_Sales(order_id);
CREATE INDEX ix_dt_ts ON Dim_DateTime(full_ts);
CREATE INDEX ix_stg_ch ON Stg_Events(channel_code, event_type);
"""


def now_s():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def q(sql, args=()):
    return [dict(r) for r in db.execute(sql, args).fetchall()]


def init_db():
    global db
    for ext in ("", "-wal", "-shm"):
        try:
            os.remove(DB_PATH + ext)
        except FileNotFoundError:
            pass
    db = sqlite3.connect(DB_PATH, check_same_thread=False)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(SCHEMA)
    db.executemany("INSERT INTO Dim_Product(product_id,product_name,category,unit_price,stock_qty) VALUES (?,?,?,?,?)", PRODUCTS)
    db.executemany("INSERT INTO Dim_Location(city,province,country) VALUES (?,?,'Pakistan')", LOCATIONS)
    db.execute("INSERT INTO Dim_Location(city,province,country) VALUES ('Unknown','Unknown','Unknown')")
    db.executemany("INSERT INTO Dim_Channel(channel_code,channel_name,platform,api_key) VALUES (?,?,?,?)", CHANNELS)
    db.execute("INSERT INTO Dim_Customer(customer_id,customer_name,segment,email) VALUES ('GUEST','Guest Visitor','New','')")
    rnd = random.Random(7)
    for i in range(60):
        cid = f"C-{1001 + i}"
        name = FAKE.name() if FAKE else f"Customer {i}"
        first = re.sub(r"[^a-z]", "", name.split()[0].lower()) or "user"
        db.execute("INSERT INTO Dim_Customer(customer_id,customer_name,segment,email) VALUES (?,?,?,?)",
                   (cid, name, rnd.choices(["New", "Returning", "VIP"], [50, 40, 10])[0], f"{first}{i}@mail.pk"))
        CUSTOMERS.append(cid)
    db.commit()


def dt_key(ts):
    key = int(ts.strftime("%Y%m%d%H%M"))
    db.execute("INSERT OR IGNORE INTO Dim_DateTime VALUES (?,?,?,?,?,?,?)",
               (key, ts.strftime("%Y-%m-%d %H:%M"), ts.strftime("%Y-%m-%d"), ts.hour,
                ts.strftime("%A"), ts.strftime("%B"), 1 if ts.weekday() >= 5 else 0))
    return key


def _finish(t0, evt, status, message, amount=0, product=None, channel=None, log=True):
    ms = round((time.perf_counter() - t0) * 1000, 2)
    LATENCY.append(ms)
    if log:
        RECENT.append({"time": datetime.now().strftime("%H:%M:%S"), "event_id": evt.get("event_id"),
                       "event_type": evt.get("event_type"), "product": product or evt.get("product_id"),
                       "city": evt.get("city") or "-", "status": status, "message": message, "amount": amount,
                       "source": evt.get("_source", "api"), "channel": channel or "?", "ms": ms})
    return {"status": status, "message": message, "latency_ms": ms, "amount": amount, "channel": channel}


def _parse_ts(raw):
    if not raw:
        return datetime.now()
    try:
        ts = datetime.fromisoformat(str(raw).strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return ts.astimezone().replace(tzinfo=None) if ts.tzinfo else ts


def etl(evt, source="api", channel_code=None, log=True):
    """Extract -> Transform (validate, de-duplicate, conform dimensions) -> Load (star schema)."""
    t0 = time.perf_counter()
    evt = dict(evt) if isinstance(evt, dict) else {}
    evt["_source"] = source
    g = lambda k: str(evt.get(k) or "").strip()  # noqa: E731
    with lock:
        STATS["received"] += 1
        eid, etype = g("event_id")[:80], g("event_type").lower()
        pid, order_ref = g("product_id").upper()[:40], g("order_id")[:60]
        city = g("city").title() or "Unknown"
        cid = g("customer_id").upper()[:60] or "GUEST"
        pname, pcat = g("product_name")[:120], g("category")[:60]
        try:
            qty = int(evt.get("quantity", 1) or 1)
        except (TypeError, ValueError):
            qty = -1
        price = evt.get("unit_price")
        if price not in (None, ""):
            try:
                price = float(price)
            except (TypeError, ValueError):
                price = -1.0
        else:
            price = None
        ts = _parse_ts(evt.get("timestamp"))

        if channel_code:
            ch = db.execute("SELECT * FROM Dim_Channel WHERE channel_code=?", (channel_code,)).fetchone()
        else:
            ch = db.execute("SELECT * FROM Dim_Channel WHERE api_key=?", (g("store_key"),)).fetchone()
        chc = ch["channel_code"] if ch else None
        prod = db.execute("SELECT * FROM Dim_Product WHERE product_id=?", (pid,)).fetchone()
        loc = db.execute("SELECT location_key FROM Dim_Location WHERE city=?", (city,)).fetchone()
        cust = db.execute("SELECT * FROM Dim_Customer WHERE customer_id=?", (cid,)).fetchone()
        label = prod["product_name"] if prod else (pname or pid)

        reason = None
        if ch is None:
            reason = "Invalid or missing store_key"
        elif not eid:
            reason = "Missing event_id"
        elif etype not in EVENT_TYPES:
            reason = f"Invalid event_type '{etype}'"
        elif not pid:
            reason = "Missing product_id"
        elif price is not None and not (0 < price < 10_000_000):
            reason = f"Invalid unit_price {evt.get('unit_price')}"
        elif prod is None and not (pname and price):
            reason = f"Unknown product '{pid}' (no name/price to auto-register)"
        elif loc is None:
            reason = f"Unknown city '{city}'"
        elif etype == "purchase" and city == "Unknown":
            reason = "City is required for a purchase"
        elif qty < 1 or qty > 20:
            reason = f"Invalid quantity {qty}"
        elif ts is None:
            reason = "Bad timestamp"
        elif ts > datetime.now() + timedelta(minutes=5):
            reason = "Timestamp is in the future"

        if reason is None and db.execute("SELECT 1 FROM Stg_Events WHERE event_id=?", (eid,)).fetchone():
            STATS["duplicates"] += 1
            return _finish(t0, evt, "duplicate", "Duplicate event_id - dropped by ETL", 0, label, chc, log)

        if reason is None and etype == "purchase" and prod is not None and prod["stock_qty"] < qty:
            reason = f"Insufficient stock ({prod['stock_qty']} left)"

        if reason:
            STATS["rejected"] += 1
            db.execute("INSERT INTO ETL_Rejects(event_id,channel_code,reason,payload,rejected_at) VALUES (?,?,?,?,?)",
                       (eid, chc, reason, json.dumps({k: v for k, v in evt.items() if k != "_source"})[:2000], now_s()))
            db.commit()
            if not BOOTING and prod is not None and reason.startswith("Insufficient stock"):
                NOTIFIER.notify(
                    "out_of_stock",
                    f"[ShopPulse] OUT OF STOCK — {label}",
                    f"Out of Stock Alert: {label}",
                    f"An order for {qty} unit(s) of {label} could not be fulfilled because current warehouse stock is {prod['stock_qty']}.",
                    {"Product": f"{label} ({pid})", "Remaining Stock": f"{prod['stock_qty']} units",
                     "Channel": chc or "-", "Rejected Reason": reason},
                    source="inventory",
                )
            return _finish(t0, evt, "rejected", reason, 0, label, chc, log)

        notes = []
        # Conform Dim_Product: auto-register new products, SCD Type 1 overwrite for changes
        if prod is None:
            db.execute("INSERT INTO Dim_Product(product_id,product_name,category,unit_price,stock_qty) VALUES (?,?,?,?,?)",
                       (pid, pname, pcat or "General", price, int(evt.get("stock_qty") or 100)))
            notes.append("new product registered")
        else:
            upd = {k: v for k, v in (("product_name", pname), ("category", pcat)) if v and v != prod[k]}
            if price and etype != "purchase" and abs(price - prod["unit_price"]) > 0.01:
                upd["unit_price"] = price
            if upd:
                db.execute(f"UPDATE Dim_Product SET {', '.join(k + '=?' for k in upd)} WHERE product_id=?", (*upd.values(), pid))
                notes.append("SCD1 product update")
        # Conform Dim_Customer
        if cust is None:
            db.execute("INSERT INTO Dim_Customer(customer_id,customer_name,segment,email) VALUES (?,?,?,?)",
                       (cid, g("customer_name") or f"Customer {cid}", "New", g("customer_email")))
            notes.append("new customer")
        elif cid != "GUEST":
            upd = {k: v for k, v in (("customer_name", g("customer_name")), ("email", g("customer_email"))) if v and v != cust[k]}
            if upd:
                db.execute(f"UPDATE Dim_Customer SET {', '.join(k + '=?' for k in upd)} WHERE customer_id=?", (*upd.values(), cid))
        prod = db.execute("SELECT * FROM Dim_Product WHERE product_id=?", (pid,)).fetchone()
        cust = db.execute("SELECT * FROM Dim_Customer WHERE customer_id=?", (cid,)).fetchone()
        label = prod["product_name"]

        ts_s = ts.strftime("%Y-%m-%d %H:%M:%S")
        db.execute("INSERT INTO Stg_Events VALUES (?,?,?,?,?,?,?,?,?,?)",
                   (eid, etype, pid, cid, city, qty, ts_s, source, chc, order_ref or None))
        amount, status, msg = 0, "staged", "Staged for behaviour analytics"
        if etype == "purchase":
            if not order_ref:
                STATS["orders_seq"] += 1
                order_ref = f"ORD-{STATS['orders_seq']}"
            line_no = db.execute("SELECT COUNT(*) FROM Fact_Sales WHERE order_id=?", (order_ref,)).fetchone()[0] + 1
            unit = price or prod["unit_price"]
            amount = round(unit * qty, 2)
            prev_stock = prod["stock_qty"]
            new_stock = max(0, prev_stock - qty)
            db.execute("INSERT INTO Fact_Sales(order_id,line_no,customer_key,product_key,datetime_key,location_key,"
                       "channel_key,quantity,unit_price,total_amount) VALUES (?,?,?,?,?,?,?,?,?,?)",
                       (order_ref, line_no, cust["customer_key"], prod["product_key"], dt_key(ts),
                        loc["location_key"], ch["channel_key"], qty, unit, amount))
            db.execute("UPDATE Dim_Product SET stock_qty = ? WHERE product_key=?", (new_stock, prod["product_key"]))
            if cid != "GUEST":
                n = db.execute("SELECT COUNT(DISTINCT order_id) FROM Fact_Sales WHERE customer_key=?",
                               (cust["customer_key"],)).fetchone()[0]
                seg = "VIP" if n >= 5 else "Returning" if n >= 2 else None
                if seg and SEG_RANK[seg] > SEG_RANK.get(cust["segment"], 0):
                    db.execute("UPDATE Dim_Customer SET segment=? WHERE customer_key=?", (seg, cust["customer_key"]))
            status, msg = "loaded", f"{order_ref} line {line_no} -> Fact_Sales"
        if notes:
            msg += " (" + ", ".join(notes) + ")"
        db.commit()
        STATS["loaded"] += 1

        # Trigger real-time Gmail notifications (skipped during initial startup seed)
        if not BOOTING and log and etype == "purchase":
            NOTIFIER.notify(
                "purchase",
                f"[ShopPulse] New Purchase {order_ref} — PKR {amount:,.0f} ({city})",
                f"New Purchase Received ({ch['channel_name']})",
                f"Order {order_ref} was placed for {qty} × {label} and loaded into Fact_Sales.",
                {"Order ID": order_ref, "Channel": f"{ch['channel_name']} ({chc})",
                 "Product": f"{label} ({pid})", "Quantity": qty,
                 "Total Amount": f"PKR {amount:,.0f}", "Customer": cust["customer_name"],
                 "City": city, "Remaining Stock": f"{new_stock} units"},
                source=source,
            )
            if "new product registered" in notes:
                NOTIFIER.notify(
                    "loaded",
                    f"[ShopPulse] New SKU Loaded in Warehouse — {label}",
                    "New Product Registered & Loaded in Warehouse",
                    f"SKU {pid} ({label}) was automatically conformed into Dim_Product and loaded into Fact_Sales.",
                    {"Product": f"{label} ({pid})", "Category": prod["category"],
                     "Unit Price": f"PKR {unit:,.0f}", "Channel": chc},
                    source=source,
                )
            if new_stock == 0:
                NOTIFIER.notify(
                    "out_of_stock",
                    f"[ShopPulse] OUT OF STOCK — {label} (0 left)",
                    f"CRITICAL: {label} is Out of Stock!",
                    f"Stock for {label} ({pid}) has reached 0 units after order {order_ref}. Please restock immediately.",
                    {"Product": f"{label} ({pid})", "Current Stock": "0 units (OUT OF STOCK)",
                     "Triggered By": f"{order_ref} ({chc})", "Action Needed": "Restock in ShopPulse Inventory"},
                    source="inventory",
                )
            elif new_stock <= LOW_STOCK and prev_stock > LOW_STOCK:
                NOTIFIER.notify(
                    "out_of_stock",
                    f"[ShopPulse] Low Stock Warning — {label} ({new_stock} left)",
                    f"Low Stock Warning: {label}",
                    f"Inventory for {label} ({pid}) dropped to {new_stock} units (threshold: {LOW_STOCK}).",
                    {"Product": f"{label} ({pid})", "Current Stock": f"{new_stock} units",
                     "Category": prod["category"], "Triggered By": order_ref},
                    source="inventory",
                )

        return _finish(t0, evt, status, msg, amount, label, chc, log)


def gen_event(ts=None, etype=None):
    p = random.choices(PRODUCTS, PRODUCT_WEIGHTS)[0]
    etype = etype or random.choices(EVENT_TYPES, [55, 22, 12, 11])[0]
    evt = {"event_id": "EVT-" + uuid.uuid4().hex[:12].upper(), "event_type": etype, "product_id": p[0],
           "customer_id": random.choice(CUSTOMERS), "city": random.choices(REAL_CITIES, CITY_WEIGHTS)[0],
           "quantity": random.choices([1, 2, 3], [75, 20, 5])[0] if etype == "purchase" else 1,
           "timestamp": (ts or datetime.now()).isoformat(timespec="seconds")}
    if FAKE and ts is None and random.random() < 0.06:  # occasional brand-new shopper (Faker)
        cid = "C-" + uuid.uuid4().hex[:6].upper()
        name = FAKE.name()
        evt.update(customer_id=cid, customer_name=name,
                   customer_email=re.sub(r"[^a-z]", "", name.lower())[:12] + "@mail.pk")
        CUSTOMERS.append(cid)
    return evt


def seed_history():
    now = datetime.now()
    for _ in range(650):
        etl(gen_event(now - timedelta(seconds=random.uniform(120, 12 * 3600))), "history", "SIM", log=False)


def simulator():
    """Background shopper generator (Faker) - channel SIM."""
    while True:
        time.sleep(random.uniform(1.0, 2.4))
        if not STATS["streaming"]:
            continue
        etl(gen_event(), "faker-generator", "SIM")
        with lock:  # supplier restock so the demo never runs dry
            for r in db.execute("SELECT product_id, product_name, stock_qty FROM Dim_Product WHERE stock_qty < 3").fetchall():
                if random.random() < 0.08:
                    new_qty = r["stock_qty"] + 30
                    db.execute("UPDATE Dim_Product SET stock_qty = ? WHERE product_id=?", (new_qty, r["product_id"]))
                    db.commit()
                    RECENT.append({"time": datetime.now().strftime("%H:%M:%S"), "event_id": "-", "event_type": "restock",
                                   "product": r["product_name"], "city": "-", "status": "restock", "channel": "-",
                                   "message": f"Supplier restock +30 units (now {new_qty})", "amount": 0, "source": "inventory", "ms": 0})
                    NOTIFIER.notify(
                        "restocked",
                        f"[ShopPulse] Loaded in Stock — {r['product_name']} (+30 units)",
                        f"Stock Replenished: {r['product_name']}",
                        f"Supplier automatically loaded +30 units of {r['product_name']} into warehouse inventory.",
                        {"Product": f"{r['product_name']} ({r['product_id']})", "Units Added": "+30",
                         "New Stock Level": f"{new_qty} units", "Source": "Automatic Supplier Restock"},
                        source="inventory",
                    )


def restock_product(product_id, qty=25):
    qty = max(1, min(int(qty or 25), 500))
    with lock:
        p = db.execute("SELECT * FROM Dim_Product WHERE product_id=?", (product_id,)).fetchone()
        if not p:
            return None
        new_qty = p["stock_qty"] + qty
        db.execute("UPDATE Dim_Product SET stock_qty = ? WHERE product_id=?", (new_qty, product_id))
        db.commit()
        RECENT.append({"time": datetime.now().strftime("%H:%M:%S"), "event_id": "-", "event_type": "restock",
                       "product": p["product_name"], "city": "-", "status": "restock", "channel": "-",
                       "message": f"Loaded +{qty} units in stock (now {new_qty})", "amount": 0, "source": "inventory", "ms": 0})
    NOTIFIER.notify(
        "restocked",
        f"[ShopPulse] Loaded in Stock — {p['product_name']} (+{qty} units)",
        f"Stock Loaded: {p['product_name']}",
        f"{qty} new units of {p['product_name']} ({product_id}) have been loaded into warehouse stock.",
        {"Product": f"{p['product_name']} ({product_id})", "Category": p["category"],
         "Units Loaded": f"+{qty}", "New Stock Level": f"{new_qty} units"},
        source="inventory",
    )
    return {"product_id": product_id, "product_name": p["product_name"], "added": qty, "stock_qty": new_qty}


def deplete_product(product_id):
    with lock:
        p = db.execute("SELECT * FROM Dim_Product WHERE product_id=?", (product_id,)).fetchone()
        if not p:
            return None
        db.execute("UPDATE Dim_Product SET stock_qty = 0 WHERE product_id=?", (product_id,))
        db.commit()
        RECENT.append({"time": datetime.now().strftime("%H:%M:%S"), "event_id": "-", "event_type": "out_of_stock",
                       "product": p["product_name"], "city": "-", "status": "rejected", "channel": "-",
                       "message": "Marked OUT OF STOCK (0 units remaining)", "amount": 0, "source": "inventory", "ms": 0})
    NOTIFIER.notify(
        "out_of_stock",
        f"[ShopPulse] OUT OF STOCK — {p['product_name']} (0 left)",
        f"CRITICAL: {p['product_name']} is Out of Stock!",
        f"Warehouse stock for {p['product_name']} ({product_id}) has hit 0 units. Orders will be blocked until restocked.",
        {"Product": f"{p['product_name']} ({product_id})", "Category": p["category"],
         "Current Stock": "0 units (OUT OF STOCK)", "Recommended Action": "Click 'Load Stock (+25)' in Inventory"},
        source="inventory",
    )
    return {"product_id": product_id, "product_name": p["product_name"], "stock_qty": 0}


def dashboard(channel=None):
    with lock:
        now = datetime.now()
        f = lambda d: d.strftime("%Y-%m-%d %H:%M")  # noqa: E731
        ck = None
        if channel in CHANNEL_CODES:
            ck = db.execute("SELECT channel_key FROM Dim_Channel WHERE channel_code=?", (channel,)).fetchone()[0]
        F = f" AND f.channel_key = {int(ck)}" if ck else ""
        SF = f" AND channel_code = '{channel}'" if ck else ""

        tot = db.execute("SELECT COUNT(DISTINCT order_id) c, COALESCE(SUM(total_amount),0) r, COALESCE(SUM(quantity),0) u, "
                         f"COUNT(DISTINCT customer_key) cu FROM Fact_Sales f WHERE 1=1 {F}").fetchone()
        hr = db.execute("SELECT COUNT(DISTINCT f.order_id) c, COALESCE(SUM(f.total_amount),0) r FROM Fact_Sales f "
                        f"JOIN Dim_DateTime d USING(datetime_key) WHERE d.full_ts >= ? {F}", (f(now - timedelta(hours=1)),)).fetchone()
        funnel = {e: 0 for e in EVENT_TYPES}
        for r in db.execute(f"SELECT event_type, COUNT(*) c FROM Stg_Events WHERE 1=1 {SF} GROUP BY event_type"):
            funnel[r["event_type"]] = r["c"]

        start = (now - timedelta(hours=11)).replace(minute=0, second=0, microsecond=0)
        rows = {r["h"]: r for r in q("SELECT substr(d.full_ts,1,13) h, COUNT(DISTINCT f.order_id) orders, SUM(f.total_amount) revenue "
                                     f"FROM Fact_Sales f JOIN Dim_DateTime d USING(datetime_key) WHERE d.full_ts >= ? {F} GROUP BY h",
                                     (f(start),))}
        hourly = []
        for i in range(12):
            h = start + timedelta(hours=i)
            r = rows.get(h.strftime("%Y-%m-%d %H"), {})
            hourly.append({"label": h.strftime("%H:00"), "orders": r.get("orders", 0), "revenue": r.get("revenue") or 0})

        products = q("SELECT p.product_id, p.product_name, p.category, p.unit_price, p.stock_qty, "
                     "COALESCE(SUM(f.quantity),0) units, COALESCE(SUM(f.total_amount),0) revenue "
                     f"FROM Dim_Product p LEFT JOIN Fact_Sales f ON f.product_key=p.product_key {F} "
                     "GROUP BY p.product_key ORDER BY revenue DESC")
        cities = q("SELECT l.city, l.province, COUNT(DISTINCT f.order_id) orders, COALESCE(SUM(f.total_amount),0) revenue "
                   f"FROM Dim_Location l LEFT JOIN Fact_Sales f ON f.location_key=l.location_key {F} "
                   "WHERE l.city <> 'Unknown' GROUP BY l.location_key ORDER BY revenue DESC")
        categories = q("SELECT p.category, SUM(f.total_amount) revenue FROM Fact_Sales f "
                       f"JOIN Dim_Product p USING(product_key) WHERE 1=1 {F} GROUP BY p.category ORDER BY revenue DESC")
        segments = q("SELECT c.segment, COUNT(DISTINCT f.order_id) orders, SUM(f.total_amount) revenue FROM Fact_Sales f "
                     f"JOIN Dim_Customer c USING(customer_key) WHERE 1=1 {F} GROUP BY c.segment ORDER BY revenue DESC")
        channels = q("SELECT c.channel_code, c.channel_name, c.platform, COUNT(DISTINCT f.order_id) orders, "
                     "COALESCE(SUM(f.total_amount),0) revenue FROM Dim_Channel c "
                     "LEFT JOIN Fact_Sales f ON f.channel_key=c.channel_key GROUP BY c.channel_key ORDER BY c.channel_key")
        ev = {r["channel_code"]: r for r in q("SELECT channel_code, COUNT(*) events, MAX(event_ts) last_event "
                                               "FROM Stg_Events GROUP BY channel_code")}
        rej = {r["channel_code"]: r["n"] for r in q("SELECT channel_code, COUNT(*) n FROM ETL_Rejects GROUP BY channel_code")}
        for c in channels:
            e = ev.get(c["channel_code"], {})
            c.update(events=e.get("events", 0), last_event=e.get("last_event"), rejects=rej.get(c["channel_code"], 0),
                     plugin=PLUGINS.get(c["channel_code"]))
        latest = q("SELECT f.order_id, ch.channel_code, p.product_name, l.city, f.quantity, f.total_amount, d.full_ts "
                   "FROM Fact_Sales f JOIN Dim_Product p USING(product_key) JOIN Dim_Location l USING(location_key) "
                   "JOIN Dim_Channel ch USING(channel_key) JOIN Dim_DateTime d USING(datetime_key) "
                   f"WHERE 1=1 {F} ORDER BY f.sales_key DESC LIMIT 8")
        trending = db.execute("SELECT p.product_name, COUNT(*) c FROM Fact_Sales f JOIN Dim_Product p USING(product_key) "
                              f"JOIN Dim_DateTime d USING(datetime_key) WHERE d.full_ts >= ? {F} GROUP BY p.product_key "
                              "ORDER BY c DESC LIMIT 1", (f(now - timedelta(minutes=15)),)).fetchone()
        last10 = db.execute("SELECT COUNT(DISTINCT f.order_id) FROM Fact_Sales f JOIN Dim_DateTime d USING(datetime_key) "
                            f"WHERE d.full_ts >= ? {F}", (f(now - timedelta(minutes=10)),)).fetchone()[0]
        prev = db.execute("SELECT COUNT(DISTINCT f.order_id) FROM Fact_Sales f JOIN Dim_DateTime d USING(datetime_key) "
                          f"WHERE d.full_ts >= ? AND d.full_ts < ? {F}",
                          (f(now - timedelta(minutes=70)), f(now - timedelta(minutes=10)))).fetchone()[0]
        avg10 = prev / 6.0

        alerts = []
        for p in sorted(products, key=lambda x: x["stock_qty"]):
            if p["stock_qty"] <= LOW_STOCK:
                alerts.append({"level": "danger" if p["stock_qty"] <= 3 else "warning",
                               "title": "Low stock", "text": f"{p['product_name']} - only {p['stock_qty']} left"})
        if avg10 >= 2 and last10 < 0.5 * avg10:
            alerts.append({"level": "danger", "title": "Sales drop",
                           "text": f"{last10} orders in last 10 min vs avg {avg10:.1f}"})
        if trending:
            alerts.append({"level": "info", "title": "Trending now",
                           "text": f"{trending['product_name']} ({trending['c']} orders in 15 min)"})

        counts = {t: db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in TABLES}
        lat = list(LATENCY)
        recent = [r for r in list(RECENT)[::-1] if not ck or r.get("channel") == channel][:40]
        email_st = NOTIFIER.get_status()
        email_st["outbox"] = [{k: v for k, v in m.items() if k != "html"} for m in email_st["outbox"][:25]]
        return {
            "server_time": now.strftime("%H:%M:%S"), "filter": channel if ck else "ALL",
            "kpis": {"revenue": tot["r"], "orders": tot["c"], "units": tot["u"], "customers": tot["cu"],
                     "aov": (tot["r"] / tot["c"]) if tot["c"] else 0,
                     "orders_last_hour": hr["c"], "revenue_last_hour": hr["r"],
                     "conversion": (funnel["purchase"] / funnel["add_to_cart"] * 100) if funnel["add_to_cart"] else 0},
            "funnel": funnel, "hourly": hourly, "products": products, "cities": cities,
            "categories": categories, "segments": segments, "channels": channels, "latest_orders": latest,
            "alerts": alerts[:5],
            "stats": {k: STATS[k] for k in ("received", "loaded", "duplicates", "rejected", "streaming", "started")},
            "latency_ms": round(sum(lat) / len(lat), 2) if lat else 0,
            "counts": counts, "recent": recent,
            "daraz": dict(SYNC.status, mock_calls=MOCK.calls if MOCK else None,
                          bad_signatures=MOCK.rejected_signatures if MOCK else None) if SYNC else None,
            "email": email_st,
            "customers": q("SELECT customer_id, customer_name, segment FROM Dim_Customer WHERE customer_id LIKE 'C-1%' LIMIT 20"),
            "locations": REAL_CITIES, "store_url": f"http://localhost:{STORE_PORT}",
        }


def run_sql(sql):
    s = (sql or "").strip().rstrip(";").strip()
    if not re.match(r"(?is)^(select|with)\b", s) or ";" in s:
        return {"error": "Only a single read-only SELECT / WITH query is allowed."}, 400
    ro = sqlite3.connect(DB_PATH)
    ro.execute("PRAGMA query_only = ON")
    try:
        t0 = time.perf_counter()
        cur = ro.execute(s)
        cols = [d[0] for d in cur.description] if cur.description else []
        rows = [list(r) for r in cur.fetchmany(500)]
        return {"columns": cols, "rows": rows, "count": len(rows),
                "ms": round((time.perf_counter() - t0) * 1000, 2)}, 200
    except sqlite3.Error as e:
        return {"error": str(e)}, 400
    finally:
        ro.close()


def ai_snapshot():
    """Condensed KPI snapshot given to the LLM for the executive briefing."""
    d = dashboard()
    k = d["kpis"]
    return {
        "revenue": k["revenue"], "orders": k["orders"], "aov": k["aov"], "conversion": k["conversion"],
        "orders_last_hour": k["orders_last_hour"], "revenue_last_hour": k["revenue_last_hour"],
        "top_products": [{"name": p["product_name"], "revenue": p["revenue"], "stock": p["stock_qty"]} for p in d["products"][:3]],
        "channels": [{"code": c["channel_code"], "name": c["channel_name"], "revenue": c["revenue"], "orders": c["orders"]}
                     for c in d["channels"]],
        "top_cities": [{"city": c["city"], "revenue": c["revenue"]} for c in d["cities"][:3]],
        "funnel": d["funnel"], "alerts": [f"{a['title']}: {a['text']}" for a in d["alerts"]],
        "rejected": STATS["rejected"], "duplicates": STATS["duplicates"],
    }


AI = LLMAnalyst(lambda sql: run_sql(sql), ai_snapshot)


class QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def end_headers(self):
        self.send_header("Cache-Control", "no-store")
        super().end_headers()


class Handler(QuietHandler):
    BLOCKED = (".db", ".db-wal", ".db-shm", ".pyc", "email_config.json", "llm_config.json")

    def __init__(self, *a, **k):
        super().__init__(*a, directory=BASE, **k)

    def _json(self, obj, code=200):
        body = json.dumps(obj, default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        try:
            return json.loads(self.rfile.read(n) or b"{}")
        except (json.JSONDecodeError, UnicodeDecodeError):
            return None

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Max-Age", "86400")
        self.end_headers()

    def do_GET(self):
        u = urlparse(self.path)
        qs = parse_qs(u.query)
        if u.path == "/api/dashboard":
            return self._json(dashboard(qs.get("channel", [None])[0]))
        if u.path == "/api/table":
            name = qs.get("name", ["Fact_Sales"])[0]
            if name not in TABLES:
                return self._json({"error": "unknown table"}, 404)
            with lock:
                cur = db.execute(f"SELECT * FROM {name} ORDER BY rowid DESC LIMIT 25")
                cols = [d[0] for d in cur.description]
                rows = [list(r) for r in cur.fetchall()]
                total = db.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
            if name == "Dim_Channel":  # never show full API keys in the UI
                i = cols.index("api_key")
                for r in rows:
                    r[i] = (r[i] or "")[:5] + "••••••"
            return self._json({"columns": cols, "rows": rows, "total": total})
        if u.path == "/api/ai/status":
            return self._json(AI.status())
        if u.path == "/api/email/status":
            return self._json(NOTIFIER.get_status())
        if u.path == "/api/email/preview":
            mid = qs.get("id", [""])[0]
            match = next((m for m in NOTIFIER.outbox if m["id"] == mid), None)
            if not match:
                return self._json({"error": "email not found"}, 404)
            body = match["html"].encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if u.path.startswith("/mock/daraz/rest/"):
            if not MOCK:
                return self._json({"code": "MockDisabled", "message": "Mock Daraz API disabled in live mode"}, 404)
            params = {k: v[0] for k, v in parse_qs(u.query, keep_blank_values=True).items()}
            return self._json(MOCK.handle(u.path[len("/mock/daraz/rest"):], params))
        if u.path.endswith(self.BLOCKED) or u.path in ("/server.py",):
            return self._json({"error": "forbidden"}, 403)
        return super().do_GET()

    def do_POST(self):
        u = urlparse(self.path)
        body = self._body()
        if body is None:
            return self._json({"error": "Invalid JSON"}, 400)
        if u.path == "/api/event":  # ingestion endpoint (Pub/Sub equivalent)
            if isinstance(body, list):
                return self._json([etl(e, (e or {}).get("source", "plugin") if isinstance(e, dict) else "plugin")
                                   for e in body[:100]])
            return self._json(etl(body, body.get("source", "plugin")))
        if u.path == "/api/plugin/hello":
            with lock:
                ch = db.execute("SELECT channel_code FROM Dim_Channel WHERE api_key=?", (str(body.get("store_key")),)).fetchone()
            if not ch:
                return self._json({"ok": False, "error": "Invalid store_key"}, 401)
            PLUGINS[ch[0]] = {"last_seen": now_s(), "page": str(body.get("page_url", ""))[:200],
                              "version": str(body.get("version", ""))[:20], "agent": str(body.get("user_agent", ""))[:120]}
            return self._json({"ok": True, "channel": ch[0]})
        if u.path == "/api/stream":
            STATS["streaming"] = bool(body.get("running", True))
            return self._json({"streaming": STATS["streaming"]})
        if u.path == "/api/burst":
            n = max(1, min(int(body.get("n", 5)), 50))
            res = [etl(gen_event(etype="purchase"), "burst", "SIM") for _ in range(n)]
            ok = [x for x in res if x["status"] == "loaded"]
            if ok:
                tot_amt = sum(x["amount"] for x in ok)
                NOTIFIER.notify(
                    "loaded",
                    f"[ShopPulse] Loaded {len(ok)} Orders into Warehouse — PKR {tot_amt:,.0f}",
                    f"Warehouse Batch Load Complete ({len(ok)} Orders)",
                    f"A batch of {len(ok)} orders totaling PKR {tot_amt:,.0f} was cleaned by ETL and loaded into Fact_Sales.",
                    {"Orders Loaded": len(ok), "Total Revenue": f"PKR {tot_amt:,.0f}",
                     "Target Table": "Fact_Sales (Star Schema)", "Source": "Manual Burst / Load"},
                    source="manual-burst",
                )
            return self._json(res)
        if u.path == "/api/sql":
            res, code = run_sql(body.get("sql"))
            return self._json(res, code)
        if u.path == "/api/daraz/sync" and SYNC:
            res = SYNC.sync_once()
            if res.get("last_batch", 0) > 0:
                NOTIFIER.notify(
                    "loaded",
                    f"[ShopPulse] Daraz Sync Loaded {res['last_batch']} Order Line(s)",
                    "Daraz Marketplace Orders Loaded into Warehouse",
                    f"Signed HMAC-SHA256 sync pulled {res['last_batch']} new order line(s) from Daraz into Fact_Sales.",
                    {"New Lines Loaded": res["last_batch"], "Total Daraz Lines": res["lines_loaded"],
                     "Signed API Calls": res["api_calls"], "Mode": res["mode"].upper()},
                    source="daraz-sync",
                )
            return self._json(res)
        if u.path == "/api/daraz/auto" and SYNC:
            SYNC.auto = SYNC.status["auto_sync"] = bool(body.get("on", True))
            return self._json(SYNC.status)
        if u.path == "/api/ai/ask":
            try:
                return self._json(AI.ask(body.get("question", "")))
            except ValueError as e:
                return self._json({"error": str(e)}, 400)
        if u.path == "/api/ai/config":
            try:
                return self._json(AI.update_config(body))
            except ValueError as e:
                return self._json({"error": str(e)}, 400)
        if u.path == "/api/ai/briefing":
            return self._json(AI.briefing())
        if u.path == "/api/ai/email":
            b = AI.briefing()
            item = NOTIFIER.notify(
                "briefing", "[ShopPulse] AI Business Briefing", "AI Business Briefing",
                "Your AI analyst summarised the current state of the store.",
                {"Briefing": b["text"], "Generated by": f"{b['provider']} ({b['mode']})"},
                source="ai-briefing", force=True)
            return self._json({"ok": True, "to": item["to"] if item else None, "text": b["text"], "mode": b["mode"]})
        if u.path == "/api/email/config":
            return self._json(NOTIFIER.update_config(body))
        if u.path == "/api/email/test":
            return self._json(NOTIFIER.send_test_now())
        if u.path == "/api/inventory/restock":
            res = restock_product(str(body.get("product_id", "")).upper(), body.get("qty", 25))
            return self._json(res, 200) if res else self._json({"error": "Unknown product_id"}, 404)
        if u.path == "/api/inventory/deplete":
            res = deplete_product(str(body.get("product_id", "")).upper())
            return self._json(res, 200) if res else self._json({"error": "Unknown product_id"}, 404)
        return self._json({"error": "not found"}, 404)


class StoreHandler(QuietHandler):
    def __init__(self, *a, **k):
        super().__init__(*a, directory=os.path.join(BASE, "store"), **k)


def main():
    global MOCK, SYNC, BOOTING
    init_db()
    seed_history()
    api = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    store = ThreadingHTTPServer(("127.0.0.1", STORE_PORT), StoreHandler)
    threading.Thread(target=api.serve_forever, daemon=True).start()
    threading.Thread(target=store.serve_forever, daemon=True).start()

    if DARAZ_MODE == "live":
        client = DarazClient(os.environ.get("DARAZ_API_URL", DEFAULT_LIVE_URL), os.environ["DARAZ_APP_KEY"],
                             os.environ["DARAZ_APP_SECRET"], os.environ["DARAZ_ACCESS_TOKEN"])
    else:
        MOCK = MockDaraz(*MOCK_CREDS, products=PRODUCTS, cities=REAL_CITIES)
        client = DarazClient(f"http://127.0.0.1:{PORT}/mock/daraz/rest", *MOCK_CREDS)
    SYNC = DarazSync(client, lambda e: etl(e, "daraz-connector", "DARAZ"), mode=DARAZ_MODE, interval=12)
    SYNC.sync_once()  # initial back-fill of the last 24 h of Daraz orders
    BOOTING = False   # enable real-time Gmail notifications for all live events after startup
    threading.Thread(target=SYNC.run_forever, daemon=True).start()
    threading.Thread(target=simulator, daemon=True).start()

    print("=" * 62)
    print(" ShopPulse Analytics - Serverless DW & BI prototype")
    print(f"  Dashboard     : http://localhost:{PORT}")
    print(f"  BazaarPK store: http://localhost:{STORE_PORT}")
    print(f"  Daraz mode    : {DARAZ_MODE.upper()} | Faker: {'yes' if FAKE else 'no'} | Gmail: {'LIVE' if NOTIFIER.is_live_configured() else 'PREVIEW -> ' + NOTIFIER.config['recipient']}")
    print("=" * 62)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        print("Stopping...")


if __name__ == "__main__":
    main()
