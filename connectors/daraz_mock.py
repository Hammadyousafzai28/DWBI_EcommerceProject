"""
Mock Daraz Open Platform API (for demos without a Daraz seller account).

Mimics the response format of:
    GET /orders/get        -> {"code":"0","data":{"count":..,"countTotal":..,"orders":[...]}}
    GET /order/items/get   -> {"code":"0","data":[ ...one row per unit... ]}
and VERIFIES the HMAC-SHA256 signature, app_key and access_token exactly like
the real platform, so the connector code is identical for mock and live mode.
New marketplace orders appear automatically every few seconds.
"""
import random
import threading
import uuid
from datetime import datetime, timedelta

from connectors.daraz import sign

FIRST = ["Ahmed", "Fatima", "Bilal", "Ayesha", "Usman", "Sana", "Hamza", "Hira", "Ali", "Maryam", "Saad", "Iqra"]
LAST = ["Khan", "Malik", "Butt", "Qureshi", "Sheikh", "Raza", "Chaudhry", "Abbasi", "Mirza", "Siddiqui"]


def fmt_price(v):
    return f"{v:,.2f}"


class MockDaraz:
    def __init__(self, app_key, app_secret, access_token, products, cities, seed_orders=40):
        self.app_key, self.app_secret, self.access_token = app_key, app_secret, access_token
        self.products, self.cities = products, cities  # products: (sku, name, category, price, stock)
        self.orders, self.items = [], {}
        self.next_order = 210045000 + random.randint(0, 9999)
        self.next_item = 330078000 + random.randint(0, 9999)
        self.lock = threading.Lock()
        self.calls, self.rejected_signatures = 0, 0
        now = datetime.now()
        for _ in range(seed_orders):
            self._new_order(now - timedelta(seconds=random.uniform(300, 20 * 3600)))
        self.last_gen = now

    def _new_order(self, ts):
        oid = self.next_order
        self.next_order += random.randint(1, 40)
        first, last = random.choice(FIRST), random.choice(LAST)
        city = random.choices(self.cities, [28, 24, 14, 8, 8, 6, 5, 2, 2, 2, 1][:len(self.cities)])[0]
        created = ts.strftime("%Y-%m-%d %H:%M:%S") + " +0500"
        rows, total = [], 0.0
        for p in random.sample(self.products, random.choices([1, 2], [80, 20])[0]):
            for _ in range(random.choices([1, 2], [85, 15])[0]):
                self.next_item += 1
                price = float(p[3]) * random.choice([1, 1, 0.95, 0.9])  # Daraz campaign discounts
                total += price
                rows.append({"order_item_id": self.next_item, "order_id": oid, "sku": p[0], "shop_sku": f"{p[0]}-PK-DZ",
                             "name": p[1], "item_price": fmt_price(price), "paid_price": fmt_price(price),
                             "currency": "PKR", "status": "pending", "shipping_type": "Dropshipping",
                             "created_at": created, "updated_at": created})
        phone = "03" + "".join(random.choice("0123456789") for _ in range(9))
        addr = {"first_name": first, "last_name": last, "city": city, "country": "Pakistan", "phone": phone,
                "address1": f"House {random.randint(1, 400)}, Block {random.choice('ABCDEFG')}"}
        self.orders.append({"order_id": oid, "order_number": oid, "created_at": created, "updated_at": created,
                            "price": fmt_price(total), "items_count": len(rows), "payment_method": random.choice(["COD", "COD", "DarazWallet", "Card"]),
                            "customer_first_name": first, "customer_last_name": last, "statuses": ["pending"],
                            "address_billing": addr, "address_shipping": addr, "_ts": ts})
        self.items[oid] = rows

    def _generate(self):
        now = datetime.now()
        n = int((now - self.last_gen).total_seconds() // 9)  # roughly one marketplace order / 9 s
        if n:
            for _ in range(min(n, 6)):
                self._new_order(now - timedelta(seconds=random.uniform(0, 8)))
            self.last_gen = now

    def _err(self, code, message, typ="ISV"):
        return {"type": typ, "code": code, "message": message, "request_id": uuid.uuid4().hex[:13]}

    def handle(self, api_path, params):
        with self.lock:
            self.calls += 1
            if params.get("app_key") != self.app_key:
                return self._err("InvalidAppKey", "Invalid app key")
            given = params.get("sign", "")
            expected = sign(api_path, {k: v for k, v in params.items() if k != "sign"}, self.app_secret)
            if given != expected:
                self.rejected_signatures += 1
                return self._err("IncompleteSignature", "The request signature does not conform to platform standards")
            if params.get("access_token") != self.access_token:
                return self._err("IllegalAccessToken", "The specified access token is invalid or expired")
            rid = uuid.uuid4().hex[:13]
            if api_path == "/orders/get":
                self._generate()
                try:
                    after = datetime.fromisoformat(params.get("created_after", "")).replace(tzinfo=None)
                except ValueError:
                    return self._err("MissingParameter", "created_after is required (ISO 8601)")
                rows = sorted((o for o in self.orders if o["_ts"] >= after), key=lambda o: o["_ts"])
                off, lim = int(params.get("offset", 0)), min(int(params.get("limit", 50)), 100)
                page = [{k: v for k, v in o.items() if k != "_ts"} for o in rows[off:off + lim]]
                return {"code": "0", "data": {"count": len(page), "countTotal": len(rows), "orders": page}, "request_id": rid}
            if api_path == "/order/items/get":
                try:
                    oid = int(params.get("order_id", 0))
                except ValueError:
                    oid = 0
                if oid not in self.items:
                    return self._err("InvalidOrderId", "Order not found")
                return {"code": "0", "data": self.items[oid], "request_id": rid}
            return self._err("InvalidApiPath", f"API {api_path} not found", "SYSTEM")
