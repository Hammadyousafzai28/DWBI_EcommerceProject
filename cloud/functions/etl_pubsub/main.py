"""
Google Cloud Function (2nd Gen, Pub/Sub CloudEvent trigger) — ShopPulse ETL.
Validates incoming events, de-duplicates on Stg_Events.event_id, auto-registers
unknown products/customers (SCD Type 1 MERGE), loads Fact_Sales for purchases,
and records bad payloads in ETL_Rejects.
"""
import base64
import hashlib
import json
import os
import uuid
from datetime import datetime, timezone

import functions_framework
from google.cloud import bigquery

DATASET = os.environ.get("BQ_DATASET", "shoppulse_dw")
VALID_EVENTS = {"product_view", "add_to_cart", "checkout_start", "purchase"}
VALID_CITIES = {
    "Lahore", "Karachi", "Islamabad", "Rawalpindi", "Faisalabad",
    "Multan", "Peshawar", "Quetta", "Sialkot", "Gujranwala", "Hyderabad", "Unknown",
}
CHANNEL_KEYS = {"WEB": 1, "DARAZ": 2, "WOO": 3, "SHOPIFY": 4, "SIM": 5}

bq = bigquery.Client()


def _surrogate(prefix: str, value: str) -> int:
    """Deterministic positive 63-bit surrogate key for serverless MERGE upserts."""
    digest = hashlib.sha256(f"{prefix}:{value}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") & ((1 << 62) - 1)


def _reject(event_id: str, channel: str, reason: str, evt: dict):
    sql = f"""
    INSERT INTO `{DATASET}.ETL_Rejects` (reject_id, event_id, channel_code, reason, payload, rejected_at)
    VALUES (@rid, @eid, @ch, @reason, @payload, CURRENT_TIMESTAMP())
    """
    cfg = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("rid", "STRING", str(uuid.uuid4())),
        bigquery.ScalarQueryParameter("eid", "STRING", event_id or ""),
        bigquery.ScalarQueryParameter("ch", "STRING", channel or ""),
        bigquery.ScalarQueryParameter("reason", "STRING", reason),
        bigquery.ScalarQueryParameter("payload", "STRING", json.dumps(evt)[:2000]),
    ])
    bq.query(sql, job_config=cfg).result()


@functions_framework.cloud_event
def etl_pubsub(cloud_event):
    raw = base64.b64decode(cloud_event.data["message"]["data"]).decode("utf-8")
    evt = json.loads(raw)

    eid = str(evt.get("event_id") or "").strip()
    etype = str(evt.get("event_type") or "").strip().lower()
    channel = str(evt.get("channel_code") or "WEB").strip().upper()
    pid = str(evt.get("product_id") or "").strip().upper()
    city = str(evt.get("city") or "Unknown").strip().title()
    cid = str(evt.get("customer_id") or "GUEST").strip().upper()

    try:
        qty = int(evt.get("quantity", 1) or 1)
    except (TypeError, ValueError):
        qty = -1

    try:
        price = float(evt.get("unit_price") or 0)
    except (TypeError, ValueError):
        price = -1.0

    # 1. Validation rules
    if not eid:
        return _reject(eid, channel, "Missing event_id", evt)
    if etype not in VALID_EVENTS:
        return _reject(eid, channel, f"Invalid event_type '{etype}'", evt)
    if not pid:
        return _reject(eid, channel, "Missing product_id", evt)
    if city not in VALID_CITIES:
        return _reject(eid, channel, f"Unknown city '{city}'", evt)
    if qty < 1 or qty > 20:
        return _reject(eid, channel, f"Invalid quantity {qty}", evt)
    if etype == "purchase" and price <= 0:
        return _reject(eid, channel, f"Invalid unit_price {price}", evt)

    ts_raw = str(evt.get("timestamp") or datetime.now(timezone.utc).isoformat()).replace("Z", "+00:00")
    ts = datetime.fromisoformat(ts_raw)
    dt_key = int(ts.strftime("%Y%m%d%H%M"))

    # 2. De-duplication check via Stg_Events
    dup_sql = f"SELECT 1 FROM `{DATASET}.Stg_Events` WHERE event_id = @eid LIMIT 1"
    dup_cfg = bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter("eid", "STRING", eid)])
    if list(bq.query(dup_sql, job_config=dup_cfg).result()):
        return  # Duplicate event_id — safely skipped

    # 3. Stage clean event
    stg_sql = f"""
    INSERT INTO `{DATASET}.Stg_Events`
      (event_id, event_type, product_id, customer_id, city, quantity, event_ts, source, channel_code, order_id)
    VALUES (@eid, @etype, @pid, @cid, @city, @qty, @ts, @src, @ch, @oid)
    """
    bq.query(stg_sql, job_config=bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("eid", "STRING", eid),
        bigquery.ScalarQueryParameter("etype", "STRING", etype),
        bigquery.ScalarQueryParameter("pid", "STRING", pid),
        bigquery.ScalarQueryParameter("cid", "STRING", cid),
        bigquery.ScalarQueryParameter("city", "STRING", city),
        bigquery.ScalarQueryParameter("qty", "INT64", qty),
        bigquery.ScalarQueryParameter("ts", "TIMESTAMP", ts),
        bigquery.ScalarQueryParameter("src", "STRING", str(evt.get("source") or "pubsub")),
        bigquery.ScalarQueryParameter("ch", "STRING", channel),
        bigquery.ScalarQueryParameter("oid", "STRING", str(evt.get("order_id") or "")),
    ])).result()

    if etype != "purchase":
        return

    # 4. Conform Dimensions (SCD Type 1 MERGE)
    pkey = _surrogate("P", pid)
    ckey = _surrogate("C", cid)

    prod_merge = f"""
    MERGE `{DATASET}.Dim_Product` T
    USING (SELECT @pk AS product_key, @pid AS product_id, @pname AS product_name,
                  @cat AS category, CAST(@price AS NUMERIC) AS unit_price) S
    ON T.product_id = S.product_id
    WHEN MATCHED THEN
      UPDATE SET stock_qty = GREATEST(0, T.stock_qty - @qty), updated_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN
      INSERT (product_key, product_id, product_name, category, unit_price, stock_qty)
      VALUES (S.product_key, S.product_id, S.product_name, S.category, S.unit_price, 100 - @qty)
    """
    bq.query(prod_merge, job_config=bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("pk", "INT64", pkey),
        bigquery.ScalarQueryParameter("pid", "STRING", pid),
        bigquery.ScalarQueryParameter("pname", "STRING", str(evt.get("product_name") or pid)),
        bigquery.ScalarQueryParameter("cat", "STRING", str(evt.get("category") or "General")),
        bigquery.ScalarQueryParameter("price", "FLOAT64", price),
        bigquery.ScalarQueryParameter("qty", "INT64", qty),
    ])).result()

    cust_merge = f"""
    MERGE `{DATASET}.Dim_Customer` T
    USING (SELECT @ck AS customer_key, @cid AS customer_id, @cname AS customer_name, @email AS email) S
    ON T.customer_id = S.customer_id
    WHEN NOT MATCHED THEN
      INSERT (customer_key, customer_id, customer_name, segment, email)
      VALUES (S.customer_key, S.customer_id, S.customer_name, 'New', S.email)
    """
    bq.query(cust_merge, job_config=bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("ck", "INT64", ckey),
        bigquery.ScalarQueryParameter("cid", "STRING", cid),
        bigquery.ScalarQueryParameter("cname", "STRING", str(evt.get("customer_name") or cid)),
        bigquery.ScalarQueryParameter("email", "STRING", str(evt.get("customer_email") or "")),
    ])).result()

    dt_merge = f"""
    MERGE `{DATASET}.Dim_DateTime` T
    USING (SELECT @dk AS datetime_key, @ts AS full_ts, DATE(@ts) AS date,
                  EXTRACT(HOUR FROM @ts) AS hour, FORMAT_TIMESTAMP('%A', @ts) AS day_name,
                  FORMAT_TIMESTAMP('%B', @ts) AS month_name,
                  EXTRACT(DAYOFWEEK FROM @ts) IN (1, 7) AS is_weekend) S
    ON T.datetime_key = S.datetime_key
    WHEN NOT MATCHED THEN
      INSERT (datetime_key, full_ts, date, hour, day_name, month_name, is_weekend)
      VALUES (S.datetime_key, S.full_ts, S.date, S.hour, S.day_name, S.month_name, S.is_weekend)
    """
    bq.query(dt_merge, job_config=bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("dk", "INT64", dt_key),
        bigquery.ScalarQueryParameter("ts", "TIMESTAMP", ts),
    ])).result()

    # 5. Load Fact_Sales
    fact_sql = f"""
    INSERT INTO `{DATASET}.Fact_Sales`
      (sales_key, order_id, line_no, customer_key, product_key, datetime_key,
       location_key, channel_key, quantity, unit_price, total_amount, event_ts)
    SELECT
      @skey, @oid, 1, @ck, @pk, @dk,
      (SELECT location_key FROM `{DATASET}.Dim_Location` WHERE city = @city LIMIT 1),
      @chk, @qty, CAST(@price AS NUMERIC), CAST(@amt AS NUMERIC), @ts
    """
    bq.query(fact_sql, job_config=bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("skey", "STRING", str(uuid.uuid4())),
        bigquery.ScalarQueryParameter("oid", "STRING", str(evt.get("order_id") or eid)),
        bigquery.ScalarQueryParameter("ck", "INT64", ckey),
        bigquery.ScalarQueryParameter("pk", "INT64", pkey),
        bigquery.ScalarQueryParameter("dk", "INT64", dt_key),
        bigquery.ScalarQueryParameter("city", "STRING", city),
        bigquery.ScalarQueryParameter("chk", "INT64", CHANNEL_KEYS.get(channel, 1)),
        bigquery.ScalarQueryParameter("qty", "INT64", qty),
        bigquery.ScalarQueryParameter("price", "FLOAT64", price),
        bigquery.ScalarQueryParameter("amt", "FLOAT64", round(price * qty, 2)),
        bigquery.ScalarQueryParameter("ts", "TIMESTAMP", ts),
    ])).result()
