"""
Google Cloud Function (2nd Gen, HTTP trigger) — ShopPulse Event Ingestion.
Receives JSON events from shoppulse.js, WooCommerce, Shopify, or Daraz connector,
validates store_key, and publishes immediately to Cloud Pub/Sub topic `shoppulse-events`.
"""
import json
import os

import functions_framework
from google.cloud import pubsub_v1

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "")
TOPIC_ID = os.environ.get("PUBSUB_TOPIC", "shoppulse-events")
VALID_KEYS = {
    "bzpk_demo_7f3a9c": "WEB",
    "daraz_connector_internal": "DARAZ",
    "woo_demo_4b21e8": "WOO",
    "shpfy_demo_9d07c2": "SHOPIFY",
    "sim_generator_key": "SIM",
}

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID) if PROJECT_ID else None

CORS_HEADERS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
}


@functions_framework.http
def ingest_event(request):
    if request.method == "OPTIONS":
        return ("", 204, CORS_HEADERS)

    payload = request.get_json(silent=True)
    if payload is None:
        return (json.dumps({"error": "Invalid JSON body"}), 400, CORS_HEADERS)

    events = payload if isinstance(payload, list) else [payload]
    results = []

    for evt in events[:100]:
        if not isinstance(evt, dict):
            results.append({"status": "rejected", "message": "Event must be a JSON object"})
            continue
        store_key = str(evt.get("store_key") or "").strip()
        channel = VALID_KEYS.get(store_key)
        if not channel:
            results.append({"status": "rejected", "message": "Invalid store_key"})
            continue
        evt["channel_code"] = channel
        if topic_path:
            future = publisher.publish(topic_path, json.dumps(evt).encode("utf-8"))
            msg_id = future.result(timeout=5)
        else:
            msg_id = "dry-run"
        results.append({"status": "queued", "channel": channel, "pubsub_message_id": msg_id})

    body = results if isinstance(payload, list) else results[0]
    return (json.dumps(body), 200, {**CORS_HEADERS, "Content-Type": "application/json"})
