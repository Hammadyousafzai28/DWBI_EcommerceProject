"""
ShopPulse Analytics — Real-Time Gmail Event Notifier (stdlib smtplib).

Sends rich HTML + plain-text email alerts to the store owner's Gmail
(default: cadethammad28905@gmail.com) for key real-time events:
  1. purchase       — New customer order loaded into Fact_Sales
  2. loaded         — Batch / Daraz sync / warehouse load confirmation
  3. out_of_stock   — Product hits 0 stock or drops below low-stock threshold
  4. restocked      — Inventory replenished / loaded back into stock

Works out-of-the-box in two modes:
  - LIVE GMAIL SMTP (smtp.gmail.com:587 STARTTLS) once a 16-char Google App Password
    is supplied via env vars (GMAIL_USER, GMAIL_APP_PASSWORD) or the Dashboard UI.
  - PREVIEW OUTBOX mode if no App Password is set yet: every alert is still fully
    rendered and stored in the in-app Outbox so the professor can preview the exact
    email addressed to cadethammad28905@gmail.com.
"""
import html
import json
import os
import queue
import smtplib
import threading
import uuid
from collections import deque
from datetime import datetime
from email.message import EmailMessage

DEFAULT_RECIPIENT = "cadethammad28905@gmail.com"
CONFIG_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "email_config.json")


def _now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


class EmailNotifier:
    def __init__(self):
        self.lock = threading.RLock()
        self.queue = queue.Queue(maxsize=200)
        self.outbox = deque(maxlen=100)
        self.stats = {"queued": 0, "sent_live": 0, "preview_only": 0, "failed": 0}
        self.config = {
            "enabled": True,
            "recipient": os.environ.get("GMAIL_TO", DEFAULT_RECIPIENT),
            "smtp_user": os.environ.get("GMAIL_USER", DEFAULT_RECIPIENT),
            "app_password": os.environ.get("GMAIL_APP_PASSWORD", ""),
            "smtp_host": os.environ.get("SMTP_HOST", "smtp.gmail.com"),
            "smtp_port": int(os.environ.get("SMTP_PORT", "587")),
            "events": {
                "purchase": True,
                "loaded": True,
                "out_of_stock": True,
                "restocked": True,
            },
            "include_simulator": False,  # avoid spamming Gmail with background Faker noise
        }
        self._load_saved_config()
        self._worker = threading.Thread(target=self._run_worker, daemon=True)
        self._worker.start()

    def _load_saved_config(self):
        if not os.path.exists(CONFIG_FILE):
            return
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
            for k in ("enabled", "recipient", "smtp_user", "app_password", "include_simulator"):
                if k in saved and saved[k] is not None:
                    self.config[k] = saved[k]
            if isinstance(saved.get("events"), dict):
                self.config["events"].update(saved["events"])
        except Exception:
            pass

    def _save_config(self):
        try:
            with open(CONFIG_FILE, "w", encoding="utf-8") as f:
                json.dump(self.config, f, indent=2)
        except Exception:
            pass

    def is_live_configured(self):
        return bool(self.config.get("smtp_user") and self.config.get("app_password"))

    def update_config(self, data):
        with self.lock:
            if "enabled" in data:
                self.config["enabled"] = bool(data["enabled"])
            if "recipient" in data and str(data["recipient"]).strip():
                self.config["recipient"] = str(data["recipient"]).strip()
            if "smtp_user" in data and str(data["smtp_user"]).strip():
                self.config["smtp_user"] = str(data["smtp_user"]).strip()
            if "app_password" in data:
                pwd = str(data["app_password"]).replace(" ", "").strip()
                if pwd != "••••••••••••":  # keep existing if masked placeholder returned
                    self.config["app_password"] = pwd
            if "include_simulator" in data:
                self.config["include_simulator"] = bool(data["include_simulator"])
            if isinstance(data.get("events"), dict):
                for k in ("purchase", "loaded", "out_of_stock", "restocked"):
                    if k in data["events"]:
                        self.config["events"][k] = bool(data["events"][k])
            self._save_config()
            return self.get_status()

    def get_status(self):
        with self.lock:
            return {
                "enabled": self.config["enabled"],
                "live_smtp": self.is_live_configured(),
                "recipient": self.config["recipient"],
                "smtp_user": self.config["smtp_user"],
                "has_password": bool(self.config["app_password"]),
                "smtp_host": self.config["smtp_host"],
                "smtp_port": self.config["smtp_port"],
                "events": dict(self.config["events"]),
                "include_simulator": self.config["include_simulator"],
                "stats": dict(self.stats),
                "outbox": list(self.outbox)[::-1][:35],
            }

    def _build_html(self, category, title, badge_color, summary, details):
        # Escape every dynamic value: product names / LLM text may be attacker- or model-controlled.
        e = lambda x: html.escape(str(x)).replace("\n", "<br>")  # noqa: E731
        category, title, summary = e(category), e(title), e(summary)
        rows = "".join(
            f"<tr><td style='padding:8px 12px;border-bottom:1px solid #e2e8f0;color:#475569;font-weight:600'>{e(k)}</td>"
            f"<td style='padding:8px 12px;border-bottom:1px solid #e2e8f0;color:#0f172a'>{e(v)}</td></tr>"
            for k, v in details.items()
        )
        return f"""<!DOCTYPE html>
<html><body style="margin:0;padding:24px;background:#f1f5f9;font-family:'Segoe UI',Arial,sans-serif;color:#0f172a">
  <div style="max-width:580px;margin:0 auto;background:#ffffff;border-radius:14px;overflow:hidden;border:1px solid #e2e8f0">
    <div style="background:#0f172a;padding:18px 24px;color:#ffffff">
      <div style="font-size:12px;letter-spacing:1px;text-transform:uppercase;color:#38bdf8;font-weight:700">ShopPulse Analytics · Live Store Alert</div>
      <h2 style="margin:6px 0 0;font-size:20px">{title}</h2>
    </div>
    <div style="padding:20px 24px">
      <span style="display:inline-block;padding:4px 10px;border-radius:99px;font-size:12px;font-weight:700;background:{badge_color};color:#fff;text-transform:uppercase">{category}</span>
      <p style="margin:12px 0 16px;font-size:15px;line-height:1.5;color:#334155">{summary}</p>
      <table style="width:100%;border-collapse:collapse;font-size:14px;background:#f8fafc;border-radius:8px;overflow:hidden">{rows}</table>
      <p style="margin:18px 0 0;font-size:12px;color:#64748b">
        Sent automatically by ShopPulse Serverless DW &amp; BI (UET Lahore · DWBI Project) at {_now()}.
      </p>
    </div>
  </div>
</body></html>"""

    def notify(self, event_kind, subject, title, summary, details, source="store", force=False):
        """Queue an email notification asynchronously (non-blocking)."""
        with self.lock:
            if not force:
                if not self.config["enabled"]:
                    return None
                if not self.config["events"].get(event_kind, True):
                    return None
                if source in ("faker-generator", "history", "burst") and not self.config["include_simulator"]:
                    return None

            colors = {
                "purchase": "#059669",
                "loaded": "#2563eb",
                "out_of_stock": "#dc2626",
                "restocked": "#7c3aed",
                "test": "#0284c7",
            }
            item = {
                "id": "MAIL-" + uuid.uuid4().hex[:8].upper(),
                "time": _now(),
                "kind": event_kind,
                "to": self.config["recipient"],
                "subject": subject,
                "summary": summary,
                "details": details,
                "html": self._build_html(event_kind.replace("_", " "), title, colors.get(event_kind, "#0284c7"), summary, details),
                "text": f"{title}\n\n{summary}\n\n" + "\n".join(f"{k}: {v}" for k, v in details.items()),
                "delivery": "queued",
                "error": None,
            }
            self.stats["queued"] += 1
            self.outbox.append(item)
            try:
                self.queue.put_nowait(item)
            except queue.Full:
                item["delivery"] = "dropped"
                item["error"] = "Queue full"
            return item

    def send_test_now(self):
        """Synchronously sends a test email so the UI can report immediate SMTP success or error."""
        item = self.notify(
            "test",
            "[ShopPulse] Test Alert — Gmail Notifications Connected",
            "Gmail Live Store Alerts Test",
            "This is a live test notification confirming that ShopPulse Analytics is linked to your Gmail inbox.",
            {
                "Recipient": self.config["recipient"],
                "SMTP Server": f"{self.config['smtp_host']}:{self.config['smtp_port']}",
                "Tracked Events": ", ".join(k for k, v in self.config["events"].items() if v),
                "Timestamp": _now(),
            },
            source="manual-test",
            force=True,
        )
        # Wait briefly for background worker to attempt SMTP delivery
        for _ in range(40):
            if item["delivery"] != "queued":
                break
            threading.Event().wait(0.15)
        return {
            "id": item["id"],
            "to": item["to"],
            "subject": item["subject"],
            "delivery": item["delivery"],
            "error": item["error"],
        }

    def _run_worker(self):
        while True:
            item = self.queue.get()
            try:
                with self.lock:
                    live = self.is_live_configured()
                    user = self.config["smtp_user"]
                    pwd = self.config["app_password"]
                    host = self.config["smtp_host"]
                    port = self.config["smtp_port"]
                if not live:
                    item["delivery"] = "preview"
                    with self.lock:
                        self.stats["preview_only"] += 1
                    continue

                msg = EmailMessage()
                msg["Subject"] = item["subject"]
                msg["From"] = f"ShopPulse Store Alerts <{user}>"
                msg["To"] = item["to"]
                msg.set_content(item["text"])
                msg.add_alternative(item["html"], subtype="html")

                with smtplib.SMTP(host, port, timeout=12) as server:
                    server.ehlo()
                    server.starttls()
                    server.ehlo()
                    server.login(user, pwd)
                    server.send_message(msg)

                item["delivery"] = "sent_gmail"
                item["error"] = None
                with self.lock:
                    self.stats["sent_live"] += 1
            except Exception as exc:
                item["delivery"] = "failed"
                item["error"] = str(exc)
                with self.lock:
                    self.stats["failed"] += 1
            finally:
                self.queue.task_done()
