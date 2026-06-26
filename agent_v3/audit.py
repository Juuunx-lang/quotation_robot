"""Audit archive and human handoff helpers."""

import json
import logging
import os
from datetime import datetime

import wechat_api
from config import SESSIONS_DIR

log = logging.getLogger("audit")

ARCHIVE_DIR = os.environ.get("ARCHIVE_DIR", os.path.join(os.path.dirname(SESSIONS_DIR), "archive"))
os.makedirs(ARCHIVE_DIR, exist_ok=True)

BACKUP_BUYERS = os.environ.get("BACKUP_BUYERS", "").split(",")
BACKUP_BUYERS = [b.strip() for b in BACKUP_BUYERS if b.strip()]


def _lookup_contact_label(wxid: str) -> str:
    """Return a display label for a contact id.

    Production deployments can replace this function with a CRM/contact database lookup.
    The open-source version intentionally avoids shipping any private contact database config.
    """
    return wxid or ""


def archive_session(session_id: str, sender_id: str, sender_name: str,
                    request_text: str, reply_text: str,
                    supplier_dialogues: list[dict]):
    """Archive one completed quotation workflow for later audit."""
    record = {
        "session_id": session_id,
        "timestamp": datetime.now().isoformat(),
        "business": {
            "sender_id": sender_id,
            "sender_name": sender_name,
            "request": request_text,
        },
        "bot_reply": reply_text,
        "supplier_dialogues": supplier_dialogues,
    }
    ts_str = datetime.now().strftime("%Y%m%d_%H%M%S")
    safe_sender = (sender_id or "unknown").replace("/", "_").replace("\\", "_").replace(":", "_")
    fname = f"{safe_sender}_{ts_str}_{session_id}.json"
    path = os.path.join(ARCHIVE_DIR, fname)
    try:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(record, f, ensure_ascii=False, indent=2)
        log.info("[audit] archived session=%s path=%s", session_id, path)
    except Exception as e:
        log.warning("[audit] archive failed session=%s: %s", session_id, e)


def notify_timeout(sender_id: str, sender_name: str, request_text: str,
                   supplier_name: str, models: list[str]):
    """Notify backup buyers when a supplier does not reply in time."""
    if not BACKUP_BUYERS:
        log.info("[audit] BACKUP_BUYERS is empty, skip timeout notification")
        return
    business_label = _lookup_contact_label(sender_id) or sender_name or sender_id
    group_label = _lookup_contact_label(supplier_name) if supplier_name else supplier_name
    models_str = ", ".join(models) if models else "unknown models"
    msg = (
        "Quotation timeout requires manual handoff\n"
        f"Business user: {business_label}\n"
        f"Request: {request_text[:200]}\n"
        f"Supplier group: {group_label} ({models_str}) did not reply in time\n"
        "Please follow up manually."
    )
    for buyer_id in BACKUP_BUYERS:
        try:
            wechat_api.send_to_private(buyer_id, msg)
            log.info("[audit] timeout notification sent to=%s", buyer_id)
        except Exception as e:
            log.warning("[audit] timeout notification failed to=%s: %s", buyer_id, e)

