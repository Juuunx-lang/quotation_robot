"""Optional database poller for local demos or legacy integrations.

The main runtime path is `filter -> /webhook/wechat`. This poller is kept as an
example for deployments that want to read business messages directly from a SQL
message table. Configure it with environment variables before use.
"""

import json
import logging
import os
import sys
import time

import pymysql

sys.path.insert(0, os.path.dirname(__file__))

from config import SESSIONS_DIR, BUSINESS_SILENCE_TIMEOUT
from collector import BusinessCollector
from cron_check import handle_timeouts

log = logging.getLogger("db_poller")

DB_CONFIG = {
    "host": os.environ.get("DB_HOST", "127.0.0.1"),
    "port": int(os.environ.get("DB_PORT", "3306")),
    "user": os.environ.get("DB_USER", "quotation_user"),
    "password": os.environ.get("DB_PASSWORD", "change-me"),
    "database": os.environ.get("DB_NAME", "quotation_messages"),
    "charset": os.environ.get("DB_CHARSET", "utf8mb4"),
}

BUSINESS_WXID = os.environ.get("BUSINESS_WXID", "business_user_wxid")
POLL_INTERVAL = int(os.environ.get("DB_POLLER_INTERVAL", "3"))
CURSOR_FILE = os.path.join(SESSIONS_DIR, "poller_cursor.json")
LOG_DIR = os.path.join(os.path.dirname(__file__), "test_logs")
LOG_FILE = os.path.join(LOG_DIR, "poller.log")


def setup_logging():
    os.makedirs(LOG_DIR, exist_ok=True)
    fmt = logging.Formatter("[%(asctime)s] %(name)s | %(message)s", datefmt="%H:%M:%S")
    fh = logging.FileHandler(LOG_FILE, encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    root.addHandler(fh)
    root.addHandler(sh)
    for name in ("db_poller", "collector", "workflow", "session_store", "evaluator", "llm_client", "wechat_api", "cron_check"):
        logging.getLogger(name).setLevel(logging.INFO)


def _load_cursor() -> int:
    if os.path.exists(CURSOR_FILE):
        with open(CURSOR_FILE, "r") as f:
            return json.load(f).get("last_id", 0)
    return 0


def _save_cursor(last_id: int):
    with open(CURSOR_FILE, "w") as f:
        json.dump({"last_id": last_id}, f)


def _get_connection():
    return pymysql.connect(**DB_CONFIG, cursorclass=pymysql.cursors.DictCursor)


def poll_new_messages(last_id: int) -> tuple[list[dict], int]:
    conn = _get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, from_wxid, content, msg_time "
                "FROM raw_message_collect "
                "WHERE id > %s AND from_wxid = %s AND msg_type = 1 "
                "ORDER BY id ASC LIMIT 50",
                (last_id, BUSINESS_WXID),
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    if not rows:
        return [], last_id
    return rows, rows[-1]["id"]


def _group_by_time(rows: list[dict], gap_sec: int) -> list[list[dict]]:
    if not rows:
        return []
    sorted_rows = sorted(rows, key=lambda r: r["msg_time"])
    groups = [[sorted_rows[0]]]
    for row in sorted_rows[1:]:
        prev_time = groups[-1][-1]["msg_time"]
        curr_time = row["msg_time"]
        if (curr_time - prev_time).total_seconds() > gap_sec:
            groups.append([row])
        else:
            groups[-1].append(row)
    return groups


def run_poller():
    setup_logging()
    last_id = _load_cursor()
    collector = BusinessCollector()
    log.info("DB Poller started business_wxid=%s last_id=%s", BUSINESS_WXID, last_id)
    while True:
        try:
            handle_timeouts()
            rows, new_last_id = poll_new_messages(last_id)
            if rows:
                groups = _group_by_time(rows, BUSINESS_SILENCE_TIMEOUT)
                for group in groups:
                    entry_id = None
                    for row in group:
                        result = collector.on_message(
                            sender_id=BUSINESS_WXID,
                            sender_name=row.get("from_wxid", "unknown"),
                            content=row.get("content", ""),
                            timestamp=str(row.get("msg_time", "")) or None,
                        )
                        entry_id = result.get("entry_id")
                    if entry_id:
                        collector.evaluate(entry_id)
                _save_cursor(new_last_id)
                last_id = new_last_id
        except KeyboardInterrupt:
            log.info("DB Poller stopped")
            break
        except Exception as e:
            log.error("polling error: %s", e, exc_info=True)
        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    run_poller()

