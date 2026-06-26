"""
conversation_context.py — 会话上下文管理

保存最近完成的 session 摘要，支持业务人员追问关联上一轮结果。
"""

import json
import logging
import os
import threading
from datetime import datetime, timedelta

from config import SESSIONS_DIR

log = logging.getLogger("conversation_context")

CONTEXT_FILE = os.path.join(SESSIONS_DIR, "conversation_history.json")
CONTEXT_EXPIRE_HOURS = 24
MAX_HISTORY_PER_USER = 3

_lock = threading.Lock()


def _load() -> dict:
    if not os.path.exists(CONTEXT_FILE):
        return {}
    try:
        with open(CONTEXT_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except (json.JSONDecodeError, IOError):
        return {}


def _save(data: dict):
    os.makedirs(os.path.dirname(CONTEXT_FILE), exist_ok=True)
    with open(CONTEXT_FILE, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def save_session_result(sender_id: str, request_text: str, reply_text: str,
                        session_id: str):
    """工作流完成后保存本轮结果摘要"""
    with _lock:
        data = _load()
        if sender_id not in data:
            data[sender_id] = []
        data[sender_id].append({
            "session_id": session_id,
            "request": request_text[:200],
            "reply": reply_text[:500],
            "timestamp": datetime.now().isoformat(),
        })
        if len(data[sender_id]) > MAX_HISTORY_PER_USER:
            data[sender_id] = data[sender_id][-MAX_HISTORY_PER_USER:]
        _save(data)
    log.info(f"[上下文] 保存会话结果: sender={sender_id} session={session_id}")


def get_recent_context(sender_id: str) -> list[dict]:
    """获取该用户最近的会话历史（未过期的）"""
    with _lock:
        data = _load()
        history = data.get(sender_id, [])
    now = datetime.now()
    valid = []
    for item in history:
        ts = datetime.fromisoformat(item["timestamp"])
        if (now - ts) < timedelta(hours=CONTEXT_EXPIRE_HOURS):
            valid.append(item)
    return valid


def has_recent_context(sender_id: str) -> bool:
    return len(get_recent_context(sender_id)) > 0

