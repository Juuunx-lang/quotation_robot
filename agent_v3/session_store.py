import json
import os
import tempfile
import threading
import uuid
from datetime import datetime, timedelta

from config import (
    SESSIONS_DIR, PENDING_FILE,
    BUSINESS_SILENCE_TIMEOUT, BUSINESS_MAX_WAIT, BUSINESS_MAX_ASKS,
    SUPPLIER_SILENCE_TIMEOUT, SUPPLIER_MAX_WAIT_INITIAL, SUPPLIER_MAX_RETRIES,
)

os.makedirs(SESSIONS_DIR, exist_ok=True)


def _atomic_write(path: str, data: dict):
    dir_name = os.path.dirname(path)
    fd, tmp_path = tempfile.mkstemp(dir=dir_name, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp_path, path)
    except:
        os.unlink(tmp_path)
        raise


def _safe_read(path: str) -> dict:
    if not os.path.exists(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            content = f.read()
        if not content.strip():
            return {}
        return json.loads(content)
    except (json.JSONDecodeError, IOError):
        return {}


class SessionStore:
    _lock = threading.Lock()

    def create(self, system_prompt: str, tools: list, workflow_name: str, metadata: dict = None) -> str:
        session_id = f"sess-{uuid.uuid4().hex[:8]}"
        data = {
            "session_id": session_id,
            "system_prompt": system_prompt,
            "tools": tools,
            "workflow_name": workflow_name,
            "messages": [],
            "status": "running",
            "suspended_tool_use_id": None,
            "metadata": metadata or {},
            "created_at": datetime.now().isoformat(),
            "updated_at": datetime.now().isoformat(),
        }
        self._write(session_id, data)
        return session_id

    def load(self, session_id: str) -> dict:
        path = os.path.join(SESSIONS_DIR, f"{session_id}.json")
        with self._lock:
            return _safe_read(path)

    def suspend(self, session_id: str, messages: list, tool_use_id: str = None):
        with self._lock:
            path = os.path.join(SESSIONS_DIR, f"{session_id}.json")
            data = _safe_read(path)
            data["messages"] = messages
            data["status"] = "suspended"
            data["suspended_tool_use_id"] = tool_use_id
            data["updated_at"] = datetime.now().isoformat()
            _atomic_write(path, data)

    def complete(self, session_id: str, messages: list):
        with self._lock:
            path = os.path.join(SESSIONS_DIR, f"{session_id}.json")
            data = _safe_read(path)
            data["messages"] = messages
            data["status"] = "completed"
            data["updated_at"] = datetime.now().isoformat()
            _atomic_write(path, data)

    def list_sessions(self, status: str = None) -> list:
        sessions = []
        for f in os.listdir(SESSIONS_DIR):
            if f.startswith("sess-") and f.endswith(".json"):
                data = self.load(f.replace(".json", ""))
                if data and (status is None or data.get("status") == status):
                    sessions.append(data)
        return sessions

    def _write(self, session_id: str, data: dict):
        with self._lock:
            path = os.path.join(SESSIONS_DIR, f"{session_id}.json")
            _atomic_write(path, data)


class PendingRegistry:
    _lock = threading.Lock()

    def register_business_input(self, sender_id: str, sender_name: str, first_msg: str) -> str:
        entry_id = f"biz-{uuid.uuid4().hex[:8]}"
        now = datetime.now().isoformat()
        entry = {
            "type": "business_input",
            "sender_id": sender_id,
            "sender_name": sender_name,
            "buffer": [{"content": first_msg, "time": now}],
            "last_msg_at": now,
            "buffer_started_at": now,
            "silence_timeout_sec": BUSINESS_SILENCE_TIMEOUT,
            "max_wait_sec": BUSINESS_MAX_WAIT,
            "ask_count": 0,
            "max_asks": BUSINESS_MAX_ASKS,
            "status": "collecting",
        }
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            pending[entry_id] = entry
            _atomic_write(PENDING_FILE, pending)
        return entry_id

    def register_supplier_wait(self, session_id: str, supplier_group: str,
                               group_id: str, contact_person,
                               models: list, tool_use_id: str,
                               our_msg_id: str = None,
                               inquiry_text: str = "") -> str:
        entry_id = f"sup-{uuid.uuid4().hex[:8]}"
        now = datetime.now().isoformat()
        contacts = contact_person if isinstance(contact_person, list) else [contact_person]
        entry = {
            "type": "supplier_reply",
            "session_id": session_id,
            "supplier_group": supplier_group,
            "group_id": group_id,
            "contact_person": contacts[0],
            "contacts": contacts,
            "models": models,
            "tool_use_id": tool_use_id,
            "our_msg_id": our_msg_id,
            "inquiry_text": inquiry_text,
            "dialogue": [{"role": "bot", "content": inquiry_text, "time": now}] if inquiry_text else [],
            "awaiting_business_decision": False,
            "supplier_question": "",
            "buffer": [],
            "last_msg_at": None,
            "buffer_started_at": None,
            "silence_timeout_sec": SUPPLIER_SILENCE_TIMEOUT,
            "max_wait_sec": SUPPLIER_MAX_WAIT_INITIAL,
            "retry_count": 0,
            "max_retries": SUPPLIER_MAX_RETRIES,
            "status": "waiting",
            "reply": None,
            "created_at": now,
            "sent_at": now,
            "expires_at": (datetime.now() + timedelta(hours=24)).isoformat(),
        }
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            pending[entry_id] = entry
            _atomic_write(PENDING_FILE, pending)
        return entry_id

    def append_buffer(self, entry_id: str, sender: str, content: str, timestamp: str = None):
        ts = timestamp or datetime.now().isoformat()
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            if entry_id not in pending:
                return
            entry = pending[entry_id]
            if entry["type"] == "business_input":
                entry["buffer"].append({"content": content, "time": ts})
            else:
                entry["buffer"].append({"sender": sender, "content": content, "time": ts})
                if "dialogue" not in entry:
                    entry["dialogue"] = []
                entry["dialogue"].append({"role": "supplier", "sender": sender, "content": content, "time": ts})
            entry["last_msg_at"] = ts
            if entry.get("buffer_started_at") is None:
                entry["buffer_started_at"] = ts
            _atomic_write(PENDING_FILE, pending)

    def find_business_entry(self, sender_id: str) -> tuple[str, dict] | None:
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            for eid, entry in pending.items():
                if entry["type"] == "business_input" and entry["sender_id"] == sender_id:
                    return (eid, entry)
        return None

    def find_supplier_matches(self, group_name: str, sender_id: str, sender_name: str,
                              content: str, quote_msg_id: str = None) -> list[tuple[str, dict]]:
        now = datetime.now()
        matches = []
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            expired = []
            for eid, entry in pending.items():
                if entry["type"] != "supplier_reply":
                    continue
                if entry.get("status") == "done":
                    continue
                if entry.get("expires_at") and datetime.fromisoformat(entry["expires_at"]) < now:
                    expired.append(eid)
                    continue
                if entry["supplier_group"] != group_name:
                    continue
                hit = False
                if quote_msg_id and quote_msg_id == entry.get("our_msg_id"):
                    hit = True
                if not hit:
                    contacts = entry.get("contacts", [entry.get("contact_person", "")])
                    if sender_id in contacts or sender_name in contacts:
                        hit = True
                if not hit:
                    for model in entry["models"]:
                        if model and model in content:
                            hit = True
                            break
                if hit:
                    matches.append((eid, entry))
            if expired:
                for eid in expired:
                    pending.pop(eid, None)
                _atomic_write(PENDING_FILE, pending)
        if len(matches) > 1:
            matches.sort(key=lambda x: x[1].get("sent_at", "") or "")
        return matches

    def get_entry(self, entry_id: str) -> dict | None:
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            return pending.get(entry_id)

    def get_all(self) -> dict:
        with self._lock:
            return _safe_read(PENDING_FILE)

    def update_field(self, entry_id: str, field: str, value):
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            if entry_id not in pending:
                return
            pending[entry_id][field] = value
            _atomic_write(PENDING_FILE, pending)

    def remove_entry(self, entry_id: str):
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            pending.pop(entry_id, None)
            _atomic_write(PENDING_FILE, pending)

    def increment_retry(self, entry_id: str) -> int:
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            if entry_id not in pending:
                return -1
            pending[entry_id]["retry_count"] = pending[entry_id].get("retry_count", 0) + 1
            pending[entry_id]["last_msg_at"] = None
            pending[entry_id]["buffer_started_at"] = None
            pending[entry_id]["created_at"] = datetime.now().isoformat()
            from config import SUPPLIER_MAX_WAIT_FOLLOWUP
            pending[entry_id]["max_wait_sec"] = SUPPLIER_MAX_WAIT_FOLLOWUP
            _atomic_write(PENDING_FILE, pending)
            return pending[entry_id]["retry_count"]

    def append_dialogue(self, entry_id: str, role: str, content: str, timestamp: str = None):
        """追加一条对话历史（role: 'bot' 或 'supplier'）。"""
        ts = timestamp or datetime.now().isoformat()
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            if entry_id not in pending:
                return
            entry = pending[entry_id]
            if "dialogue" not in entry:
                entry["dialogue"] = []
            entry["dialogue"].append({"role": role, "content": content, "time": ts})
            _atomic_write(PENDING_FILE, pending)

    def mark_awaiting_decision(self, entry_id: str, question: str):
        """把 supplier_reply entry 标记为待业务方决策，并放宽 max_wait 给业务方留时间。
        清空 buffer：当前供应商消息已被处理（转发给业务方），不应再被超时检查重复评估。"""
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            if entry_id not in pending:
                return
            from config import SUPPLIER_MAX_WAIT_FOLLOWUP
            entry = pending[entry_id]
            entry["awaiting_business_decision"] = True
            entry["supplier_question"] = question
            entry["buffer"] = []
            entry["last_msg_at"] = None
            entry["buffer_started_at"] = None
            entry["created_at"] = datetime.now().isoformat()
            entry["max_wait_sec"] = SUPPLIER_MAX_WAIT_FOLLOWUP
            _atomic_write(PENDING_FILE, pending)

    def clear_awaiting_decision(self, entry_id: str):
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            if entry_id not in pending:
                return
            entry = pending[entry_id]
            entry["awaiting_business_decision"] = False
            entry["supplier_question"] = ""
            for d in entry.get("dialogue", []):
                if d.get("role") == "supplier_asking":
                    d["role"] = "supplier_asking_resolved"
            _atomic_write(PENDING_FILE, pending)

    def find_awaiting_decision(self, sender_id: str) -> tuple[str, dict] | None:
        """查找该业务方挂起的待决策 entry（基于 session_id 反查 sender_id）。"""
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            for eid, entry in pending.items():
                if entry.get("type") != "supplier_reply":
                    continue
                if not entry.get("awaiting_business_decision"):
                    continue
                session_id = entry.get("session_id", "")
                if not session_id:
                    continue
                sess_path = os.path.join(SESSIONS_DIR, f"{session_id}.json")
                sess_data = _safe_read(sess_path)
                if sess_data.get("metadata", {}).get("sender_id", "") == sender_id:
                    return (eid, entry)
        return None

    def find_active_supplier_entries(self, sender_id: str) -> list[tuple[str, dict]]:
        """查找该业务方所有活跃的 supplier_reply entry。"""
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            results = []
            for eid, entry in pending.items():
                if entry.get("type") != "supplier_reply":
                    continue
                if entry.get("status") == "done":
                    continue
                session_id = entry.get("session_id", "")
                if not session_id:
                    continue
                sess_path = os.path.join(SESSIONS_DIR, f"{session_id}.json")
                sess_data = _safe_read(sess_path)
                if sess_data.get("metadata", {}).get("sender_id", "") == sender_id:
                    results.append((eid, entry))
            return results

    def reset_silence_timer(self, entry_id: str):
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            if entry_id not in pending:
                return
            pending[entry_id]["last_msg_at"] = None
            pending[entry_id]["buffer_started_at"] = None
            _atomic_write(PENDING_FILE, pending)

    def mark_entry_done(self, entry_id: str, reply_content: str):
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            if entry_id not in pending:
                return
            pending[entry_id]["status"] = "done"
            pending[entry_id]["reply"] = reply_content
            _atomic_write(PENDING_FILE, pending)

    def find_session_entries(self, session_id: str) -> list[tuple[str, dict]]:
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            results = []
            for eid, entry in pending.items():
                if entry.get("type") == "supplier_reply" and entry.get("session_id") == session_id:
                    results.append((eid, entry))
            return results

    def find_session_entries_by_group(self, group_id: str) -> list[tuple[str, dict]]:
        """查找指定群内所有 supplier_reply entry（用于检测群内挂起询价）。"""
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            results = []
            for eid, entry in pending.items():
                if entry.get("type") != "supplier_reply":
                    continue
                gid = entry.get("group_id") or entry.get("supplier_group", "")
                if gid == group_id:
                    results.append((eid, entry))
            return results

    def all_session_entries_done(self, session_id: str) -> bool:
        entries = self.find_session_entries(session_id)
        if not entries:
            return False
        for _, e in entries:
            if e.get("awaiting_business_decision"):
                continue
            if e["status"] != "done":
                return False
        return True

    def collect_session_replies(self, session_id: str) -> dict:
        replies = {}
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            to_remove = []
            for eid, entry in pending.items():
                if entry.get("type") == "supplier_reply" and entry.get("session_id") == session_id:
                    if entry.get("awaiting_business_decision"):
                        continue
                    supplier = entry.get("supplier_group", "未知供应商")
                    models_key = ",".join(entry.get("models", []))
                    key = f"{supplier}|{models_key}" if models_key else f"{supplier}|{eid}"
                    replies[key] = entry.get("reply", "")
                    to_remove.append(eid)
            for eid in to_remove:
                pending.pop(eid, None)
            if to_remove:
                _atomic_write(PENDING_FILE, pending)
        return replies

    def update_ask_count(self, entry_id: str) -> int:
        with self._lock:
            pending = _safe_read(PENDING_FILE)
            if entry_id not in pending:
                return -1
            pending[entry_id]["ask_count"] = pending[entry_id].get("ask_count", 0) + 1
            pending[entry_id]["status"] = "asking"
            pending[entry_id]["last_msg_at"] = datetime.now().isoformat()
            _atomic_write(PENDING_FILE, pending)
            return pending[entry_id]["ask_count"]

    def check_all_timeouts(self) -> list[dict]:
        now = datetime.now()
        actions = []
        with self._lock:
            pending = _safe_read(PENDING_FILE)
        for entry_id, entry in pending.items():
            if entry.get("status") == "done":
                continue
            if entry.get("awaiting_business_decision"):
                created = entry.get("created_at")
                if created and (now - datetime.fromisoformat(created)).total_seconds() > entry.get("max_wait_sec", 1800):
                    actions.append({"entry_id": entry_id, "type": entry["type"],
                                    "timeout_type": "awaiting_expired", "entry": entry})
                continue
            last_msg = entry.get("last_msg_at")
            started = entry.get("buffer_started_at")
            if not last_msg:
                if entry["type"] == "supplier_reply" and entry.get("created_at"):
                    created = datetime.fromisoformat(entry["created_at"])
                    if (now - created).total_seconds() > entry["max_wait_sec"]:
                        actions.append({"entry_id": entry_id, "type": entry["type"],
                                        "timeout_type": "max_wait", "entry": entry})
                continue
            silence = (now - datetime.fromisoformat(last_msg)).total_seconds()
            total = (now - datetime.fromisoformat(started)).total_seconds() if started else 0
            if total > entry["max_wait_sec"]:
                actions.append({"entry_id": entry_id, "type": entry["type"],
                                "timeout_type": "max_wait", "entry": entry})
            elif silence > entry["silence_timeout_sec"]:
                actions.append({"entry_id": entry_id, "type": entry["type"],
                                "timeout_type": "silence", "entry": entry})
        return actions

