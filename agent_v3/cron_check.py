import logging
import sys
import time

from session_store import PendingRegistry
from collector import BusinessCollector, SupplierCollector

log = logging.getLogger("cron_check")
registry = PendingRegistry()
business_collector = BusinessCollector()
supplier_collector = SupplierCollector()


def handle_timeouts() -> list[dict]:
    actions = registry.check_all_timeouts()
    if actions:
        log.info(f"[超时检查] 发现 {len(actions)} 个超时条目")
    results = []
    for action in actions:
        entry_id = action["entry_id"]
        entry_type = action["type"]
        timeout_type = action["timeout_type"]
        log.info(f"[超时检查] entry={entry_id} type={entry_type} timeout={timeout_type}")

        try:
            if entry_type == "business_input":
                if timeout_type == "max_wait":
                    entry = action["entry"]
                    missing = "信息不完整（超时未补充）"
                    log.info(f"  ③ 业务max_wait超时 → 硬切 entry={entry_id}")
                    business_collector.hard_cut(entry_id, entry["sender_id"], missing)
                    results.append({"entry_id": entry_id, "action": "hard_cut"})
                else:
                    log.info(f"  ③ 业务静默超时 → 触发评估 entry={entry_id}")
                    result = business_collector.evaluate(entry_id)
                    results.append({"entry_id": entry_id, "action": result.get("action")})

            elif entry_type == "supplier_reply":
                entry = action["entry"]
                if timeout_type == "awaiting_expired":
                    log.info(f"  ⑦ 旁路追问超时未回复 → 清理 entry={entry_id}")
                    registry.remove_entry(entry_id)
                    results.append({"entry_id": entry_id, "action": "awaiting_expired"})
                    continue
                if entry.get("awaiting_business_decision"):
                    log.info(f"  ⑦ 供应商entry挂起待业务决策 → 跳过 entry={entry_id}")
                    continue
                if timeout_type == "max_wait":
                    if entry.get("buffer"):
                        log.info(f"  ⑦ 供应商max_wait超时(有buffer) → 评估 entry={entry_id}")
                        result = supplier_collector.evaluate(entry_id)
                        results.append({"entry_id": entry_id, "action": result.get("action")})
                    else:
                        if entry.get("retry_count", 0) < entry.get("max_retries", 2):
                            log.info(f"  ⑦ 供应商max_wait超时(无回复) → 追问 entry={entry_id}")
                            supplier_collector.ask_followup(entry_id, entry, entry["models"], is_timeout=True)
                            results.append({"entry_id": entry_id, "action": "followup_no_reply"})
                        else:
                            log.info(f"  ⑦ 供应商超时(已达重试上限) → 超时唤醒 entry={entry_id}")
                            result = supplier_collector.wake_session_partial(
                                entry_id, "供应商未在规定时间内回复", entry["models"])
                            results.append({"entry_id": entry_id, "action": "timeout_final"})
                            try:
                                from audit import notify_timeout
                                from session_store import SessionStore
                                _sess = SessionStore().load(entry.get("session_id", "")) or {}
                                _meta = _sess.get("metadata", {})
                                _sid = _meta.get("sender_id", "")
                                _sname = _meta.get("sender_name", _sid)
                                _req = _meta.get("original_request", "")
                                if not _req:
                                    _msgs = _sess.get("messages", [])
                                    if _msgs and isinstance(_msgs[0].get("content", ""), str):
                                        _req = _msgs[0]["content"][:200]
                                notify_timeout(_sid, _sname, _req,
                                               entry.get("supplier_group", ""), entry.get("models", []))
                            except Exception as _e:
                                log.warning(f"  超时通知异常: {_e}")
                else:
                    if entry.get("dispatched"):
                        continue
                    log.info(f"  ⑦ 供应商静默超时 → 评估 entry={entry_id}")
                    result = supplier_collector.evaluate(entry_id)
                    results.append({"entry_id": entry_id, "action": result.get("action")})
        except Exception as e:
            log.error(f"[超时检查] entry={entry_id} 处理异常: {e}")
            results.append({"entry_id": entry_id, "action": "error"})

    return results


if __name__ == "__main__":
    if "--daemon" in sys.argv:
        print("cron_check daemon started (30s interval)")
        while True:
            results = handle_timeouts()
            if results:
                print(f"[cron] processed {len(results)} timeout(s): {results}")
            time.sleep(30)
    else:
        results = handle_timeouts()
        print(f"Processed {len(results)} timeout(s)")

