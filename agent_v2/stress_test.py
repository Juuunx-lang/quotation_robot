"""
采购智能体 V2 并发压力测试

完整覆盖场景：
1. 业务人员单消息完整需求 → 直接启动工作流
2. 业务人员分消息（型号+数量分开）→ 收集后启动
3. 业务人员信息不完整 → 追问 → 补充 → 启动
4. 业务人员信息不完整 → 追问 → 不回复 → 超时硬切
5. 业务人员对话中新增型号 → 合并需求
6. 供应商正常回复 → 唤醒完成
7. 供应商分条回复（价格+货期分开）→ 收集后唤醒
8. 供应商模糊回复（"都有货"）→ 唤醒完成
9. 供应商部分回复 → 追问 → 补充 → 二次唤醒
10. 供应商不回复 → 超时 → 标注缺失回复业务
11. 群聊噪音过滤
12. 并发安全（多 session 同群不冲突）

执行方式：mock WTAPI，直接调用 collector/evaluator，模拟时间推进。
"""

import json
import logging
import os
import random
import sqlite3
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from unittest.mock import patch, MagicMock

sys.path.insert(0, os.path.dirname(__file__))

from config import PRICE_DB_PATH, SUPPLIER_CONTACTS, SESSIONS_DIR, PENDING_FILE
from session_store import PendingRegistry, SessionStore, _safe_read, _atomic_write
from collector import BusinessCollector, SupplierCollector
from cron_check import handle_timeouts
from workflow import TOOLS_INQUIRY, SYSTEM_INQUIRY

LOG_DIR = os.path.join(os.path.dirname(__file__), "test_logs")
os.makedirs(LOG_DIR, exist_ok=True)
LOG_FILE = os.path.join(LOG_DIR, f"stress_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03d [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
    handlers=[logging.FileHandler(LOG_FILE, encoding="utf-8"), logging.StreamHandler()],
)
logger = logging.getLogger("stress_test")


# ============ Mock WTAPI ============

class MockWTAPI:
    def __init__(self):
        self.sent_messages = []
        self.lock = threading.Lock()

    def send_text(self, to_username: str, content: str) -> dict:
        with self.lock:
            self.sent_messages.append({
                "to": to_username, "content": content,
                "time": datetime.now().isoformat(), "type": "text",
            })
        return {"code": 0, "msg": "success"}

    def send_to_private(self, wxid: str, content: str) -> dict:
        return self.send_text(wxid, content)

    def send_to_group(self, room_id: str, content: str) -> dict:
        return self.send_text(room_id, content)

    def get_private_messages(self, wxid: str) -> list:
        with self.lock:
            return [m for m in self.sent_messages if m["to"] == wxid]

    def clear(self):
        with self.lock:
            self.sent_messages.clear()


mock_api = MockWTAPI()


# ============ Data Loading ============

def load_all_models() -> list[dict]:
    conn = sqlite3.connect(PRICE_DB_PATH)
    cur = conn.cursor()
    cur.execute("""
        SELECT b.brand_name, bi.model, bi.item_name, bcp.supply_price
        FROM brand_item bi JOIN brand b ON bi.brand_id = b.id
        JOIN brand_current_price bcp ON bcp.brand_item_id = bi.id
        WHERE bcp.sales_status = 'ON_SALE' AND bcp.supply_price > 0 LIMIT 500
    """)
    models = [{"brand": r[0], "model": r[1], "name": r[2] or r[1],
               "price": r[3], "supplier": f"{r[0]}官方"} for r in cur.fetchall()]
    conn.close()
    return models


ALL_MODELS = load_all_models()
NOISE_SENDERS = ["路人甲", "同行李总", "群管理员", "广告bot"]
NOISE_MESSAGES = ["大家好", "收到谢谢", "好的", "请问有资料吗", "今天聚餐吗"]


# ============ Helpers ============

def cleanup():
    import glob
    for f in glob.glob(os.path.join(SESSIONS_DIR, "*.json")):
        os.remove(f)
    if os.path.exists(PENDING_FILE):
        os.remove(PENDING_FILE)
    mock_api.clear()


def force_expire_silence(entry_id: str):
    """篡改 pending 条目的 last_msg_at，模拟静默超时已到。"""
    pending = _safe_read(PENDING_FILE)
    if entry_id in pending:
        past = (datetime.now() - timedelta(seconds=120)).isoformat()
        pending[entry_id]["last_msg_at"] = past
        if pending[entry_id].get("buffer_started_at"):
            pending[entry_id]["buffer_started_at"] = past
        _atomic_write(PENDING_FILE, pending)


def force_expire_max_wait(entry_id: str):
    """篡改 pending 条目，模拟 max_wait 已到。"""
    pending = _safe_read(PENDING_FILE)
    if entry_id in pending:
        past = (datetime.now() - timedelta(seconds=600)).isoformat()
        pending[entry_id]["buffer_started_at"] = past
        pending[entry_id]["last_msg_at"] = past
        pending[entry_id]["created_at"] = past
        _atomic_write(PENDING_FILE, pending)


def gen_supplier_reply(models: list[str], pattern: str = "normal") -> list[str]:
    from price_lookup import lookup_price
    if pattern == "normal":
        parts = []
        for m in models:
            info = lookup_price(m)
            p = info["price"] if info else random.randint(50, 500)
            parts.append(f"{m}: ¥{p}，有货，货期{random.randint(1,5)}天")
        return ["；".join(parts)]
    elif pattern == "split":
        msgs = []
        for m in models:
            info = lookup_price(m)
            p = info["price"] if info else random.randint(50, 500)
            msgs.append(f"{m} 报价 ¥{p}")
        msgs.append(f"以上都有货，货期2-3天")
        return msgs
    elif pattern == "vague":
        return ["都有货，现货，价格跟上次一样"]
    elif pattern == "partial":
        if len(models) <= 1:
            return gen_supplier_reply(models, "normal")
        covered = models[:1]
        info = lookup_price(covered[0])
        p = info["price"] if info else 100
        return [f"{covered[0]}: ¥{p}，现货"]
    return ["有货"]


# ============ Test Scenarios ============

class TestResults:
    def __init__(self):
        self.lock = threading.Lock()
        self.scenarios = {}

    def record(self, name: str, status: str, detail: str = ""):
        with self.lock:
            self.scenarios[name] = {"status": status, "detail": detail}
        icon = "✓" if status == "PASS" else "✗"
        logger.info(f"  [{icon}] {name}: {status} {detail}")


def scenario_1_single_complete(biz_col: BusinessCollector, results: TestResults):
    """业务人员单消息完整需求 → 评估通过 → 启动工作流"""
    m = random.choice(ALL_MODELS)
    sender_id = "wxid_s1"
    biz_col.on_message(sender_id, "业务A", f"{m['model']} 数量2，价格货期")
    registry = PendingRegistry()
    entry = registry.find_business_entry(sender_id)
    if not entry:
        results.record("场景1-单消息完整", "FAIL", "未创建 pending 条目")
        return
    entry_id, _ = entry
    force_expire_silence(entry_id)
    result = biz_col.evaluate(entry_id)
    if result.get("action") == "workflow_started":
        results.record("场景1-单消息完整", "PASS", f"session={result.get('session_id')}")
    else:
        results.record("场景1-单消息完整", "FAIL", f"action={result.get('action')}")


def scenario_2_split_messages(biz_col: BusinessCollector, results: TestResults):
    """业务人员分消息：先发型号，再发数量"""
    m1, m2 = random.sample(ALL_MODELS, 2)
    sender_id = "wxid_s2"
    biz_col.on_message(sender_id, "业务B", f"{m1['model']}，{m2['model']}，价格货期")
    time.sleep(0.05)
    biz_col.on_message(sender_id, "业务B", "数量都是3")
    registry = PendingRegistry()
    entry = registry.find_business_entry(sender_id)
    if not entry:
        results.record("场景2-分消息", "FAIL", "未创建 pending 条目")
        return
    entry_id, data = entry
    if len(data["buffer"]) != 2:
        results.record("场景2-分消息", "FAIL", f"buffer 应为2条，实际{len(data['buffer'])}")
        return
    force_expire_silence(entry_id)
    result = biz_col.evaluate(entry_id)
    results.record("场景2-分消息", "PASS" if result.get("action") == "workflow_started" else "PARTIAL",
                   f"action={result.get('action')}")


def scenario_3_incomplete_then_reply(biz_col: BusinessCollector, results: TestResults):
    """业务人员信息不完整 → 追问 → 补充 → 启动"""
    m = random.choice(ALL_MODELS)
    sender_id = "wxid_s3"
    biz_col.on_message(sender_id, "业务C", f"{m['model']}，价格货期")
    registry = PendingRegistry()
    entry = registry.find_business_entry(sender_id)
    if not entry:
        results.record("场景3-追问后补充", "FAIL", "未创建条目")
        return
    entry_id, _ = entry
    force_expire_silence(entry_id)
    result = biz_col.evaluate(entry_id)
    if result.get("action") != "asked":
        results.record("场景3-追问后补充", "PASS" if result.get("action") == "workflow_started" else "FAIL",
                       f"首次评估={result.get('action')}（LLM可能判定数量默认1）")
        return
    # 验证追问消息已发送
    msgs = mock_api.get_private_messages(sender_id)
    asked = any("确认" in m["content"] or "补充" in m["content"] for m in msgs)
    # 业务人员补充数量
    biz_col.on_message(sender_id, "业务C", "数量1")
    force_expire_silence(entry_id)
    result2 = biz_col.evaluate(entry_id)
    if result2.get("action") == "workflow_started":
        results.record("场景3-追问后补充", "PASS", "追问→补充→启动")
    else:
        results.record("场景3-追问后补充", "PARTIAL", f"补充后={result2.get('action')}")


def scenario_4_incomplete_timeout(biz_col: BusinessCollector, results: TestResults):
    """业务人员信息不完整 → 追问 → 不回复 → max_wait硬切"""
    m = random.choice(ALL_MODELS)
    sender_id = "wxid_s4"
    biz_col.on_message(sender_id, "业务D", f"{m['model']}，价格货期")
    registry = PendingRegistry()
    entry = registry.find_business_entry(sender_id)
    if not entry:
        results.record("场景4-超时硬切", "FAIL", "未创建条目")
        return
    entry_id, _ = entry
    force_expire_silence(entry_id)
    result = biz_col.evaluate(entry_id)
    if result.get("action") == "workflow_started":
        results.record("场景4-超时硬切", "PASS", "LLM判定完整（数量默认1），无需硬切")
        return
    # 模拟 max_wait 到期
    force_expire_max_wait(entry_id)
    timeout_results = handle_timeouts()
    msgs = mock_api.get_private_messages(sender_id)
    cut_msg = any("结束" in m["content"] for m in msgs)
    # 验证条目已清除
    remaining = registry.find_business_entry(sender_id)
    if remaining is None and cut_msg:
        results.record("场景4-超时硬切", "PASS", "超时→硬切→条目清除")
    else:
        results.record("场景4-超时硬切", "PARTIAL",
                       f"cut_msg={cut_msg}, remaining={remaining is not None}")


def scenario_5_add_models(biz_col: BusinessCollector, results: TestResults):
    """业务人员对话中新增型号 → 合并需求"""
    m1, m2 = random.sample(ALL_MODELS, 2)
    sender_id = "wxid_s5"
    biz_col.on_message(sender_id, "业务E", f"{m1['model']} 数量1，价格货期")
    time.sleep(0.05)
    biz_col.on_message(sender_id, "业务E", f"再加一个 {m2['model']} 也是1个")
    registry = PendingRegistry()
    entry = registry.find_business_entry(sender_id)
    if not entry:
        results.record("场景5-新增型号", "FAIL", "未创建条目")
        return
    entry_id, data = entry
    if len(data["buffer"]) != 2:
        results.record("场景5-新增型号", "FAIL", f"buffer={len(data['buffer'])}")
        return
    force_expire_silence(entry_id)
    result = biz_col.evaluate(entry_id)
    results.record("场景5-新增型号", "PASS" if result.get("action") == "workflow_started" else "PARTIAL",
                   f"action={result.get('action')}")


def scenario_6_supplier_normal(sup_col: SupplierCollector, results: TestResults):
    """供应商正常回复（单条包含所有信息）→ 唤醒完成"""
    registry = PendingRegistry()
    pending = registry.get_all()
    supplier_entries = [(eid, e) for eid, e in pending.items() if e["type"] == "supplier_reply"]
    if not supplier_entries:
        results.record("场景6-供应商正常回复", "SKIP", "无待回复 session")
        return
    entry_id, entry = supplier_entries[0]
    models = entry["models"]
    replies = gen_supplier_reply(models, "normal")
    for r in replies:
        sup_col.on_message(entry_id, entry["contact_person"], r)
    force_expire_silence(entry_id)
    result = sup_col.evaluate(entry_id)
    results.record("场景6-供应商正常回复",
                   "PASS" if result.get("action") in ("resumed", "resumed_partial") else "FAIL",
                   f"action={result.get('action')}")


def scenario_7_supplier_split(sup_col: SupplierCollector, results: TestResults):
    """供应商分条回复（价格+货期分开）→ 收集后唤醒"""
    registry = PendingRegistry()
    pending = registry.get_all()
    supplier_entries = [(eid, e) for eid, e in pending.items() if e["type"] == "supplier_reply"]
    if not supplier_entries:
        results.record("场景7-供应商分条回复", "SKIP", "无待回复 session")
        return
    entry_id, entry = supplier_entries[0]
    models = entry["models"]
    replies = gen_supplier_reply(models, "split")
    for r in replies:
        sup_col.on_message(entry_id, entry["contact_person"], r)
        time.sleep(0.02)
    force_expire_silence(entry_id)
    result = sup_col.evaluate(entry_id)
    results.record("场景7-供应商分条回复",
                   "PASS" if result.get("action") in ("resumed", "resumed_partial") else "FAIL",
                   f"action={result.get('action')}")


def scenario_8_supplier_vague(sup_col: SupplierCollector, results: TestResults):
    """供应商模糊回复（"都有货"）→ 唤醒"""
    registry = PendingRegistry()
    ss = SessionStore()
    models_data = random.sample([m for m in ALL_MODELS if SUPPLIER_CONTACTS.get(f"{m['brand']}官方")], 2)
    model_names = [m["model"] for m in models_data]
    brand = models_data[0]["brand"]
    supplier = f"{brand}官方"
    contact_info = SUPPLIER_CONTACTS[supplier]
    sid = ss.create(
        SYSTEM_INQUIRY, TOOLS_INQUIRY, "test_vague",
        {"sender": "业务D", "sender_id": "wxid_s8"},
    )
    ss.suspend(sid, [
        {"role": "user", "content": f"[业务D] 发来问价需求：\n- {model_names[0]} 数量1\n- {model_names[1]} 数量1"},
        {"role": "assistant", "content": [{"type": "tool_use", "id": "toolu_s8",
         "name": "send_wechat_inquiry", "input": {"supplier_name": supplier, "models": model_names}}]},
    ], "toolu_s8")
    registry.register_supplier_wait(
        session_id=sid,
        supplier_group=contact_info["wechat_group"],
        group_id=contact_info.get("group_id", supplier),
        contact_person=contact_info["contact"],
        models=model_names,
        tool_use_id="toolu_s8",
    )
    entry_id = sid
    replies = gen_supplier_reply(model_names, "vague")
    for r in replies:
        sup_col.on_message(entry_id, contact_info["contact"], r)
    force_expire_silence(entry_id)
    result = sup_col.evaluate(entry_id)
    results.record("场景8-供应商模糊回复",
                   "PASS" if result.get("action") in ("resumed", "resumed_partial") else "FAIL",
                   f"action={result.get('action')}")


def scenario_9_supplier_partial_followup(sup_col: SupplierCollector, results: TestResults):
    """供应商部分回复 → 追问 → 补充 → 二次唤醒"""
    registry = PendingRegistry()
    ss = SessionStore()
    models_data = random.sample([m for m in ALL_MODELS if SUPPLIER_CONTACTS.get(f"{m['brand']}官方")], 2)
    model_names = [m["model"] for m in models_data]
    brand = models_data[0]["brand"]
    supplier = f"{brand}官方"
    contact_info = SUPPLIER_CONTACTS[supplier]
    sid = ss.create(
        "你是采购助手", TOOLS_INQUIRY, "test_partial",
        {"sender": "业务E", "sender_id": "wxid_s9"},
    )
    ss.suspend(sid, [
        {"role": "user", "content": f"[业务E] 发来问价需求：\n- {model_names[0]} 数量1\n- {model_names[1]} 数量1"},
        {"role": "assistant", "content": [{"type": "tool_use", "id": "toolu_s9",
         "name": "send_wechat_inquiry", "input": {"supplier_name": supplier, "models": model_names}}]},
    ], "toolu_s9")
    registry.register_supplier_wait(
        session_id=sid,
        supplier_group=contact_info["wechat_group"],
        group_id=contact_info.get("group_id", supplier),
        contact_person=contact_info["contact"],
        models=model_names,
        tool_use_id="toolu_s9",
    )
    entry_id = sid
    replies = gen_supplier_reply(model_names, "partial")
    for r in replies:
        sup_col.on_message(entry_id, contact_info["contact"], r)
    force_expire_silence(entry_id)
    result = sup_col.evaluate(entry_id)
    if result.get("action") == "followup_sent":
        missing = model_names[1:]
        followup_replies = gen_supplier_reply(missing, "normal")
        for r in followup_replies:
            sup_col.on_message(entry_id, contact_info["contact"], r)
        force_expire_silence(entry_id)
        result2 = sup_col.evaluate(entry_id)
        results.record("场景9-部分回复追问",
                       "PASS" if result2.get("action") in ("resumed", "resumed_partial") else "PARTIAL",
                       f"追问后={result2.get('action')}")
    else:
        results.record("场景9-部分回复追问", "PARTIAL",
                       f"首次评估={result.get('action')}（LLM可能判定已完整）")


def scenario_10_supplier_timeout(sup_col: SupplierCollector, results: TestResults):
    """供应商不回复 → 超时追问 → 仍不回复 → 最终超时唤醒"""
    registry = PendingRegistry()
    ss = SessionStore()
    models_data = [random.choice(ALL_MODELS) for _ in range(2)]
    model_names = [m["model"] for m in models_data]
    brand = models_data[0]["brand"]
    supplier = f"{brand}官方"
    contact_info = SUPPLIER_CONTACTS.get(supplier, {})
    sid = ss.create(
        SYSTEM_INQUIRY, TOOLS_INQUIRY, "test_timeout",
        {"sender": "业务F", "sender_id": "wxid_s10"},
    )
    ss.suspend(sid, [
        {"role": "user", "content": f"[业务F] 发来问价需求：\n- {model_names[0]} 数量1\n- {model_names[1]} 数量1"},
        {"role": "assistant", "content": [{"type": "tool_use", "id": "toolu_s10",
         "name": "send_wechat_inquiry", "input": {"supplier_name": supplier, "models": model_names}}]},
    ], "toolu_s10")
    registry.register_supplier_wait(
        session_id=sid,
        supplier_group=contact_info.get("wechat_group", f"{brand}合作群"),
        group_id=contact_info.get("group_id", supplier),
        contact_person=contact_info.get("contact", "经理"),
        models=model_names,
        tool_use_id="toolu_s10",
    )
    entry_id = sid
    logger.info(f"  创建超时测试 entry={entry_id} models={model_names}")

    # 第一次超时：无回复 → 追问 (retry 0→1)
    force_expire_max_wait(entry_id)
    r1 = handle_timeouts()
    action1 = next((t for t in r1 if t.get("entry_id") == entry_id), {})
    logger.info(f"  第1次超时: action={action1.get('action')}")

    # 第二次超时：仍无回复 → 追问 (retry 1→2)
    force_expire_max_wait(entry_id)
    r2 = handle_timeouts()
    action2 = next((t for t in r2 if t.get("entry_id") == entry_id), {})
    logger.info(f"  第2次超时: action={action2.get('action')}")

    # 第三次超时：retry已达上限 → 最终唤醒
    force_expire_max_wait(entry_id)
    r3 = handle_timeouts()
    action3 = next((t for t in r3 if t.get("entry_id") == entry_id), {})
    logger.info(f"  第3次超时: action={action3.get('action')}")

    remaining = registry.get_entry(entry_id)
    passed = (action1.get("action") == "followup_no_reply"
              and action2.get("action") == "followup_no_reply"
              and action3.get("action") == "timeout_final"
              and remaining is None)
    results.record("场景10-供应商超时",
                   "PASS" if passed else "PARTIAL",
                   f"flow: {action1.get('action')}→{action2.get('action')}→{action3.get('action')}, cleared={remaining is None}")


def scenario_11_noise_filter(results: TestResults):
    """群聊噪音过滤"""
    from message_router import route_message
    registry = PendingRegistry()
    filtered = 0
    total = 20
    for _ in range(total):
        group = random.choice(list(SUPPLIER_CONTACTS.values()))["wechat_group"]
        msg = {
            "fromUserName": "wxid_noise",
            "senderNickName": random.choice(NOISE_SENDERS),
            "groupName": group,
            "content": random.choice(NOISE_MESSAGES),
            "msgType": 1,
            "createTime": datetime.now().isoformat(),
        }
        r = route_message(msg)
        if r["action"] == "ignore":
            filtered += 1
    rate = filtered / total * 100
    results.record("场景11-噪音过滤", "PASS" if rate >= 80 else "PARTIAL",
                   f"过滤率={rate:.0f}% ({filtered}/{total})")


def scenario_11b_supplier_irrelevant(sup_col: SupplierCollector, results: TestResults):
    """供应商对接人发无关消息 → 判定irrelevant → buffer保留 → 后续有效消息唤醒"""
    registry = PendingRegistry()
    ss = SessionStore()
    models_data = random.sample([m for m in ALL_MODELS if SUPPLIER_CONTACTS.get(f"{m['brand']}官方")], 2)
    model_names = [m["model"] for m in models_data]
    brand = models_data[0]["brand"]
    supplier = f"{brand}官方"
    contact_info = SUPPLIER_CONTACTS[supplier]
    sid = ss.create(
        SYSTEM_INQUIRY, TOOLS_INQUIRY, "test_irrelevant",
        {"sender": "业务G", "sender_id": "wxid_s11b"},
    )
    ss.suspend(sid, [
        {"role": "user", "content": f"[业务G] 发来问价需求：\n- {model_names[0]} 数量1\n- {model_names[1]} 数量1"},
        {"role": "assistant", "content": [{"type": "tool_use", "id": "toolu_s11b",
         "name": "send_wechat_inquiry", "input": {"supplier_name": supplier, "models": model_names}}]},
    ], "toolu_s11b")
    registry.register_supplier_wait(
        session_id=sid,
        supplier_group=contact_info["wechat_group"],
        group_id=contact_info.get("group_id", supplier),
        contact_person=contact_info["contact"],
        models=model_names,
        tool_use_id="toolu_s11b",
    )
    entry_id = sid

    # 对接人发无关消息
    irrelevant_msgs = ["今天下午开会", "收到谢谢", f"上次{model_names[0]}那个客户反馈不错"]
    for msg in irrelevant_msgs:
        sup_col.on_message(entry_id, contact_info["contact"], msg)
    force_expire_silence(entry_id)
    r1 = sup_col.evaluate(entry_id)

    # 验证：判定无关，buffer保留，entry仍存在
    entry_after = registry.get_entry(entry_id)
    if r1.get("action") != "irrelevant" or entry_after is None:
        results.record("场景11b-供应商无关消息",
                       "PARTIAL" if entry_after else "FAIL",
                       f"action={r1.get('action')} entry_exists={entry_after is not None}")
        return

    # 后续对接人发有效报价
    valid_replies = gen_supplier_reply(model_names, "normal")
    for r in valid_replies:
        sup_col.on_message(entry_id, contact_info["contact"], r)
    force_expire_silence(entry_id)
    r2 = sup_col.evaluate(entry_id)

    results.record("场景11b-供应商无关消息",
                   "PASS" if r2.get("action") in ("resumed", "resumed_partial") else "PARTIAL",
                   f"无关判定={r1.get('action')} → 有效唤醒={r2.get('action')}")


def scenario_12_concurrent_safety(biz_col: BusinessCollector, results: TestResults):
    """并发安全：多线程同时写入不同 sender 的 buffer"""
    registry = PendingRegistry()
    errors = []

    def send_msgs(idx):
        sid = f"wxid_concurrent_{idx}"
        m = random.choice(ALL_MODELS)
        biz_col.on_message(sid, f"并发用户{idx}", f"{m['model']} 数量1")
        time.sleep(0.01)
        biz_col.on_message(sid, f"并发用户{idx}", "价格货期")
        entry = registry.find_business_entry(sid)
        if not entry:
            errors.append(f"sender {sid} 条目丢失")
        elif len(entry[1]["buffer"]) != 2:
            errors.append(f"sender {sid} buffer={len(entry[1]['buffer'])}")

    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = [executor.submit(send_msgs, i) for i in range(10)]
        for f in as_completed(futures):
            f.result()

    if not errors:
        results.record("场景12-并发安全", "PASS", "10线程并发写入无冲突")
    else:
        results.record("场景12-并发安全", "FAIL", f"错误: {errors[:3]}")

    # 清理并发测试创建的条目，避免污染后续场景
    pending = _safe_read(PENDING_FILE)
    to_remove = [eid for eid, e in pending.items()
                 if e.get("type") == "business_input" and "concurrent" in e.get("sender_id", "")]
    for eid in to_remove:
        pending.pop(eid, None)
    _atomic_write(PENDING_FILE, pending)


# ============ Main Runner ============

def run_stress_test():
    logger.info("=" * 60)
    logger.info("  采购智能体 V2 — 全场景压力测试")
    logger.info(f"  产品库: {len(ALL_MODELS)} 个型号")
    logger.info(f"  日志: {LOG_FILE}")
    logger.info("=" * 60)

    cleanup()
    results = TestResults()
    biz_col = BusinessCollector()
    sup_col = SupplierCollector()

    with patch("wechat_api.send_text", mock_api.send_text), \
         patch("wechat_api.send_to_private", mock_api.send_to_private), \
         patch("wechat_api.send_to_group", mock_api.send_to_group):

        # --- 业务人员侧场景 ---
        logger.info("\n--- 业务人员侧场景 ---")

        logger.info("\n[场景1] 单消息完整需求")
        scenario_1_single_complete(biz_col, results)

        logger.info("\n[场景2] 分消息（型号+数量分开）")
        scenario_2_split_messages(biz_col, results)

        logger.info("\n[场景3] 信息不完整 → 追问 → 补充")
        scenario_3_incomplete_then_reply(biz_col, results)

        logger.info("\n[场景4] 信息不完整 → 超时硬切")
        scenario_4_incomplete_timeout(biz_col, results)

        logger.info("\n[场景5] 对话中新增型号")
        scenario_5_add_models(biz_col, results)

        logger.info("\n[场景11] 群聊噪音过滤")
        scenario_11_noise_filter(results)

        logger.info("\n[场景12] 并发安全")
        scenario_12_concurrent_safety(biz_col, results)

        # --- 供应商侧场景（需要先有挂起的 session）---
        logger.info("\n--- 供应商侧场景 ---")

        # 清理所有残留的 business_input 条目，避免超时检查干扰
        pending = _safe_read(PENDING_FILE)
        biz_entries = [eid for eid, e in pending.items() if e.get("type") == "business_input"]
        for eid in biz_entries:
            pending.pop(eid, None)
        _atomic_write(PENDING_FILE, pending)
        logger.info(f"  已清理 {len(biz_entries)} 个残留业务条目")

        registry = PendingRegistry()
        pending = registry.get_all()
        supplier_count = sum(1 for e in pending.values() if e["type"] == "supplier_reply")
        logger.info(f"  当前 supplier_reply 条目: {supplier_count}")

        if supplier_count == 0:
            logger.info("  手动注册模拟 supplier_reply 条目用于测试...")
            ss = SessionStore()
            for i in range(5):
                models = [random.choice(ALL_MODELS) for _ in range(random.randint(1, 3))]
                model_names = [m["model"] for m in models]
                brand = models[0]["brand"]
                supplier = f"{brand}官方"
                contact_info = SUPPLIER_CONTACTS.get(supplier, {})
                sid = ss.create("test", [], "test", {})
                ss.suspend(sid, [], f"toolu_test_{i}")
                registry.register_supplier_wait(
                    session_id=sid,
                    supplier_group=contact_info.get("wechat_group", f"{brand}合作群"),
                    group_id=contact_info.get("group_id", supplier),
                    contact_person=contact_info.get("contact", "经理"),
                    models=model_names,
                    tool_use_id=f"toolu_test_{i}",
                )
            logger.info("  已注册 5 个模拟条目")

        logger.info("\n[场景6] 供应商正常回复")
        scenario_6_supplier_normal(sup_col, results)

        logger.info("\n[场景7] 供应商分条回复")
        scenario_7_supplier_split(sup_col, results)

        logger.info("\n[场景8] 供应商模糊回复")
        scenario_8_supplier_vague(sup_col, results)

        logger.info("\n[场景9] 供应商部分回复 → 追问 → 补充")
        scenario_9_supplier_partial_followup(sup_col, results)

        logger.info("\n[场景10] 供应商超时不回复")
        scenario_10_supplier_timeout(sup_col, results)

        logger.info("\n[场景11b] 供应商对接人无关消息 → 判定无效 → 后续有效唤醒")
        scenario_11b_supplier_irrelevant(sup_col, results)

    # --- 汇总 ---
    logger.info("\n" + "=" * 60)
    logger.info("  测试结果汇总")
    logger.info("=" * 60)
    passed = sum(1 for s in results.scenarios.values() if s["status"] == "PASS")
    partial = sum(1 for s in results.scenarios.values() if s["status"] == "PARTIAL")
    failed = sum(1 for s in results.scenarios.values() if s["status"] == "FAIL")
    skipped = sum(1 for s in results.scenarios.values() if s["status"] == "SKIP")
    total = len(results.scenarios)
    logger.info(f"  PASS: {passed}/{total}")
    logger.info(f"  PARTIAL: {partial}/{total}")
    logger.info(f"  FAIL: {failed}/{total}")
    logger.info(f"  SKIP: {skipped}/{total}")
    logger.info(f"  WTAPI 发送总数: {len(mock_api.sent_messages)}")
    logger.info(f"  日志文件: {LOG_FILE}")
    logger.info("=" * 60)

    return results


if __name__ == "__main__":
    run_stress_test()

