"""
采购智能体 V2 高并发压力测试 — 非标准对话交互版

与旧版区别：
- 旧版：标准模板消息 → 直接调用工作流 → 模拟供应商回复 → 唤醒
- 新版：多消息分片收集 → 静默超时评估 → 工作流 → 供应商三态评估 → 追问/唤醒/超时

覆盖的非标准交互模式：
A. 业务侧：
   A1. 单消息完整（型号+数量一条发完）
   A2. 分片消息（型号一条、数量一条、补充一条）
   A3. 多型号跨品牌（一次问多个品牌的产品）
   A4. 口语化表达（"帮我看看XX有没有货"、"上次那个再来5个"）
B. 供应商侧：
   B1. 标准完整回复（所有型号价格+货期）
   B2. 分条回复（先报价、再说货期）
   B3. 模糊回复（"都有货，老价格"）
   B4. 部分回复（只回复部分型号）→ 追问 → 补充
   B5. 无关消息 → 判定irrelevant → 后续有效回复
   B6. 不回复 → 超时追问 → 仍不回复 → 最终超时
C. 混合并发：多个业务+多个供应商同时交互，验证无冲突

执行方式：真实 LLM 调用，mock WTAPI，时间篡改模拟超时。
"""

import json
import logging
import os
import random
import sqlite3
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(__file__))

from config import (
    PRICE_DB_PATH, SUPPLIER_CONTACTS, SESSIONS_DIR, PENDING_FILE,
    MODEL, FILTER_MODEL,
)
from session_store import PendingRegistry, SessionStore, _safe_read, _atomic_write
from collector import BusinessCollector, SupplierCollector
from cron_check import handle_timeouts
from workflow import TOOLS_INQUIRY, SYSTEM_INQUIRY
from price_lookup import lookup_price

# ============ 日志配置 ============

LOG_DIR = os.path.join(os.path.dirname(__file__), "test_logs")
os.makedirs(LOG_DIR, exist_ok=True)
LOG_FILE = os.path.join(LOG_DIR, f"stress_v2_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03d [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger("stress_v2")


# ============ Mock WTAPI ============

class MockWTAPI:
    def __init__(self):
        self.sent_messages = []
        self.lock = threading.Lock()

    def send_text(self, to: str, content: str) -> dict:
        with self.lock:
            self.sent_messages.append({"to": to, "content": content,
                                       "time": datetime.now().isoformat()})
        return {"code": 0}

    def send_to_private(self, wxid: str, content: str) -> dict:
        return self.send_text(wxid, content)

    def send_to_group(self, room_id: str, content: str) -> dict:
        return self.send_text(room_id, content)

    def get_messages_to(self, target: str) -> list:
        with self.lock:
            return [m for m in self.sent_messages if m["to"] == target]

    def clear(self):
        with self.lock:
            self.sent_messages.clear()


mock_api = MockWTAPI()


# ============ 数据加载 ============

def load_all_models() -> list[dict]:
    conn = sqlite3.connect(PRICE_DB_PATH)
    cur = conn.cursor()
    cur.execute("""
        SELECT b.brand_name, bi.model, bi.item_name, bcp.supply_price
        FROM brand_item bi JOIN brand b ON bi.brand_id = b.id
        JOIN brand_current_price bcp ON bcp.brand_item_id = bi.id
        WHERE bcp.sales_status = 'ON_SALE' AND bcp.supply_price > 0
    """)
    models = [{"brand": r[0], "model": r[1], "name": r[2] or r[1],
               "price": r[3], "supplier": f"{r[0]}官方"} for r in cur.fetchall()]
    conn.close()
    return models


ALL_MODELS = load_all_models()
MODELS_WITH_SUPPLIER = [m for m in ALL_MODELS if m["supplier"] in SUPPLIER_CONTACTS]

BUSINESS_NAMES = [f"业务{chr(65+i)}" for i in range(20)]
NOISE_SENDERS = ["路人甲", "同行李总", "群管理员", "广告bot", "实习生小王"]
NOISE_MESSAGES = [
    "大家好", "收到谢谢", "好的", "今天下午开会", "请问有资料吗",
    "今天聚餐吗", "快递单号发一下", "对账单看下", "经理在吗",
    "这个月的发票开了吗", "周末加班吗", "空调太冷了",
]


# ============ 消息生成器（非标准对话模式）============

class MessageGenerator:
    """生成各种非标准对话模式的业务消息"""

    @staticmethod
    def single_complete(models: list[dict]) -> list[str]:
        """A1: 单消息完整 — 型号+数量一条发完"""
        parts = []
        for m in models:
            qty = random.randint(1, 5)
            if random.random() < 0.3:
                parts.append(f"{m['brand']}{m['model']} {qty}个")
            else:
                parts.append(f"{m['model']} 数量{qty}")
        return [f"{'，'.join(parts)}，价格货期"]

    @staticmethod
    def split_model_qty(models: list[dict]) -> list[str]:
        """A2: 分片消息 — 型号一条，数量一条"""
        model_str = "、".join(m["model"] for m in models)
        qty = random.choice(["数量都是1", "各2个", "每个要3个", "各5"])
        return [f"{model_str}，帮忙查下", qty, "价格和货期"]

    @staticmethod
    def multi_brand_split(models: list[dict]) -> list[str]:
        """A3: 多品牌分条发送"""
        msgs = []
        for m in models:
            qty = random.randint(1, 3)
            msgs.append(f"{m['model']} {qty}个")
        msgs.append("以上帮我问下价格货期")
        return msgs

    @staticmethod
    def colloquial(models: list[dict]) -> list[str]:
        """A4: 口语化表达"""
        templates = [
            "帮我看看{model}有没有货，要{qty}个",
            "{model}现在什么价，来{qty}个",
            "问下{model}，{qty}个多少钱，几天能到",
            "{brand}{model}报个价，{qty}个",
        ]
        msgs = []
        for m in models:
            qty = random.randint(1, 5)
            t = random.choice(templates)
            msgs.append(t.format(model=m["model"], brand=m["brand"], qty=qty))
        return msgs


class SupplierReplyGenerator:
    """生成各种供应商回复模式"""

    @staticmethod
    def normal_complete(models: list[str]) -> list[str]:
        """B1: 标准完整回复"""
        parts = []
        for m in models:
            info = lookup_price(m)
            p = info["price"] if info else random.randint(50, 500)
            parts.append(f"{m}: ¥{p}，现货，{random.randint(1,3)}天发")
        return ["；".join(parts)]

    @staticmethod
    def split_price_delivery(models: list[str]) -> list[str]:
        """B2: 分条回复（先报价，再说货期）"""
        msgs = []
        for m in models:
            info = lookup_price(m)
            p = info["price"] if info else random.randint(50, 500)
            msgs.append(f"{m} 报价{p}")
        msgs.append("以上都有货，2-3天发")
        return msgs

    @staticmethod
    def vague(models: list[str]) -> list[str]:
        """B3: 模糊回复"""
        templates = [
            "都有货，现货，价格跟上次一样",
            "上面几个都有，老价格，明天能发",
            "有货有货，价格不变，随时发",
        ]
        return [random.choice(templates)]

    @staticmethod
    def partial(models: list[str]) -> list[str]:
        """B4: 只回复部分型号"""
        if len(models) <= 1:
            return SupplierReplyGenerator.normal_complete(models)
        covered = models[:len(models)//2] or models[:1]
        parts = []
        for m in covered:
            info = lookup_price(m)
            p = info["price"] if info else random.randint(50, 500)
            parts.append(f"{m}: ¥{p}，现货")
        return ["；".join(parts)]

    @staticmethod
    def irrelevant() -> list[str]:
        """B5: 无关消息"""
        msgs = [
            "今天下午开会记得来",
            "上次那批货客户反馈不错",
            "收到，我看下",
            "好的好的",
        ]
        return [random.choice(msgs)]

    @staticmethod
    def followup_complete(models: list[str]) -> list[str]:
        """追问后的补充回复"""
        parts = []
        for m in models:
            info = lookup_price(m)
            p = info["price"] if info else random.randint(50, 500)
            parts.append(f"{m} {p}元，有货，2天发")
        return ["；".join(parts)]


# ============ 请求生成 ============

def generate_requests(n: int, pattern_weights: dict = None) -> list[dict]:
    """
    生成 n 条业务请求，每条随机选择对话模式。
    pattern_weights: {"single": 0.3, "split": 0.3, "multi_brand": 0.2, "colloquial": 0.2}
    """
    weights = pattern_weights or {"single": 0.3, "split": 0.3, "multi_brand": 0.2, "colloquial": 0.2}
    patterns = list(weights.keys())
    probs = list(weights.values())

    requests = []
    for i in range(n):
        pattern = random.choices(patterns, probs)[0]
        num_models = random.randint(1, 3)
        pool = MODELS_WITH_SUPPLIER if MODELS_WITH_SUPPLIER else ALL_MODELS
        selected = random.sample(pool, min(num_models, len(pool)))
        sender_name = random.choice(BUSINESS_NAMES)
        sender_id = f"wxid_stress_{i:03d}"

        if pattern == "single":
            messages = MessageGenerator.single_complete(selected)
        elif pattern == "split":
            messages = MessageGenerator.split_model_qty(selected)
        elif pattern == "multi_brand":
            messages = MessageGenerator.multi_brand_split(selected)
        else:
            messages = MessageGenerator.colloquial(selected)

        requests.append({
            "id": i + 1,
            "sender_id": sender_id,
            "sender_name": sender_name,
            "pattern": pattern,
            "models": [m["model"] for m in selected],
            "brands": list(set(m["brand"] for m in selected)),
            "messages": messages,
        })
    return requests


# ============ 时间篡改工具 ============

def force_silence_timeout(entry_id: str):
    """篡改 last_msg_at 使静默超时触发（使用 registry 锁避免竞态）"""
    registry = PendingRegistry()
    with registry._lock:
        pending = _safe_read(PENDING_FILE)
        if entry_id in pending:
            past = (datetime.now() - timedelta(seconds=120)).isoformat()
            pending[entry_id]["last_msg_at"] = past
            if pending[entry_id].get("buffer_started_at"):
                pending[entry_id]["buffer_started_at"] = past
            _atomic_write(PENDING_FILE, pending)


def force_max_wait_timeout(entry_id: str):
    """篡改 created_at/buffer_started_at 使 max_wait 超时触发（使用 registry 锁避免竞态）"""
    registry = PendingRegistry()
    with registry._lock:
        pending = _safe_read(PENDING_FILE)
        if entry_id in pending:
            past = (datetime.now() - timedelta(seconds=600)).isoformat()
            pending[entry_id]["buffer_started_at"] = past
            pending[entry_id]["last_msg_at"] = past
            pending[entry_id]["created_at"] = past
            _atomic_write(PENDING_FILE, pending)


def cleanup():
    """清理所有 session 和 pending 文件"""
    import glob
    for f in glob.glob(os.path.join(SESSIONS_DIR, "*.json")):
        os.remove(f)
    if os.path.exists(PENDING_FILE):
        os.remove(PENDING_FILE)
    mock_api.clear()


# ============ 结果收集 ============

class TestMetrics:
    def __init__(self):
        self.lock = threading.Lock()
        self.results = {}
        self.timings = {"phase1": 0, "phase2": 0, "phase3": 0}
        self.errors = []

    def record(self, req_id: int, data: dict):
        with self.lock:
            self.results[req_id] = data

    def update(self, req_id: int, **kwargs):
        with self.lock:
            if req_id in self.results:
                self.results[req_id].update(kwargs)

    def add_error(self, req_id: int, error: str):
        with self.lock:
            self.errors.append({"req_id": req_id, "error": error})

    def summary(self) -> dict:
        with self.lock:
            total = len(self.results)
            completed = sum(1 for r in self.results.values() if r.get("final_status") == "completed")
            suspended = sum(1 for r in self.results.values() if r.get("final_status") == "suspended")
            timeout = sum(1 for r in self.results.values() if r.get("final_status") == "timeout")
            error = sum(1 for r in self.results.values() if "error" in r.get("final_status", ""))
            return {
                "total": total, "completed": completed, "suspended": suspended,
                "timeout": timeout, "error": error, "errors": self.errors[:10],
            }


# ============ 阶段1: 业务消息收集 + 工作流启动 ============

def phase1_business_actor(req: dict, biz_col: BusinessCollector, metrics: TestMetrics):
    """单个业务 actor：发送消息 → 等待收集 → 触发评估 → 启动工作流"""
    req_id = req["id"]
    sender_id = req["sender_id"]
    sender_name = req["sender_name"]
    t_start = time.time()

    try:
        for msg in req["messages"]:
            biz_col.on_message(sender_id, sender_name, msg)
            time.sleep(random.uniform(0.02, 0.08))

        registry = PendingRegistry()
        entry = registry.find_business_entry(sender_id)
        if not entry:
            metrics.record(req_id, {
                "pattern": req["pattern"], "models": req["models"],
                "final_status": "error_no_entry", "phase1_time": time.time() - t_start,
            })
            metrics.add_error(req_id, "未创建 pending 条目")
            return

        entry_id, data = entry
        force_silence_timeout(entry_id)
        result = biz_col.evaluate(entry_id)
        action = result.get("action", "unknown")
        session_id = result.get("session_id")

        metrics.record(req_id, {
            "pattern": req["pattern"],
            "models": req["models"],
            "brands": req["brands"],
            "sender_id": sender_id,
            "entry_id": entry_id,
            "session_id": session_id,
            "phase1_action": action,
            "phase1_time": time.time() - t_start,
            "final_status": "suspended" if session_id else action,
        })

        if action == "workflow_started" and session_id:
            logger.info(f"[请求#{req_id:02d}] ✓ 工作流启动 pattern={req['pattern']} "
                        f"session={session_id} 耗时={time.time()-t_start:.1f}s")
        else:
            logger.info(f"[请求#{req_id:02d}] → action={action} pattern={req['pattern']}")

    except Exception as e:
        logger.error(f"[请求#{req_id:02d}] 异常: {e}\n{traceback.format_exc()}")
        metrics.record(req_id, {
            "pattern": req["pattern"], "models": req["models"],
            "final_status": "error_phase1", "phase1_time": time.time() - t_start,
            "error": str(e),
        })
        metrics.add_error(req_id, str(e))


# ============ 阶段2: 供应商回复 + 唤醒 ============

SUPPLIER_REPLY_WEIGHTS = {
    "normal": 0.30,
    "split": 0.20,
    "vague": 0.15,
    "partial": 0.15,
    "irrelevant_then_valid": 0.10,
    "timeout": 0.10,
}


def phase2_supplier_actor(entry_id: str, entry: dict, reply_pattern: str,
                          sup_col: SupplierCollector, metrics: TestMetrics, req_id: int):
    """单个供应商 actor：按指定模式回复 → 触发评估 → 唤醒/追问/超时"""
    models = entry.get("models", [])
    contact = entry.get("contact_person", "经理")
    t_start = time.time()

    try:
        if reply_pattern == "timeout":
            # B6: 不回复 → 超时追问 → 仍不回复 → 最终超时
            registry = PendingRegistry()
            final_action = "unknown"
            for round_num in range(1, 6):
                if not registry.get_entry(entry_id):
                    final_action = "timeout_final"
                    break
                force_max_wait_timeout(entry_id)
                results = handle_timeouts()
                action = next((t for t in results if t.get("entry_id") == entry_id), {})
                final_action = action.get("action", "unknown")
                logger.info(f"[供应商#{req_id:02d}] 超时第{round_num}轮: {final_action}")
                if final_action == "timeout_final":
                    break

            status = "timeout" if final_action == "timeout_final" else "completed"
            metrics.update(req_id, final_status=status,
                           phase2_time=time.time() - t_start, reply_pattern=reply_pattern)
            return

        if reply_pattern == "irrelevant_then_valid":
            # B5: 先发无关消息 → 判定irrelevant → 再发有效回复
            irr_msgs = SupplierReplyGenerator.irrelevant()
            for msg in irr_msgs:
                sup_col.on_message(entry_id, contact, msg)
            force_silence_timeout(entry_id)
            r1 = sup_col.evaluate(entry_id)
            if r1.get("action") == "not_found":
                logger.info(f"[供应商#{req_id:02d}] 条目已被其他线程处理(irrelevant阶段)")
                metrics.update(req_id, final_status="completed",
                               phase2_time=time.time() - t_start, reply_pattern=reply_pattern)
                return
            logger.info(f"[供应商#{req_id:02d}] 无关判定: {r1.get('action')}")
            # 再发有效回复
            valid_msgs = SupplierReplyGenerator.normal_complete(models)
            for msg in valid_msgs:
                sup_col.on_message(entry_id, contact, msg)
            force_silence_timeout(entry_id)
            result = sup_col.evaluate(entry_id)

        elif reply_pattern == "partial":
            # B4: 部分回复 → 追问 → 补充
            partial_msgs = SupplierReplyGenerator.partial(models)
            for msg in partial_msgs:
                sup_col.on_message(entry_id, contact, msg)
                time.sleep(0.02)
            force_silence_timeout(entry_id)
            r1 = sup_col.evaluate(entry_id)
            if r1.get("action") == "not_found":
                logger.info(f"[供应商#{req_id:02d}] 条目已被其他线程处理(partial阶段)")
                metrics.update(req_id, final_status="completed",
                               phase2_time=time.time() - t_start, reply_pattern=reply_pattern)
                return
            logger.info(f"[供应商#{req_id:02d}] 部分回复评估: {r1.get('action')}")

            if r1.get("action") == "followup_sent":
                missing = r1.get("missing", models[1:])
                followup_msgs = SupplierReplyGenerator.followup_complete(missing if missing else models)
                for msg in followup_msgs:
                    sup_col.on_message(entry_id, contact, msg)
                force_silence_timeout(entry_id)
                result = sup_col.evaluate(entry_id)
            else:
                result = r1

        else:
            # B1/B2/B3: 直接回复
            if reply_pattern == "normal":
                msgs = SupplierReplyGenerator.normal_complete(models)
            elif reply_pattern == "split":
                msgs = SupplierReplyGenerator.split_price_delivery(models)
            elif reply_pattern == "vague":
                msgs = SupplierReplyGenerator.vague(models)
            else:
                msgs = SupplierReplyGenerator.normal_complete(models)

            for msg in msgs:
                sup_col.on_message(entry_id, contact, msg)
                time.sleep(0.02)
            force_silence_timeout(entry_id)
            result = sup_col.evaluate(entry_id)

            if result.get("action") == "not_found":
                logger.info(f"[供应商#{req_id:02d}] 条目已被其他线程处理(直接回复阶段)")
                metrics.update(req_id, final_status="completed",
                               phase2_time=time.time() - t_start, reply_pattern=reply_pattern)
                return

            # LLM可能判定不完整触发追问，补充完整回复
            if result.get("action") == "followup_sent":
                missing = result.get("missing", models)
                logger.info(f"[供应商#{req_id:02d}] {reply_pattern}被判定不完整，补充回复")
                followup_msgs = SupplierReplyGenerator.followup_complete(
                    missing if missing else models)
                for msg in followup_msgs:
                    sup_col.on_message(entry_id, contact, msg)
                force_silence_timeout(entry_id)
                result = sup_col.evaluate(entry_id)

        action = result.get("action", "unknown")
        final = "completed" if action in ("resumed", "resumed_partial", "waiting_others", "already_resumed") else action
        metrics.update(req_id, final_status=final, phase2_time=time.time() - t_start,
                       reply_pattern=reply_pattern)
        logger.info(f"[供应商#{req_id:02d}] 完成: pattern={reply_pattern} action={action} "
                    f"耗时={time.time()-t_start:.1f}s")

    except Exception as e:
        logger.error(f"[供应商#{req_id:02d}] 异常: {e}\n{traceback.format_exc()}")
        metrics.update(req_id, final_status="error_phase2", phase2_time=time.time() - t_start)
        metrics.add_error(req_id, f"phase2: {e}")


# ============ 阶段3: 噪音并发注入 ============

def inject_noise(sup_col: SupplierCollector, count: int = 30):
    """在供应商群聊中注入噪音消息，验证过滤"""
    registry = PendingRegistry()
    filtered = 0
    false_trigger = 0

    for _ in range(count):
        group_info = random.choice(list(SUPPLIER_CONTACTS.values()))
        group_name = group_info["wechat_group"]
        sender = random.choice(NOISE_SENDERS)
        content = random.choice(NOISE_MESSAGES)

        matches = registry.find_supplier_matches(group_name, sender, content)
        if matches:
            false_trigger += 1
        else:
            filtered += 1

    logger.info(f"[噪音注入] 总数={count} 过滤={filtered} 误触发={false_trigger}")
    return {"total": count, "filtered": filtered, "false_trigger": false_trigger}


# ============ 主执行流程 ============

def run_stress_test(num_requests: int = 30, max_workers: int = 5, batch_size: int = 5,
                    supplier_reply_weights: dict = None):
    """
    主入口：
    阶段1 — 并发发送业务消息 → 收集 → 评估 → 启动工作流（session 挂起）
    阶段2 — 并发模拟供应商回复 → 评估 → 唤醒/追问/超时
    阶段3 — 验证所有 session 终态 + 统计报告
    """
    logger.info("=" * 60)
    logger.info("  采购智能体 V2 — 高并发压力测试（非标准对话交互）")
    logger.info(f"  请求数: {num_requests}, 并发: {max_workers}, 批大小: {batch_size}")
    logger.info(f"  工作流模型: {MODEL}, 评估模型: {FILTER_MODEL}")
    logger.info(f"  产品库: {len(ALL_MODELS)} 型号, 有供应商: {len(MODELS_WITH_SUPPLIER)}")
    logger.info(f"  日志: {LOG_FILE}")
    logger.info("=" * 60)

    cleanup()
    metrics = TestMetrics()
    biz_col = BusinessCollector()
    sup_col = SupplierCollector()
    reply_weights = supplier_reply_weights or SUPPLIER_REPLY_WEIGHTS

    with patch("wechat_api.send_text", mock_api.send_text), \
         patch("wechat_api.send_to_private", mock_api.send_to_private), \
         patch("wechat_api.send_to_group", mock_api.send_to_group):

        # ======== 阶段1: 业务消息并发 ========
        logger.info("\n" + "=" * 50)
        logger.info("  阶段1: 业务消息收集 → 工作流启动")
        logger.info("=" * 50)

        requests = generate_requests(num_requests)
        pattern_dist = {}
        for r in requests:
            pattern_dist[r["pattern"]] = pattern_dist.get(r["pattern"], 0) + 1
        logger.info(f"  对话模式分布: {pattern_dist}")

        t1_start = time.time()
        batches = [requests[i:i+batch_size] for i in range(0, len(requests), batch_size)]

        for batch_idx, batch in enumerate(batches):
            logger.info(f"\n  --- 批次 {batch_idx+1}/{len(batches)} ({len(batch)} 条) ---")
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = {executor.submit(phase1_business_actor, req, biz_col, metrics): req
                           for req in batch}
                for f in as_completed(futures):
                    try:
                        f.result()
                    except Exception as e:
                        logger.error(f"  线程异常: {e}")
            time.sleep(0.5)

        t1_elapsed = time.time() - t1_start
        metrics.timings["phase1"] = t1_elapsed

        # 统计阶段1结果
        suspended_count = sum(1 for r in metrics.results.values()
                             if r.get("final_status") == "suspended")
        error_count = sum(1 for r in metrics.results.values()
                         if "error" in r.get("final_status", ""))
        logger.info(f"\n[阶段1完成] 耗时={t1_elapsed:.1f}s 挂起={suspended_count} "
                    f"异常={error_count}")

        # ======== 阶段2: 供应商回复并发 ========
        logger.info("\n" + "=" * 50)
        logger.info("  阶段2: 供应商回复 → 唤醒/追问/超时")
        logger.info("=" * 50)

        # 收集所有挂起的 supplier_reply 条目
        registry = PendingRegistry()
        pending = registry.get_all()
        supplier_entries = [(eid, e) for eid, e in pending.items()
                           if e["type"] == "supplier_reply"]
        logger.info(f"  待回复 supplier 条目: {len(supplier_entries)}")

        # 为每个条目分配回复模式
        reply_patterns = list(reply_weights.keys())
        reply_probs = list(reply_weights.values())
        assignments = []
        for eid, entry in supplier_entries:
            pattern = random.choices(reply_patterns, reply_probs)[0]
            # 找到对应的 req_id
            req_id = None
            for rid, r in metrics.results.items():
                if r.get("session_id") == entry.get("session_id"):
                    req_id = rid
                    break
            if req_id:
                assignments.append((eid, entry, pattern, req_id))

        pattern_dist2 = {}
        for _, _, p, _ in assignments:
            pattern_dist2[p] = pattern_dist2.get(p, 0) + 1
        logger.info(f"  供应商回复模式分布: {pattern_dist2}")

        # 注入噪音
        noise_stats = inject_noise(sup_col, count=20)

        # 并发执行供应商回复
        t2_start = time.time()
        sup_batches = [assignments[i:i+batch_size]
                       for i in range(0, len(assignments), batch_size)]

        for batch_idx, batch in enumerate(sup_batches):
            logger.info(f"\n  --- 供应商批次 {batch_idx+1}/{len(sup_batches)} "
                        f"({len(batch)} 条) ---")
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = {
                    executor.submit(phase2_supplier_actor, eid, entry, pattern,
                                    sup_col, metrics, req_id): req_id
                    for eid, entry, pattern, req_id in batch
                }
                for f in as_completed(futures):
                    try:
                        f.result()
                    except Exception as e:
                        logger.error(f"  供应商线程异常: {e}")
            time.sleep(0.5)

        t2_elapsed = time.time() - t2_start
        metrics.timings["phase2"] = t2_elapsed
        logger.info(f"\n[阶段2完成] 耗时={t2_elapsed:.1f}s")

        # ======== 阶段3: 验证 + 报告 ========
        logger.info("\n" + "=" * 50)
        logger.info("  阶段3: 结果验证")
        logger.info("=" * 50)

        # 检查残留 pending
        remaining_pending = registry.get_all()
        remaining_supplier = sum(1 for e in remaining_pending.values()
                                if e["type"] == "supplier_reply")
        remaining_biz = sum(1 for e in remaining_pending.values()
                           if e["type"] == "business_input")

        # 检查 session 文件状态
        ss = SessionStore()
        all_sessions = ss.list_sessions()
        session_completed = sum(1 for s in all_sessions if s["status"] == "completed")
        session_suspended = sum(1 for s in all_sessions if s["status"] == "suspended")

        # session_id 冲突检查
        session_ids = [r.get("session_id") for r in metrics.results.values()
                       if r.get("session_id")]
        conflicts = len(session_ids) - len(set(session_ids))

    # ======== 输出报告 ========
    summary = metrics.summary()

    logger.info("\n" + "=" * 60)
    logger.info("  压测结果汇总")
    logger.info("=" * 60)

    logger.info(f"\n  ┌─ 请求统计")
    logger.info(f"  │ 总请求数:        {summary['total']}")
    logger.info(f"  │ 完成(completed): {summary['completed']}")
    logger.info(f"  │ 超时(timeout):   {summary['timeout']}")
    logger.info(f"  │ 仍挂起:          {summary['suspended']}")
    logger.info(f"  │ 异常:            {summary['error']}")
    logger.info(f"  │ session冲突:     {conflicts}")
    logger.info(f"  └─")

    logger.info(f"\n  ┌─ 耗时统计")
    logger.info(f"  │ 阶段1(业务→工作流): {metrics.timings['phase1']:.1f}s")
    logger.info(f"  │ 阶段2(供应商→唤醒): {metrics.timings['phase2']:.1f}s")
    total_time = metrics.timings['phase1'] + metrics.timings['phase2']
    logger.info(f"  │ 总耗时:             {total_time:.1f}s")
    if summary['total'] > 0:
        logger.info(f"  │ 平均每请求:         {total_time/summary['total']:.1f}s")
    logger.info(f"  └─")

    logger.info(f"\n  ┌─ 系统状态")
    logger.info(f"  │ session文件(完成): {session_completed}")
    logger.info(f"  │ session文件(挂起): {session_suspended}")
    logger.info(f"  │ 残留pending(供应商): {remaining_supplier}")
    logger.info(f"  │ 残留pending(业务):   {remaining_biz}")
    logger.info(f"  │ WTAPI发送总数:       {len(mock_api.sent_messages)}")
    logger.info(f"  │ 噪音过滤率:          {noise_stats['filtered']}/{noise_stats['total']}")
    logger.info(f"  └─")

    # 逐条详情
    logger.info(f"\n  ┌─ 逐条请求详情")
    for req_id in sorted(metrics.results.keys()):
        r = metrics.results[req_id]
        status = r.get("final_status", "?")
        icon = "✓" if status == "completed" else ("⏱" if status == "timeout" else "✗")
        p1t = r.get("phase1_time", 0)
        p2t = r.get("phase2_time", 0)
        logger.info(f"  │ [{icon}] #{req_id:02d} {r.get('pattern','?'):12s} "
                    f"models={r.get('models',[])} "
                    f"reply={r.get('reply_pattern','?'):20s} "
                    f"status={status:15s} "
                    f"t1={p1t:.1f}s t2={p2t:.1f}s")
    logger.info(f"  └─")

    if metrics.errors:
        logger.info(f"\n  ┌─ 错误详情 (前10条)")
        for err in metrics.errors[:10]:
            logger.info(f"  │ 请求#{err['req_id']:02d}: {err['error'][:100]}")
        logger.info(f"  └─")

    # 判定
    pass_rate = (summary["completed"] + summary["timeout"]) / max(summary["total"], 1)
    passed = pass_rate >= 0.8 and conflicts == 0 and summary["error"] == 0

    logger.info(f"\n  {'='*40}")
    if passed:
        logger.info(f"  ✓ PASS — 通过率={pass_rate*100:.0f}% 无冲突 无异常")
    else:
        logger.info(f"  ✗ FAIL — 通过率={pass_rate*100:.0f}% 冲突={conflicts} 异常={summary['error']}")
    logger.info(f"  {'='*40}")
    logger.info(f"\n  日志文件: {LOG_FILE}")

    # 保存详细结果
    results_file = os.path.join(LOG_DIR, f"results_v2_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json")
    with open(results_file, "w", encoding="utf-8") as f:
        json.dump(metrics.results, f, ensure_ascii=False, indent=2, default=str)
    logger.info(f"  结果文件: {results_file}")

    return metrics


if __name__ == "__main__":
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 30
    workers = int(sys.argv[2]) if len(sys.argv) > 2 else 5
    batch = int(sys.argv[3]) if len(sys.argv) > 3 else 5
    run_stress_test(num_requests=n, max_workers=workers, batch_size=batch)

