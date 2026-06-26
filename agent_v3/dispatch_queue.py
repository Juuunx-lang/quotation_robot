"""群消息时间片串行分发器。

同一供应商群存在多个 pending entry 时：
- 群消息进 wait_buffer → work_buffer
- 询价 entry 进 wait_queue → work_queue
- 初始等待 10 秒攒够消息，然后串行匹配分发

匹配规则（确定性，不用 LLM）：
1. quote_msg_id 精确匹配
2. 型号字符串唯一匹配
3. 纯数字/模糊 → 按队列顺序归属最早 entry
4. 确定无关 → 留 buffer 等 TTL 清理
"""

import asyncio
import logging
import re
import time

from config import INITIAL_SLICE_WAIT_SEC, DISPATCH_BUFFER_TTL_SEC
from session_store import PendingRegistry

log = logging.getLogger("dispatch")
registry = PendingRegistry()

_PRICE_PATTERN = re.compile(r'\d+(\.\d+)?')


class GroupDispatcher:

    def __init__(self, group_id: str):
        self.group_id = group_id
        self.work_queue: list[str] = []
        self.work_buffer: list[dict] = []
        self.wait_queue: list[str] = []
        self.wait_buffer: list[dict] = []
        self.message_log: list[dict] = []
        self._lock = asyncio.Lock()
        self._processing = False
        self._initial_timer: asyncio.Task | None = None

    async def enqueue_message(self, msg: dict):
        msg.setdefault("arrived_at", time.time())
        async with self._lock:
            self.wait_buffer.append(msg)
            self.message_log.append(dict(msg))
            if len(self.message_log) > 500:
                self.message_log = self.message_log[-500:]
        await self._schedule()

    def get_messages_in_window(self, start_iso: str, end_iso: str | None = None) -> list[dict]:
        """提取时间窗口内的所有原始群消息（含未匹配/已丢弃的）。"""
        from datetime import datetime as _dt
        try:
            start_ts = _dt.fromisoformat(start_iso).timestamp()
        except (ValueError, TypeError):
            return []
        if end_iso:
            try:
                end_ts = _dt.fromisoformat(end_iso).timestamp()
            except (ValueError, TypeError):
                end_ts = time.time()
        else:
            end_ts = time.time()
        return [dict(m) for m in self.message_log
                if start_ts <= m.get("arrived_at", 0) <= end_ts]

    async def enqueue_entry(self, entry_id: str):
        async with self._lock:
            if entry_id not in self.wait_queue and entry_id not in self.work_queue:
                self.wait_queue.append(entry_id)
        await self._schedule()

    async def _schedule(self):
        """新输入到达时尝试启动初始等待计时器。处理中不调度。"""
        async with self._lock:
            if self._processing:
                return
            if self._initial_timer and not self._initial_timer.done():
                return
            if not self.wait_queue and not self.wait_buffer:
                return
            self._initial_timer = asyncio.create_task(self._initial_wait_then_run())

    async def _initial_wait_then_run(self):
        try:
            await asyncio.sleep(INITIAL_SLICE_WAIT_SEC)
        except asyncio.CancelledError:
            return
        await self.run_slice()

    async def run_slice(self):
        async with self._lock:
            if self._processing:
                return
            if not self.work_buffer and not self.wait_buffer and not self.wait_queue:
                return
            if self._initial_timer and not self._initial_timer.done():
                return
            self._processing = True
        try:
            await self._do_slice()
        finally:
            async with self._lock:
                self._processing = False

    async def _do_slice(self):
        # Phase 1: promote wait → work
        async with self._lock:
            self.work_queue.extend(self.wait_queue)
            self.wait_queue.clear()
            self.work_buffer.extend(self.wait_buffer)
            self.wait_buffer.clear()
            qsnap = list(self.work_queue)
            bsnap = list(self.work_buffer)
        log.info(f"[dispatch:{self.group_id[:12]}] 切片开始 queue={qsnap} buf_size={len(bsnap)}")

        # Phase 2: 清掉 done/missing entry
        live_queue = []
        for eid in qsnap:
            entry = registry.get_entry(eid)
            if not entry or entry.get("status") == "done":
                continue
            live_queue.append(eid)

        # Phase 3: 串行迭代 work_queue 匹配消息（含 wait_buffer 前 2 条 overlap）
        unmatched = []
        for eid in live_queue:
            entry = registry.get_entry(eid)
            if not entry or entry.get("status") == "done":
                continue
            if entry.get("awaiting_business_decision"):
                unmatched.append(eid)
                continue
            async with self._lock:
                overlap = self.wait_buffer[:2]
                candidates = list(self.work_buffer) + list(overlap)
            if not candidates:
                unmatched.append(eid)
                continue
            matched = self._match_for_entry(eid, entry, candidates, live_queue)
            if matched:
                async with self._lock:
                    for m in matched:
                        if m in self.work_buffer:
                            self.work_buffer.remove(m)
                        elif m in self.wait_buffer:
                            self.wait_buffer.remove(m)
                self._consume(eid, matched)
                refreshed = registry.get_entry(eid)
                if refreshed and refreshed.get("status") != "done":
                    unmatched.append(eid)
            else:
                unmatched.append(eid)

        # Phase 4: TTL 清理
        async with self._lock:
            self.work_queue = unmatched
            now = time.time()
            kept = [m for m in self.work_buffer
                    if now - m.get("arrived_at", now) < DISPATCH_BUFFER_TTL_SEC]
            dropped = len(self.work_buffer) - len(kept)
            self.work_buffer = kept
            qsnap = list(self.work_queue)
            bsize = len(self.work_buffer)
        if dropped:
            log.info(f"[dispatch:{self.group_id[:12]}] TTL 丢弃 n={dropped}")
        log.info(f"[dispatch:{self.group_id[:12]}] 切片结束 queue={qsnap} buf_size={bsize}")

    def _consume(self, entry_id: str, msgs: list[dict]):
        from collector import SupplierCollector
        sc = SupplierCollector()
        for m in msgs:
            sc.on_message(entry_id, m.get("sender_id", ""), m.get("content", ""), m.get("timestamp"))
            log.info(f"[dispatch:{self.group_id[:12]}] 喂消息 entry={entry_id} content={m.get('content','')[:60]}")
        registry.update_field(entry_id, "dispatched", True)
        result = sc.evaluate(entry_id)
        log.info(f"[dispatch:{self.group_id[:12]}] 即时评估 entry={entry_id} result={result.get('action','')}")

    def _match_for_entry(self, entry_id: str, entry: dict, candidates: list[dict], all_queue: list[str]) -> list[dict]:
        # 规则 1: quote_msg_id
        our_msg_id = entry.get("our_msg_id")
        if our_msg_id:
            quoted = [m for m in candidates if m.get("quote_msg_id") and m["quote_msg_id"] == our_msg_id]
            if quoted:
                log.info(f"[dispatch:{self.group_id[:12]}] quote 匹配 entry={entry.get('models')} n={len(quoted)}")
                return quoted

        # 规则 2: 型号字符串唯一匹配（消息必须同时包含价格特征）
        my_models = entry.get("models", [])
        all_models_set = self._collect_all_models(all_queue)
        text_matches = []
        for m in candidates:
            content = m.get("content", "") or ""
            if not _PRICE_PATTERN.search(content):
                continue
            mine = any(model and model in content for model in my_models)
            if not mine:
                continue
            others = any(om in content for om in all_models_set
                         if om not in my_models and om in content)
            if mine and not others:
                text_matches.append(m)
        if text_matches:
            log.info(f"[dispatch:{self.group_id[:12]}] 型号匹配 entry={my_models} n={len(text_matches)}")
            return text_matches

        # 规则 3: 规则 1、2 未命中 → 仅当只有 1 个挂起 entry 时归属，避免多挂起场景下抢错消息
        if len(all_queue) == 1 and all_queue[0] == entry_id:
            remaining = [m for m in candidates
                         if not any(om and om in (m.get("content", "") or "") for om in all_models_set)]
            if remaining:
                log.info(f"[dispatch:{self.group_id[:12]}] 单挂起模糊归属 entry={my_models} n={len(remaining)}")
                return remaining

        return []

    def _collect_all_models(self, queue: list[str]) -> set:
        out = set()
        for eid in queue:
            e = registry.get_entry(eid)
            if not e:
                continue
            for m in e.get("models", []):
                if m:
                    out.add(m)
        return out


_dispatchers: dict[str, GroupDispatcher] = {}
_dispatchers_lock = asyncio.Lock()


async def get_dispatcher(group_id: str) -> GroupDispatcher:
    async with _dispatchers_lock:
        if group_id not in _dispatchers:
            _dispatchers[group_id] = GroupDispatcher(group_id)
        return _dispatchers[group_id]


async def trigger_all_dispatchers():
    async with _dispatchers_lock:
        ds = list(_dispatchers.values())
    for d in ds:
        try:
            async with d._lock:
                has_work = bool(d.wait_buffer or d.wait_queue or (d.work_queue and d.work_buffer))
            if has_work:
                await d.run_slice()
        except Exception as e:
            log.warning(f"[dispatch] 扫尾异常 group={d.group_id}: {e}")


def rebuild_dispatchers():
    pending = registry.get_all()
    grouped: dict[str, list[str]] = {}
    for eid, entry in pending.items():
        if entry.get("type") != "supplier_reply":
            continue
        if entry.get("status") == "done":
            continue
        gid = entry.get("group_id") or entry.get("supplier_group") or ""
        if not gid:
            continue
        grouped.setdefault(gid, []).append(eid)
    for gid, eids in grouped.items():
        d = GroupDispatcher(gid)
        d.work_queue = eids
        _dispatchers[gid] = d
        log.info(f"[dispatch:rebuild] group={gid[:12]} entries={eids}")


def enqueue_entry_sync(group_id: str, entry_id: str):
    """同步上下文注册新 entry（workflow 工具线程调用）。"""
    try:
        loop = asyncio.get_event_loop()
        if loop.is_running():
            asyncio.run_coroutine_threadsafe(_enqueue_entry_async(group_id, entry_id), loop)
            return
    except RuntimeError:
        pass
    try:
        asyncio.run(_enqueue_entry_async(group_id, entry_id))
    except RuntimeError:
        log.warning(f"[dispatch] 同步入队失败 group={group_id} entry={entry_id}")


async def _enqueue_entry_async(group_id: str, entry_id: str):
    d = await get_dispatcher(group_id)
    await d.enqueue_entry(entry_id)



