import asyncio
import logging
from fastapi import FastAPI, Request
from contextlib import asynccontextmanager

from message_router import route_message
from collector import BusinessCollector, SupplierCollector
from session_store import PendingRegistry
from cron_check import handle_timeouts
from conversation_context import get_recent_context
from llm_client import quick_judge
from dispatch_queue import (
    get_dispatcher,
    trigger_all_dispatchers,
    rebuild_dispatchers,
)
import wechat_api

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [agent_v2] %(levelname)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("agent_v2")

_stop_event = asyncio.Event()


async def _timeout_loop():
    """每 5 秒检查一次超时，驱动业务流程自动推进"""
    while not _stop_event.is_set():
        try:
            results = await asyncio.to_thread(handle_timeouts)
            if results:
                logger.info("定时超时检查: 处理 %d 个条目", len(results))
        except Exception as e:
            logger.error("定时超时检查异常: %s", e)
        try:
            await trigger_all_dispatchers()
        except Exception as e:
            logger.error("dispatcher 扫尾异常: %s", e)
        try:
            await asyncio.wait_for(_stop_event.wait(), timeout=5)
        except asyncio.TimeoutError:
            pass


@asynccontextmanager
async def lifespan(app):
    rebuild_dispatchers()
    task = asyncio.create_task(_timeout_loop())
    yield
    _stop_event.set()
    task.cancel()

app = FastAPI(lifespan=lifespan)
business_collector = BusinessCollector()
supplier_collector = SupplierCollector()
registry = PendingRegistry()


@app.post("/webhook/wechat")
async def wechat_webhook(request: Request):
    body = await request.json()
    logger.info("收到消息: from=%s content=%s", body.get("fromUserName", ""), body.get("content", "")[:80])
    asyncio.create_task(_process_message(body))
    return {"status": "received"}


async def _process_message(body: dict):
    """后台异步处理消息，不阻塞 HTTP 响应"""
    try:
        route_result = await asyncio.to_thread(route_message, body)
        action = route_result.get("action")

        if action == "ignore":
            logger.info("消息忽略: reason=%s", route_result.get("reason"))
            return

        sender_name = body.get("senderNickName") or body.get("fromUserName", "")
        sender_id = body.get("fromUserName", "")
        content = body.get("content", "")
        timestamp = body.get("createTime")

        if action == "business_collect":
            entry_id = route_result["entry_id"]
            is_new = route_result.get("is_new")
            if not is_new:
                business_collector.on_message(sender_id, sender_name, content, timestamp)
            logger.info("业务收集: entry_id=%s is_new=%s sender=%s", entry_id, is_new, sender_name)

        elif action == "business_decision":
            entry_id = route_result["entry_id"]
            supplier_entry = route_result["supplier_entry"]
            logger.info("业务决策回流: entry=%s content=%s", entry_id, content[:80])
            supplier_collector.handle_business_decision(entry_id, supplier_entry, content)

        elif action == "followup":
            active_entries = registry.find_active_supplier_entries(sender_id)
            if active_entries:
                models_list = []
                for _, entry in active_entries:
                    models_list.extend(entry.get("models", []))
                models_str = "、".join(models_list)
                reply = f"您好，{models_str} 正在询价中，等待供应商回复，请耐心等待。"
                wechat_api.send_to_private(sender_id, reply)
                logger.info("询价等待回复: to=%s models=%s", sender_id, models_str)
            else:
                logger.info("追问处理: sender=%s content=%s", sender_id, content[:80])
                try:
                    from followup_handler import handle_followup
                    reply = handle_followup(sender_id, content)
                    wechat_api.send_to_private(sender_id, reply)
                    logger.info("追问回复: to=%s reply=%s", sender_id, reply[:80])
                except Exception as e:
                    logger.error("追问处理异常: %s", e)
                    wechat_api.send_to_private(sender_id, "处理追问时出错，请稍后重试。")

        elif action == "supplier_dispatch":
            group_id = route_result["group_id"]
            msg_dict = route_result["msg"]
            dispatcher = await get_dispatcher(group_id)
            await dispatcher.enqueue_message(msg_dict)
            logger.info("供应商分发入队: group=%s content=%s", group_id[:12], content[:60])
    except Exception as e:
        logger.error("消息处理异常: %s", e)


@app.get("/health")
async def health():
    pending = registry.get_all()
    return {"status": "ok", "pending_count": len(pending)}


@app.get("/status")
async def status():
    pending = registry.get_all()
    summary = {}
    for eid, entry in pending.items():
        summary[eid] = {
            "type": entry["type"],
            "buffer_size": len(entry.get("buffer", [])),
            "last_msg_at": entry.get("last_msg_at"),
        }
    return {"pending": summary}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=9000)

