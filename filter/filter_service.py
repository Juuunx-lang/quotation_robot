"""
filter_service.py — 消息过滤层

轮询 raw_message_collect 表，按 wechat_whitelist 表分流：
- port=9000 → 转发 agent_v2（沿用既有 payload 格式）
- port=9200 → 转发 ser（{"payload": <dict>, "oss_url": <str>}）
新消息识别只依赖内存水位线 _watermark，不读写 is_analyzed 字段。
"""

import asyncio
import json
import logging
import re
import signal
import sys
from datetime import datetime
from pathlib import Path

import httpx
import yaml
from asyncmy import create_pool
from fastapi import FastAPI
import uvicorn

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [filter] %(levelname)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("filter")

CONFIG_PATH = Path(__file__).with_name("config.yaml")
with open(CONFIG_PATH, "r", encoding="utf-8") as f:
    CFG = yaml.safe_load(f)

DB_CFG = CFG["database"]
FILTER_CFG = CFG["filter"]
AGENT_CFG = CFG["agent_v2"]
AGENT_V3_CFG = CFG.get("agent_v3", {"host": "agent-v3", "path": "/webhook/wechat"})
SER_CFG = CFG["ser"]
POLL_INTERVAL = float(FILTER_CFG.get("poll_interval", 0.3))
BATCH_SIZE = int(FILTER_CFG.get("batch_size", 50))
SELF_WXID = FILTER_CFG.get("self_wxid", "")
SER_DEFAULT_PORT = int(SER_CFG.get("default_port", 9111))

PORT_AGENT_V2 = 9000
PORT_AGENT_V3 = 9001

_pool = None
_stop_event = asyncio.Event()
_watermark = 0
_WATERMARK_FILE = Path(__file__).with_name(".watermark")

app = FastAPI()


@app.get("/health")
async def health():
    return {"status": "ok", "watermark": _watermark}


async def _init_pool():
    global _pool
    _pool = await create_pool(
        host=DB_CFG["host"],
        port=int(DB_CFG.get("port", 3306)),
        user=DB_CFG["user"],
        password=DB_CFG["password"],
        db=DB_CFG["name"],
        autocommit=True,
    )


async def _load_watermark():
    """加载水位线：优先读本地文件，文件不存在时（首次启动）从 DB 取 MAX(id) 作为初始值。

    持久化文件保证重启后不丢失中间消息——这段时间新增的白名单条目对应的消息仍会被处理。
    """
    global _watermark
    if _WATERMARK_FILE.exists():
        try:
            _watermark = int(_WATERMARK_FILE.read_text().strip() or "0")
            logger.info("从文件恢复水位线: id > %d", _watermark)
            return
        except (ValueError, OSError) as e:
            logger.warning("读取水位线文件失败: %s，回退到 DB 初始化", e)

    async with _pool.acquire() as conn:
        async with conn.cursor() as cur:
            await cur.execute("SELECT COALESCE(MAX(id), 0) FROM raw_message_collect")
            row = await cur.fetchone()
            _watermark = int((row or [0])[0] or 0)
    logger.info("首次启动水位线: id > %d", _watermark)
    _persist_watermark()


def _persist_watermark():
    try:
        _WATERMARK_FILE.write_text(str(_watermark))
    except OSError as e:
        logger.warning("写入水位线文件失败: %s", e)


def _transform_payload(raw_json_str: str, chatroom_id: str = "") -> dict | None:
    """将 wx 原始 payload 转换为 agent_v2 期望的格式"""
    try:
        payload = json.loads(raw_json_str)
    except (json.JSONDecodeError, TypeError):
        return None

    if payload.get("TypeName") != "AddMsg":
        return None

    data = payload.get("Data", {})
    from_wxid = data.get("FromUserName", {}).get("string", "")
    raw_content = data.get("Content", {}).get("string", "")
    msg_type = data.get("MsgType", 0)
    create_time = data.get("CreateTime", 0)
    push_content = payload.get("PushContent", "") or ""

    is_group = "@chatroom" in from_wxid
    content = raw_content
    sender_id = from_wxid
    group_name = None
    quote_msg_id = None

    if is_group and ":\n" in raw_content:
        parts = raw_content.split(":\n", 1)
        sender_id = parts[0]
        content = parts[1]

    if is_group:
        group_name = chatroom_id or from_wxid

    # 解析引用消息
    if msg_type == 49 and "<refermsg>" in content:
        svrid_match = re.search(r"<svrid><!\[CDATA\[(\d+)\]\]></svrid>", content)
        if svrid_match:
            quote_msg_id = svrid_match.group(1)
        title_match = re.search(r"<title><!\[CDATA\[(.+?)\]\]></title>", content, re.DOTALL)
        refer_content_match = re.search(r"<refermsg>.*?<content><!\[CDATA\[(.+?)\]\]></content>", content, re.DOTALL)
        reply_text = title_match.group(1).replace("\n", " ").strip() if title_match else ""
        refer_text = refer_content_match.group(1).replace("\n", " ").strip() if refer_content_match else ""
        if reply_text and refer_text:
            content = f"[引用：{refer_text}] 回复：{reply_text}"
        elif reply_text:
            content = reply_text

    # 从 PushContent 提取昵称
    sender_nick = ""
    if push_content:
        for sep in ["在群聊中", ":", "：", "分享了"]:
            if sep in push_content:
                sender_nick = push_content.split(sep, 1)[0].strip()
                break
        if not sender_nick:
            sender_nick = push_content.strip()

    # 时间戳转 ISO 格式
    try:
        create_time_str = datetime.fromtimestamp(create_time).isoformat()
    except (OSError, ValueError):
        create_time_str = datetime.now().isoformat()

    return {
        "fromUserName": sender_id,
        "senderNickName": sender_nick,
        "content": content,
        "msgType": msg_type,
        "createTime": create_time_str,
        "groupName": group_name,
        "quoteMsgId": quote_msg_id,
    }


def _extract_sender_from_group_msg(raw_json: str) -> str:
    """已废弃，改用数据库 real_sender 字段。"""
    return ""


async def _lookup_whitelist(external_id: str, kind: str) -> int | None:
    """查 wechat_whitelist 表，命中返回 port，未命中返回 None。

    kind 取 'friend'（私聊）或 'chatroom'（群聊），与表中实际数据一致。
    每条消息查一次，换取白名单的近实时热插拔。
    """
    if not external_id:
        return None
    async with _pool.acquire() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT port FROM wechat_whitelist
                WHERE external_id=%s AND type=%s AND deleted IS NULL
                LIMIT 1
                """,
                (external_id, kind),
            )
            row = await cur.fetchone()
            return int(row[0]) if row else None


async def _forward(port: int, raw_json: str, chatroom_id: str, oss_url: str | None) -> None:
    """统一转发入口。port=9000 走 agent_v2，port=9001 走 agent_v3，其余走 ser。"""
    if port == PORT_AGENT_V2:
        target = "agent_v2"
        url = f"http://{AGENT_CFG['host']}:{port}{AGENT_CFG.get('path', '')}"
        body = _transform_payload(raw_json, chatroom_id)
        if not body:
            logger.warning("agent_v2 格式转换失败")
            return
    elif port == PORT_AGENT_V3:
        target = "agent_v3"
        url = f"http://{AGENT_V3_CFG['host']}:{port}{AGENT_V3_CFG.get('path', '')}"
        body = _transform_payload(raw_json, chatroom_id)
        if not body:
            logger.warning("agent_v3 格式转换失败")
            return
    else:
        target = "ser"
        url = f"http://{SER_CFG['host']}:{port}{SER_CFG.get('path', '')}"
        try:
            payload = json.loads(raw_json)
        except (json.JSONDecodeError, TypeError) as e:
            logger.error("ser 转发前解析 raw_json 失败: %s", e)
            return
        body = {"payload": payload, "oss_url": oss_url or ""}

    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.post(url, json=body)
            if resp.status_code != 200:
                logger.warning("%s 响应异常: status=%d body=%s", target, resp.status_code, resp.text[:200])
            else:
                logger.info("转发成功[%s]: %s", target, resp.text[:200])
    except Exception as e:
        logger.error("转发 %s 失败: url=%s err=%s", target, url, e)


async def _poll_loop():
    global _watermark

    while not _stop_event.is_set():
        try:
            async with _pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        SELECT id, from_wxid, chatroom_id, raw_json, oss_url, real_sender
                        FROM raw_message_collect
                        WHERE id > %s
                        ORDER BY id ASC
                        LIMIT %s
                        """,
                        (_watermark, BATCH_SIZE),
                    )
                    rows = await cur.fetchall()

            if not rows:
                await asyncio.sleep(POLL_INTERVAL)
                continue

            for row in rows:
                row_id, from_wxid, chatroom_id, raw_json, oss_url, real_sender = row
                _watermark = max(_watermark, row_id)
                _persist_watermark()

                # ===== 过滤自己发的消息 =====
                if SELF_WXID and from_wxid == SELF_WXID:
                    continue

                # ===== 群聊：保持原逻辑（包括 real_sender 二次检查）=====
                if chatroom_id:
                    external_id = chatroom_id
                    kind = "chatroom"
                    port = await _lookup_whitelist(external_id, kind)
                    if port is None:
                        continue  # 群聊不在白名单则丢弃

                    # 原逻辑中的 real_sender 检查（仅当 port 不是 agent_v2 时生效）
                    if port != PORT_AGENT_V2:
                        if real_sender:
                            sender_port = await _lookup_whitelist(real_sender, "friend")
                            if sender_port != port:
                                continue

                    # 转发
                    if port == PORT_AGENT_V2:
                        logger.info("群聊命中白名单[agent_v2]: id=%d chatroom=%s", row_id, external_id)
                        await _forward(PORT_AGENT_V2, raw_json, chatroom_id, oss_url)
                    else:
                        logger.info("群聊命中白名单[ser]: id=%d chatroom=%s port=%d", row_id, external_id, port)
                        await _forward(port, raw_json, chatroom_id, oss_url)

                # ===== 私聊：新逻辑 =====
                else:
                    external_id = from_wxid
                    kind = "friend"
                    port = await _lookup_whitelist(external_id, kind)

                    # 未命中白名单 → 默认转发 ser
                    if port is None:
                        target_port = SER_DEFAULT_PORT
                        target_name = "ser(default)"
                        logger.info("私聊未命中白名单，默认转发[ser]: id=%d from=%s", row_id, external_id)
                        await _forward(target_port, raw_json, chatroom_id, oss_url)
                        continue

                    # 命中白名单且 port=9000 → agent_v2
                    if port == PORT_AGENT_V2:
                        logger.info("私聊命中白名单[agent_v2]: id=%d from=%s", row_id, external_id)
                        await _forward(PORT_AGENT_V2, raw_json, chatroom_id, oss_url)
                    else:
                        # 命中但 port 不是 9000（如 9200）→ 转发 ser（使用白名单中的端口）
                        logger.info("私聊命中白名单[ser]: id=%d from=%s port=%d", row_id, external_id, port)
                        await _forward(port, raw_json, chatroom_id, oss_url)

        except Exception as e:
            logger.error("轮询异常: %s", e)
            await asyncio.sleep(1)

        await asyncio.sleep(POLL_INTERVAL)


async def _startup():
    await _init_pool()
    await _load_watermark()
    asyncio.create_task(_poll_loop())


async def _shutdown():
    _stop_event.set()
    if _pool:
        _pool.close()
        await _pool.wait_closed()


@app.on_event("startup")
async def on_startup():
    await _startup()


@app.on_event("shutdown")
async def on_shutdown():
    await _shutdown()


def _install_signal_handlers():
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _stop_event.set)
        except NotImplementedError:
            pass


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=9100)

