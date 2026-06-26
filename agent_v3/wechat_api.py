import logging
import os
import random
import threading
import time
import requests
from config import WTAPI_BASE_URL, WTAPI_APP_ID, WTAPI_TOKEN

log = logging.getLogger("wechat_api")

MOCK_MODE = not WTAPI_BASE_URL or WTAPI_BASE_URL == "http://localhost:9000"
WTAPI_AUTH_TOKEN = os.environ.get("WTAPI_AUTH_TOKEN", "")
MAX_RETRIES = 2

_send_lock = threading.Lock()
_last_send_time = 0.0


def send_text(to_username: str, content: str) -> dict:
    global _last_send_time
    with _send_lock:
        elapsed = time.time() - _last_send_time
        min_interval = 1.0 + random.random()
        if elapsed < min_interval:
            time.sleep(min_interval - elapsed)
        _last_send_time = time.time()

    if MOCK_MODE:
        log.info(f"[MOCK] send_text → {to_username}: {content[:120]}")
        return {"ret": 200, "data": {}}
    url = f"{WTAPI_BASE_URL}/message/postText"
    payload = {
        "appId": WTAPI_APP_ID,
        "toWxid": to_username,
        "content": content,
    }
    headers = {
        "X-finder-TOKEN": WTAPI_TOKEN,
        "Authorization": f"Bearer {WTAPI_AUTH_TOKEN}",
        "Content-Type": "application/json",
    }
    log.info(f"[SEND] to={to_username} content={content[:80]}")
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.post(url, json=payload, headers=headers, timeout=10)
            data = resp.json()
            if data.get("ret") == 200:
                log.info(f"[SEND] 发送成功: to={to_username}")
                return data
            log.error(f"[SEND] 发送失败: ret={data.get('ret')} msg={data.get('msg')} attempt={attempt}")
            if attempt < MAX_RETRIES:
                time.sleep(1)
        except Exception as e:
            log.error(f"[SEND] 请求异常: {e} attempt={attempt}")
            if attempt < MAX_RETRIES:
                time.sleep(1)
    return {"ret": -1, "msg": "发送失败(重试耗尽)"}


def send_to_private(wxid: str, content: str) -> dict:
    return send_text(wxid, content)


def send_to_group(room_id: str, content: str) -> dict:
    result = send_text(room_id, content)
    new_msg_id = str(result.get("data", {}).get("newMsgId", "") or "")
    if new_msg_id:
        log.info(f"[SEND GROUP] newMsgId={new_msg_id}")
    result["_new_msg_id"] = new_msg_id
    return result

