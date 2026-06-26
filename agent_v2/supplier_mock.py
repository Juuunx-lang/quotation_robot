"""
supplier_mock.py — 供应商侧模拟回复

当 MOCK_SUPPLIER=true 时，send_wechat_inquiry 不真正发送消息，
而是在延迟后自动生成模拟回复并注入到 pending registry 中触发后续流程。

后续接入真实供应商群聊时，只需将环境变量 MOCK_SUPPLIER 设为 false 或删除即可。
"""

import logging
import os
import random
import threading
import time

log = logging.getLogger("supplier_mock")

MOCK_SUPPLIER = os.environ.get("MOCK_SUPPLIER", "true").lower() in ("true", "1", "yes")
MOCK_DELAY_SEC = int(os.environ.get("MOCK_DELAY_SEC", "5"))


def mock_supplier_reply(models: list, supplier_name: str, group_name: str,
                        session_id: str, entry_id: str):
    """延迟后模拟供应商回复，注入到 pending buffer 并触发评估"""

    def _do_mock():
        time.sleep(MOCK_DELAY_SEC)
        from session_store import PendingRegistry
        from collector import SupplierCollector

        registry = PendingRegistry()
        collector = SupplierCollector()

        replies = []
        for model in models:
            price = round(random.uniform(50, 5000), 2)
            lead_days = random.randint(1, 15)
            replies.append(f"{model}: 单价{price}元，货期{lead_days}天")

        mock_content = "\n".join(replies)
        log.info("[MOCK] 模拟供应商回复: supplier=%s models=%s", supplier_name, models)
        log.info("[MOCK] 回复内容: %s", mock_content)

        now_str = __import__("datetime").datetime.now().isoformat()
        registry.append_buffer(entry_id, supplier_name, mock_content, now_str)

        time.sleep(2)
        result = collector.evaluate(entry_id)
        log.info("[MOCK] 评估结果: %s", result)

    thread = threading.Thread(target=_do_mock, daemon=True)
    thread.start()

