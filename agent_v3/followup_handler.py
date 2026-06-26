"""
followup_handler.py — 追问处理器

基于会话上下文回答业务人员的追问（不依赖内部报价表）。
"""

import logging

from llm_client import quick_judge
from conversation_context import get_recent_context

log = logging.getLogger("followup_handler")


def handle_followup(sender_id: str, content: str) -> str:
    history = get_recent_context(sender_id)
    if not history:
        return "暂无历史记录，请直接发送产品型号发起新的询价。"

    context_parts = []
    for h in history:
        context_parts.append(f"用户请求：{h['request']}\n系统回复：{h['reply']}")
    context_str = "\n---\n".join(context_parts)

    reply_prompt = f"""你是采购助手。以下是该用户最近的对话历史：

{context_str}

用户现在追问：{content}

回复要求：
- 简洁专业，直接回答问题
- 如果问题超出询价范围（如议价、催货、查替代品），告知用户需要联系采购人员处理"""

    reply = quick_judge(reply_prompt)
    log.info(f"[追问回复] sender={sender_id} question={content[:50]} reply={reply[:100]}")
    return reply

