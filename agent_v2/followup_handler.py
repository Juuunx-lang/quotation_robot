"""
followup_handler.py — 追问处理器

基于会话上下文回答业务人员的追问。
支持：信息类追问（直接从历史回答）、替代品查询（调用 search_alternatives）。
"""

import json
import logging

from llm_client import quick_judge
from price_lookup import search_alternatives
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

    judge_prompt = f"""判断用户的追问是否在询问替代产品/替代品/同类产品。
用户追问：{content}
只回答 yes 或 no。"""
    needs_alt = "yes" in quick_judge(judge_prompt).strip().lower()

    alt_info = ""
    if needs_alt:
        last = history[-1]
        extract_prompt = f"""从以下对话中提取用户想要替代的产品的型号前缀和品类关键词。

上一轮回复：{last['reply'][:400]}
用户追问：{content}

以JSON格式返回：{{"model_prefix": "型号前缀（去掉末尾数字/规格部分）", "category": "品类关键词（如热刀、电桥、葫芦等）"}}
只返回JSON，不要其他文字。"""
        extract_resp = quick_judge(extract_prompt)
        log.info(f"[追问] 提取替代品参数: {extract_resp[:100]}")
        try:
            start = extract_resp.find("{")
            end = extract_resp.rfind("}") + 1
            if start >= 0 and end > start:
                params = json.loads(extract_resp[start:end])
                results = search_alternatives(
                    category=params.get("category", ""),
                    model_prefix=params.get("model_prefix", ""),
                )
                if results:
                    seen = set()
                    lines = []
                    for r in results:
                        if r["model"] not in seen:
                            seen.add(r["model"])
                            lines.append(f"- {r['model']}（{r['name']}）品牌: {r.get('brand','')} 内部价: ¥{r['price']}")
                    alt_info = "\n\n可选替代/同类产品：\n" + "\n".join(lines)
                else:
                    alt_info = "\n\n未找到同类替代产品。"
        except (json.JSONDecodeError, ValueError):
            alt_info = "\n\n替代品查询失败。"

    reply_prompt = f"""你是采购助手。以下是该用户最近的对话历史：

{context_str}
{alt_info}

用户现在追问：{content}

回复要求：
- 简洁专业，直接回答问题
- 如果上面有替代产品信息，整合到回复中
- 如果问题超出询价范围（如议价、催货），告知用户需要联系采购人员处理"""

    reply = quick_judge(reply_prompt)
    log.info(f"[追问回复] sender={sender_id} question={content[:50]} reply={reply[:100]}")
    return reply

