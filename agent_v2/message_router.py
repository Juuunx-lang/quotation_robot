from config import BOT_SELF, GROUP_TO_SUPPLIER
from session_store import PendingRegistry
from conversation_context import has_recent_context, get_recent_context
from llm_client import quick_judge

registry = PendingRegistry()


def route_message(msg: dict) -> dict:
    sender_id = msg.get("fromUserName", "")
    sender_name = msg.get("senderNickName") or sender_id
    group_name = msg.get("groupName")
    content = msg.get("content", "")
    quote_msg_id = msg.get("quoteMsgId")

    if sender_id == BOT_SELF or sender_name == BOT_SELF:
        return {"action": "ignore", "reason": "bot_self"}

    if msg.get("msgType") not in (1, 49):
        return {"action": "ignore", "reason": "non_text"}

    if not group_name:
        return _route_private(msg, sender_id, sender_name, content)
    else:
        return _route_group(msg, sender_id, sender_name, group_name, content, quote_msg_id)


def _route_private(msg: dict, sender_id: str, sender_name: str, content: str) -> dict:
    awaiting = registry.find_awaiting_decision(sender_id)
    if awaiting:
        entry_id, entry = awaiting
        if _is_new_inquiry(content, entry.get("supplier_question", ""), entry.get("models", [])):
            registry.clear_awaiting_decision(entry_id)
        else:
            return {"action": "business_decision", "entry_id": entry_id, "supplier_entry": entry}

    existing = registry.find_business_entry(sender_id)
    if existing:
        entry_id, entry = existing
        return {"action": "business_collect", "entry_id": entry_id, "is_new": False}

    if has_recent_context(sender_id) and _is_followup(content, sender_id):
        return {"action": "followup", "sender_id": sender_id, "sender_name": sender_name, "content": content}

    entry_id = registry.register_business_input(sender_id, sender_name, content)
    return {"action": "business_collect", "entry_id": entry_id, "is_new": True}


def _is_new_inquiry(content: str, supplier_question: str, models: list) -> bool:
    """业务方有挂起的供应商追问时，判断新消息是否是"全新独立询价"。

    设计原则：默认 false（视为追问回答），只有明确包含新询价信号才返回 true。
    这是因为业务方刚收到追问提示，回复多半是在回答；误判为追问回答只是多发一条消息给供应商，
    误判为新询价会导致工作流断裂、业务方决策丢失，代价更大。
    """
    if not supplier_question:
        return True
    models_str = "、".join(models) if models else "（未指定）"
    prompt = f"""业务方刚收到一条供应商追问的转发提示，需要判断他/她的下一条消息是否是【全新独立询价】。

当前挂起的供应商追问（针对型号 {models_str}）：
{supplier_question}

业务方新消息：
{content}

只回答 yes 或 no。
- yes：消息明显是全新独立询价（出现新的产品型号、品牌、数量描述，或包含"帮我查/报价/价格货期"等关键词，与上面的追问完全无关）
- no：消息是在回应上面的追问（哪怕只是简短表达，如"两款都问"、"都要"、"30V"、"小的那个"、"先不要了"、"问问能便宜不"），或含义模糊无法判定

判定准则（重要）：
- 含糊、简短、像在回应的，一律答 no
- 只有出现明确产品型号/品牌/数量这种新询价信号，才答 yes

示例：
- 追问"要30V还是60V？" + 新消息"两款都问" → no
- 追问"要30V还是60V？" + 新消息"30V" → no
- 追问"要30V还是60V？" + 新消息"都要" → no
- 追问"要单电还是双电？" + 新消息"先不要了" → no
- 追问"只要1台吗？" + 新消息"是的" → no
- 追问"要30V还是60V？" + 新消息"再帮我查下 DCF008-A9 数量3" → yes
- 追问"只要1台吗？" + 新消息"Acme AC-322D 数量5 价格货期" → yes"""
    resp = quick_judge(prompt).strip().lower()
    return "yes" in resp and "no" not in resp


def _is_answering_supplier_question(content: str, supplier_question: str, models: list) -> bool:
    """保留给历史调用，已被 _is_new_inquiry 取代。"""
    return not _is_new_inquiry(content, supplier_question, models)


def _is_followup(content: str, sender_id: str) -> bool:
    """用 LLM 判断是否为追问（关联上一轮结果的提问）"""
    history = get_recent_context(sender_id)
    if not history:
        return False
    last = history[-1]
    prompt = f"""判断以下新消息是否是对上一轮对话结果的追问或关联提问。

上一轮用户请求：{last['request']}
上一轮系统回复：{last['reply'][:300]}

新消息：{content}

只回答 yes 或 no。
- yes：新消息是在追问上一轮的结果（如询问替代品、砍价、确认货期、催单等）
- no：新消息是一个全新的独立询价需求（包含新的产品型号）"""

    resp = quick_judge(prompt).strip().lower()
    return "yes" in resp


def _route_group(msg: dict, sender_id: str, sender_name: str,
                 group_name: str, content: str, quote_msg_id: str = None) -> dict:
    if group_name not in GROUP_TO_SUPPLIER:
        return {"action": "ignore", "reason": "unknown_group"}

    matches = registry.find_supplier_matches(group_name, sender_id, sender_name, content, quote_msg_id)
    if not matches:
        return {"action": "ignore", "reason": "no_match"}

    group_id = matches[0][1].get("group_id") or matches[0][1].get("supplier_group") or ""
    return {"action": "supplier_dispatch", "group_id": group_id, "msg": {
        "sender_id": sender_id,
        "sender_name": sender_name,
        "content": content,
        "quote_msg_id": quote_msg_id,
        "timestamp": msg.get("createTime"),
    }}

