import json
import logging

from llm_client import chat
import wechat_api
from session_store import SessionStore, PendingRegistry
from config import SUPPLIER_CONTACTS
from supplier_mock import MOCK_SUPPLIER, mock_supplier_reply
from conversation_context import save_session_result

log = logging.getLogger("workflow")
store = SessionStore()
registry = PendingRegistry()

TOOLS_INQUIRY = [
    {
        "name": "send_wechat_inquiry",
        "description": "通过企业微信向供应商发送询价消息。发送后需要等待供应商回复。",
        "input_schema": {
            "type": "object",
            "properties": {
                "supplier_name": {"type": "string", "description": "供应商名称（厂商名）"},
                "product_info": {"type": "string", "description": "询价文本内容"},
                "models": {
                    "type": "array", "items": {"type": "string"},
                    "description": "询价涉及的产品型号列表",
                },
            },
            "required": ["supplier_name", "product_info", "models"],
        },
    },
    {
        "name": "reply_to_business",
        "description": "将汇总的询价结果回复给业务人员。",
        "input_schema": {
            "type": "object",
            "properties": {
                "recipient": {"type": "string", "description": "业务人员名称"},
                "message": {"type": "string", "description": "汇总回复内容"},
            },
            "required": ["recipient", "message"],
        },
    },
]
SYSTEM_INQUIRY_TEMPLATE = """你是采购助手，负责处理业务人员的问价需求。严格按以下流程执行：

1. 业务人员消息严格遵循"厂商+型号"格式（如"Beta BI-911N-A9 数量1 价格货期"）
2. 从消息中提取每个产品的厂商名和型号（如有数量也一并提取）
3. 把业务方输入的厂商名标准化为下面"标准厂商映射表"中的 key 作为 supplier_name
4. 调用 send_wechat_inquiry 向对应厂商发送询价
5. 收到供应商报价后，调用 reply_to_business 汇总回复给业务人员

【标准厂商映射表】
当前系统支持的标准厂商 key 列表：
{supplier_keys}

厂商名标准化规则（极重要）：
- 业务方输入的厂商名可能是简称、全称或不规范写法（如"Acme"、"Acme Tools"、"acme"），你必须从上方列表中找出最匹配的标准 key 作为 supplier_name
- 例如映射表里有"Acme Tools Official"，业务方说"Acme"或"Acme Tools"都应映射为"Acme Tools Official"
- send_wechat_inquiry 的 supplier_name 必须是上方列表中**完全一致**的某个 key，不允许自己造词
- 如果业务方输入的厂商在列表中找不到任何相似匹配，调用 reply_to_business 提示"暂未配置该厂商的询价群"，不发起询价

格式校验规则：
- 如果消息中无法识别出明确的厂商和型号（例如只有型号没有厂商，或只有闲聊文本），直接调用 reply_to_business 礼貌提示业务人员"请按 厂商名+型号 的格式输入询价需求"，不要尝试发起询价
- 同一厂商的多个型号合并到一次 send_wechat_inquiry 中
- 一个厂商可以附带多个型号的询价请求（例如"Acme AC-3002-2KD AC-3010M AC-6005-2KD"表示这三个型号都属于Acme Tools Official）
- 不同厂商的询价分别发送，全部发送完毕后等待回复

send_wechat_inquiry 调用规则：
- product_info 格式："型号：XXX，名称：XXX，请提供最新报价和货期"（如有多个型号则按行列出）
- 严禁在 product_info 中编造任何价格信息

回复业务人员的内容必须同时包含「价格」和「货期」两项信息：
- 价格：使用供应商提供的报价。供应商回复的所有报价信息必须如实、完整地转达给业务人员，不得省略任何一档（如"单机719、套装1583"两个价格都必须写上）。供应商未提供报价时标注"价格待确认"
- 货期：从供应商回复中获得，未提供时标注"货期待确认"

汇总时按以下结构化格式严格输出，不要加多余的描述、不要做单价推断：

【厂商名】
- 型号：<型号>
  数量：<数量>      （只在业务方原始消息中明确写了数量时才输出这一行，未写则整行省略）
  报价：<供应商原始报价文本>
  货期：<供应商原始货期文本，未提供时写 货期待确认>

【关键约束】
- 报价字段直接照搬供应商原文（如"1200"、"单机719/套装1583"、"已停产"），不要自己加"/个"、"/台"、"/套"、"每件"等单位后缀
- 不要把"1200元"自动解释为"1200元/个"，因为我们无法确定供应商报的是单价还是套装价
- 不要做价格除法、单价换算
- 多档位报价完整保留（如"单机719、套装1583"两档都写）
- 不要使用类似"亲爱的业务人员"、"请及时跟进"、"如有需求请咨询"等寒暄"""


def _build_system_prompt() -> str:
    keys = sorted(SUPPLIER_CONTACTS.keys())
    keys_str = "\n".join(f"- {k}" for k in keys)
    return SYSTEM_INQUIRY_TEMPLATE.format(supplier_keys=keys_str)


def run_workflow(raw_request: str, sender: str, metadata: dict = None) -> str:
    user_msg = f"[{sender}] 发来问价需求：\n{raw_request}\n请按格式提取厂商和型号，向供应商询价。"
    session_id = store.create(_build_system_prompt(), TOOLS_INQUIRY, "业务问价",
                              {**(metadata or {}), "sender": sender, "original_request": raw_request})
    log.info(f"[{session_id}] ▶ 启动工作流 sender={sender} request={raw_request[:100]}")
    messages = [{"role": "user", "content": user_msg}]
    return _run_loop(session_id, messages)


def resume_workflow(session_id: str, combined_replies: dict) -> str:
    data = store.load(session_id)
    if not data or data["status"] != "suspended":
        return data.get("status", "error")
    messages = data["messages"]
    reply_parts = []
    for supplier, reply in combined_replies.items():
        reply_parts.append(f"【{supplier}】回复：{reply}")
    combined_text = "\n\n".join(reply_parts)
    log.info(f"[{session_id}] ▶ 恢复工作流 suppliers={list(combined_replies.keys())}")
    log.info(f"[{session_id}]   汇总回复: {combined_text[:300]}")
    messages.append({"role": "user", "content":
        f"所有供应商已回复：\n\n{combined_text}\n\n请汇总以上信息，调用 reply_to_business 回复业务人员。"})
    return _run_loop(session_id, messages)


def _serialize_content(content) -> list:
    result = []
    for block in content:
        if block.type == "text":
            result.append({"type": "text", "text": block.text})
        elif block.type == "tool_use":
            result.append({"type": "tool_use", "id": block.id,
                           "name": block.name, "input": block.input})
    return result


def _run_loop(session_id: str, messages: list) -> str:
    data = store.load(session_id)
    system_prompt = data["system_prompt"]
    tools = data["tools"]
    has_sent_inquiry = data.get("status") == "suspended"
    inquiries_sent = []
    loop_iter = 0
    max_loops = 10
    supplier_missing_attempts = []

    while True:
        loop_iter += 1
        if loop_iter > max_loops:
            log.error(f"[{session_id}] 循环次数超限({max_loops})，强制结束")
            sender_id = data.get("metadata", {}).get("sender_id", "")
            if sender_id:
                wechat_api.send_to_private(sender_id, "系统处理超时，请稍后重试或联系采购人员。")
            store.complete(session_id, messages)
            return "error_max_loops"

        log.info(f"[{session_id}] ── LLM调用 #{loop_iter} ──")
        response = chat(messages, system_prompt, tools)
        log.info(f"[{session_id}]   stop_reason={response.stop_reason}")

        for block in response.content:
            if block.type == "text" and block.text.strip():
                log.info(f"[{session_id}]   LLM文本: {block.text[:300]}")
            elif block.type == "tool_use":
                log.info(f"[{session_id}]   LLM工具调用: {block.name}({json.dumps(block.input, ensure_ascii=False)[:200]})")

        content_serializable = _serialize_content(response.content)
        messages.append({"role": "assistant", "content": content_serializable})

        if response.stop_reason == "end_turn":
            if inquiries_sent:
                log.info(f"[{session_id}]   → 挂起等待 {len(inquiries_sent)} 个供应商回复: {inquiries_sent}")
                store.suspend(session_id, messages)
                return session_id
            store.complete(session_id, messages)
            log.info(f"[{session_id}] ✓ 工作流完成")
            return "completed"

        tool_results = []
        for block in response.content:
            if block.type != "tool_use":
                continue
            if block.name == "send_wechat_inquiry":
                result = _execute_send_wechat(block.input, session_id)
                if result is None:
                    supplier_missing_attempts.append(block.input.get('supplier_name', ''))
                    tool_results.append({
                        "type": "tool_result", "tool_use_id": block.id,
                        "content": f"未找到供应商 {block.input.get('supplier_name')} 的联系方式",
                        "is_error": True,
                    })
                else:
                    group_id, group_name, contacts, models, our_msg_id = result
                    has_sent_inquiry = True
                    inquiries_sent.append(group_name)
                    entry_id = registry.register_supplier_wait(
                        session_id=session_id,
                        supplier_group=group_id,
                        group_id=group_id,
                        contact_person=contacts,
                        models=models,
                        tool_use_id=block.id,
                        our_msg_id=our_msg_id,
                        inquiry_text=block.input.get("product_info", ""),
                    )
                    from dispatch_queue import enqueue_entry_sync
                    enqueue_entry_sync(group_id, entry_id)
                    if MOCK_SUPPLIER:
                        mock_supplier_reply(models, block.input.get("supplier_name", ""),
                                           group_name, session_id, entry_id)
                    tool_results.append({
                        "type": "tool_result", "tool_use_id": block.id,
                        "content": f"已发送询价到{group_name}，等待供应商回复中...",
                    })
            elif block.name == "reply_to_business":
                result = _execute_reply(block.input, session_id)
                tool_results.append({"type": "tool_result", "tool_use_id": block.id,
                                     "content": result})
            else:
                tool_results.append({"type": "tool_result", "tool_use_id": block.id,
                                     "content": f"未知工具: {block.name}", "is_error": True})

        if tool_results:
            messages.append({"role": "user", "content": tool_results})

        if supplier_missing_attempts and not has_sent_inquiry and inquiries_sent == []:
            unique_missing = list(dict.fromkeys(supplier_missing_attempts))
            log.info(f"[{session_id}]   ⚠ 涉及的供应商均未配置联系群 → 提前结束: {unique_missing}")
            sender_id = data.get("metadata", {}).get("sender_id", "")
            sup_str = "、".join(unique_missing)
            msg = f"您好，以下供应商尚未配置询价群：{sup_str}。请联系采购完善供应商群聊映射。本次询价已结束。"
            if sender_id:
                wechat_api.send_to_private(sender_id, msg)
                save_session_result(sender_id, "缺失供应商: " + sup_str, msg, session_id)
            store.complete(session_id, messages)
            return "completed_no_supplier_mapping"


def _execute_reply(input_data: dict, session_id: str) -> str:
    recipient = input_data["recipient"]
    message = input_data["message"]
    log.info(f"[{session_id}]   ◆ reply_to_business(to={recipient})")
    log.info(f"[{session_id}]     回复内容: {message[:300]}")
    data = store.load(session_id)
    sender_id = data.get("metadata", {}).get("sender_id", "") if data else ""
    sender_name = data.get("metadata", {}).get("sender_name", sender_id) if data else ""

    has_real_inquiry = False
    for _m in (data.get("messages", []) if data else []):
        _content = _m.get("content")
        if isinstance(_content, list):
            for _b in _content:
                if isinstance(_b, dict) and _b.get("type") == "tool_use" and _b.get("name") == "send_wechat_inquiry":
                    has_real_inquiry = True
                    break
        if has_real_inquiry:
            break

    if sender_id:
        wechat_api.send_to_private(sender_id, message)
        request_text = data.get("metadata", {}).get("original_request", "")
        if not request_text and data.get("messages"):
            first_msg = data["messages"][0].get("content", "")
            if isinstance(first_msg, str):
                request_text = first_msg[:200]
        if has_real_inquiry:
            save_session_result(sender_id, request_text, message, session_id)
            try:
                from audit import archive_session
                supplier_dialogues = data.get("metadata", {}).get("supplier_dialogues", [])
                archive_session(session_id, sender_id, sender_name, request_text, message, supplier_dialogues)
            except Exception as e:
                log.warning(f"[{session_id}]   审计存档异常: {e}")
        else:
            log.info(f"[{session_id}]   ◆ 格式提示类回复，不存 context/archive")
    return f"已回复 {recipient}"


def _execute_send_wechat(input_data: dict, session_id: str) -> tuple | None:
    supplier_name = input_data["supplier_name"]
    product_info = input_data.get("product_info", "")
    contact_info = SUPPLIER_CONTACTS.get(supplier_name)
    if not contact_info:
        log.info(f"[{session_id}]   ◆ send_wechat_inquiry(supplier={supplier_name}) → 供应商不在联系人列表中")
        return None
    group_id = contact_info.get("group_id", "") or supplier_name
    group_name = contact_info["wechat_group"]
    contacts = contact_info.get("contacts", [contact_info.get("contact", "")])
    models = input_data.get("models", [])
    log.info(f"[{session_id}]   ◆ send_wechat_inquiry(supplier={supplier_name}, group={group_name}, contacts={contacts}, models={models})")
    log.info(f"[{session_id}]     询价内容: {product_info[:200]}")
    our_msg_id = ""
    if contact_info.get("group_id"):
        outgoing = product_info
        try:
            existing = registry.find_session_entries_by_group(group_id)
            pending_models = []
            for _eid, _e in existing:
                if _e.get("status") == "done":
                    continue
                if _e.get("session_id") == session_id:
                    continue
                pending_models.extend(_e.get("models", []))
            if pending_models:
                pending_str = "、".join(pending_models)
                outgoing = (
                    f"{product_info}\n\n"
                    f"温馨提示：上一条关于 {pending_str} 的询价仍在等待您的回复，"
                    f"为避免重要数据出错，请以「具体型号+价格货期」或引用消息的形式分别回复。"
                )
                log.info(f"[{session_id}]   群内已有挂起询价 {pending_str}，附加提醒")
        except Exception as _e:
            log.warning(f"[{session_id}]   挂起检查异常: {_e}")
        resp = wechat_api.send_to_group(group_id, outgoing)
        our_msg_id = resp.get("_new_msg_id", "")
    return group_id, group_name, contacts, models, our_msg_id


