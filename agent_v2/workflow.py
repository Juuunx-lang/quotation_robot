import json
import logging

from llm_client import chat
from price_lookup import lookup_price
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
        "name": "lookup_price",
        "description": "根据产品型号查询内部报价表，获取价格、品牌和供应商信息。",
        "input_schema": {
            "type": "object",
            "properties": {"model_number": {"type": "string", "description": "产品型号"}},
            "required": ["model_number"],
        },
    },
    {
        "name": "send_wechat_inquiry",
        "description": "通过企业微信向供应商发送询价消息。发送后需要等待供应商回复。",
        "input_schema": {
            "type": "object",
            "properties": {
                "supplier_name": {"type": "string", "description": "供应商名称"},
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
SYSTEM_INQUIRY = """你是采购助手，负责处理业务人员的问价需求。严格按以下流程执行：

1. 从消息中提取产品型号和数量
2. 对每个型号调用 lookup_price 查询内部报价表（获取内部供货价和供应商名称）
3. 等待所有 lookup_price 结果返回后，根据返回的供应商名称调用 send_wechat_inquiry 向对应供应商发送询价
4. 收到供应商报价后，对比内部报价，调用 reply_to_business 汇总回复给业务人员

重要规则：
- 必须先调用 lookup_price 获取供应商名称，再调用 send_wechat_inquiry
- send_wechat_inquiry 的 supplier_name 必须使用 lookup_price 返回的供应商名称
- send_wechat_inquiry 的 product_info 必须包含产品型号，格式："型号：XXX，名称：YYY，请提供最新报价和货期"
- 绝对禁止在 send_wechat_inquiry 中透露内部价格！product_info 里不能包含任何价格信息
- 同一供应商的多个型号应合并到一次 send_wechat_inquiry 中
- 不同供应商的询价应全部发送完毕后等待回复，不要只发一个就停下
- 如果 lookup_price 返回"未找到"，说明该型号不在报价表中，不要对该型号调用 send_wechat_inquiry
- 如果部分型号找到、部分未找到，只对找到的型号发送询价，最终回复时注明哪些型号未找到
- 如果所有型号都未找到，直接调用 reply_to_business 告知业务人员

回复业务人员的内容必须同时包含「价格」和「货期」两项信息：
- 价格处理规则：
  - 供应商回复的所有报价信息必须如实、完整地转达给业务人员，不得省略任何一档（如供应商回复了"单机719、套装1583"，两个价格都必须写上）
  - 如果供应商提供了报价，使用供应商报价，并与内部价格对比
  - 如果供应商只回复了货期但没有报价，价格使用内部报价（标注"参考内部价"）
  - 如果 lookup_price 没有查到内部价格且供应商也没报价，标注"价格待确认"
- 货期：只能从供应商回复中获得，内部系统中没有货期数据

汇总时包含：型号、名称、报价、货期，如有价差需提醒业务人员。"""


def run_workflow(raw_request: str, sender: str, metadata: dict = None) -> str:
    user_msg = f"[{sender}] 发来问价需求：\n{raw_request}\n请提取型号和数量，查询价格和货期。"
    session_id = store.create(SYSTEM_INQUIRY, TOOLS_INQUIRY, "业务问价",
                              {**(metadata or {}), "sender": sender})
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
    has_valid_lookup = False
    lookup_attempted = []
    lookup_found = []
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
            if not has_sent_inquiry and has_valid_lookup:
                log.info(f"[{session_id}]   ⚠ 未发送询价，强制要求调用send_wechat_inquiry")
                messages.append({"role": "user", "content":
                    "你还没有向供应商发送询价消息。请务必调用 send_wechat_inquiry。"})
                continue
            store.complete(session_id, messages)
            log.info(f"[{session_id}] ✓ 工作流完成")
            return "completed"

        tool_results = []
        has_lookup = False
        has_async = False
        for block in response.content:
            if block.type == "tool_use":
                if block.name == "lookup_price":
                    has_lookup = True
                elif block.name == "send_wechat_inquiry":
                    has_async = True

        for block in response.content:
            if block.type != "tool_use":
                continue
            elif block.name == "send_wechat_inquiry" and has_lookup:
                log.info(f"[{session_id}]   ✗ 拦截: 不能与lookup_price同轮调用send_wechat_inquiry")
                tool_results.append({
                    "type": "tool_result", "tool_use_id": block.id,
                    "content": "错误：必须先等待 lookup_price 返回结果，再调用 send_wechat_inquiry。",
                    "is_error": True,
                })
            elif block.name == "send_wechat_inquiry":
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
            elif block.name == "reply_to_business" and not has_sent_inquiry and has_valid_lookup:
                log.info(f"[{session_id}]   ✗ reply_to_business被拦截(未先询价)")
                tool_results.append({
                    "type": "tool_result", "tool_use_id": block.id,
                    "content": "错误：必须先调用 send_wechat_inquiry 获取供应商报价。",
                    "is_error": True,
                })
            else:
                result = _execute_sync_tool(block.name, block.input, session_id)
                if block.name == "lookup_price":
                    model_num = block.input.get("model_number", "")
                    lookup_attempted.append(model_num)
                    if not result.startswith("未找到"):
                        has_valid_lookup = True
                        lookup_found.append(model_num)
                tool_results.append({"type": "tool_result", "tool_use_id": block.id,
                                     "content": result})

        if tool_results:
            messages.append({"role": "user", "content": tool_results})

        if lookup_attempted and not lookup_found and not has_async:
            log.info(f"[{session_id}]   ⚠ 所有型号均未在报价表中找到 → 提前结束工作流")
            sender_id = data.get("metadata", {}).get("sender_id", "")
            models_str = "、".join(lookup_attempted)
            msg = f"您好，以下型号未在内部报价表中找到：{models_str}。请确认型号是否正确或联系采购补充报价信息。本次询价已结束。"
            if sender_id:
                wechat_api.send_to_private(sender_id, msg)
                save_session_result(sender_id, "查询型号: " + models_str, msg, session_id)
            store.complete(session_id, messages)
            return "completed_no_match"

        if supplier_missing_attempts and not has_sent_inquiry and inquiries_sent == []:
            unique_missing = list(dict.fromkeys(supplier_missing_attempts))
            log.info(f"[{session_id}]   ⚠ 涉及的供应商均未配置联系群 → 提前结束: {unique_missing}")
            sender_id = data.get("metadata", {}).get("sender_id", "")
            sup_str = "、".join(unique_missing)
            msg = f"您好，已查到产品报价但以下供应商尚未配置询价群：{sup_str}。请联系采购完善供应商群聊映射。本次询价已结束。"
            if sender_id:
                wechat_api.send_to_private(sender_id, msg)
                save_session_result(sender_id, "缺失供应商: " + sup_str, msg, session_id)
            store.complete(session_id, messages)
            return "completed_no_supplier_mapping"


def _execute_sync_tool(name: str, input_data: dict, session_id: str) -> str:
    if name == "lookup_price":
        model_num = input_data["model_number"]
        info = lookup_price(model_num)
        if info:
            log.info(f"[{session_id}]   ◆ lookup_price({model_num}) → 找到: 品牌={info.get('brand','')} 价格={info.get('supply_price','')} 供应商={info.get('supplier','')}")
            return json.dumps(info, ensure_ascii=False)
        log.info(f"[{session_id}]   ◆ lookup_price({model_num}) → 未找到")
        return f"未找到型号 {model_num} 的报价信息"
    elif name == "reply_to_business":
        recipient = input_data["recipient"]
        message = input_data["message"]
        log.info(f"[{session_id}]   ◆ reply_to_business(to={recipient})")
        log.info(f"[{session_id}]     回复内容: {message[:300]}")
        data = store.load(session_id)
        sender_id = data.get("metadata", {}).get("sender_id", "") if data else ""
        if sender_id:
            wechat_api.send_to_private(sender_id, message)
            request_text = data.get("metadata", {}).get("original_request", "")
            if not request_text and data.get("messages"):
                first_msg = data["messages"][0].get("content", "")
                if isinstance(first_msg, str):
                    request_text = first_msg[:200]
            save_session_result(sender_id, request_text, message, session_id)
        return f"已回复 {recipient}"
    return f"未知工具: {name}"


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
        resp = wechat_api.send_to_group(group_id, product_info)
        our_msg_id = resp.get("_new_msg_id", "")
    return group_id, group_name, contacts, models, our_msg_id

