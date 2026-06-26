import logging
from datetime import datetime

from session_store import PendingRegistry
from evaluator import evaluate_business_input, evaluate_supplier_reply
from llm_client import quick_judge
import wechat_api

log = logging.getLogger("collector")
registry = PendingRegistry()


def _try_answer_supplier_question(question: str, models: list, business_request: str = "") -> dict:
    """让 LLM 判断 bot 能否基于已知信息自主回答供应商的追问。

    返回 {"can_answer": bool, "answer": "回答内容" | "无法回答的原因"}
    """
    models_str = "、".join(models)
    prompt = f"""你是一个采购助理。我方在向供应商询价：型号 {models_str}。
原始业务需求：{business_request[:200] if business_request else "（无更多上下文）"}

供应商在回复中提出了以下问题/追问：
{question}

请判断 bot 是否能基于已知信息自主回答这个问题，无需联系业务方。

bot 可以自主回答的情况：
- 供应商问发货地址 → 我方默认收货地址（如有配置则可答）
- 供应商问产品的某个固定参数（你能从型号本身推断出来）
- 供应商问的问题与询价无实质影响（如"急吗""今天能下单吗"）

bot 不能自主回答的情况：
- 需要选择产品配置（如"要2.0还是4.0电池"、"要标配还是裸机"、"要单电还是双电"）— 这些会改变价格，必须由业务方决定
- 涉及订单数量、付款方式、发票要求等业务决策
- 任何含糊不清、需要业务方判断的问题

请以JSON格式返回，不要包含其他文字：
{{"can_answer": true/false, "answer": "如果can_answer=true，给出回答文本；如果can_answer=false，给出无法回答的原因（一句话）"}}"""
    log.info(f"[供应商追问判断] question={question[:80]} models={models}")
    resp = quick_judge(prompt)
    log.info(f"[供应商追问判断] LLM返回: {resp[:200]}")
    import json
    try:
        start = resp.find("{")
        end = resp.rfind("}") + 1
        if start >= 0 and end > start:
            return json.loads(resp[start:end])
    except (json.JSONDecodeError, ValueError) as e:
        log.warning(f"[供应商追问判断] JSON解析失败: {e}")
    return {"can_answer": False, "answer": "无法解析供应商问题"}


class BusinessCollector:

    def on_message(self, sender_id: str, sender_name: str, content: str,
                   timestamp: str = None) -> dict:
        ts = timestamp or datetime.now().isoformat()
        existing = registry.find_business_entry(sender_id)
        if existing:
            entry_id, _ = existing
            registry.append_buffer(entry_id, sender_name, content, ts)
            log.info(f"[业务收集] 追加消息 entry={entry_id} sender={sender_name} content={content[:80]}")
            return {"action": "buffered", "entry_id": entry_id}
        else:
            entry_id = registry.register_business_input(sender_id, sender_name, content)
            log.info(f"[业务收集] 新建收集 entry={entry_id} sender={sender_name} content={content[:80]}")
            return {"action": "buffered", "entry_id": entry_id, "is_new": True}

    def evaluate(self, entry_id: str) -> dict:
        entry = registry.get_entry(entry_id)
        if not entry:
            return {"action": "not_found"}

        raw_text = "\n".join(msg["content"] for msg in entry["buffer"])
        sender_id = entry["sender_id"]
        log.info("")
        log.info(f"  ③ 静默超时  entry={entry_id} buffer_size={len(entry['buffer'])}")
        log.info(f"     合并内容: {raw_text[:120]}")
        log.info(f"  ④ 工作流启动  sender={entry['sender_name']}")
        registry.remove_entry(entry_id)
        try:
            from workflow import run_workflow
            session_id = run_workflow(
                raw_text,
                entry["sender_name"],
                {"sender_id": sender_id},
            )
            return {"action": "workflow_started", "session_id": session_id}
        except Exception as e:
            log.error(f"  ④ 工作流异常: {e}")
            try:
                wechat_api.send_to_private(sender_id, f"系统处理异常，请稍后重试。错误信息：{str(e)[:100]}")
            except Exception as send_err:
                log.error(f"  发送错误通知失败: {send_err}")
            return {"action": "error", "error": str(e)}

    def ask_missing(self, entry_id: str, sender_id: str, missing: str):
        msg = f"还需要确认：{missing}，请补充。"
        wechat_api.send_to_private(sender_id, msg)
        registry.update_ask_count(entry_id)

    def hard_cut(self, entry_id: str, sender_id: str, missing: str):
        msg = f"缺少以下信息：{missing}，本次交互结束。"
        wechat_api.send_to_private(sender_id, msg)
        registry.remove_entry(entry_id)


class SupplierCollector:

    def on_message(self, entry_id: str, sender: str, content: str,
                   timestamp: str = None) -> dict:
        ts = timestamp or datetime.now().isoformat()
        registry.append_buffer(entry_id, sender, content, ts)
        log.info(f"[供应商收集] 追加消息 entry={entry_id} sender={sender} content={content[:80]}")
        return {"action": "buffered", "entry_id": entry_id}

    def evaluate(self, entry_id: str) -> dict:
        entry = registry.get_entry(entry_id)
        if not entry or not entry.get("buffer"):
            return {"action": "not_found"}
        if entry.get("awaiting_business_decision"):
            log.info(f"[供应商收集] entry={entry_id} 挂起待业务决策，跳过评估")
            return {"action": "awaiting_decision", "entry_id": entry_id}
        if entry.get("confirmed_irrelevant"):
            log.info(f"[供应商收集] entry={entry_id} 已确认无关，跳过评估")
            return {"action": "confirmed_irrelevant", "entry_id": entry_id}

        log.info(f"[供应商收集] 开始评估 entry={entry_id} models={entry['models']} buffer_size={len(entry['buffer'])}")
        dialogue = entry.get("dialogue", [])
        result = evaluate_supplier_reply(entry["buffer"], entry["models"], entry.get("inquiry_text", ""), dialogue)

        if not result.get("relevant", True):
            irrelevant_count = entry.get("irrelevant_count", 0) + 1
            registry.update_field(entry_id, "irrelevant_count", irrelevant_count)
            if irrelevant_count >= 3:
                log.info(f"[供应商收集] ✗ 连续{irrelevant_count}次判定无关，标记确认无关 entry={entry_id}")
                registry.update_field(entry_id, "confirmed_irrelevant", True)
            else:
                log.info(f"[供应商收集] ✗ 判定无关({irrelevant_count}/3)，保留buffer")
            return {"action": "irrelevant", "entry_id": entry_id}

        if result.get("supplier_asking") and not result.get("complete"):
            question = result.get("question", "") or "（未提取到具体问题）"
            log.info(f"[供应商收集] ❓ 供应商追问: {question[:100]}")
            return self._handle_supplier_question(entry_id, entry, question)

        if (not result.get("complete")
                and not result.get("missing_models")
                and result.get("parsed_reply", "").strip()
                and not result.get("supplier_asking")):
            log.info(f"[供应商收集] LLM 误标 complete=false 但无缺失型号且有 parsed_reply，纠正为 complete=true")
            result["complete"] = True

        if result["complete"]:
            reply_text = result.get("parsed_reply", "")
            extra_question = result.get("supplier_extra_question", "") or ""
            if not extra_question and result.get("supplier_asking") and result.get("question"):
                extra_question = result["question"]
                log.info(f"[供应商收集] LLM 误标 supplier_asking+complete 共存，按报价优先纠正: extra={extra_question[:80]}")
            if extra_question:
                reply_text = f"{reply_text}\n（供应商另询：{extra_question}）"
                log.info(f"[供应商收集] ✓ 回复完整(含供应商额外询问)，标记完成 entry={entry_id} extra={extra_question[:80]}")
                self._spawn_extra_question_entry(entry, extra_question)
            else:
                log.info(f"[供应商收集] ✓ 回复完整，标记完成 entry={entry_id} session={entry['session_id']}")
            return self._mark_and_check(entry_id, reply_text)

        if entry["retry_count"] < entry["max_retries"]:
            missing = result.get("missing_models", [])
            if not missing:
                partial = result.get("parsed_reply", "").strip()
                if partial:
                    log.info(f"[供应商收集] ⚠ complete=false 但 missing 为空且有 parsed_reply，按完整闭环处理 entry={entry_id}")
                    return self._mark_and_check(entry_id, partial)
                log.info(f"[供应商收集] ⚠ complete=false 且 missing/parsed_reply 均空，按全部缺失追问 entry={entry_id}")
                missing = list(entry.get("models", []))
            log.info(f"[供应商收集] → 追问缺失型号: {missing} retry={entry['retry_count']+1}/{entry['max_retries']}")
            self.ask_followup(entry_id, entry, missing)
            return {"action": "followup_sent", "missing": missing}

        partial = result.get("parsed_reply", "")
        missing = result.get("missing_models", [])
        log.info(f"[供应商收集] ⚠ 部分回复标记完成 missing={missing}")
        annotated = f"{partial}\n（以下型号未获得报价：{'、'.join(missing)}）"
        return self._mark_and_check(entry_id, annotated)

    def _handle_supplier_question(self, entry_id: str, entry: dict, question: str) -> dict:
        """供应商追问的处理：bot 能自答则回复供应商继续等；不能则转发问题给业务方，工作流保持挂起。"""
        from session_store import SessionStore
        store = SessionStore()
        sess = store.load(entry["session_id"]) or {}
        business_request = (sess.get("metadata") or {}).get("raw_request", "")

        decision = _try_answer_supplier_question(question, entry["models"], business_request)
        group_id = entry.get("group_id", "")

        if decision.get("can_answer") and decision.get("answer"):
            answer = decision["answer"]
            log.info(f"[供应商收集] → 自动回答供应商: {answer[:100]}")
            if group_id:
                wechat_api.send_to_group(group_id, answer)
            registry.append_dialogue(entry_id, "bot", answer)
            registry.reset_silence_timer(entry_id)
            return {"action": "auto_answered", "entry_id": entry_id, "answer": answer}

        log.info(f"[供应商收集] → bot 无法自答，转发给业务方等待决策: {question[:100]}")
        sender_id = (sess.get("metadata") or {}).get("sender_id", "")
        if sender_id:
            msg = f"供应商追问：{question}\n请回复补充信息，我将转发给供应商继续报价。"
            wechat_api.send_to_private(sender_id, msg)
        registry.mark_awaiting_decision(entry_id, question)
        registry.append_dialogue(entry_id, "supplier_asking", question)
        return {"action": "awaiting_business_decision", "entry_id": entry_id, "question": question}

    def _mark_and_check(self, entry_id: str, reply_content: str) -> dict:
        entry = registry.get_entry(entry_id)
        if not entry:
            return {"action": "not_found"}
        session_id = entry["session_id"]
        registry.mark_entry_done(entry_id, reply_content)

        from session_store import SessionStore
        store = SessionStore()
        sess = store.load(session_id) or {}

        if sess.get("status") == "completed":
            sender_id = (sess.get("metadata") or {}).get("sender_id", "")
            if sender_id and reply_content:
                models_str = "、".join(entry.get("models", []))
                msg = f"供应商补充回复（{models_str}）：{reply_content}"
                wechat_api.send_to_private(sender_id, msg)
                log.info(f"  ⑧ 旁路回复直发业务方 entry={entry_id} session={session_id}")
            registry.remove_entry(entry_id)
            return {"action": "sidetrack_replied", "entry_id": entry_id}

        if registry.all_session_entries_done(session_id):
            session_entries = registry.find_session_entries(session_id)
            supplier_dialogues = []
            for eid, e in session_entries:
                if e.get("awaiting_business_decision"):
                    continue
                group_messages = []
                try:
                    from dispatch_queue import _dispatchers
                    gid = e.get("group_id") or e.get("supplier_group", "")
                    d = _dispatchers.get(gid)
                    if d:
                        group_messages = d.get_messages_in_window(
                            e.get("sent_at") or e.get("created_at", "")
                        )
                except Exception as _e:
                    log.warning(f"  抓取群消息流异常: {_e}")
                supplier_dialogues.append({
                    "supplier": e.get("supplier_group", ""),
                    "models": e.get("models", []),
                    "dialogue": e.get("dialogue", []),
                    "group_messages": group_messages,
                })
            try:
                from session_store import SessionStore
                _store = SessionStore()
                _data = _store.load(session_id) or {}
                _meta = _data.get("metadata", {})
                _meta["supplier_dialogues"] = supplier_dialogues
                _data["metadata"] = _meta
                import os, json, tempfile
                from config import SESSIONS_DIR
                _path = os.path.join(SESSIONS_DIR, f"{session_id}.json")
                _fd, _tmp = tempfile.mkstemp(dir=os.path.dirname(_path), suffix=".tmp")
                with os.fdopen(_fd, "w", encoding="utf-8") as _f:
                    json.dump(_data, _f, ensure_ascii=False, indent=2)
                os.replace(_tmp, _path)
            except Exception as _e:
                log.warning(f"  存档 dialogue 写入 metadata 失败: {_e}")

            combined = registry.collect_session_replies(session_id)
            if not combined:
                log.info(f"  已被其他线程唤醒 session={session_id}")
                return {"action": "already_resumed", "session_id": session_id}
            log.info("")
            log.info(f"  ⑧ 供应商回复齐全  session={session_id}")
            log.info(f"     供应商: {list(combined.keys())}")
            log.info(f"  ⑨ 工作流恢复  session={session_id}")
            try:
                from workflow import resume_workflow
                result = resume_workflow(session_id, combined)
                return {"action": "resumed", "session_id": session_id, "result": result}
            except Exception as e:
                log.error(f"  ⑨ 工作流恢复异常: {e}")
                sender_id = (sess.get("metadata") or {}).get("sender_id", "")
                if sender_id:
                    wechat_api.send_to_private(sender_id, f"供应商已回复，但系统汇总时出错，请稍后重试。")
                return {"action": "error", "session_id": session_id, "error": str(e)}
        remaining = [(eid, e["supplier_group"]) for eid, e in registry.find_session_entries(session_id)
                     if e.get("status") != "done" and not e.get("awaiting_business_decision")]
        log.info(f"  ⑧ 供应商部分回复  session={session_id} 等待: {[r[1] for r in remaining]}")
        return {"action": "waiting_others", "session_id": session_id, "remaining": remaining}

    def ask_followup(self, entry_id: str, entry: dict, missing_models: list, is_timeout: bool = False):
        models_str = "、".join(missing_models) if missing_models else "部分型号"
        if is_timeout:
            msg = f"超时未回复，二次询价：{models_str}，请提供最新报价和货期。"
        else:
            msg = f"请问 {models_str} 的价格和货期？"
        group_id = entry.get("group_id", "")
        log.info(f"[供应商收集] 发送追问 group={group_id} timeout={is_timeout} msg={msg}")
        if group_id:
            wechat_api.send_to_group(group_id, msg)
        registry.append_dialogue(entry_id, "bot", msg)
        registry.increment_retry(entry_id)

    def handle_business_decision(self, entry_id: str, entry: dict, content: str):
        """业务方回复了供应商追问的决策，把回复转发给供应商群，继续等待报价。
        转发前用 LLM 基于 bot询价+供应商追问+业务二次输入做润色改写。
        转发后检查消息是否同时包含新询价，如果有则额外启动新流程。"""
        group_id = entry.get("group_id", "")
        msg = self._rewrite_business_decision(
            inquiry_text=entry.get("inquiry_text", ""),
            supplier_question=entry.get("supplier_question", ""),
            business_input=content,
            models=entry.get("models", []),
        )
        log.info(f"[供应商收集] 业务决策回流 entry={entry_id} group={group_id} 改写后={msg[:120]}")
        if group_id:
            wechat_api.send_to_group(group_id, msg)
        registry.append_dialogue(entry_id, "bot", msg)
        registry.clear_awaiting_decision(entry_id)
        registry.reset_silence_timer(entry_id)

        new_inquiry = self._extract_new_inquiry(content, entry.get("supplier_question", ""), entry.get("models", []))
        if new_inquiry:
            from session_store import SessionStore
            store = SessionStore()
            sess = store.load(entry.get("session_id", "")) or {}
            sender_id = (sess.get("metadata") or {}).get("sender_id", "")
            sender_name = (sess.get("metadata") or {}).get("sender_name", sender_id)
            if sender_id:
                log.info(f"[供应商收集] 业务决策同时含新询价，启动新流程: {new_inquiry[:80]}")
                registry.register_business_input(sender_id, sender_name, new_inquiry)

    def _rewrite_business_decision(self, inquiry_text: str, supplier_question: str,
                                   business_input: str, models: list) -> str:
        """把"bot询价 + 供应商追问 + 业务二次输入"拼成上下文，让 LLM 生成自然的转发消息。
        生成失败时退化为"补充：{content}"。"""
        models_str = "、".join(models) if models else ""
        prompt = f"""你是一个采购助理，正在和供应商微信群对接报价事宜。
此前你向供应商发出询价，供应商提了一个追问，业务方刚刚给出了回复内容。
请基于完整上下文，把业务方的回复改写成一条自然、礼貌、专业的供应商群消息，让供应商能继续报价。

【询价型号】{models_str}
【bot 原询价】{inquiry_text}
【供应商追问】{supplier_question}
【业务方回复】{business_input}

改写要求：
- 直接面向供应商，把业务方的决策清晰传达过去
- 语气客气简短，像采购正常发的消息
- 不要带"补充："、"业务方说"、"客户说"之类的旁白
- 不要重复供应商的问题原文
- 如果业务方回复中含有"另外帮我查 XXX"这种新询价，本条只针对当前追问做答复，不要把新询价也写进来
- 直接输出最终消息文本，不要解释、不要markdown、不要引号包裹

示例：
- 追问"要30V还是60V？" + 业务回复"两款都问" → "30V 和 60V 两款都麻烦报一下价格和货期，谢谢。"
- 追问"只要1台吗？10台以上有批发价" + 业务回复"先按1台报" → "先按 1 台的价格给一下吧，谢谢。"
- 追问"要单电还是双电？" + 业务回复"双电" → "麻烦按双电报一下价格和货期。"
"""
        try:
            resp = quick_judge(prompt, max_tokens=200).strip()
            if resp.startswith("```"):
                resp = resp.split("```")[1].strip()
                if resp.lower().startswith("text"):
                    resp = resp[4:].strip()
            resp = resp.strip('"').strip("'").strip()
            if resp and len(resp) < 500:
                return resp
        except Exception as e:
            log.warning(f"[供应商收集] 业务决策改写失败，退化为原文: {e}")
        return f"补充：{business_input}"

    def _extract_new_inquiry(self, content: str, supplier_question: str, models: list) -> str:
        """检查业务决策消息中是否同时包含新询价需求，返回新询价部分文本，无则返回空串。"""
        models_str = "、".join(models) if models else "（未指定）"
        prompt = f"""业务方的一条消息中可能同时包含【对供应商追问的回答】和【新的独立询价需求】。
请判断是否包含新询价，如果有则提取出新询价部分。

供应商追问（针对型号 {models_str}）：{supplier_question}
业务方消息：{content}

回答格式（JSON）：
- 无新询价：{{"has_new": false, "new_inquiry": ""}}
- 有新询价：{{"has_new": true, "new_inquiry": "提取的新询价文本"}}

判定标准：
- 只有出现与当前追问无关的新产品型号/品牌/数量才算新询价
- "两款都问"、"都要"、"30V的"等只是回应追问，不算新询价
- "两款都问，另外帮我查下 DCF008-A9 数量3" → 有新询价，提取"DCF008-A9 数量3"

只输出JSON，不要其他内容。"""
        resp = quick_judge(prompt, max_tokens=200).strip()
        try:
            import json
            if "```" in resp:
                resp = resp.split("```")[1].replace("json", "").strip()
            data = json.loads(resp)
            if data.get("has_new") and data.get("new_inquiry"):
                return data["new_inquiry"]
        except (json.JSONDecodeError, KeyError, IndexError):
            pass
        return ""

    def _spawn_extra_question_entry(self, original_entry: dict, extra_question: str):
        """主报价已闭环，但供应商提了额外问题。新建一个挂起 entry 等业务方决策。
        新 entry 不绑 session（主工作流已结束），只用作回流通道。"""
        new_entry_id = registry.register_supplier_wait(
            session_id=original_entry.get("session_id", ""),
            supplier_group=original_entry.get("supplier_group", ""),
            group_id=original_entry.get("group_id", ""),
            contact_person=original_entry.get("contacts", []),
            models=original_entry.get("models", []),
            tool_use_id="",
            our_msg_id=None,
            inquiry_text=original_entry.get("inquiry_text", ""),
        )
        registry.mark_awaiting_decision(new_entry_id, extra_question)
        registry.append_dialogue(new_entry_id, "supplier_asking", extra_question)

        from session_store import SessionStore
        store = SessionStore()
        sess = store.load(original_entry.get("session_id", "")) or {}
        sender_id = (sess.get("metadata") or {}).get("sender_id", "")
        if sender_id:
            msg = f"供应商另问：{extra_question}\n如需回复请直接回复我，我将转发给供应商。"
            wechat_api.send_to_private(sender_id, msg)
            log.info(f"[供应商收集] 已建追加挂起 entry={new_entry_id} 已私聊业务方 extra={extra_question[:80]}")
        else:
            log.info(f"[供应商收集] 已建追加挂起 entry={new_entry_id} (无 sender_id) extra={extra_question[:80]}")

    def wake_session(self, entry_id: str, reply_content: str) -> dict:
        return self._mark_and_check(entry_id, reply_content)

    def wake_session_partial(self, entry_id: str, partial_reply: str,
                             missing_models: list) -> dict:
        missing_str = "、".join(missing_models)
        annotated = f"{partial_reply}\n（以下型号未获得报价：{missing_str}）"
        return self._mark_and_check(entry_id, annotated)

