import json
import hashlib
import logging
import time
from llm_client import quick_judge

log = logging.getLogger("evaluator")

_eval_cache: dict[str, tuple[float, dict]] = {}
_CACHE_TTL = 60


def evaluate_business_input(buffer: list[dict]) -> dict:
    messages_text = "\n".join(msg["content"] for msg in buffer)
    prompt = f"""你是采购需求解析器。以下是同一个业务人员在一段时间内发来的所有消息片段，它们共同构成一个采购需求。

第一步：将所有片段整合为一个完整的采购意图（忽略"价格货期"、"报个价"等请求指令，只关注产品型号和数量）。
第二步：从整合后的意图中提取每个产品型号及其对应数量。
第三步：判断是否所有型号都有明确数量。

用户消息片段：
{messages_text}

请以JSON格式返回，不要包含其他文字：
{{"intent": "整合后的采购意图（一句话）", "complete": true/false, "parsed_items": [{{"model": "型号", "quantity": 数量}}], "missing": "缺失信息描述（如果complete=false）"}}

规则：
- 所有片段属于同一个需求，不是多个独立请求
- "价格货期"、"报个价"、"帮忙查下"等是请求指令，不含产品信息
- "数量都是1"表示所有型号数量均为1
- "各5个"表示所有型号数量均为5
- 只要每个型号都有明确数量，complete=true
- 如果某型号无法确定数量，complete=false并在missing中说明"""

    log.info(f"[业务评估] 输入消息数={len(buffer)} 内容: {messages_text[:150]}")
    resp = quick_judge(prompt)
    log.info(f"[业务评估] LLM原始返回: {resp[:300]}")
    try:
        start = resp.find("{")
        end = resp.rfind("}") + 1
        if start >= 0 and end > start:
            result = json.loads(resp[start:end])
            log.info(f"[业务评估] 整合意图: {result.get('intent', '')}")
            log.info(f"[业务评估] 解析结果: complete={result.get('complete')} items={result.get('parsed_items')} missing={result.get('missing', '')}")
            return result
    except (json.JSONDecodeError, ValueError) as e:
        log.warning(f"[业务评估] JSON解析失败: {e}")
    return {"complete": False, "parsed_items": [], "missing": "无法解析业务需求"}


def evaluate_supplier_reply(buffer: list[dict], expected_models: list[str], inquiry_text: str = "", dialogue: list = None) -> dict:
    models_str = "、".join(expected_models)
    models_count = len(expected_models)

    if dialogue:
        messages_text = "\n".join(
            f"[{d['role']}] {d['content']}" for d in dialogue
        )
    else:
        buf_text = "\n".join(
            f"[{msg.get('sender', '?')}] {msg['content']}" for msg in buffer
        )
        messages_text = f"[bot] {inquiry_text}\n{buf_text}" if inquiry_text else buf_text

    cache_key = hashlib.md5(f"{messages_text}||{models_str}".encode("utf-8")).hexdigest()
    now = time.time()
    cached = _eval_cache.get(cache_key)
    if cached and now - cached[0] < _CACHE_TTL:
        log.info(f"[供应商评估] 命中缓存 key={cache_key[:8]} age={int(now - cached[0])}s")
        return cached[1]
    expired = [k for k, (ts, _) in _eval_cache.items() if now - ts > _CACHE_TTL * 2]
    for k in expired:
        _eval_cache.pop(k, None)
    prompt = f"""你是采购回复解析器。前提：以下消息是已经过白名单+联系人筛选的供应商群消息，发件人是已登记的供应商联系人，正在回复我方对型号【{models_str}】（共{models_count}个）的询价。

完整对话上下文（包含我方询价、追问 + 供应商回复）：
{messages_text}

请以JSON格式返回，不要输出 markdown 代码块或额外文字：
{{"relevant": true/false, "supplier_asking": true/false, "question": "", "supplier_extra_question": "", "complete": true/false, "parsed_reply": "", "missing_models": []}}

【硬性规则 — 必须严格遵守】

规则1：relevant 判定 — 消息必须包含报价或货期信息
- relevant=true 的标准：消息包含对当前询价型号的报价（价格数字）、货期信息（现货/X天）、否定性确认（任何表达"没货/无货/停产/不做了/没了/断货"等含义的表述，无论措辞多简短或口语化）、或对 bot 追问的直接回答
- relevant=false 的场景（即使发件人是登记联系人）：
  · 消息是纯催款/讨债（如"上次货款到了吗"）
  · 消息是无关售后（如"上次退货收到了吗"）
  · 消息是纯物流单号（如"SF1234567890123"、"YT2547609949646"）
  · 消息是发了文件（PDF/Excel）但无文字
  · 消息只是重复了型号名称但没给价格/货期/否定确认
  · 消息明确提到其他型号但不包含对当前型号的报价
- 注意区分"追问"和"无关"：供应商问"要30V还是60V"是追问（relevant=true, supplier_asking=true）；供应商说"AC-3002-2KD 数量1 价格货期"不是追问也不是报价，是无关信息（relevant=false）

规则2：单型号询价（{models_count}=1时）的回复完整性判定
- 我方询价模板永远是"请提供最新报价和货期"，必须有价格才算 complete
- 完整回复（complete=true）：
  · 纯数字（如"600"、"130.00"）= 报价 + 默认现货 → complete=true
  · 价格+折扣公式（如"700*0.85=595"）= 报价 → complete=true
  · 价格+运费（如"14.00+6"）= 报价 → complete=true
  · "面价X"（如"面价178"）= 报价 → complete=true
  · "X替代了 Y" / "X替代 Y.00" = 替代+报价 → complete=true
  · "没货" / "没有" / "停产" / "没这个" = 无货 → complete=true（无货是确定信息，不需要价格）
- 不完整回复（complete=false，需追问价格）：
  · 仅"现货"/"有"/"有的"/"在"/"1"等确认 — 只说了货期没给价格 → complete=false
  · 仅"货期X天" — 只说了货期没给价格 → complete=false
- 不要因为"没说哪个型号"而判 incomplete — 单型号场景下默认就是回复该型号
- **多规格如实保留规则（优先级最高）**：如果多条价格消息**带文字标签**（"单机X 套装Y"、"含税X 不含税Y"、"零售X 批发Y"、"10台以上X"、"标配X 裸机Y"等），说明供应商主动声明多规格/多档位，**必须全部如实保留**到 parsed_reply（如"单机719元、套装1583元，默认现货"），不可丢弃任何一档。即便消息分多条发送，也按多档处理。
- **禁止幻觉规则**：仅当供应商连续给出多个**完全无文字标签的纯数字**（如两条裸消息"650"和"1250"，无任何修饰词），不要自行解释为"两档位/批发零售"。此时**只取第一个数字**作为报价，忽略其余。任何带文字标签的数字都不适用此规则。

规则3：多型号询价（{models_count}>1时）
- N行价格对N个型号 → 按顺序对应 → complete=true
- **单行含 N 个用空格/逗号/分号分隔的回复元素也按顺序对应**。例如询了 [A, B] 两个型号，供应商一行回"1200 停产"应解析为 A=1200元、B=已停产，complete=true，missing_models=[]；不要把整行"1200 停产"都归给 A
- 每个型号都有价格（或明确无货/停产） → complete=true
- **"无货/停产/没有/没了"等否定性确认占据一个回复位置，与价格同等参与按顺序对应**。例如询了 3 个型号 [A, B, C]，供应商回"100\\n停产\\n300"或单行"100 停产 300"都应解析为 A=100元、B=已停产、C=300元，complete=true，missing_models=[]
- 回复元素数量 < 询价型号数，且无统一确认 → complete=false，missing_models 列出未给出价格的型号
- 仅"都有货"/"都是现货"等统一确认但无价格 → complete=false（缺价格），missing_models 填全部型号
- 例如：询了2个型号只回了1个价格"330" → 只能对应第一个型号，第二个未回复 → complete=false

规则4：供应商反问（supplier_asking 与 supplier_extra_question）
- **前置约束：若 relevant=false，则 supplier_asking 必须为 false，question 和 supplier_extra_question 必须为空**。催款/讨债/物流单号等无关消息永远不是"反问"。
- **只看最新一轮 supplier 消息**判断是否包含反问。dialogue 中标记为 [supplier_asking_resolved] 的旧问题已被业务方回答过，**永远不要再识别为反问**
- 场景A：最新供应商消息**只**是反问（无报价）— 阻塞工作流：
  · supplier_asking=true，question=反问原文，complete=false
- 场景B：最新供应商消息**同时包含报价+反问**（如"187\\n只要1台吗？10台以上有批发价"）— **报价优先**：
  · supplier_asking=false（不阻塞）
  · complete=true，parsed_reply 正常填写报价
  · supplier_extra_question=反问原文（独立字段，由 collector 后续处理建挂起追问通道）
- 反问识别：需要我方决策才能报价的问题（如"要2.0还是4.0电池"、"要单电还是双电"、"发哪里"、"只要1台吗"）
- 单纯陈述某产品配置说明（如"这个没有裸机"）不算反问

规则5：parsed_reply 格式
- 单型号：型号: 价格X，货期状态
- 多型号：每个型号一行
- 有价格无货期时写"默认现货"

【参考示例】
示例A：bot询价"型号：LW-3010-2KD..."，供应商回复"600" → {{"relevant":true,"supplier_asking":false,"question":"","supplier_extra_question":"","complete":true,"parsed_reply":"LW-3010-2KD: 600元，默认现货","missing_models":[]}}
示例B：bot询价"型号：DCF008-A9..."，供应商回复"现货" → {{"relevant":true,"supplier_asking":false,"question":"","supplier_extra_question":"","complete":false,"parsed_reply":"","missing_models":["DCF008-A9"]}}
示例C：bot询价"型号：DCD706D2-A9..."，供应商回复"要2.0还是4.0电池？" → {{"relevant":true,"supplier_asking":true,"question":"要2.0还是4.0电池？","supplier_extra_question":"","complete":false,"parsed_reply":"","missing_models":["DCD706D2-A9"]}}
示例D：bot询价"型号：GCO230,GBG35-15,GBL650..."，供应商回复"810\\n640\\n245" → {{"relevant":true,"supplier_asking":false,"question":"","supplier_extra_question":"","complete":true,"parsed_reply":"GCO230: 810元，默认现货\\nGBG35-15: 640元，默认现货\\nGBL650: 245元，默认现货","missing_models":[]}}
示例E：bot询价"型号：LW-3010-2KD..."，供应商回复"上个月货款到了吗" → {{"relevant":false,"supplier_asking":false,"question":"","supplier_extra_question":"","complete":false,"parsed_reply":"","missing_models":["LW-3010-2KD"]}}
示例F：bot询价"型号：DCS512N-XJ..."，供应商回复"这个停产了" → {{"relevant":true,"supplier_asking":false,"question":"","supplier_extra_question":"","complete":true,"parsed_reply":"DCS512N-XJ: 已停产","missing_models":[]}}
示例G：bot询价"型号：TVT-321..."，供应商回复"停产了，用AC-322D替代 460" → {{"relevant":true,"supplier_asking":false,"question":"","supplier_extra_question":"","complete":true,"parsed_reply":"TVT-321: 已停产，替代型号AC-322D 460元","missing_models":[]}}
示例H：bot询价"型号：TVT-322,AC-322D..."，供应商回复"330" → {{"relevant":true,"supplier_asking":false,"question":"","supplier_extra_question":"","complete":false,"parsed_reply":"TVT-322: 330元，默认现货","missing_models":["AC-322D"]}}
示例I（报价+反问共存）：bot询价"型号：PDS-1202M..."，供应商回复"187\\n只要1台吗？10台以上有批发价" → {{"relevant":true,"supplier_asking":false,"question":"","supplier_extra_question":"只要1台吗？10台以上有批发价","complete":true,"parsed_reply":"PDS-1202M: 187元，默认现货","missing_models":[]}}
示例J（已resolved旧问题被忽略）：dialogue 含 [supplier_asking_resolved] 只要1台吗？10台以上有批发价 + [bot] 补充：分别是多少 + [supplier] 187，*0.8 → {{"relevant":true,"supplier_asking":false,"question":"","supplier_extra_question":"","complete":true,"parsed_reply":"PDS-1202M: 单价187元、批发价187*0.8，默认现货","missing_models":[]}}
示例K（多规格报价，必须全部保留）：bot询价"型号：BI-911N-A9..."，供应商先后回复"单机719"和"套装1583" → {{"relevant":true,"supplier_asking":false,"question":"","supplier_extra_question":"","complete":true,"parsed_reply":"BI-911N-A9: 单机719元、套装1583元，默认现货","missing_models":[]}}
示例L（无关消息，不含报价/货期）：bot询价"型号：AC-6005-2KD..."，供应商回复"AC-3002-2KD 数量1 价格货期" → {{"relevant":false,"supplier_asking":false,"question":"","supplier_extra_question":"","complete":false,"parsed_reply":"","missing_models":["AC-6005-2KD"]}}"""

    log.info(f"[供应商评估] 期望型号={expected_models} 消息数={len(buffer)}")
    log.info(f"[供应商评估] 消息内容: {messages_text[:200]}")
    resp = quick_judge(prompt)
    log.info(f"[供应商评估] LLM原始返回: {resp[:300]}")
    try:
        start = resp.find("{")
        end = resp.rfind("}") + 1
        if start >= 0 and end > start:
            result = json.loads(resp[start:end])
            if not result.get("relevant", True):
                result["supplier_asking"] = False
                result["question"] = ""
                result["supplier_extra_question"] = ""
            log.info(f"[供应商评估] 解析结果: relevant={result.get('relevant')} complete={result.get('complete')} missing={result.get('missing_models', [])} reply={result.get('parsed_reply', '')[:100]}")
            _eval_cache[cache_key] = (time.time(), result)
            return result
    except (json.JSONDecodeError, ValueError) as e:
        log.warning(f"[供应商评估] JSON解析失败: {e}")
    return {"relevant": True, "complete": False, "parsed_reply": "", "missing_models": expected_models}

