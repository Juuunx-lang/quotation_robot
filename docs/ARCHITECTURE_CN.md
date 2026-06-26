# 架构说明

这份文档说明 Quotation Robot 的主要模块、运行流程、状态文件和供应商回复匹配逻辑。

## 1. filter

`filter` 是消息过滤和路由层。它从 `raw_message_collect` 表中轮询微信消息，根据 `wechat_whitelist` 表决定消息应该转发到哪个服务。

路由约定：

- `port=9000`：转发到 `agent_v2`。
- `port=9001`：转发到 `agent_v3`。
- 其他端口：转发到下游业务服务。

filter 使用本地 `.watermark` 记录已处理到的消息 ID，不修改原始消息表。

这个设计的好处是：

- 不侵入共享数据库。
- 可以和其他业务服务共用同一个消息采集表。
- 通过白名单表隔离不同服务的业务边界。

需要注意：

- 如果消息转发失败但水位线已经推进，该消息不会自动重试。
- 如果需要重放历史消息，需要停服务后手动调整 `.watermark`。

## 2. agent_v3 主流程

`agent_v3` 是简化后的新版询价流程，不依赖内部价格库。

流程：

1. 业务人员发送包含厂商、型号、数量的私聊消息。
2. `BusinessCollector` 缓冲短时间内的多条消息。
3. 静默超时后启动 `workflow.py`。
4. LLM 将厂商名标准化到 `SUPPLIER_CONTACTS` 的某个 key。
5. `send_wechat_inquiry` 向对应供应商群发送询价。
6. 供应商群回复再次进入消息采集表。
7. filter 将供应商群消息转发给 agent。
8. `dispatch_queue.py` 将群消息分配给对应 pending entry。
9. `evaluator.py` 判断回复是否相关、完整，是否需要追问。
10. 回复齐全或超时后，workflow 汇总并回复业务人员。
11. `audit.py` 保存审计归档或触发人工接管。

## 3. 状态文件

为了降低部署复杂度，项目默认使用本地 JSON 文件保存状态。

### pending.json

路径：

```text
sessions/pending.json
```

保存当前所有未完成条目：

- `business_input`：业务人员输入仍在收集中。
- `supplier_reply`：已经向供应商询价，正在等待回复。

### sess-*.json

路径：

```text
sessions/sess-xxxxxxxx.json
```

保存 LLM workflow 上下文，包括：

- system prompt
- tool 定义
- message 历史
- workflow 状态
- metadata

状态一般是：

- `running`
- `suspended`
- `completed`

### conversation_history.json

保存业务人员最近完成的会话摘要，用于判断后续消息是否是追问。

### archive/

保存完成询价的审计记录。v3 归档中会包含：

- 业务方请求。
- 机器人最终回复。
- 供应商对话。
- 供应商群时间窗口内的原始群消息。

## 4. 供应商回复匹配

供应商群聊存在一个难点：同一个群里可能同时有多条询价，供应商回复也可能非常短，比如只发一个数字。

`dispatch_queue.py` 使用以下规则匹配：

1. **引用消息 ID**：如果供应商引用了机器人发送的询价消息，优先精确匹配。
2. **型号字符串**：如果回复包含某个 pending entry 的型号，且不包含其他 entry 的型号，则匹配该 entry。
3. **队列顺序**：如果无法判断，但消息像报价，则归属最早等待的 entry，由 evaluator 再判断是否有效。
4. **TTL 清理**：无法匹配或无关消息保留一段时间后清理。

为了减少误匹配，建议供应商回复时：

- 引用机器人询价消息。
- 或者在回复中带上具体型号。

## 5. 超时与人工接管

供应商不回复时，系统会按超时参数处理：

- 初次等待超时：可以追问供应商。
- 超过最大重试次数：标记为最终超时。
- 最终超时后：通知 `BACKUP_BUYERS` 中配置的采购人员人工接管。

相关环境变量：

```text
BACKUP_BUYERS=buyer_wxid_1,buyer_wxid_2
```

## 6. 生产化建议

如果要用于生产，可以考虑：

- 将 `sessions/` 和 `archive/` 迁移到数据库或对象存储。
- 给 filter 增加失败重试队列。
- 将 `SUPPLIER_CONTACTS` 从 Python 配置迁移到数据库或 YAML。
- 给厂商名增加别名表，减少完全依赖 LLM 标准化。
- 给审计归档增加查询页面。
- 使用 secret manager 管理 LLM API、微信网关 token 和数据库密码。

