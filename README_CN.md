# Quotation Robot 采购询价机器人

Quotation Robot 是一个面向微信生态的采购询价自动化服务。它从消息采集表中读取微信消息，通过过滤层按白名单分流，将业务询价交给 LLM 驱动的询价工作流处理，自动向供应商群发起询价，等待供应商回复后把价格和货期汇总给业务人员。

Quotation Robot 是一个可配置的采购询价自动化模板。消息表、发送网关、供应商路由、运行状态、报价库和 LLM Provider 都由你自己的部署环境提供。

## 功能亮点

- **filter 微服务**：轮询 SQL 消息表，根据 `wechat_whitelist` 端口把消息路由到不同服务。
- **agent_v2**：历史稳定流程，可先查询内部 SQLite 价格库，再向供应商询价。
- **agent_v3**：新版减法流程，不依赖价格库，直接从业务输入中解析“厂商 + 型号 + 数量”。
- **供应商回复状态机**：支持业务消息缓冲、供应商回复等待、追问、超时和恢复。
- **群聊消息分发器**：通过引用消息 ID、型号字符串和队列顺序，把供应商群回复匹配到对应询价。
- **审计归档**：正常闭环后保存询价过程，便于事后复盘。
- **人工接管**：供应商超时未回复时，可通知备份采购人员接手。

## 目录结构

```text
quotation_robot/
├── filter/          # 消息过滤和路由服务
├── agent_v2/        # v2 询价流程，支持价格库查表
├── agent_v3/        # v3 询价流程，不依赖价格库
├── docs/            # 架构说明
├── .env.example     # 环境变量示例
├── .gitignore
├── LICENSE
├── README.md        # 英文说明
└── README_CN.md     # 中文说明
```

## 总体架构

```mermaid
flowchart LR
    A[微信消息采集服务] --> B[(raw_message_collect)]
    B --> C[filter]
    C --> D{wechat_whitelist}
    D -->|port 9000| E[agent_v2]
    D -->|port 9001| F[agent_v3]
    D -->|其他端口| G[下游业务服务]
    E --> H[v2 workflow]
    F --> I[v3 workflow]
    H --> J[供应商微信群]
    I --> J
    J --> B
    H --> K[回复业务人员]
    I --> K
```

## 默认端口

| 服务 | 默认端口 | 说明 |
| --- | ---: | --- |
| `filter` | `9100` | 健康检查：`/health` |
| `agent_v2` | `9000` | 微信 webhook：`/webhook/wechat` |
| `agent_v3` | `9001` | 微信 webhook：`/webhook/wechat` |

注意：部分 Dockerfile 的 `EXPOSE` 端口来自历史配置，实际运行端口以 `webhook_server.py` 或 `filter_service.py` 中的 `uvicorn.run()` 为准。

## 快速开始

### 1. 配置环境变量

复制环境变量示例：

```bash
cp .env.example .env
```

然后填入自己的 LLM API、微信发送网关、机器人 wxid 等配置。

密钥、联系人路由和部署配置请通过 `.env` 或部署平台配置。

### 2. 配置 filter

编辑：

```text
filter/config.yaml
```

至少需要配置：

- MySQL/SQL 数据库地址。
- `raw_message_collect` 消息采集表。
- `wechat_whitelist` 白名单路由表。
- `agent_v2` / `agent_v3` / 下游服务地址。

filter 依赖的表：

- `raw_message_collect`：微信消息采集表。
- `wechat_whitelist`：路由白名单表，包含 `external_id`、`type`、`port`、`deleted`。

### 3. 启动 agent_v3

推荐先看 v3，因为它是更简洁的新流程。

```bash
cd agent_v3
pip install -r requirements.txt
python webhook_server.py
```

### 4. 启动 filter

```bash
cd ../filter
pip install -r requirements.txt
python filter_service.py
```

### 5. 健康检查

```bash
curl http://localhost:9100/health
curl http://localhost:9001/health
curl http://localhost:9001/status
```

## v2 与 v3 区别

| 项目 | agent_v2 | agent_v3 |
| --- | --- | --- |
| 供应商来源 | SQLite 价格库查型号后得到供应商 | 业务输入中的厂商名 |
| 是否查内部价格库 | 是 | 否 |
| 业务输入要求 | 型号和数量即可，依赖价格库识别品牌 | 尽量包含厂商 + 型号 + 数量 |
| 价格处理 | 可结合内部价做对比 | 只保留供应商原始报价，不做单价推断 |
| 主要风险 | 价格库过期、型号缺失 | 厂商名输入不规范 |

## agent 输入消息格式

filter 会将微信原始 payload 转为 agent 统一格式：

```json
{
  "fromUserName": "sender_or_group_member_id",
  "senderNickName": "display name",
  "content": "message text",
  "msgType": 1,
  "createTime": "2026-01-01T12:00:00",
  "groupName": "group_id_or_name_or_null",
  "quoteMsgId": "quoted_message_id_or_null"
}
```

## v3 业务输入示例

```text
Acme AC-3002-2KD 数量2 价格货期
Beta BI-911N-A9 数量1 价格货期
```

v3 会尝试把业务方输入的厂商名标准化到 `SUPPLIER_CONTACTS` 中的 key，例如：

```python
SUPPLIER_CONTACTS = {
    "Acme Tools Official": {
        "wechat_group": "Acme Quote Group",
        "contacts": ["supplier_contact_wxid"],
        "group_id": "example_group_001@chatroom",
    }
}
```

## 运行状态文件

默认使用本地 JSON 文件保存运行状态：

- `sessions/pending.json`：当前未完成的业务输入和供应商等待条目。
- `sessions/sess-*.json`：LLM 工作流状态。
- `sessions/conversation_history.json`：近期完成会话，用于追问判断。
- `archive/*.json`：完成会话的审计归档。

生产环境建议把这些状态迁移到 SQLite、PostgreSQL 或其他持久化存储。

## 运行配置

部署自己的版本时，请通过 .env 或 secret manager 管理密钥和网关配置。运行 session、审计归档、报价库、联系人路由和消息日志建议放在你自己的数据库或持久化存储中。

## 许可证

MIT License，详见 [LICENSE](./LICENSE)。

