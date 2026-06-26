# Quotation Robot

[中文文档](./README_CN.md)

Quotation Robot is a WeChat-oriented procurement quotation automation service. It watches collected message records, routes whitelisted chats through a filter microservice, runs an LLM-driven quotation workflow, sends supplier inquiries, waits for supplier replies, and summarizes price and lead-time information back to business users.

Quotation Robot is distributed as a configurable automation template. You provide your own message tables, gateway credentials, supplier routing data, runtime storage, and LLM provider configuration for your deployment.

## Highlights

- **Filter microservice**: polls a SQL message table and routes messages by `wechat_whitelist` ports.
- **agent_v2**: legacy/stable workflow that can query an internal SQLite price database before supplier inquiry.
- **agent_v3**: simplified workflow that skips stale price-table lookup and directly parses vendor + model + quantity from business input.
- **Supplier reply state machine**: buffers business messages, waits for supplier replies, handles follow-ups and timeouts.
- **Group dispatch queue**: matches group replies to pending supplier inquiries using quote ids, model strings, and queue order.
- **Audit archive**: stores completed quotation conversations for later review.
- **Human handoff**: notifies backup buyers when suppliers time out.

## Repository Layout

```text
quotation_robot/
├── filter/          # Message filter and routing service
├── agent_v2/        # v2 quotation workflow with optional price lookup
├── agent_v3/        # v3 quotation workflow without price-table dependency
├── docs/            # Architecture notes
├── .env.example
├── .gitignore
├── LICENSE
└── README.md
```

## Architecture

```mermaid
flowchart LR
    A[Message collector] --> B[(raw_message_collect)]
    B --> C[filter]
    C --> D{wechat_whitelist}
    D -->|port 9000| E[agent_v2]
    D -->|port 9001| F[agent_v3]
    D -->|other ports| G[downstream service]
    E --> H[v2 workflow]
    F --> I[v3 workflow]
    H --> J[Supplier group]
    I --> J
    J --> B
    H --> K[Business reply]
    I --> K
```

## Runtime Ports

| Service | Default port | Notes |
| --- | ---: | --- |
| `filter` | `9100` | Health endpoint at `/health` |
| `agent_v2` | `9000` | Webhook endpoint at `/webhook/wechat` |
| `agent_v3` | `9001` | Webhook endpoint at `/webhook/wechat` |

Some Dockerfiles may expose a different port for historical reasons. The actual runtime port is defined in each `webhook_server.py` or `filter_service.py`.

## Quick Start

### 1. Configure environment

Copy `.env.example` and fill in your own API keys and WeChat gateway settings:

```bash
cp .env.example .env
```

Configure credentials, gateway settings, and contact routing through `.env` and your own deployment configuration.

### 2. Configure the filter

Edit `filter/config.yaml` and point it at your SQL database and service hosts.

Required tables for the filter:

- `raw_message_collect`: message collection table.
- `wechat_whitelist`: routing table containing `external_id`, `type`, `port`, and `deleted`.

### 3. Start an agent

```bash
cd agent_v3
pip install -r requirements.txt
python webhook_server.py
```

Then start the filter:

```bash
cd ../filter
pip install -r requirements.txt
python filter_service.py
```

### 4. Health checks

```bash
curl http://localhost:9100/health
curl http://localhost:9001/health
curl http://localhost:9001/status
```

## agent_v2 vs agent_v3

| Feature | agent_v2 | agent_v3 |
| --- | --- | --- |
| Supplier source | SQLite price database | Vendor name in business input |
| Price lookup | Yes, via `lookup_price` | No |
| Expected input | Model and quantity | Vendor + model + quantity |
| Price handling | Can compare supplier quote with internal price | Preserves supplier quote text without unit inference |
| Main risk | Stale or missing price data | Ambiguous vendor names |

## Message Payload Expected by Agents

The filter converts raw WeChat payloads into this shape:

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

## Runtime Configuration

Before deploying your own fork, replace placeholder config values with environment variables or a secret manager. Runtime sessions, audit archives, quote databases, contact routing, and message logs should be stored in your own deployment storage.

## License

MIT License. See `LICENSE`.

