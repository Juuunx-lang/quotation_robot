# Architecture Notes

## Filter

The filter service polls `raw_message_collect` with a local `.watermark` file. It does not update the source database. Each new message is routed by `wechat_whitelist`:

- `port=9000`: `agent_v2`
- `port=9001`: `agent_v3`
- other ports: downstream services

This keeps the quotation workflow isolated from other business code sharing the same message source.

## agent_v3 Flow

1. Business user sends a private message with vendor, model, and quantity.
2. `BusinessCollector` buffers short message fragments.
3. `workflow.py` asks the LLM to normalize the vendor name to a configured `SUPPLIER_CONTACTS` key.
4. `send_wechat_inquiry` sends one grouped inquiry per supplier.
5. `dispatch_queue.py` matches supplier group replies to pending inquiries.
6. `evaluator.py` checks whether supplier replies are relevant and complete.
7. `workflow.py` summarizes supplier quotes and lead times back to the business user.
8. `audit.py` archives the conversation and notifies backup buyers on supplier timeout.

## State Files

Runtime state is intentionally local-file based for simplicity:

- `sessions/pending.json`: active business and supplier entries.
- `sessions/sess-*.json`: LLM workflow state.
- `sessions/conversation_history.json`: recent completed conversations for follow-up detection.
- `archive/*.json`: audit records.

For production use, consider moving these to SQLite, PostgreSQL, or another durable store.

## Supplier Reply Matching

Group replies are hard to match because suppliers often answer with short messages. The dispatcher uses:

1. quoted message id,
2. unique model-string match,
3. queue order fallback,
4. TTL cleanup for unrelated messages.

Encourage suppliers to reply with the concrete model or quote the bot message to reduce mismatch risk.

