import os
import logging
import anthropic
from config import ANTHROPIC_BASE_URL, ANTHROPIC_API_KEY, MODEL, FILTER_MODEL

log = logging.getLogger("llm_client")
os.environ.pop("ANTHROPIC_AUTH_TOKEN", None)

client = anthropic.Anthropic(
    base_url=ANTHROPIC_BASE_URL,
    api_key=ANTHROPIC_API_KEY,
    default_headers={"User-Agent": "curl/8.5.0"},
)


def chat(messages: list, system: str, tools: list = None, max_tokens: int = 4096):
    kwargs = dict(model=MODEL, max_tokens=max_tokens, system=system, messages=messages)
    if tools:
        kwargs["tools"] = tools
        kwargs["tool_choice"] = {"type": "auto", "disable_parallel_tool_use": True}
    log.info(f"[LLM] chat调用 model={MODEL} msgs={len(messages)} tools={len(tools) if tools else 0}")
    resp = client.messages.create(**kwargs)
    log.info(f"[LLM] chat返回 stop={resp.stop_reason} usage=in:{resp.usage.input_tokens}/out:{resp.usage.output_tokens}")
    return resp


def quick_judge(prompt: str, max_tokens: int = 500) -> str:
    log.info(f"[LLM] quick_judge调用 model={FILTER_MODEL} prompt_len={len(prompt)}")
    resp = client.messages.create(
        model=FILTER_MODEL,
        max_tokens=max_tokens,
        messages=[{"role": "user", "content": prompt}],
    )
    text = resp.content[0].text
    log.info(f"[LLM] quick_judge返回 len={len(text)} usage=in:{resp.usage.input_tokens}/out:{resp.usage.output_tokens}")
    return text

