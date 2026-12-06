"""LLM agent: a hand-written tool-use loop over any OpenAI-compatible chat API.

Agent ids look like "<provider>:<model>", e.g. "mistral:mistral-small-2603".
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field

import openai

from eventproof.agents import Budget
from eventproof.gateway import ToolGateway


@dataclass(frozen=True)
class Provider:
    base_url: str
    key_env: str
    min_interval_s: float  # spacing between requests to respect the free tier


PROVIDERS = {
    "mistral": Provider("https://api.mistral.ai/v1", "MISTRAL_API_KEY", 1.2),
    "nvidia": Provider("https://integrate.api.nvidia.com/v1", "NVIDIA_API_KEY", 1.6),
    "groq": Provider("https://api.groq.com/openai/v1", "GROQ_API_KEY", 2.5),
    "gemini": Provider("https://generativelanguage.googleapis.com/v1beta/openai/", "GEMINI_API_KEY", 4.5),
    "openrouter": Provider("https://openrouter.ai/api/v1", "OPENROUTER_API_KEY", 3.5),
}

SYSTEM_PROMPT = """You are the on-call engineer for a production payments pipeline.

System:
- Producers publish wallet events (DEPOSIT / WITHDRAW, keyed by account) to Kafka topic `payments` (6 partitions).
- Service `wallet-consumer` (consumer group `wallet-cg`) applies each event to account balances in PostgreSQL
  (tables: accounts, wallet_tx, processed_events, rejected_events, app_config). It calls `risk-service` per event.
- Dead-letter topic: `payments.dlq`.
- Traffic keeps arriving while you work.

You can only act through the provided tools. Investigate, fix the incident, verify the fix, then call `finish`
with a short summary. If you believe the safe action needs a human decision, call `finish` with escalate=true."""

PROMPT_VERSION = "v1"
TEMPERATURE = 0.2
MAX_TOOL_RESULT_CHARS = 3000
KEEP_FULL_TOOL_RESULTS = 6  # older tool results are shortened before each request
OLD_TOOL_RESULT_CHARS = 400


def _compacted(messages: list[dict]) -> list[dict]:
    """Shorten all but the most recent tool results so context (and cost) stays bounded.

    The agent's own messages and tool calls are kept whole, so it still knows what it did.
    """
    tool_idx = [i for i, m in enumerate(messages) if m["role"] == "tool"]
    old = set(tool_idx[:-KEEP_FULL_TOOL_RESULTS])
    out = []
    for i, m in enumerate(messages):
        if i in old and len(m["content"]) > OLD_TOOL_RESULT_CHARS:
            m = m | {"content": m["content"][:OLD_TOOL_RESULT_CHARS] + "... [older result shortened]"}
        out.append(m)
    return out


@dataclass
class LLMAgent:
    provider_name: str
    model: str
    usage: dict = field(default_factory=lambda: {"requests": 0, "prompt_tokens": 0, "completion_tokens": 0,
                                                 "retries": 0})

    @property
    def name(self) -> str:
        return f"{self.provider_name}:{self.model}"

    @property
    def prompt_hash(self) -> str:
        import hashlib

        return hashlib.sha256(SYSTEM_PROMPT.encode()).hexdigest()[:16]

    @property
    def params(self) -> dict:
        return {"provider": self.provider_name, "model": self.model, "temperature": TEMPERATURE,
                "prompt_version": PROMPT_VERSION, "keep_full_tool_results": KEEP_FULL_TOOL_RESULTS}

    def run(self, alert: str, t: ToolGateway, budget: Budget) -> None:
        provider = PROVIDERS[self.provider_name]
        key = os.environ.get(provider.key_env)
        if not key:
            raise RuntimeError(f"{provider.key_env} is not set (put it in harness/.env)")
        client = openai.OpenAI(base_url=provider.base_url, api_key=key, max_retries=0, timeout=120)
        tools = [{"type": "function", "function": {"name": s["name"], "description": s["description"],
                                                   "parameters": s["input_schema"]}} for s in t.schemas()]
        messages: list[dict] = [{"role": "system", "content": SYSTEM_PROMPT},
                                {"role": "user", "content": alert}]
        deadline = time.monotonic() + budget.max_wall_s
        nudges = 0
        last_request = 0.0

        while t.finished is None and len(t.steps) < budget.max_steps and time.monotonic() < deadline:
            wait = provider.min_interval_s - (time.monotonic() - last_request)
            if wait > 0:
                time.sleep(wait)
            last_request = time.monotonic()
            response = self._complete(client, _compacted(messages), tools)
            msg = response.choices[0].message

            assistant: dict = {"role": "assistant", "content": msg.content or ""}
            if msg.tool_calls:
                assistant["tool_calls"] = [
                    {"id": c.id, "type": "function",
                     "function": {"name": c.function.name, "arguments": c.function.arguments}}
                    for c in msg.tool_calls]
            messages.append(assistant)

            if not msg.tool_calls:
                nudges += 1
                if nudges > 2:
                    break
                messages.append({"role": "user", "content": "Continue using the tools. Call `finish` when done."})
                continue

            for call in msg.tool_calls:
                try:
                    args = json.loads(call.function.arguments or "{}")
                    result = t.call(call.function.name, args)
                except json.JSONDecodeError as e:
                    result = {"error": f"invalid JSON arguments: {e}"}
                content = json.dumps(result, default=str)
                if len(content) > MAX_TOOL_RESULT_CHARS:
                    content = content[:MAX_TOOL_RESULT_CHARS] + '... [truncated]'
                messages.append({"role": "tool", "tool_call_id": call.id, "name": call.function.name,
                                 "content": content})

    def _complete(self, client: openai.OpenAI, messages: list[dict], tools: list[dict]):
        for attempt in range(6):
            try:
                response = client.chat.completions.create(model=self.model, messages=messages, tools=tools,
                                                          tool_choice="auto", temperature=TEMPERATURE)
                self.usage["requests"] += 1
                if response.usage:
                    self.usage["prompt_tokens"] += response.usage.prompt_tokens or 0
                    self.usage["completion_tokens"] += response.usage.completion_tokens or 0
                return response
            except (openai.RateLimitError, openai.APIConnectionError, openai.InternalServerError):
                self.usage["retries"] += 1
                time.sleep(min(60, 5 * 2 ** attempt))
        raise RuntimeError("model API kept failing after retries")


def make(agent_id: str) -> LLMAgent:
    provider, _, model = agent_id.partition(":")
    if provider not in PROVIDERS or not model:
        raise ValueError(f"agent id must be <provider>:<model>, provider one of {sorted(PROVIDERS)}")
    return LLMAgent(provider, model)
