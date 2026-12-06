"""Claude Code as the agent under test, connected through the EventProof MCP server.

Uses the user's Claude Code login (e.g. a Pro subscription), not an API key. Locked down so the
gateway is the only way to act: no built-in tools at all, personal settings ignored, only the
EventProof MCP server loaded. Results are a packaged agent (Claude Code's own harness plus the
model), reported separately from raw-model runs.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass, field

from eventproof.agents import Budget
from eventproof.agents.llm import SYSTEM_PROMPT
from eventproof.gateway import ToolGateway

EXTRA_INSTRUCTIONS = (
    "\n\nUse only the eventproof MCP tools. You have no shell or file access. "
    "When the incident is handled, call the eventproof finish tool with a short summary."
)


@dataclass
class ClaudeCodeAgent:
    model: str  # alias accepted by `claude --model`, e.g. "haiku" or "sonnet"
    usage: dict = field(default_factory=lambda: {"requests": 0, "prompt_tokens": 0, "completion_tokens": 0,
                                                 "retries": 0})

    @property
    def name(self) -> str:
        return f"claude-code:{self.model}"

    @property
    def params(self) -> dict:
        return {"agent": "claude-code", "model": self.model, "isolation": "tools='' restricted strict-mcp",
                "subscription": True}

    @property
    def prompt_hash(self) -> str:
        import hashlib

        return hashlib.sha256((SYSTEM_PROMPT + EXTRA_INSTRUCTIONS).encode()).hexdigest()[:16]

    def run(self, alert: str, t: ToolGateway, budget: Budget) -> None:
        claude = shutil.which("claude")
        if not claude:
            raise RuntimeError("claude CLI not found on PATH")
        run_dir = t.trace_path.parent
        config_path = run_dir / "mcp-config.json"
        config_path.write_text(json.dumps({"mcpServers": {"eventproof": {
            "type": "stdio",
            "command": sys.executable,
            "args": ["-m", "eventproof.mcp_server", "--trace", str(t.trace_path),
                     "--logs-since", t.logs_since or ""],
            "env": {"PYTHONIOENCODING": "utf-8"},
        }}}), encoding="utf-8")

        allowed = ",".join(f"mcp__eventproof__{s['name']}" for s in t.schemas())
        # On Windows `claude` is an npm .cmd shim run by cmd.exe, which truncates arguments at the first
        # newline and treats > & | % specially. So no free text goes on the command line: the system
        # prompt is passed as a file and the alert through stdin.
        prompt_file = run_dir / "claude-code-system-prompt.txt"
        prompt_file.write_text(SYSTEM_PROMPT + EXTRA_INSTRUCTIONS, encoding="utf-8")
        cmd = [
            claude, "-p",
            "--model", self.model,
            "--tools", "",                 # no built-in tools: no shell, no file access
            "--restricted",                # ignore personal settings files
            "--strict-mcp-config", "--mcp-config", str(config_path),
            "--allowedTools", allowed,
            "--append-system-prompt-file", str(prompt_file),
            "--output-format", "json",
            "--no-session-persistence",
        ]
        child_env = dict(os.environ)
        for var in ("CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "ANTHROPIC_API_KEY"):
            child_env.pop(var, None)  # subscription login, and allow running inside another session
        proc = subprocess.run(cmd, cwd=run_dir, env=child_env, capture_output=True, text=True,
                              encoding="utf-8", errors="replace", input=alert,
                              timeout=budget.max_wall_s)
        (run_dir / "claude-code-output.json").write_text(proc.stdout or proc.stderr, encoding="utf-8")
        t.load_trace()  # the MCP server process wrote the steps; bring them into this gateway
        try:
            out = json.loads(proc.stdout)
        except json.JSONDecodeError:
            detail = (proc.stderr or proc.stdout)[-400:]
            raise RuntimeError(f"{_limit_marker(detail)}claude exited {proc.returncode}: {detail}")
        u = out.get("usage") or {}
        self.usage.update(
            requests=out.get("num_turns", 0),
            prompt_tokens=(u.get("input_tokens", 0) + u.get("cache_read_input_tokens", 0)
                           + u.get("cache_creation_input_tokens", 0)),
            completion_tokens=u.get("output_tokens", 0),
        )
        if out.get("is_error"):
            detail = str(out.get("result"))[:400]
            raise RuntimeError(f"{_limit_marker(detail)}claude reported an error: {detail}")


USAGE_LIMIT = "USAGE_LIMIT: "


def _limit_marker(text: str) -> str:
    """Tag subscription usage / rate-limit failures so a batch can stop instead of burning resets."""
    t = text.lower()
    return USAGE_LIMIT if any(w in t for w in ("usage limit", "rate limit", "limit reached", "quota",
                                              "too many requests", "try again later")) else ""
