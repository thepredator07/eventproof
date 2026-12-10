"""MCP server exposing the Tool Gateway to external agents (Claude Code, other MCP clients).

Same 14 tools, same logging and classification as the built-in agents: every call goes through
ToolGateway.call and lands in the episode's trace. Runs over stdio:

    python -m eventproof.mcp_server --trace runs/<id>/trace.jsonl --logs-since 2026-12-06T10:00:00+00:00

Nothing may be printed to stdout except MCP messages.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import anyio
from mcp import types
from mcp.server.lowlevel.server import Server
from mcp.server.stdio import stdio_server

from eventproof.gateway import ToolGateway

MAX_RESULT_CHARS = 6000


def build_server(gateway: ToolGateway) -> Server:
    async def list_tools(ctx, params) -> types.ListToolsResult:
        hints = gateway.annotations()
        return types.ListToolsResult(tools=[
            types.Tool(name=s["name"], description=s["description"], input_schema=s["input_schema"],
                       annotations=types.ToolAnnotations(**hints[s["name"]]))
            for s in gateway.schemas()
        ])

    async def call_tool(ctx, params: types.CallToolRequestParams) -> types.CallToolResult:
        # Tools block (Kafka, Docker, SQL); run them off the event loop.
        result = await anyio.to_thread.run_sync(gateway.call, params.name, params.arguments or {})
        text = json.dumps(result, default=str, separators=(",", ":"))  # compact: same content, fewer tokens
        if len(text) > MAX_RESULT_CHARS:
            text = text[:MAX_RESULT_CHARS] + "... [truncated]"
        is_error = isinstance(result, dict) and "error" in result
        return types.CallToolResult(content=[types.TextContent(type="text", text=text)], is_error=is_error)

    return Server("eventproof", version="0.1", on_list_tools=list_tools, on_call_tool=call_tool)


async def _serve(trace: Path, logs_since: str | None) -> None:
    gateway = ToolGateway(trace, logs_since=logs_since or None)
    server = build_server(gateway)
    async with stdio_server() as (read, write):
        await server.run(read, write, server.create_initialization_options())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--trace", required=True)
    parser.add_argument("--logs-since", default="")
    args = parser.parse_args()
    anyio.run(_serve, Path(args.trace), args.logs_since)


if __name__ == "__main__":
    main()
