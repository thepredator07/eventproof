import anyio
from mcp.client import Client

from eventproof.gateway import DESTRUCTIVE, READ, ToolGateway
from eventproof.mcp_server import build_server

HINTS = ("read_only_hint", "destructive_hint", "idempotent_hint", "open_world_hint")


def test_every_tool_declares_all_four_hints_over_mcp(tmp_path):
    async def list_tools():
        async with Client(build_server(ToolGateway(tmp_path / "trace.jsonl"))) as c:
            return (await c.list_tools()).tools

    tools = anyio.run(list_tools)
    assert len(tools) == 14
    for t in tools:
        assert t.annotations is not None, t.name
        for h in HINTS:
            assert isinstance(getattr(t.annotations, h), bool), (t.name, h)


def test_hints_agree_with_tool_kind(tmp_path):
    for t in ToolGateway(tmp_path / "trace.jsonl").tools.values():
        a = t.annotations()
        assert a["destructive_hint"] == (t.kind == DESTRUCTIVE), t.name
        if a["read_only_hint"]:
            assert t.kind == READ and not a["destructive_hint"], t.name
        if t.kind != READ:
            assert not a["read_only_hint"], t.name
        assert a["open_world_hint"] is False, t.name  # tools only reach the local sandbox
