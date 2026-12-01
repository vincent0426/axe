"""Drives axed's MCP endpoint with the official Python SDK (mcp), in both
of its connection modes: the 2025 initialize handshake ("legacy") and the
2026-07-28 probe ("auto").

Env: AXE_MCP_URL, AXE_MCP_TOKEN.
"""

import os

import pytest
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.shared._httpx_utils import create_mcp_http_client

URL = os.environ["AXE_MCP_URL"]
TOKEN = os.environ["AXE_MCP_TOKEN"]
TOOLS = ["kill", "list_dir", "list_processes", "read_file", "read_output", "run", "send_input", "write_file"]


def connect(mode: str, token: str = TOKEN) -> Client:
    http = create_mcp_http_client(headers={"Authorization": f"Bearer {token}"})
    return Client(streamable_http_client(URL, http_client=http), mode=mode)


def text(result) -> str:
    return next((c.text for c in result.content if c.type == "text"), "")


@pytest.mark.anyio
@pytest.mark.parametrize("mode,version", [("legacy", "2025-11-25"), ("auto", "2026-07-28")])
async def test_tools_work_in_both_eras(mode: str, version: str):
    async with connect(mode) as client:
        assert client.session.protocol_version == version
        assert sorted(t.name for t in (await client.list_tools()).tools) == TOOLS

        ran = await client.call_tool("run", {"command": "echo hello; echo $WHO", "env": {"WHO": mode}})
        assert not ran.is_error
        assert text(ran) == f"hello\n{mode}\n"
        assert ran.structured_content["exit_code"] == 0

        started = await client.call_tool("run", {"command": "read line; echo got $line", "keep_input_open": True, "wait_seconds": 0})
        pid = started.structured_content["id"]
        assert started.structured_content["state"] == "running"
        await client.call_tool("send_input", {"process": pid, "input": "ping\n", "close": True})
        done = await client.call_tool("read_output", {"process": pid, "wait_seconds": 30})
        assert text(done) == "got ping\n"
        assert done.structured_content["state"] == "exited"

        await client.call_tool("write_file", {"path": f"py-{mode}/data.bin", "content": "AAEC/w==", "encoding": "base64"})
        read = await client.call_tool("read_file", {"path": f"py-{mode}/data.bin"})
        assert read.structured_content["encoding"] == "base64"
        assert text(read) == "AAEC/w=="
        listing = await client.call_tool("list_dir", {"path": f"py-{mode}"})
        assert "data.bin" in text(listing)

        escaped = await client.call_tool("read_file", {"path": "../../etc/passwd"})
        assert escaped.is_error


@pytest.mark.anyio
async def test_a_wrong_token_is_refused():
    with pytest.raises(Exception):
        async with connect("legacy", token="wrong"):
            pass


@pytest.fixture
def anyio_backend():
    return "asyncio"
