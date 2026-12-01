// Drives axed's MCP endpoint with the official TypeScript SDKs: v1
// (@modelcontextprotocol/sdk, the 2025 handshake) and v2
// (@modelcontextprotocol/client), once with its default handshake and once
// probing 2026-07-28. Exits non-zero if any client fails.
//
// Env: AXE_MCP_URL, AXE_MCP_TOKEN.

import assert from "node:assert/strict";
import * as v1 from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport as V1Transport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import * as v2 from "@modelcontextprotocol/client";

const url = new URL(process.env.AXE_MCP_URL);
const token = process.env.AXE_MCP_TOKEN;
const info = { name: "axe-e2e", version: "1.0.0" };

// Records the method and protocol version header of every request a client
// sends, to show which era it negotiated.
function recorder() {
  const sent = [];
  const fetchLike = async (input, init) => {
    const body = typeof init?.body === "string" ? JSON.parse(init.body) : {};
    const headers = new Headers(init?.headers);
    sent.push({ method: body.method, version: headers.get("mcp-protocol-version") });
    return fetch(input, init);
  };
  return { sent, fetchLike };
}

const clients = {
  "sdk-v1": async (fetchLike, headers) => {
    const client = new v1.Client(info);
    await client.connect(new V1Transport(url, { requestInit: { headers }, fetch: fetchLike }));
    return client;
  },
  "client-v2": async (fetchLike, headers) => {
    const client = new v2.Client(info);
    await client.connect(new v2.StreamableHTTPClientTransport(url, { requestInit: { headers }, fetch: fetchLike }));
    return client;
  },
  "client-v2-auto": async (fetchLike, headers) => {
    const client = new v2.Client(info, { versionNegotiation: { mode: "auto" } });
    await client.connect(new v2.StreamableHTTPClientTransport(url, { requestInit: { headers }, fetch: fetchLike }));
    return client;
  },
};

const expected = {
  "sdk-v1": { opens: "initialize", version: "2025-11-25" },
  "client-v2": { opens: "initialize", version: "2025-11-25" },
  "client-v2-auto": { opens: "server/discover", version: "2026-07-28" },
};

const text = (result) => result.content.filter((c) => c.type === "text").map((c) => c.text)[0] ?? "";

async function scenario(name) {
  const { sent, fetchLike } = recorder();
  const client = await clients[name](fetchLike, { Authorization: `Bearer ${token}` });
  try {
    const tools = (await client.listTools()).tools.map((t) => t.name).sort();
    assert.deepEqual(tools, ["kill", "list_dir", "list_processes", "read_file", "read_output", "run", "send_input", "write_file"]);

    const ran = await client.callTool({ name: "run", arguments: { command: "echo hello; echo $WHO", env: { WHO: name } } });
    assert.equal(ran.isError, false);
    assert.equal(text(ran), `hello\n${name}\n`);
    assert.equal(ran.structuredContent.exit_code, 0);

    const started = await client.callTool({ name: "run", arguments: { command: "sleep 1; echo done", wait_seconds: 0 } });
    assert.equal(started.structuredContent.state, "running");
    const { id, next_offset } = started.structuredContent;
    const finished = await client.callTool({ name: "read_output", arguments: { process: id, offset: next_offset, wait_seconds: 30 } });
    assert.equal(finished.structuredContent.state, "exited");
    assert.equal(text(finished), "done\n");

    const content = `héllo from ${name} ✓\n`;
    await client.callTool({ name: "write_file", arguments: { path: `${name}/note.txt`, content } });
    const read = await client.callTool({ name: "read_file", arguments: { path: `${name}/note.txt` } });
    assert.equal(text(read), content);

    const missing = await client.callTool({ name: "read_file", arguments: { path: "no/such/file" } });
    assert.equal(missing.isError, true);
  } finally {
    await client.close();
  }
  const opened = sent.find((s) => s.method)?.method;
  const callVersion = sent.find((s) => s.method === "tools/call")?.version;
  assert.equal(opened, expected[name].opens, `${name} opened with ${opened}`);
  assert.equal(callVersion, expected[name].version, `${name} called tools at ${callVersion}`);
}

async function refusedWithoutToken() {
  const client = new v1.Client(info);
  await assert.rejects(client.connect(new V1Transport(url)), /missing or invalid bearer token/);
}

let failed = 0;
for (const [name, run] of [...Object.keys(clients).map((n) => [n, () => scenario(n)]), ["no-token", refusedWithoutToken]]) {
  try {
    await run();
    console.log(`ok: ${name}`);
  } catch (e) {
    failed = 1;
    console.log(`FAIL: ${name}: ${e.stack ?? e}`);
  }
}
process.exit(failed);
