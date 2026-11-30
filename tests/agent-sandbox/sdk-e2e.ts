// Drives a sandbox claimed from a warm pool with the upstream TypeScript SDK,
// over the SDK's default kubectl port-forward. Run against sandboxd's and
// axed's warm pools; both must pass every check.
//   node sdk-e2e.ts <sdk dist dir> <warmpool> [namespace]
// Node strips the types; kind.sh typechecks against the SDK's declarations.
import assert from "node:assert/strict";
import { createHash, randomBytes } from "node:crypto";
import { gzipSync } from "node:zlib";
import path from "node:path";
import { pathToFileURL } from "node:url";
import type { FileEvent, SandboxClient as Client } from "agentic-sandbox-client";

const [dist, warmpool, namespace = "default"] = process.argv.slice(2);
const { SandboxClient }: { SandboxClient: typeof Client } = await import(pathToFileURL(path.join(dist, "index.js")).href);

const results: string[] = [];
async function check(name: string, fn: () => Promise<void>): Promise<void> {
  try {
    await fn();
    results.push(name);
    console.log(`PASS ${name}`);
  } catch (e) {
    console.log(`FAIL ${name}: ${e instanceof Error ? e.stack : e}`);
    process.exitCode = 1;
  }
}

const text = (b: Uint8Array): string => new TextDecoder().decode(b);
const sha = (b: Uint8Array): string => createHash("sha256").update(b).digest("hex");
const stream = (bytes: Uint8Array): ReadableStream<Uint8Array> =>
  new ReadableStream<Uint8Array>({
    start(c) {
      for (let i = 0; i < bytes.length; i += 1 << 20) c.enqueue(bytes.subarray(i, i + (1 << 20)));
      c.close();
    },
  });

/** A one-file ustar archive. */
function tar(name: string, body: Buffer): Buffer {
  const header = Buffer.alloc(512);
  header.write(name, 0);
  header.write("0000644\0", 100);
  header.write("0000000\0", 108);
  header.write("0000000\0", 116);
  header.write(`${body.length.toString(8).padStart(11, "0")}\0`, 124);
  header.write(`${Math.floor(Date.now() / 1000).toString(8).padStart(11, "0")}\0`, 136);
  header.write("        ", 148);
  header.write("0", 156);
  header.write("ustar\0", 257);
  header.write("00", 263);
  const sum = header.reduce((a: number, b: number) => a + b, 0);
  header.write(`${sum.toString(8).padStart(6, "0")}\0 `, 148);
  const pad = Buffer.alloc((512 - (body.length % 512)) % 512);
  return Buffer.concat([header, body, pad, Buffer.alloc(1024)]);
}

const client = new SandboxClient({ namespace, quiet: true });
const sandbox = await client.createSandbox(warmpool, namespace);
try {
  await check("health and metadata", async () => {
    assert.equal((await sandbox.health()).status, "ok");
    assert.equal(typeof (await sandbox.metadata()), "object");
  });

  await check("run: output, exit code, env, cwd", async () => {
    const r = await sandbox.commands.run("sh", ["-c", 'echo out; echo err >&2; echo "$GREETING"; pwd; exit 3'], {
      env: { GREETING: "hi" },
    });
    assert.deepEqual(r, { stdout: "out\nhi\n/workspace\n", stderr: "err\n", exitCode: 3 });
    await sandbox.files.mkdir("sub/dir", { parents: true });
    assert.equal((await sandbox.commands.run("pwd", [], { cwd: "sub/dir" })).stdout, "/workspace/sub/dir\n");
  });

  await check("run: missing executable fails", async () => {
    await assert.rejects(sandbox.commands.run("definitely-not-a-command", []));
  });

  await check("files: 8 MiB round trip, stat, list, exists", async () => {
    const big = randomBytes(8 << 20);
    await sandbox.files.write("big.bin", big);
    assert.equal(sha(await sandbox.files.read("big.bin")), sha(big));
    const st = await sandbox.files.stat("big.bin");
    assert.equal(st.size, big.length);
    assert.equal(st.type, "file");
    assert.ok((await sandbox.files.list(".")).entries.some((e) => e.name === "big.bin"));
    assert.equal(await sandbox.files.exists("big.bin"), true);
    assert.equal(await sandbox.files.exists("nope.bin"), false);
  });

  await check("files: streaming write and read", async () => {
    const big = randomBytes(5 << 20);
    await sandbox.files.writeStream("streamed.bin", stream(big));
    const chunks: Uint8Array[] = [];
    for await (const c of await sandbox.files.readStream("streamed.bin")) chunks.push(c);
    assert.equal(sha(Buffer.concat(chunks)), sha(big));
  });

  await check("files: mode, append, copy, move, delete", async () => {
    await sandbox.files.write("run.sh", "#!/bin/sh\necho ran\n", { mode: "0755" });
    assert.equal((await sandbox.commands.run("./run.sh", [])).stdout, "ran\n");
    await sandbox.files.write("log.txt", "a\n");
    await sandbox.files.write("log.txt", "b\n", { append: true });
    assert.equal(text(await sandbox.files.read("log.txt")), "a\nb\n");
    await sandbox.files.copy("log.txt", "copy.txt");
    await sandbox.files.move("copy.txt", "moved.txt");
    assert.equal(await sandbox.files.exists("copy.txt"), false);
    assert.equal(text(await sandbox.files.read("moved.txt")), "a\nb\n");
    await sandbox.files.delete("sub", { recursive: true });
    assert.equal(await sandbox.files.exists("sub"), false);
  });

  await check("files: extract a gzipped tar", async () => {
    await sandbox.files.mkdir("x", { parents: true });
    await sandbox.files.extract("x", stream(gzipSync(tar("hello.txt", Buffer.from("from tar\n")))));
    assert.equal(text(await sandbox.files.read("x/hello.txt")), "from tar\n");
  });

  await check("files: paths outside the root are refused", async () => {
    await sandbox.commands.run("ln", ["-s", "/etc", "escape"]);
    await assert.rejects(sandbox.files.read("escape/passwd"));
  });

  await check("start: stdin, streamed stdout, exit", async () => {
    const p = await sandbox.commands.start("sh", ["-c", "read line; echo got:$line; cat"]);
    await p.write("first\n");
    await p.write("second\n");
    await p.closeStdin();
    let out = "";
    for await (const e of p.events) if (e.type === "stdout") out += text(e.data);
    assert.equal(out, "got:first\nsecond\n");
    assert.equal((await p.wait()).exitCode, 0);
  });

  await check("start: pty, resize, kill", async () => {
    const p = await sandbox.commands.start("sh", ["-c", "stty size; sleep 1; stty size; sleep 60"], {
      pty: { cols: 80, rows: 24 },
    });
    let out = "";
    const done = (async () => {
      for await (const e of p.events) if (e.type === "stdout") out += text(e.data);
    })();
    await new Promise((r) => setTimeout(r, 300));
    await p.resize({ cols: 120, rows: 40 });
    await new Promise((r) => setTimeout(r, 1500));
    await p.kill();
    await done;
    assert.match(out, /24 80/);
    assert.match(out, /40 120/);
    // The SDK documents -1 for a signal, but sandboxd reports 137 here, and
    // axed matches it.
    assert.equal((await p.wait()).exitCode, 137);
  });

  await check("watch: events for a write", async () => {
    const ac = new AbortController();
    const it = sandbox.watcher.watch(".", { signal: ac.signal });
    // sandboxd also reports its upload's temporary file.
    const seen = (async (): Promise<FileEvent> => {
      for await (const ev of it) if (ev.path === "watched.txt") return ev;
      throw new Error("watch ended without an event for watched.txt");
    })();
    await new Promise((r) => setTimeout(r, 500));
    await sandbox.files.write("watched.txt", "x");
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<never>((_, rej) => {
      timer = setTimeout(() => rej(new Error("no event")), 10000);
    });
    let ev: FileEvent;
    try {
      ev = await Promise.race([seen, timeout]);
    } finally {
      clearTimeout(timer);
      ac.abort();
    }
    assert.ok(["create", "write"].includes(ev.type), ev.type);
  });

  await check("orphans are reaped", async () => {
    await sandbox.commands.run("sh", ["-c", "for i in 1 2 3 4 5; do (sleep 0.1 &) ; done"]);
    await new Promise((r) => setTimeout(r, 1500));
    const ps = await sandbox.commands.run("sh", ["-c", "grep -l '^State:.*Z' /proc/[0-9]*/status | wc -l"]);
    assert.equal(ps.stdout.trim(), "0", "zombie processes remain");
  });
} finally {
  await sandbox.close();
}
console.log(`${results.length} passed`);
