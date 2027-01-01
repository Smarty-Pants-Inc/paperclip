// Fork-only guards (Smarty-Pants-Inc/paperclip). Upstream's sandbox-callback-bridge.test.ts stays byte for byte.
//
// Guards: a request on the file bridge costs two commands in the sandbox, the poll that brings it and the one that writes
// its response and removes it; one that changes something costs a third, the read right before it is sent. Each command is
// a call to the sandbox provider, which limits how often one address may call.
//
// The whole file bridge runs: the real factory, worker, gateway process, shell commands and queue files, with a real HTTP
// server as the API. Only the provider is missing: the runner starts each command on this machine.
import { execFile, spawn } from "node:child_process";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { Agent, createServer, request as httpRequest } from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { afterEach, describe, expect, it, vi } from "vitest";

import { startAdapterExecutionTargetPaperclipBridge } from "./execution-target.js";
import type { RunProcessResult } from "./server-utils.js";

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  vi.unstubAllEnvs();
});

/** Other test files use this machine as their sandbox at the same time. The bridge's program has a name of its own here, so their orders don't reach it. */
const ownName = (arg: string) => arg.replaceAll("paperclip-bridge-server", `paperclip-bridge-server-${process.pid}`);
function run(command: string, args: string[], input: { cwd?: string; env?: Record<string, string>; stdin?: string; timeoutMs?: number }) {
  return new Promise<RunProcessResult>((resolve) => {
    const child = execFile(command, args.map(ownName), { cwd: input.cwd, timeout: input.timeoutMs, maxBuffer: 64 * 1024 * 1024, env: { ...process.env, ...input.env } },
      (error, stdout, stderr) => resolve({ exitCode: error ? (typeof error.code === "number" ? error.code : null) : 0,
        signal: null, timedOut: error?.killed === true, stdout, stderr, pid: null, startedAt: "" }));
    child.stdin!.on("error", () => undefined);
    child.stdin!.end(input.stdin ?? "");
  });
}

async function until(done: () => boolean, limitMs = 15_000) {
  const from = performance.now();
  while (!done() && performance.now() - from < limitMs) await sleep(10);
  return done();
}

/** What one command in the sandbox was for. An empty poll is the wait for the next request, not part of one. */
function purpose(script: string, stdout: string) {
  if (script.includes("paperclip-write.lock")) return "write";
  if (script.includes("basename")) return stdout.trim() ? "poll" : "empty poll";
  if (script.startsWith("wc -c")) return "size";
  if (script.startsWith("head -c") || script.startsWith("base64 <")) return "read";
  if (script.startsWith("rm -rf")) return "remove";
  return "other";
}

async function startBridge(options: { answer?: (body: string) => Promise<{ status?: number; headers?: Record<string, string>; body?: string } | void>; afterPoll?: (requests: string) => Promise<void> } = {}) {
  vi.stubEnv("PAPERCLIP_SANDBOX_BRIDGE_POLL_INTERVAL_MS", undefined);
  vi.stubEnv("PAPERCLIP_SANDBOX_BRIDGE_IDLE_MAX_MS", undefined);
  const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-commands-"));
  cleanups.push(() => rm(root, { recursive: true, force: true }));
  const bodies: string[] = [], asked: string[] = [];
  const api = createServer(async (request, response) => {
    const chunks: Buffer[] = [];
    for await (const chunk of request) chunks.push(chunk as Buffer);
    const body = Buffer.concat(chunks).toString("utf8");
    bodies.push(body);
    asked.push(`${request.method} ${request.url}`);
    const answer = await options.answer?.(body) || {};
    response.writeHead(answer.status ?? 200, { "content-type": "application/json", ...answer.headers });
    response.end(answer.body ?? JSON.stringify({ got: body.length, last: body.slice(-20) }));
  });
  await new Promise<void>((resolve) => api.listen(0, "127.0.0.1", resolve));
  cleanups.push(async () => { api.closeAllConnections(); await new Promise((resolve) => api.close(resolve)); });

  const commands: string[] = [], pollsWithText: boolean[] = [];
  const bridge = (await startAdapterExecutionTargetPaperclipBridge({
    runId: "run-commands", adapterKey: "codex", runtimeRootDir: null, hostApiToken: "token",
    hostApiUrl: `http://127.0.0.1:${(api.address() as AddressInfo).port}`, enableSandboxDuplexBridge: false, timeoutSec: 30,
    target: { kind: "remote", transport: "sandbox", remoteCwd: root, timeoutMs: 30_000, streamRunLogs: false,
      runner: { execute: async (input) => {
        const result = await run(input.command, input.args ?? [], input);
        commands.push(purpose(input.args?.at(-1) ?? "", result.stdout));
        if (commands.at(-1) === "poll") pollsWithText.push(/^\t/m.test(result.stdout));
        if (commands.at(-1) === "poll") await options.afterPoll?.(path.join(bridge.env.PAPERCLIP_BRIDGE_QUEUE_DIR!, "requests"));
        return result;
      } } },
  }))!;
  cleanups.push(() => bridge.stop());
  const requests = path.join(bridge.env.PAPERCLIP_BRIDGE_QUEUE_DIR!, "requests");
  const post = async (text: string, signal?: AbortSignal) => {
    const response = await fetch(`${bridge.env.PAPERCLIP_API_URL}/api/issues/one/comments`, { method: "POST", signal,
      headers: { authorization: `Bearer ${bridge.env.PAPERCLIP_API_KEY}`, "content-type": "application/json" }, body: JSON.stringify({ text }) });
    return { status: response.status, body: await response.json() as { got: number; last: string } };
  };
  const get = async (word: string) => {
    const response = await fetch(`${bridge.env.PAPERCLIP_API_URL}/api/issues/${word}`, { headers: { authorization: `Bearer ${bridge.env.PAPERCLIP_API_KEY}` } });
    return response.status;
  };
  /** A command's question for a GitHub sign-in, with the run it names. */
  const signIn = async (repository: string, run?: string) => {
    const response = await fetch(`${bridge.env.PAPERCLIP_API_URL}/runtime-tools/github/credentials`, { method: "POST", headers: {
      authorization: `Bearer ${bridge.env.PAPERCLIP_API_KEY}`, "content-type": "application/json", ...(run ? { "x-paperclip-github-run": run } : {}) }, body: JSON.stringify({ repository }) });
    return { status: response.status, type: response.headers.get("content-type"), body: await response.text() };
  };
  const spent = () => commands.filter((command) => command !== "empty poll" && command !== "other");
  return { post, get, signIn, forget: () => bridge.forgetKept!(), env: bridge.env, asked, bodies, commands, pollsWithText, spent, requests, queued: () => readdirSync(requests).filter((name) => name.endsWith(".json")) };
}

/** An HTTP/2 bridge in the same sandbox. Its channel is the output and input of a real process, which finds its programs in `programs` first. */
async function startHttp2Bridge(programs = "") {
  const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-http2-"));
  cleanups.push(() => rm(root, { recursive: true, force: true }));
  let said = "";
  const bridge = (await startAdapterExecutionTargetPaperclipBridge({
    runId: "run-http2", adapterKey: "codex", runtimeRootDir: null, hostApiToken: "token", hostApiUrl: "http://127.0.0.1:9", enableSandboxDuplexBridge: true, timeoutSec: 30,
    target: { kind: "remote", transport: "sandbox", remoteCwd: root, timeoutMs: 30_000, streamRunLogs: false, effectiveCapabilities: { duplexCommandStream: true } as never,
      runner: { execute: (input) => run(input.command, input.args ?? [], input), openDuplexChannel: async ({ command }) => {
        const [program, ...args] = command.map(ownName);
        const child = spawn(program!, args, { cwd: root, env: { ...process.env, PATH: `${programs}:${process.env.PATH}` } });
        child.stdin.on("error", () => undefined);
        const ended = new Promise<{ exitCode: number | null }>((resolve) => child.once("close", (exitCode) => resolve({ exitCode })));
        return { write: (data) => { child.stdin.write(data); }, stop: () => { child.kill(); }, close: async () => { child.kill(); await ended; },
          onExit: (listener) => { void ended.then(listener); },
          // A terminal shows errors in the same place.
          onData: (listener) => { for (const output of [child.stdout, child.stderr]) output.on("data", (chunk: Buffer) => { said += chunk; listener(chunk); }); } };
      } } },
  }))!;
  cleanups.push(() => bridge.stop());
  return { mode: bridge.env.PAPERCLIP_API_BRIDGE_MODE, said };
}

describe("what a request on the file bridge costs in commands", () => {
  it("one after the other: a read costs a poll and a write, and the queue is empty after each", async () => {
    const bridge = await startBridge();
    for (const word of ["one", "two", "three"]) expect(await bridge.get(word)).toBe(200);
    expect(await until(() => bridge.queued().length === 0)).toBe(true);
    expect(bridge.asked).toEqual(["one", "two", "three"].map((word) => `GET /api/issues/${word}`));
    expect(bridge.spent()).toEqual(["poll", "write", "poll", "write", "poll", "write"]);
  }, 60_000);

  it("a request that writes is not sent when its file is gone right after the poll that brought it", async () => {
    const { readFile } = await import("node:fs/promises");
    // The gateway removes the file of a caller it has told to try again; the test does it in its place, at the worst moment.
    const bridge = await startBridge({ afterPoll: async (requests) => {
      for (const name of readdirSync(requests)) {
        const file = path.join(requests, name);
        if (name.endsWith(".json") && (await readFile(file, "utf8")).includes("told to try again")) await rm(file);
      }
    } });
    const gone = new AbortController();
    const first = bridge.post("told to try again", gone.signal).catch(() => "gone");
    expect(await until(() => bridge.commands.includes("read"))).toBe(true);
    expect((await bridge.post("the next one")).status).toBe(200);
    gone.abort();
    expect(await first).toBe("gone");
    expect(bridge.bodies.map((body) => (JSON.parse(body) as { text: string }).text)).toEqual(["the next one"]);
  }, 60_000);

  it("one after the other: a write is read once more, by one command, and the queue is empty after each", async () => {
    const bridge = await startBridge();
    const words = ["first", "zwölf Äpfel 🍏", "third\nwith a line and a tab\t."];
    for (const text of words) expect((await bridge.post(text)).status).toBe(200);
    expect(await until(() => bridge.queued().length === 0)).toBe(true);
    expect(bridge.bodies.map((body) => (JSON.parse(body) as { text: string }).text)).toEqual(words);
    expect(bridge.spent()).toEqual(words.flatMap(() => ["poll", "read", "write"]));
  }, 60_000);

  it("with the shared body budget full a poll copies no request: it brings names, and the request is refused unread, as before", async () => {
    const { createBridgeBodyReservation, getBridgeBodyReservedBytesForTest, HTTP2_BRIDGE_MAX_PROCESS_BODY_BYTES } = await import("./http2-bridge-server.js");
    const bridge = await startBridge();
    expect((await bridge.post("before")).status).toBe(200);
    expect(await until(() => bridge.queued().length === 0)).toBe(true);
    const others = createBridgeBodyReservation();
    cleanups.push(async () => others.release());
    const next = async () => { const polls = bridge.commands.length; return until(() => bridge.commands.length > polls + 2); };
    // The poll that is under way may still hold its share: what it gives back is taken too, before the next one begins.
    const taking = setInterval(() => others.reserve(HTTP2_BRIDGE_MAX_PROCESS_BODY_BYTES - getBridgeBodyReservedBytesForTest()), 1);
    try { expect(await next()).toBe(true); } finally { clearInterval(taking); }
    expect((await bridge.post("while it is full")).status).toBe(503);
    expect(await until(() => bridge.queued().length === 0)).toBe(true);
    others.release();
    expect(await next()).toBe(true);
    expect(await bridge.get("after")).toBe(200);
    expect(bridge.asked).toEqual(["POST /api/issues/one/comments", "GET /api/issues/after"]);
    expect(bridge.pollsWithText).toEqual([true, false, true]);
    expect(bridge.spent()).toEqual(["poll", "read", "write", "poll", "size", "write", "poll", "write"]);
    // Nothing stays held once the bridge has stopped.
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
    expect(await until(() => getBridgeBodyReservedBytesForTest() === 0)).toBe(true);
  }, 60_000);

  it("a large request is still read by itself, and arrives whole", async () => {
    const bridge = await startBridge();
    const text = "x".repeat(200_000) + "the end";
    expect(await bridge.post(text)).toEqual({ status: 200, body: { got: JSON.stringify({ text }).length, last: JSON.stringify({ text }).slice(-20) } });
    expect(bridge.bodies).toEqual([JSON.stringify({ text })]);
    expect(bridge.spent()).toEqual(["poll", "size", "read", "write"]);
  }, 60_000);

  it("twenty at once: each reaches the API once and gets its own answer", async () => {
    const bridge = await startBridge();
    const words = Array.from({ length: 20 }, (_, index) => `request number ${index} `.padEnd(30 + index, "."));
    const answers = await Promise.all(words.map((text) => bridge.post(text)));
    answers.forEach(({ status, body }, index) => expect([status, body.got]).toEqual([200, JSON.stringify({ text: words[index] }).length]));
    expect(bridge.bodies.map((body) => (JSON.parse(body) as { text: string }).text).sort()).toEqual([...words].sort());
    expect(await until(() => bridge.queued().length === 0)).toBe(true);
    // Never more than before: at most the four commands of a request that waited its turn, beside the polls.
    expect(bridge.spent().filter((command) => command !== "poll").length).toBeLessThanOrEqual(20 * 4);
  }, 60_000);

  it("a caller that gave up while others were served is not served from the poll's copy", async () => {
    let slow!: () => void;
    const released = new Promise<void>((resolve) => { slow = resolve; });
    const bridge = await startBridge({ answer: async (body) => { if (body.includes("slow")) await released; } });
    const first = bridge.post("slow one");
    // Both wait in the queue while the first is served. The gateway removes the request of a caller whose time ran out; the
    // test removes the file in its place, since that time is 30 s.
    expect(await until(() => bridge.bodies.length === 1)).toBe(true);
    const gone = new AbortController();
    const second = bridge.post("gave up", gone.signal).catch(() => "gave up");
    expect(await until(() => bridge.queued().length === 2)).toBe(true);
    const third = bridge.post("still there");
    expect(await until(() => bridge.queued().length === 3)).toBe(true);
    const { readFile } = await import("node:fs/promises");
    for (const name of bridge.queued()) {
      const file = path.join(bridge.requests, name);
      if ((await readFile(file, "utf8")).includes("gave up")) await rm(file);
    }
    gone.abort();
    slow();
    expect((await first).status).toBe(200);
    expect((await third).status).toBe(200);
    expect(await second).toBe("gave up");
    expect(bridge.bodies.filter((body) => body.includes("gave up"))).toEqual([]);
  }, 60_000);

  it.each(["sh", "bash"])("the poll's own script gives the same names and text under %s", async (shell) => {
    if (!existsSync(`/bin/${shell}`)) return;
    const { createCommandManagedSandboxCallbackBridgeQueueClient } = await import("./sandbox-callback-bridge.js");
    const { mkdir, writeFile } = await import("node:fs/promises");
    const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-poll-"));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const client = createCommandManagedSandboxCallbackBridgeQueueClient({ remoteCwd: root, shellCommand: shell as "sh" | "bash",
      runner: { execute: (input) => run(input.command, input.args ?? [], input) } });
    const queue = path.join(root, "a queue's requests");
    expect(await client.listJsonFilesWithText!(queue), "no folder yet").toEqual([]);
    await mkdir(path.join(queue, "folder.json"), { recursive: true });
    expect(await client.listJsonFilesWithText!(queue), "a folder is no request").toEqual([]);
    await writeFile(path.join(queue, "b.json"), "{\"text\":\"ä\\n\"}\n");
    await writeFile(path.join(queue, "a.json"), "x".repeat(8 * 1024));
    await writeFile(path.join(queue, "c.json"), "x".repeat(8 * 1024 + 1));
    await writeFile(path.join(queue, "d.json"), "");
    await writeFile(path.join(queue, "e.json.tmp"), "half");
    const listed = await client.listJsonFilesWithText!(queue);
    expect(listed).toEqual([{ name: "a.json", text: "x".repeat(8 * 1024) }, { name: "b.json", text: "{\"text\":\"ä\\n\"}\n" }, { name: "c.json" }, { name: "d.json" }]);
    expect(listed.map(({ name }) => name)).toEqual(await client.listJsonFiles(queue));
  });

  it.each(["sh", "bash"])("a %s that traces its commands doesn't print a request on stderr", async (shell) => {
    if (!existsSync(`/bin/${shell}`)) return;
    const { createCommandManagedSandboxCallbackBridgeQueueClient } = await import("./sandbox-callback-bridge.js");
    const { mkdir, writeFile } = await import("node:fs/promises");
    const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-trace-"));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const queue = path.join(root, "requests"), text = "{\"body\":\"a person's words\"}";
    await mkdir(queue);
    await writeFile(path.join(queue, "a.json"), text);
    let stderr = "";
    const client = createCommandManagedSandboxCallbackBridgeQueueClient({ remoteCwd: root, shellCommand: shell as "sh" | "bash",
      runner: { execute: async (input) => { const result = await run(input.command, ["-x", ...(input.args ?? [])], input); stderr += result.stderr; return result; } } });
    expect(await client.listJsonFilesWithText!(queue)).toEqual([{ name: "a.json", text }]);
    expect(stderr).toContain("set +x");
    expect(stderr).not.toContain(Buffer.from(text).toString("base64").slice(0, 12));
  });

  // A full one is as long as a poll takes at most: what is read of it must still tell that it grew.
  it.each([["small", "{\"text\":\"small\"}"], ["full", "x".repeat(8 * 1024)]])("a %s request that grows between its measuring and its reading is not read beyond a poll's room, and is served as a large one", async (_size, text) => {
    const { createCommandManagedSandboxCallbackBridgeQueueClient } = await import("./sandbox-callback-bridge.js");
    const { mkdir, writeFile } = await import("node:fs/promises");
    const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-growing-"));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const queue = path.join(root, "requests"), bin = path.join(root, "bin");
    await mkdir(queue); await mkdir(bin);
    await writeFile(path.join(queue, "one.json"), text);
    // The sandbox's own wc, after which the file has a megabyte more.
    await writeFile(path.join(bin, "wc"), "#!/bin/sh\nfile=$(readlink /proc/self/fd/0)\n/usr/bin/wc \"$@\"\nhead -c 1000000 /dev/zero | tr '\\0' x >> \"$file\"\n", { mode: 0o755 });
    let printed = 0;
    const client = createCommandManagedSandboxCallbackBridgeQueueClient({ remoteCwd: root, shellCommand: "sh",
      runner: { execute: async (input) => { const result = await run(input.command, input.args ?? [], { ...input, env: { PATH: `${bin}:${process.env.PATH}` } }); printed += result.stdout.length; return result; } } });
    expect(await client.listJsonFilesWithText!(queue)).toEqual([{ name: "one.json" }]);
    expect(printed).toBeLessThan(8 * 1024 * 4 / 3 + 100);
  });

  // Given up on by the worker's own time limit, and then also by the command's; the runner's answer comes later than both.
  it.each([["the worker", 30_000], ["the worker and then by its command's own limit", 600]])("a poll that is given up on by %s keeps its share of the budget until its command has ended, and the polls until then bring names alone", async (_by, timeoutMs) => {
    const { createCommandManagedSandboxCallbackBridgeQueueClient, startSandboxCallbackBridgeWorker } = await import("./sandbox-callback-bridge.js");
    const { getBridgeBodyReservedBytesForTest } = await import("./http2-bridge-server.js");
    const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-given-up-"));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const share = 6 * 4 * (8 * 1024 + 1), held = getBridgeBodyReservedBytesForTest();
    let begun = 0, ended = 0, names = 0, late = 0;
    const decoded: number[] = [];
    const real = createCommandManagedSandboxCallbackBridgeQueueClient({ remoteCwd: root, shellCommand: "sh", timeoutMs,
      runner: { execute: async (input) => {
        const args = [...(input.args ?? [])], copies = args.at(-1)!.includes("taken=0");
        if (copies) { begun += 1; args.push(`${args.pop()}\nexec sleep 3`); } else if (args.at(-1)!.includes("basename")) names += 1;
        const result = await run(input.command, args, copies ? { ...input, timeoutMs: undefined } : input);
        if (copies) { ended += 1; late = Math.max(late, getBridgeBodyReservedBytesForTest() - held); }
        return result;
      } } });
    const client = { ...real, listJsonFilesWithText: async (queue: string, end?: () => void) => {
      const files = await real.listJsonFilesWithText!(queue, end);
      decoded.push(getBridgeBodyReservedBytesForTest() - held);
      return files;
    } };
    const worker = await startSandboxCallbackBridgeWorker({ client, queueDir: path.join(root, "queue"), iterationTimeoutMs: 300, watchdogTimeoutMs: 60_000,
      authorizeRequest: () => null, handleRequest: async () => ({ status: 200 }) });
    cleanups.push(() => worker.stop({ drainTimeoutMs: 100 })); // Also when a check below fails.
    expect(await until(() => begun === 1)).toBe(true);
    await sleep(1_500);
    expect([begun, ended, getBridgeBodyReservedBytesForTest() - held]).toEqual([1, 0, share]);
    expect(names).toBeGreaterThan(1);
    // Its answer arrives with the share still held; after it the next poll copies again.
    expect(await until(() => begun === 2)).toBe(true);
    expect([ended, late]).toEqual([1, share]);
    // A late answer that is still decoded, for nobody, has its share for that as well.
    expect(decoded).toEqual(timeoutMs === 600 ? [] : [share]);
    await worker.stop({ drainTimeoutMs: 100 });
    expect(await until(() => ended === begun && getBridgeBodyReservedBytesForTest() === held)).toBe(true);
  }, 60_000);

  it("a poll's share is held while its text is decoded, and what the worker keeps of it is reserved from then on", async () => {
    const { createCommandManagedSandboxCallbackBridgeQueueClient, startSandboxCallbackBridgeWorker } = await import("./sandbox-callback-bridge.js");
    const { getBridgeBodyReservedBytesForTest } = await import("./http2-bridge-server.js");
    const { mkdir, writeFile } = await import("node:fs/promises");
    const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-share-"));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const queue = path.join(root, "queue"), share = 6 * 4 * (8 * 1024 + 1), held = getBridgeBodyReservedBytesForTest();
    const request = JSON.stringify({ id: "one", method: "GET", path: "/api/issues/one", query: "", headers: {}, body: "", createdAt: new Date().toISOString() });
    const real = createCommandManagedSandboxCallbackBridgeQueueClient({ remoteCwd: root, shellCommand: "sh",
      runner: { execute: (input) => run(input.command, input.args ?? [], input) } });
    const decoded: number[] = [], serving: number[] = [];
    const client = { ...real, listJsonFilesWithText: async (folder: string, end?: () => void) => {
      const files = await real.listJsonFilesWithText!(folder, end);
      if (files.some(({ text }) => text)) decoded.push(getBridgeBodyReservedBytesForTest() - held);
      return files;
    } };
    await mkdir(path.join(queue, "requests"), { recursive: true });
    await writeFile(path.join(queue, "requests", "one.json"), request);
    const worker = await startSandboxCallbackBridgeWorker({ client, queueDir: queue, authorizeRequest: () => null,
      handleRequest: async () => { serving.push(getBridgeBodyReservedBytesForTest() - held); return { status: 200 }; } });
    cleanups.push(() => worker.stop({ drainTimeoutMs: 100 }));
    expect(await until(() => serving.length === 1)).toBe(true);
    expect(decoded).toEqual([share]);
    expect(serving[0]).toBeGreaterThanOrEqual(6 * request.length);
    expect(serving[0]).toBeLessThan(share);
    await worker.stop({ drainTimeoutMs: 1_000 });
    expect(await until(() => getBridgeBodyReservedBytesForTest() === held)).toBe(true);
  }, 60_000);

  // The sandbox refuses the write, and says why in its own words; or the call to the provider fails, with a code.
  class ProviderCallError extends Error { constructor(message: string, readonly code: string) { super(message); } }
  it.each([
    ["the command in the sandbox", "Error", (text: string) => ({ exitCode: 1, signal: null, timedOut: false, stdout: "", stderr: text, pid: null, startedAt: "" })],
    ["the provider's call", "ProviderCallError call_refused", (text: string) => { throw new ProviderCallError(text, "call_refused"); }],
  ])("a refusal after a pause that could not be written is logged without a word of the failure: %s", async (_what, kind, fail) => {
    const { createCommandManagedSandboxCallbackBridgeQueueClient, startSandboxCallbackBridgeWorker } = await import("./sandbox-callback-bridge.js");
    const { writeFile } = await import("node:fs/promises");
    const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-refusal-"));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    const queue = path.join(root, "queue"), served: string[] = [], logged: string[] = [];
    const warn = vi.spyOn(console, "warn").mockImplementation((...words) => { logged.push(words.join(" ")); });
    cleanups.push(async () => warn.mockRestore());
    let underWay = 0;
    const client = createCommandManagedSandboxCallbackBridgeQueueClient({ remoteCwd: root, shellCommand: "sh", runner: { execute: async (input) => {
      underWay += 1;
      try {
        if (purpose(input.args?.at(-1) ?? "", "") === "write") return fail("token MARKER-IN-THE-FAILURE is not valid");
        return await run(input.command, input.args ?? [], input);
      } finally { underWay -= 1; }
    } } });
    const worker = await startSandboxCallbackBridgeWorker({ client, queueDir: queue, authorizeRequest: () => null,
      handleRequest: async (request) => { served.push(request.path); return { status: 200 }; } });
    cleanups.push(() => worker.stop({ drain: false, drainTimeoutMs: 100 }));
    worker.pause!();
    expect(await until(() => underWay === 0)).toBe(true);
    // The gateway names each request by a random id. Whatever runs in the sandbox can put a file there too, under any name.
    const id = "0b8f7c1e-6a55-4c53-9c5e-0d3f3a1b2c4d";
    for (const name of [id, "MARKER IN THE NAME"]) await writeFile(path.join(queue, "requests", `${name}.json`),
      JSON.stringify({ id, method: "GET", path: `/api/issues/${name}`, query: "", headers: {}, body: "", createdAt: new Date().toISOString() }));
    await worker.resume!({ refuseQueued: true });
    expect(logged).toHaveLength(2);
    for (const line of logged) expect(line).toContain(kind);
    expect(logged.filter((line) => line.includes(id))).toHaveLength(1);
    expect(logged.join("\n")).not.toContain("MARKER");
    expect(served).toEqual([]);
  }, 60_000);

  // The real script prints the queue, and then its shell ends with an error, or never ends and is stopped at the time limit.
  it.each([["failed with exit code 3", "exit 3"], ["timed out", "exec tail -f /dev/null"]])(
    "a poll that %s after it had printed a request says so without the request", async (words, end) => {
      const { createCommandManagedSandboxCallbackBridgeQueueClient } = await import("./sandbox-callback-bridge.js");
      const { mkdir, writeFile } = await import("node:fs/promises");
      const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-failed-poll-"));
      cleanups.push(() => rm(root, { recursive: true, force: true }));
      const queue = path.join(root, "requests"), text = "{\"body\":\"a person's words\"}", encoded = Buffer.from(text).toString("base64");
      await mkdir(queue);
      await writeFile(path.join(queue, "one.json"), text);
      let printed = "";
      const client = createCommandManagedSandboxCallbackBridgeQueueClient({ remoteCwd: root, shellCommand: "sh",
        runner: { execute: async (input) => {
          const args = [...(input.args ?? [])];
          args.push(`${args.pop()}\n${end}`);
          const result = await run(input.command, args, { ...input, timeoutMs: 1_500 });
          printed += result.stdout;
          return result;
        } } });
      const error = await client.listJsonFilesWithText!(queue).then(() => null, (reason: Error) => reason);
      expect(printed).toContain(encoded);
      expect(error?.message).toContain(words);
      expect(error?.message).not.toContain("one.json");
      expect(error?.message).not.toContain(encoded.slice(0, 12));
    }, 30_000);
});

describe("a GitHub sign-in that the API lets the sandbox keep for a run", () => {
  it("answers the same question of that run, in the sandbox, and nothing else: at most 32 answers of 64 KiB", async () => {
    let given = 0;
    const keeps: Record<string, string> = { "another-run": "run-2 600000", "at-its-end": "run-1 1", "no-time": "run-1", "no-end": "run-1 Infinity",
      "eleven-minutes": "run-1 660000", "nine-hours": `run-1 ${9 * 3_600_000}`, "not-kept": "" };
    const bridge = await startBridge({ answer: async (body) => {
      const { repository } = JSON.parse(body) as { repository: string };
      return { status: repository === "refused" ? 403 : 200,
        headers: { "x-paperclip-github-keep": keeps[repository] ?? "run-1 600000" },
        body: JSON.stringify({ given: ++given, ...(repository === "large" ? { env: "x".repeat(64 * 1024) } : {}) }) };
    } });
    /** How many of these questions, one after the other, the API was asked. */
    const reached = async (repositories: string[], run?: string) => {
      const before = given;
      for (const repository of repositories) await bridge.signIn(repository, run);
      return given - before;
    };
    const first = await bridge.signIn("one", "run-1");
    expect(first).toEqual({ status: 200, type: "application/json", body: JSON.stringify({ given: 1 }) });
    expect(await bridge.signIn("one", "run-1")).toEqual(first);
    expect(await bridge.signIn("two", "run-1")).toMatchObject({ body: JSON.stringify({ given: 2 }) });
    for (const repository of ["another-run", "at-its-end", "no-time", "no-end", "eleven-minutes", "nine-hours", "not-kept", "refused", "large"])
      expect(await reached([repository, repository], "run-1"), repository).toBe(2);
    expect(await reached(["one", "one"]), "a command that names no run").toBe(2);
    expect(await reached(["one", "two"], "run-1"), "and drops nothing").toBe(0);
    expect(await reached(["one"], "run-2"), "another run").toBe(1);
    expect(await reached(["one"], "run-1"), "after another run's question").toBe(1);
    const many = Array.from({ length: 33 }, (_, index) => `repository-${index}`);
    expect(await reached(many, "run-1")).toBe(33);
    expect(await reached(many, "run-1"), "31 fit beside the first").toBe(2);
    expect(await until(() => bridge.queued().length === 0)).toBe(true);
  }, 60_000);

  it("is forgotten at the API's order, also while its answer is under way, and when another bridge starts in the sandbox", async () => {
    let given = 0, release: (() => void) | undefined;
    const keeps = { answer: async (body: string) => {
      given += 1;
      if (body.includes("held")) await new Promise<void>((resolve) => { release = resolve; });
      return { headers: { "x-paperclip-github-keep": "run-1 600000" } };
    } };
    const bridge = await startBridge(keeps);
    const reached = async (repository: string) => { const before = given; await bridge.signIn(repository, "run-1"); return given - before; };
    expect([await reached("one"), await reached("one")]).toEqual([1, 0]);
    await bridge.forget();
    expect([await reached("one"), await reached("one")], "after the order").toEqual([1, 0]);
    const underWay = bridge.signIn("held", "run-1");
    expect(await until(() => release !== undefined)).toBe(true);
    await bridge.forget();
    release!();
    expect((await underWay).status).toBe(200);
    const again = bridge.signIn("held", "run-1"), before = given;
    expect(await until(() => given > before), "asked again").toBe(true);
    release!();
    await again;
    expect(await reached("one")).toBe(1);
    // As when a server died with a run and its next one, or another agent's, begins here: nobody gave an order.
    await startBridge();
    expect(await reached("one"), "after another bridge's start").toBe(1);
  }, 60_000);

  it("is forgotten when an HTTP/2 bridge starts in the sandbox, which says nothing of it on its channel, and starts also when that order fails", async () => {
    let given = 0;
    const bridge = await startBridge({ answer: async () => { given += 1; return { headers: { "x-paperclip-github-keep": "run-1 600000" } }; } });
    const reached = async () => { const before = given; await bridge.signIn("one", "run-1"); return given - before; };
    expect([await reached(), await reached()]).toEqual([1, 0]);
    const programs = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-programs-"));
    cleanups.push(() => rm(programs, { recursive: true, force: true }));
    await writeFile(path.join(programs, "grep"), "#!/bin/sh\necho no such process\necho grep does not work here >&2\nexit 2\n", { mode: 0o755 });
    const http2 = { mode: "http2_v1", said: expect.stringMatching(/^\{"version":2,"type":"ready"/) };
    expect(await startHttp2Bridge(programs)).toEqual(http2);
    expect(await reached(), "nobody told the first bridge").toBe(0);
    expect(await startHttp2Bridge()).toEqual(http2);
    expect(await reached()).toBe(1);
  }, 60_000);

  it("is not given out once more when the order and a question reach a gateway that was held up", async () => {
    let given = 0;
    const bridge = await startBridge({ answer: async () => { given += 1; return { headers: { "x-paperclip-github-keep": "run-1 600000" } }; } });
    // Both wait for the gateway at once, on a connection that it knows already.
    const agent = new Agent({ keepAlive: true, maxSockets: 1 });
    cleanups.push(async () => agent.destroy());
    const ask = (sent: () => void = () => undefined) => new Promise<number>((resolve, reject) => {
      const question = httpRequest(`${bridge.env.PAPERCLIP_API_URL}/runtime-tools/github/credentials`, { method: "POST", agent, headers: {
        authorization: `Bearer ${bridge.env.PAPERCLIP_API_KEY}`, "content-type": "application/json", "x-paperclip-github-run": "run-1" } },
      (response) => { response.resume(); response.once("end", () => resolve(response.statusCode!)); });
      question.once("error", reject).once("finish", sent).end("{}");
    });
    expect([await ask(), await ask(), given]).toEqual([200, 200, 1]);
    const gateway = Number(readFileSync(path.join(bridge.env.PAPERCLIP_BRIDGE_QUEUE_DIR!, "server.pid"), "utf8"));
    process.kill(gateway, "SIGSTOP");
    try {
      await bridge.forget();
      const sent = new Promise<void>((resolve) => { void ask(resolve).catch(() => undefined); });
      await sent;
    } finally { process.kill(gateway, "SIGCONT"); }
    expect(await until(() => given === 2), "asked anew").toBe(true);
  }, 60_000);
});
