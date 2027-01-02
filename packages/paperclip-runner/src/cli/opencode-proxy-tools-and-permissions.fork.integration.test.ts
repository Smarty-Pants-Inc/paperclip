import { execFileSync, spawn } from "node:child_process";
import { closeSync, openSync } from "node:fs";
import { chmod, copyFile, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";

import { afterAll, beforeAll, describe, expect, it } from "vitest";

import { PAPERCLIP_SEMANTIC_ACTION_CATALOG } from "../catalog/semantic-action-catalog.js";
import { PRP_COMPLETION_RESULT_BRIDGE_INPUT_SCHEMA } from "../contracts/completion-result.js";
import { codexSemanticToolSpecs } from "../drivers/codex/codex-driver-values.js";
import { startRunnerToolBridge } from "../drivers/runner-tool-bridge.js";
import { CAPABILITY_SEMANTIC_TOOL_CATALOG } from "../semantic-tools/catalog.js";

// The proxy as the Runner launches it: its production bundle in a process of its own, with our real tool server behind it.
// Only the OpenCode program is a stand-in. What it's told stands in the settings file that the proxy writes for it.
type Settings = { permission: Record<string, unknown>; mcp: { paperclip: { url: string; headers: Record<string, string> } } };
type Frame = { id?: number; error?: { message?: string } };
type ListedTool = { name: string; inputSchema: Record<string, unknown> };

const MODEL = "openrouter/deepseek/deepseek-v4-flash-0731";
let root: string;
let program: string;
let proxy: string;
let launches = 0;

beforeAll(async () => {
  root = await mkdtemp(join(tmpdir(), "opencode-proxy-told-"));
  program = join(root, "opencode");
  const fixture = resolve("test/fixtures/fake-opencode-server.mjs");
  execFileSync("cc", ["-x", "c", "-o", program, "-"], { input: `#include <unistd.h>\n#include <stdlib.h>\nint main(int argc, char **argv) { char **args = calloc(argc + 2, sizeof(char *)); args[0] = ${JSON.stringify(process.execPath)}; args[1] = ${JSON.stringify(fixture)}; for (int i = 1; i < argc; i++) args[i + 1] = argv[i]; execv(args[0], args); return 127; }` });
  if (process.platform === "darwin") execFileSync("codesign", ["--force", "--sign", "-", program]);
  proxy = join(root, "proxy.cjs");
  await writeFile(proxy, execFileSync(process.execPath, ["--input-type=module", "-e", `import { bundleVerifiedProviderEntrypoints } from "./scripts/build-verified-provider-entrypoints.mjs"; const entries = await bundleVerifiedProviderEntrypoints({ write: false }); process.stdout.write(entries.find(({ entrypoint }) => entrypoint.name === "opencode-app-server-proxy").verifiedResult.outputFiles[0].contents);`], { maxBuffer: 16 * 1024 * 1024 }));
}, 60_000);
afterAll(() => rm(root, { recursive: true, force: true }));

/** Starts a conversation and hands over what OpenCode was told, or what the proxy answered instead. */
async function conversation<T>(mode: string | undefined, dynamicTools: unknown[], look: (settings: Settings | null, error: string | undefined) => Promise<T> | T): Promise<T> {
  const home = join(root, String(++launches)), runtime = join(home, "runtime");
  const launch = join(home, `.paperclip-verified-executable-${"0".repeat(31)}${launches}`);
  await mkdir(launch, { recursive: true, mode: 0o700 });
  await copyFile(program, join(launch, "launch"));
  await chmod(join(launch, "launch"), 0o500);
  const fd = process.platform === "linux" ? openSync(join(launch, "launch"), "r") : undefined;
  const child = spawn(process.execPath, [proxy, "--paperclip-trusted-opencode-executable", fd === undefined ? join(launch, "launch") : "/proc/self/fd/3"], {
    env: { PATH: process.env.PATH, HOME: home, TMPDIR: process.env.TMPDIR, PAPERCLIP_OPENCODE_RUNTIME_DIR: runtime, OPENROUTER_API_KEY: "fixture-key",
      PAPERCLIP_RUN_ID: "told-run", PAPERCLIP_NORMALIZED_SESSION_ID: "told-session", ...(mode === undefined ? {} : { PAPERCLIP_OPENCODE_PERMISSION_MODE: mode }) },
    stdio: fd === undefined ? ["pipe", "pipe", "ignore"] : ["pipe", "pipe", "ignore", fd], detached: true, cwd: home });
  if (fd !== undefined) closeSync(fd);
  const exit = new Promise<void>(done => child.once("exit", () => done()));
  const frames: Frame[] = [];
  createInterface({ input: child.stdout! }).on("line", line => { frames.push(JSON.parse(line) as Frame); });
  const ask = async (id: number, method: string, params: object) => {
    child.stdin!.write(`${JSON.stringify({ id, method, params })}\n`);
    await expect.poll(() => frames.find(frame => frame.id === id), { timeout: 15_000 }).toBeDefined();
    return frames.find(frame => frame.id === id)!;
  };
  try {
    await ask(1, "initialize", {});
    const { error } = await ask(2, "thread/start", { cwd: home, model: MODEL, dynamicTools });
    const file = (await readdir(runtime, { recursive: true }).catch(() => [])).find(path => path.endsWith("opencode/opencode.json"));
    return await look(file ? JSON.parse(await readFile(join(runtime, file), "utf8")) as Settings : null, error && (error.message ?? JSON.stringify(error)));
  } finally {
    child.stdin!.end();
    const timer = setTimeout(() => { try { process.kill(-child.pid!, "SIGKILL"); } catch { /* It has ended by itself. */ } }, 5_000);
    await exit;
    clearTimeout(timer);
  }
}

describe.skipIf(process.platform === "win32")("what OpenCode is told", () => {
  it.each([["allow", "allow"], ["ask", "ask"], ["deny", "deny"], [undefined, "allow"], ["  ", "allow"]])("is the set permission: %s", async (mode, told) => {
    await conversation(mode, [], (settings, error) => {
      expect(error).toBeUndefined();
      expect(settings!.permission["*"]).toBe(told);
    });
  }, 30_000);

  it("is nothing at all when the permission is a word we don't know", async () => {
    await conversation("approve-all", [], (settings, error) => {
      expect(error).toContain("PAPERCLIP_OPENCODE_PERMISSION_MODE is invalid");
      expect(settings).toBeNull();
    });
  }, 30_000);
});

// Some model hosts hand a tool over without its arguments when its schema isn't a plain object with named properties at
// the top, for example when a condition stands there. The model then calls it empty, and its work is lost.
describe.skipIf(process.platform === "win32")("the tools a model is offered", () => {
  const plain = (tools: ListedTool[]) => tools.flatMap(({ name, inputSchema }) => {
    const beside = Object.keys(inputSchema).filter(key => /^(?:oneOf|anyOf|allOf|not|if|then|else|dependentRequired|dependentSchemas|\$ref|\$dynamicRef)$/.test(key));
    const named = typeof inputSchema.properties === "object" && inputSchema.properties !== null && !Array.isArray(inputSchema.properties);
    return inputSchema.type === "object" && named && beside.length === 0 ? [] : [`${name}: ${inputSchema.type}, ${beside.join(", ")}`];
  });
  async function list(url: string, headers: Record<string, string>) {
    const response = await fetch(url, { method: "POST", headers: { ...headers, "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }) });
    expect(response.status).toBe(200);
    return (await response.json() as { result: { tools: ListedTool[] } }).result.tools;
  }
  // Codex gets this list as it is.
  const codex = codexSemanticToolSpecs() as unknown as ListedTool[];
  // The Runner puts this one in its place for the providers that it reaches through a bridge.
  const bridged = { name: "paperclip_finish", inputSchema: PRP_COMPLETION_RESULT_BRIDGE_INPUT_SCHEMA };
  const actions = PAPERCLIP_SEMANTIC_ACTION_CATALOG.map(tool => ({ name: tool.operationId, description: "An action.", inputSchema: tool.inputSchema }));
  const capabilities = CAPABILITY_SEMANTIC_TOOL_CATALOG.map(tool => ({ name: tool.operationId, description: "A tool.", inputSchema: tool.inputSchema }));
  const all = [...new Map([...actions, ...capabilities, ...codex].map(tool => [tool.name, tool])).values()];

  it("all take named arguments, in every list that a provider reads", async () => {
    expect(plain([...codex, bridged, ...actions, ...capabilities] as ListedTool[])).toEqual([]);
    await conversation(undefined, all, async (settings, error) => {
      expect(error).toBeUndefined();
      const { url, headers } = settings!.mcp.paperclip;
      const offered = await list(url, headers);
      expect(offered.map(tool => tool.name)).toEqual(expect.arrayContaining(all.map(tool => tool.name)));
      expect(plain(offered)).toEqual([]);
    });
    for (const compactToolSchemas of [false, true]) {
      const bridge = await startRunnerToolBridge({ compactToolSchemas, async handler() { throw new Error("Listing calls no tool"); } });
      try {
        const offered = await list(bridge.url, { Authorization: `Bearer ${bridge.secret}` });
        expect(offered.map(tool => tool.name)).toEqual(expect.arrayContaining(["paperclip_finish", "paperclip_block"]));
        expect(plain(offered)).toEqual([]);
      } finally { await bridge.close(); }
    }
  }, 30_000);
});
