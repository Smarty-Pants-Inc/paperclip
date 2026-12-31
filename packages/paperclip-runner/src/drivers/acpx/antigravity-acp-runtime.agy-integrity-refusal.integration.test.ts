import { mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir, userInfo } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it } from "vitest";
import { ACPX_SIDECAR_PROTOCOL_VERSION } from "./sidecar-protocol.js";
import { initializeRequest, SidecarProcess } from "../../test-support/acpx-sidecar-process.js";

// The stand-in agy is a real executable script on the account path. In
// `change` mode its sign-in status check succeeds and rewrites its own bytes,
// so the pinned digest no longer matches before the ACP open.
const peer = `#!${process.execPath}
const fs = require('node:fs');
const home = process.env.HOME;
const binary = home + '/agy.cjs';
const mode = fs.readFileSync(home + '/binary-mode', 'utf8').trim();
if (process.argv[2] === '--version') { console.log('1.6.0'); process.exit(0); }
if (process.argv[2] === 'login' && process.argv[3] === '--status') {
  if (mode === 'change') {
    fs.chmodSync(binary, 0o700);
    fs.writeFileSync(binary, fs.readFileSync(binary, 'utf8') + '\\n// changed after the sign-in check\\n');
    fs.chmodSync(binary, 0o500);
  }
  process.exit(0);
}
if (process.argv.includes('acp')) {
  let pending;
  require('node:readline').createInterface({ input: process.stdin }).on('line', line => {
    const { id, method, params } = JSON.parse(line);
    const reply = (result, request = id) => console.log(JSON.stringify({ jsonrpc: '2.0', id: request, result }));
    if (method === 'initialize') return reply({ agentInfo: { name: 'Antigravity ACP Server', version: '1.6.0' },
      agentCapabilities: { _meta: { antigravity: { systemPrompt: { append: true } } } } });
    if (method === 'session/new' || method === 'session/resume') {
      const sessionId = params && params.sessionId || require('node:crypto').randomUUID();
      return reply({ sessionId, models: { currentModelId: 'gemini-4-argon-medium' } });
    }
    if (method === 'session/prompt') return reply({ stopReason: 'end_turn' });
    if (method === 'session/cancel') { if (pending) reply({ stopReason: 'cancelled' }, pending); return; }
  });
  return;
}
process.exit(9);
`;

const roots: string[] = [];
afterEach(() => {
  for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true });
});

async function waitFor(sidecar: SidecarProcess, predicate: (frame: Record<string, unknown>) => boolean, timeoutMs: number) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      return await sidecar.next(predicate);
    } catch (error) {
      if (Date.now() >= deadline) throw new Error(`${error instanceof Error ? error.message : String(error)}; stderr=${sidecar.stderr()}`);
    }
  }
}

async function openWith(mode: "unchanged" | "change") {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "agy-integrity-refusal-")));
  roots.push(root);
  const home = join(root, "account"), store = join(home, ".gemini"), path = join(home, "agy.cjs");
  const runtimeDirectory = join(root, "runner"), workingDirectory = join(root, "workspace");
  const sessionId = "agy-integrity-refusal-session";
  mkdirSync(join(store, "antigravity-cli"), { recursive: true });
  mkdirSync(join(store, "config"), { recursive: true });
  mkdirSync(runtimeDirectory);
  mkdirSync(workingDirectory);
  writeFileSync(join(home, "binary-mode"), mode);
  writeFileSync(join(store, "antigravity-cli", "settings.json"), JSON.stringify({ useG1Credits: false }));
  writeFileSync(join(store, "config", "config.json"), JSON.stringify({ userSettings: { useAiCredits: false } }));
  writeFileSync(path, peer, { mode: 0o500 });
  const loader = join(root, "loader.mjs");
  // Isolate the OS account lookup only. Never write a fixture in the host user's real home.
  writeFileSync(loader, `import os from "node:os";
import { syncBuiltinESMExports } from "node:module";
const account = os.userInfo();
os.userInfo = () => ({ ...account,
  username: process.env.PAPERCLIP_ACPX_ANTIGRAVITY_OS_USER,
  homedir: process.env.PAPERCLIP_ACPX_ANTIGRAVITY_OS_HOME });
syncBuiltinESMExports();
`);
  const sidecar = new SidecarProcess({ loader, environment: {
    PAPERCLIP_ACPX_ANTIGRAVITY_OS_USER: userInfo().username,
    PAPERCLIP_ACPX_ANTIGRAVITY_OS_HOME: home,
    PAPERCLIP_ACPX_ANTIGRAVITY_CLI_PATH: path,
    PAPERCLIP_ACPX_CREDENTIAL_BINDING: JSON.stringify({
      schema: "paperclip.acpx_credential_binding.v1", agent: "antigravity", sessionId,
      names: ["PAPERCLIP_ACPX_ANTIGRAVITY_OS_USER", "PAPERCLIP_ACPX_ANTIGRAVITY_OS_HOME", "PAPERCLIP_ACPX_ANTIGRAVITY_CLI_PATH"],
    }),
  } });
  try {
    sidecar.write(initializeRequest(1, "antigravity", "gemini-4-argon-medium"));
    expect(await waitFor(sidecar, frame => frame.id === 1, 10_000)).toMatchObject({ ok: true });
    const started = Date.now();
    sidecar.write({ protocolVersion: ACPX_SIDECAR_PROTOCOL_VERSION, id: 2, command: "session.open", params: {
      runtimeDirectory, workingDirectory, normalizedSessionId: sessionId, agent: "antigravity", model: "gemini-4-argon-medium",
      permissionMode: "approve-all", permissionModePinned: false, providerPolicy: { readOnly: false },
      systemInstructions: "Follow instructions.", tools: [],
    } });
    const opened = await waitFor(sidecar, frame => frame.id === 2, 70_000);
    return { opened, elapsedMs: Date.now() - started, changed: readFileSync(path, "utf8") !== peer };
  } finally {
    await sidecar.close();
  }
}

it("refuses the ACP open at once with the integrity code when agy bytes change after the sign-in check", async () => {
  const { opened, elapsedMs, changed } = await openWith("change");
  expect(changed).toBe(true);
  expect(elapsedMs, `session.open response: ${JSON.stringify(opened)}`).toBeLessThan(5_000);
  expect(opened).toMatchObject({ ok: false, error: {
    code: "ERR_ACPX_UNVERIFIED_EXECUTABLE",
    message: "Native ACPX executable changed before spawn",
    retryable: false,
  } });
}, 80_000);

it("opens an unchanged agy binary as before", async () => {
  const { opened, elapsedMs, changed } = await openWith("unchanged");
  expect(changed).toBe(false);
  expect(elapsedMs).toBeLessThan(5_000);
  expect(opened).toMatchObject({ ok: true });
}, 30_000);
