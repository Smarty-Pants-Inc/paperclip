import { createHash } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir, userInfo } from "node:os";
import { basename, join } from "node:path";
import { afterEach, expect, it } from "vitest";
import { ACPX_SIDECAR_PROTOCOL_VERSION } from "./sidecar-protocol.js";
import { initializeRequest, SidecarProcess } from "../../test-support/acpx-sidecar-process.js";

const peer = `#!${process.execPath}
const fs = require('node:fs');
const store = process.env.HOME + '/.gemini';
const record = (file, line) => fs.appendFileSync(store + '/' + file, line + '\\n');
record('launches', JSON.stringify([process.env.AGY_CLI_DISABLE_AUTO_UPDATE, ...process.argv.slice(2)]));
if (process.argv[2] === '--version') { console.log('1.6.0'); process.exit(0); }
if (process.argv[2] === 'login' && process.argv[3] === '--status') process.exit(0);
if (process.env.GEMINI_HOME !== process.env.HOME || process.argv[process.argv.indexOf('--gemini-dir') + 1] !== store) process.exit(8);
let pending;
require('node:readline').createInterface({input: process.stdin}).on('line', line => {
  const {id, method, params} = JSON.parse(line);
  record('methods', method);
  const reply = (result, request = id) => console.log(JSON.stringify({jsonrpc:'2.0', id:request, result}));
  if (method === 'initialize') return reply({agentInfo:{name:'Antigravity ACP Server', version:'1.6.0'},
    agentCapabilities:{_meta:{antigravity:{systemPrompt:{append:true}}}}});
  if (method === 'session/new' && fs.existsSync(store + '/refuse-session')) {
    return console.log(JSON.stringify({jsonrpc:'2.0', id, error:{code:-32000, message:'Authentication required'}}));
  }
  if (method === 'session/new' || method === 'session/resume') {
    const sessionId = params.sessionId || require('node:crypto').randomUUID();
    if (method === 'session/new') fs.writeFileSync(store + '/' + sessionId, 'opened\\n', {flag:'wx'});
    else fs.accessSync(store + '/' + sessionId);
    return reply({sessionId, models:{currentModelId:'gemini-4-argon-medium'}});
  }
  if (method === 'session/prompt') {
    const text = params.prompt[0].text;
    record(params.sessionId, text);
    return reply({stopReason:'end_turn'});
  }
  if (method === 'session/cancel') reply({stopReason:'cancelled'}, pending);
});
`;

const roots: string[] = [];
afterEach(() => {
  for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true });
});

const waitFor = (sidecar: SidecarProcess, predicate: (frame: Record<string, unknown>) => boolean) =>
  sidecar.next(predicate).catch((error: unknown) => {
    throw new Error(`${error instanceof Error ? error.message : String(error)}; stderr=${sidecar.stderr()}`);
  });
const isLaunchRecord = (frame: Record<string, unknown>) =>
  frame.eventType === "runtime.diagnostic" && (frame.payload as { code?: string }).code === "acpx_agy_launch";

/** Opens one operator-owned agy launch through the real sidecar and returns its answer, its record and the facts to check. */
async function launch(input: { executable?: string; refuseSession?: boolean } = {}) {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "agy-launch-record-")));
  roots.push(root);
  const home = join(root, "account"), store = join(home, ".gemini"), path = join(home, input.executable ?? "agy.cjs");
  const runtimeDirectory = join(root, "runner"), workingDirectory = join(root, "workspace");
  const sessionId = "agy-launch-record-session";
  mkdirSync(join(store, "antigravity-cli"), { recursive: true });
  mkdirSync(join(store, "config"), { recursive: true });
  mkdirSync(runtimeDirectory);
  mkdirSync(workingDirectory);
  writeFileSync(join(store, "antigravity-cli", "settings.json"), '{"useG1Credits":false}');
  writeFileSync(join(store, "config", "config.json"), '{"userSettings":{"useAiCredits":false}}');
  if (input.refuseSession) writeFileSync(join(store, "refuse-session"), "fixture only");
  writeFileSync(path, peer, { mode: 0o500 });
  const account = userInfo();
  const loader = join(root, "loader.mjs");
  writeFileSync(loader, `import os from "node:os";
import { syncBuiltinESMExports } from "node:module";
const account = os.userInfo();
os.userInfo = () => ({ ...account,
  username: process.env.PAPERCLIP_ACPX_ANTIGRAVITY_OS_USER,
  homedir: process.env.PAPERCLIP_ACPX_ANTIGRAVITY_OS_HOME });
syncBuiltinESMExports();
`);
  const sidecar = new SidecarProcess({ loader, environment: {
    PAPERCLIP_ACPX_ANTIGRAVITY_OS_USER: account.username,
    PAPERCLIP_ACPX_ANTIGRAVITY_OS_HOME: home,
    PAPERCLIP_ACPX_ANTIGRAVITY_CLI_PATH: path,
    PAPERCLIP_ACPX_CREDENTIAL_BINDING: JSON.stringify({
      schema: "paperclip.acpx_credential_binding.v1", agent: "antigravity", sessionId,
      names: ["PAPERCLIP_ACPX_ANTIGRAVITY_OS_USER", "PAPERCLIP_ACPX_ANTIGRAVITY_OS_HOME", "PAPERCLIP_ACPX_ANTIGRAVITY_CLI_PATH"],
    }),
  } });
  try {
    sidecar.write(initializeRequest(1, "antigravity", "gemini-4-argon-medium"));
    const initialized = await waitFor(sidecar, frame => frame.id === 1);
    expect(initialized).toMatchObject({ ok: true });
    sidecar.write({ protocolVersion: ACPX_SIDECAR_PROTOCOL_VERSION, id: 2, command: "session.open", params: {
      runtimeDirectory, workingDirectory, normalizedSessionId: sessionId, agent: "antigravity", model: "gemini-4-argon-medium",
      permissionMode: "approve-all", permissionModePinned: false, providerPolicy: { readOnly: false },
      systemInstructions: "Follow instructions.", tools: [],
    } });
    const opened = await waitFor(sidecar, frame => frame.id === 2);
    const diagnostic = await waitFor(sidecar, isLaunchRecord);
    const launches = readFileSync(join(store, "launches"), "utf8").trim().split("\n").map(line => JSON.parse(line) as string[]);
    return { opened, diagnostic, launches, home, store, path, pendingRecords: sidecar.pending(isLaunchRecord) };
  } finally {
    await sidecar.close();
  }
}

it("records the sealed agy launch argv, update switch and binary sha256 on the run event once per launch", async () => {
  const { opened, diagnostic, launches, home, store, path, pendingRecords } = await launch();
  if (!opened.ok) throw new Error(JSON.stringify(opened));
  expect(opened).toMatchObject({ ok: true });
  const payload = diagnostic.payload as { code: string; message: string };
  expect(diagnostic.turnId).toBeNull();
  const facts = JSON.parse(payload.message) as Record<string, unknown>;
  expect(Object.keys(facts).sort()).toEqual(["argv", "binarySha256", "updateSwitch"]);
  const argv = facts.argv as string[];
  expect(argv[0]).toBe(basename(path));
  const acpLaunch = launches.find(entry => entry[1] === "--settings");
  expect(acpLaunch?.[0]).toBe("true");
  expect(acpLaunch?.slice(1, 4)).toEqual(["--settings", '{"useG1Credits":false}', "acp"]);
  const redact = (argument: string) => argument === home ? basename(home)
    : argument.startsWith(`${home}/`) ? basename(argument) : argument;
  expect(argv).toEqual([basename(path), ...acpLaunch!.slice(1).map(redact)]);
  expect(argv.slice(1, 4)).toEqual(["--settings", '{"useG1Credits":false}', "acp"]);
  expect(argv.slice(argv.indexOf("--gemini-dir"), argv.indexOf("--gemini-dir") + 2)).toEqual(["--gemini-dir", basename(store)]);
  expect(JSON.stringify(diagnostic)).not.toContain(home);
  expect(JSON.stringify(diagnostic)).not.toContain("PAPERCLIP_ACPX_CREDENTIAL_BINDING");
  expect(JSON.stringify(diagnostic)).not.toContain("GEMINI_HOME");
  expect(facts.updateSwitch).toEqual({ AGY_CLI_DISABLE_AUTO_UPDATE: "true" });
  expect(facts.binarySha256).toBe(createHash("sha256").update(peer).digest("hex"));
  // One record for this launch: no duplicate on a second frame.
  expect(pendingRecords).toBe(0);
}, 20_000);

it("records the launch once when agy starts but refuses to create the session", async () => {
  const { opened, diagnostic, launches, home, pendingRecords } = await launch({ refuseSession: true });
  // The ACP process started; session/new was refused, so the open failed.
  expect(opened.ok).toBe(false);
  expect(launches.some(entry => entry[1] === "--settings")).toBe(true);
  const facts = JSON.parse((diagnostic.payload as { message: string }).message) as Record<string, unknown>;
  expect(Object.keys(facts).sort()).toEqual(["argv", "binarySha256", "updateSwitch"]);
  expect((facts.argv as string[]).slice(1, 4)).toEqual(["--settings", '{"useG1Credits":false}', "acp"]);
  expect(JSON.stringify(diagnostic)).not.toContain(home);
  expect(pendingRecords).toBe(0);
}, 20_000);

it("keeps the record valid JSON for an executable name that looks like a secret or holds quotes and spaces", async () => {
  const { opened, diagnostic, home } = await launch({ executable: 'agy "two" token=1' });
  if (!opened.ok) throw new Error(JSON.stringify(opened));
  const message = (diagnostic.payload as { message: string }).message;
  const facts = JSON.parse(message) as Record<string, unknown>;
  expect(Object.keys(facts).sort()).toEqual(["argv", "binarySha256", "updateSwitch"]);
  // The operator-chosen name keeps only characters that no redaction or JSON reader treats specially.
  expect((facts.argv as string[])[0]).toBe("agy__two__token_1");
  expect((facts.argv as string[]).slice(1, 4)).toEqual(["--settings", '{"useG1Credits":false}', "acp"]);
  expect(facts.binarySha256).toBe(createHash("sha256").update(peer).digest("hex"));
  expect(message).not.toContain(home);
}, 20_000);
