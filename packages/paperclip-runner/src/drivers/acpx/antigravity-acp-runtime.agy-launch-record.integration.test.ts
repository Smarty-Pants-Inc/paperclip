import { createHash, randomBytes } from "node:crypto";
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
if (process.argv[2] === 'login' && process.argv[3] === '--status') {
  if (fs.existsSync(store + '/replace-after-status')) {
    const installed = fs.readFileSync(store + '/replace-after-status', 'utf8');
    fs.writeFileSync(installed + '.next', fs.readFileSync(installed, 'utf8') + '// replaced\\n', {mode: 0o500});
    fs.renameSync(installed + '.next', installed);
  }
  process.exit(0);
}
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
  sidecar.next(predicate).catch(() => {
    // The transport error can include raw stderr. Never echo the stream we are checking for leaks.
    throw new Error("Missing sidecar frame");
  });
const isLaunchRecord = (frame: Record<string, unknown>) =>
  frame.eventType === "runtime.diagnostic" && (frame.payload as { code?: string }).code === "acpx_agy_launch";

/** Waits until the sidecar's stderr satisfies the predicate (the record's stderr line and its wire frame use separate pipes). */
async function stderrUntil(sidecar: SidecarProcess, predicate: (text: string) => boolean) {
  const deadline = Date.now() + 5_000;
  while (!predicate(sidecar.stderr())) {
    if (Date.now() > deadline) throw new Error("Missing sidecar stderr diagnostic");
    await new Promise(resolve => setImmediate(resolve));
  }
  return sidecar.stderr();
}

/** Waits for the sidecar's answer to one request, for longer than a single frame wait allows. */
async function answerWithin(sidecar: SidecarProcess, id: number, timeoutMs: number) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      return await sidecar.next(frame => frame.id === id);
    } catch {
      if (Date.now() > deadline) throw new Error("Missing sidecar response");
    }
  }
}

/** Opens one operator-owned agy launch through the real sidecar and returns its answer, its record and the facts to check. */
async function launch(input: { executable?: string; refuseSession?: boolean; replaceAfterStatus?: boolean } = {}) {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "agy-launch-record-")));
  roots.push(root);
  const home = join(root, "account"), store = join(home, ".gemini"), path = join(home, input.executable ?? "agy.cjs");
  const runtimeDirectory = join(root, "runner"), workingDirectory = join(root, "workspace");
  const sessionId = "agy-launch-record-session";
  const credentialFile = "antigravity-oauth-token";
  const credentialMarker = randomBytes(24).toString("hex");
  mkdirSync(join(store, "antigravity-cli"), { recursive: true });
  mkdirSync(join(store, "config"), { recursive: true });
  mkdirSync(runtimeDirectory);
  mkdirSync(workingDirectory);
  writeFileSync(join(store, "antigravity-cli", "settings.json"), '{"useG1Credits":false}');
  writeFileSync(join(store, "antigravity-cli", credentialFile), JSON.stringify({ refresh_token: credentialMarker }), { mode: 0o600 });
  writeFileSync(join(store, "config", "config.json"), '{"userSettings":{"useAiCredits":false}}');
  if (input.refuseSession) writeFileSync(join(store, "refuse-session"), "fixture only");
  if (input.replaceAfterStatus) writeFileSync(join(store, "replace-after-status"), path);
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
    // A refused binary is only noticed when agy fails to answer initialize, after the provider's request timeout.
    const opened = input.replaceAfterStatus ? await answerWithin(sidecar, 2, 75_000) : await waitFor(sidecar, frame => frame.id === 2);
    const launches = readFileSync(join(store, "launches"), "utf8").trim().split("\n").map(line => JSON.parse(line) as string[]);
    // Every frame the sidecar emitted for this open precedes its answer on stdout, so this counts the open's records.
    const records = sidecar.pending(isLaunchRecord);
    const diagnostic = records > 0 ? await waitFor(sidecar, isLaunchRecord) : null;
    if (records > 0) await stderrUntil(sidecar, text => text.includes("acpx_agy_launch:"));
    // On the base there is no launch diagnostic. Require a real stderr line on both builds before scanning.
    if (opened.ok) await stderrUntil(sidecar, text => text.includes("acpx_bootstrap_timing:"));
    await sidecar.close();
    const stderr = sidecar.stderr();
    const homeHits = Number(stderr.includes(home));
    const fileHits = Number(stderr.includes(credentialFile));
    const secretHits = Number(stderr.includes(credentialMarker));
    if (opened.ok && !input.executable) {
      const acp = launches.filter(entry => entry[1] === "--settings").length;
      console.log(`AGY_SIDECAR ordinary acp=${acp} wire_acpx_agy_launch=${records} scanned=sidecar_stderr ` +
        `account_home=${homeHits} token_filename=${fileHits} planted_secret=${secretHits}`);
      expect(acp).toBe(1);
    }
    expect({ homeHits, fileHits, secretHits }).toEqual({ homeHits: 0, fileHits: 0, secretHits: 0 });
    return { opened, diagnostic, records, launches, home, store, path, stderr };
  } finally {
    await sidecar.close();
  }
}

it("records the sealed agy launch argv, update switch and binary sha256 on the run event once per launch", async () => {
  const { opened, diagnostic, records, launches, home, store, stderr } = await launch();
  expect(opened.ok).toBe(true);
  // One record for this launch.
  expect(records).toBe(1);
  const payload = diagnostic!.payload as { code: string; message: string };
  expect(diagnostic!.turnId).toBeNull();
  const facts = JSON.parse(payload.message) as Record<string, unknown>;
  expect(Object.keys(facts).sort()).toEqual(["argv", "binarySha256", "updateSwitch"]);
  const argv = facts.argv as string[];
  // The executable is named by a fixed label; the operator's file name (agy.cjs here) never enters the record.
  expect(argv[0]).toBe("agy");
  const acpLaunch = launches.find(entry => entry[1] === "--settings");
  expect(acpLaunch?.[0]).toBe("true");
  expect(acpLaunch?.slice(1, 4)).toEqual(["--settings", '{"useG1Credits":false}', "acp"]);
  const redact = (argument: string) => argument === home ? basename(home)
    : argument.startsWith(`${home}/`) ? basename(argument) : argument;
  expect(argv).toEqual(["agy", ...acpLaunch!.slice(1).map(redact)]);
  expect(argv.slice(1, 4)).toEqual(["--settings", '{"useG1Credits":false}', "acp"]);
  expect(argv.slice(argv.indexOf("--gemini-dir"), argv.indexOf("--gemini-dir") + 2)).toEqual(["--gemini-dir", basename(store)]);
  expect(JSON.stringify(diagnostic)).not.toContain(home);
  expect(JSON.stringify(diagnostic)).not.toContain("PAPERCLIP_ACPX_CREDENTIAL_BINDING");
  expect(JSON.stringify(diagnostic)).not.toContain("GEMINI_HOME");
  expect(facts.updateSwitch).toEqual({ AGY_CLI_DISABLE_AUTO_UPDATE: "true" });
  expect(facts.binarySha256).toBe(createHash("sha256").update(peer).digest("hex"));
  // The sidecar's stderr line is the same record (fixed label, no account home), and nothing on stderr names the
  // account home or the credential binding.
  expect(stderr.includes(`[paperclip-acpx-sidecar] acpx_agy_launch: ${payload.message}\n`)).toBe(true);
  expect(stderr.includes(home)).toBe(false);
  expect(stderr.includes("PAPERCLIP_ACPX_CREDENTIAL_BINDING")).toBe(false);
}, 20_000);

it("records the launch once when agy starts but refuses to create the session", async () => {
  const { opened, diagnostic, records, launches, home } = await launch({ refuseSession: true });
  // The ACP process started; session/new was refused, so the open failed.
  expect(opened.ok).toBe(false);
  expect(launches.some(entry => entry[1] === "--settings")).toBe(true);
  expect(records).toBe(1);
  const facts = JSON.parse((diagnostic!.payload as { message: string }).message) as Record<string, unknown>;
  expect(Object.keys(facts).sort()).toEqual(["argv", "binarySha256", "updateSwitch"]);
  expect((facts.argv as string[]).slice(1, 4)).toEqual(["--settings", '{"useG1Credits":false}', "acp"]);
  expect(JSON.stringify(diagnostic)).not.toContain(home);
}, 20_000);

it("never puts the operator's executable name in the record or on stderr, even one that holds a token", async () => {
  const marker = "PCMARKER7c1e4b0d93a2";
  const { opened, diagnostic, records, home, stderr } = await launch({ executable: `agy "two" token=${marker}` });
  expect(opened.ok).toBe(true);
  expect(records).toBe(1);
  const message = (diagnostic!.payload as { message: string }).message;
  const facts = JSON.parse(message) as Record<string, unknown>;
  expect(Object.keys(facts).sort()).toEqual(["argv", "binarySha256", "updateSwitch"]);
  expect((facts.argv as string[])[0]).toBe("agy");
  expect((facts.argv as string[]).slice(1, 4)).toEqual(["--settings", '{"useG1Credits":false}', "acp"]);
  expect(facts.binarySha256).toBe(createHash("sha256").update(peer).digest("hex"));
  // Booleans only: the sidecar's stderr line and the wire record both stay free of the name and its value.
  expect(stderr.includes("acpx_agy_launch:")).toBe(true);
  expect(stderr.includes(marker)).toBe(false);
  expect(stderr.includes(home)).toBe(false);
  expect(JSON.stringify(diagnostic).includes(marker)).toBe(false);
  expect(message.includes(home)).toBe(false);
}, 20_000);

it("records nothing when the agy binary is replaced after its sign-in check, so the native process never starts", async () => {
  const result = await launch({ replaceAfterStatus: true });
  // The launcher refuses the replaced binary before it starts: no ACP launch, a failed open and no launch record.
  expect(result.opened.ok).toBe(false);
  expect(result.launches.some(entry => entry[1] === "--settings")).toBe(false);
  expect(result.records).toBe(0);
  expect(result.stderr.includes("acpx_agy_launch:")).toBe(false);
}, 90_000);
