import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import os from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { openAntigravityAcpRuntime } from "./antigravity-acp-runtime.js";
import { ANTIGRAVITY_RUNTIME_VERSION } from "./generated-profiles.js";
import { openInstalledNativeCommand } from "./installation-integrity.js";
import { resolveQualifiedAcpxProfile } from "./qualified-profiles.js";
import { acpxProviderSessionIdentity } from "./recovery-identity.js";
import { AcpxRuntimeHost } from "./runtime-host.js";

// The external peer records what crossed the process boundary. It can resume
// only from its own store; the runner's pointer cannot stand in for that file.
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
  if (method === 'initialize') return reply({agentInfo:{name:'Antigravity ACP Server', version:process.env.TEST_VERSION || '1.6.0'},
    agentCapabilities:{_meta:{antigravity:{systemPrompt:{append:true}}}}});
  if (method === 'session/new' || method === 'session/resume') {
    const sessionId = params.sessionId || require('node:crypto').randomUUID();
    if (method === 'session/new') fs.writeFileSync(store + '/' + sessionId, 'opened\\n', {flag:'wx'});
    else fs.accessSync(store + '/' + sessionId);
    return reply({sessionId, models:{currentModelId:'gemini-4-argon-medium'}});
  }
  if (method === 'session/prompt') {
    const text = params.prompt[0].text;
    record(params.sessionId, text);
    if (text === 'crash') process.exit(9);
    if (text === 'stop') { pending = id; return; }
    return reply({stopReason:'end_turn'});
  }
  if (method === 'session/cancel') reply({stopReason:'cancelled'}, pending);
});
`;

it("admits only credits-off operator turns and resumes the same account conversation after Stop, crash and pointer failure", async () => {
  const root = await realpath(await mkdtemp(join(os.tmpdir(), "agy-host-")));
  const home = join(root, "account"), store = join(home, ".gemini"), path = join(home, "agy.cjs");
  const runtimeDirectory = join(root, "runner"), workingDirectory = join(root, "workspace");
  const cli = join(store, "antigravity-cli/settings.json"), shared = join(store, "config/config.json");
  const model = "gemini-4-argon-medium";
  // Isolate the OS home lookup only. Never write a fixture in the host user's real home.
  const account = os.userInfo();
  const lookup = vi.spyOn(os, "userInfo").mockReturnValue({ ...account, homedir: home });
  syncBuiltinESMExports();
  try {
    await mkdir(join(store, "antigravity-cli"), { recursive: true });
    await mkdir(join(store, "config"));
    await mkdir(runtimeDirectory);
    await mkdir(workingDirectory);
    await writeFile(path, peer, { mode: 0o500 });
    await writeFile(join(store, "methods"), "");
    const methods = async () => (await readFile(join(store, "methods"), "utf8")).split("\n");
    const prompts = async () => (await methods()).filter(method => method === "session/prompt").length;
    const cleanupFailures: unknown[] = [];
    const open = (expectedIdentity?: ReturnType<typeof acpxProviderSessionIdentity>) => AcpxRuntimeHost.open({
      runtimeDirectory, workingDirectory, normalizedSessionId: "agy-test", agent: "antigravity", model,
      permissionMode: "approve-all", expectedIdentity,
      environment: { PAPERCLIP_ACPX_ANTIGRAVITY_OS_USER: account.username, PAPERCLIP_ACPX_ANTIGRAVITY_OS_HOME: home,
        PAPERCLIP_ACPX_ANTIGRAVITY_CLI_PATH: path },
    }, { openRuntime: openAntigravityAcpRuntime, reportRetainedCleanupFailure: failure => { cleanupFailures.push(failure.error); } });
    async function attempt() {
      const host = await open();
      try { return await host.startTurn({ requestId: "unexpected", text: "unexpected" }).result; }
      finally { await host.close({ reason: "admission check" }); }
    }
    // Control: launch the same peer through a real command lease without the session override.
    async function plainCommand(stateDirectory: string, operator: boolean) {
      const agy = { path, home, osUser: account.username, size: Buffer.byteLength(peer), sha256: createHash("sha256").update(peer).digest("hex") };
      const command = await openInstalledNativeCommand(path, agy.sha256, agy.size, ["acp", "--gemini-dir", store]);
      try {
        const runtime = await openAntigravityAcpRuntime({
          profile: resolveQualifiedAcpxProfile("antigravity", model), cwd: workingDirectory, stateDirectory, command,
          ...(operator ? { agy } : {}), providerSessionKey: "plain", permissionMode: "approve-all",
          launchEnvironment: { HOME: home, GEMINI_HOME: home, TEST_VERSION: operator ? "1.6.0" : ANTIGRAVITY_RUNTIME_VERSION },
          permissionPolicy: { defaultAction: "approve" }, credentialFenceFds: null, activateCredentialFenceOwner: null,
          systemInstructions: "", mcpServers: [], retainFailedAdmissionCleanup: () => {},
        });
        await runtime.close({ reason: "plain command control" });
      } finally { await command.close(); }
    }

    const denied = { code: "AGY_CREDITS_NOT_OFF" };
    await writeFile(cli, '{"useG1Credits":false}');
    await expect(attempt()).rejects.toMatchObject(denied); // no shared file
    for (const useAiCredits of [undefined, true, "false", null]) {
      await writeFile(shared, JSON.stringify({ userSettings: { useAiCredits } }));
      await expect(attempt()).rejects.toMatchObject(denied);
    }
    await writeFile(shared, '{"userSettings":{"useAiCredits":false}}');
    for (const invalid of ['{"useG1Credits":true}', '{"useG1Credits":"false"}', '{"useG1Credits":null}', "{"]) {
      await writeFile(cli, invalid);
      await expect(attempt()).rejects.toMatchObject(denied);
    }
    await writeFile(cli, "{}");
    await expect(plainCommand(runtimeDirectory, true)).rejects.toMatchObject(denied);
    expect(await prompts()).toBe(0);

    const first = await open();
    const identity = acpxProviderSessionIdentity(first.identity(), first.binding());
    const pointer = join(first.binding().runtimeRoot, "acpx-state", "antigravity-session.json");
    const conversation = join(store, identity.backendSessionId);
    try {
      const launches = (await readFile(join(store, "launches"), "utf8")).trim().split("\n").map(line => JSON.parse(line));
      expect(launches.map(args => args.slice(0, 2))).toEqual([["true", "--version"], ["true", "login"], ["true", "--settings"]]);
      expect(launches[2].slice(1, 4)).toEqual(["--settings", '{"useG1Credits":false}', "acp"]);
      expect(await readFile(cli, "utf8")).toBe("{}");
      const refusedTurn = { status: "failed", error: { message: expect.stringContaining("AGY_CREDITS_NOT_OFF") } };
      await writeFile(cli, '{"useG1Credits":true}');
      expect(await first.startTurn({ requestId: "enabled", text: "enabled" }).result).toMatchObject(refusedTurn);
      expect(await prompts()).toBe(0);
      await writeFile(cli, "{}");
      expect(await first.startTurn({ requestId: "one", text: "one" }).result).toMatchObject({ status: "completed" });
      await writeFile(shared, "{}");
      expect(await first.startTurn({ requestId: "blocked", text: "blocked" }).result).toMatchObject(refusedTurn);
      expect(await prompts()).toBe(1);
      await writeFile(shared, '{"userSettings":{"useAiCredits":false}}');
      const stop = first.startTurn({ requestId: "stop", text: "stop" });
      await stop.promptStarted;
      await first.interruptActiveTurn("Stop");
      expect(await stop.result).toMatchObject({ status: "cancelled" });
    } finally { await first.close({ reason: "stop" }); }
    const prior = await readFile(pointer, "utf8");
    expect(JSON.parse(prior).sessionId).toBe(identity.backendSessionId);
    expect(await prompts()).toBe(2);
    expect(await readFile(conversation, "utf8")).toBe("opened\none\nstop\n");

    await expect(plainCommand(runtimeDirectory, true)).rejects.toMatchObject(denied);
    const resumed = await open(identity);
    try {
      expect(await resumed.startTurn({ requestId: "crash", text: "crash" }).result)
        .toMatchObject({ status: "failed", error: { code: "ACPX_PROVIDER_PROCESS_LOST" } });
    } finally { await resumed.close({ reason: "crash" }); }
    expect(await readFile(pointer, "utf8")).toBe(prior);
    expect(await readFile(conversation, "utf8")).toBe("opened\none\nstop\ncrash\n");
    expect(await prompts()).toBe(3);

    await writeFile(cli, '{"useG1Credits":false}');
    await mkdir(`${pointer}.tmp`); // real EISDIR before atomic replacement
    await expect(attempt()).rejects.toMatchObject({ code: "AGY_SESSION_POINTER_WRITE_FAILED", retryable: false });
    expect(await prompts()).toBe(3);
    expect(await readFile(pointer, "utf8")).toBe(prior);
    const recovered = await open(identity);
    try {
      expect(await recovered.startTurn({ requestId: "continued", text: "continued" }).result).toMatchObject({ status: "completed" });
    } finally { await recovered.close({ reason: "recovered" }); }
    expect(await prompts()).toBe(4);
    expect(await readFile(conversation, "utf8")).toBe("opened\none\nstop\ncrash\ncontinued\n");
    expect((await methods()).filter(method => method === "session/resume")).toHaveLength(2);
    await plainCommand(join(first.binding().runtimeRoot, "acpx-state"), false); // managed pointer publication is best effort
    expect(await readFile(pointer, "utf8")).toBe(prior);
    expect(cleanupFailures).toEqual([]);
  } finally {
    lookup.mockRestore();
    syncBuiltinESMExports();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
