import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import { agyInstallation, assertAgyCreditsOff } from "./agy-sign-in.js";
import { openAntigravityAcpRuntime } from "./antigravity-acp-runtime.js";
import { ANTIGRAVITY_RUNTIME_VERSION } from "./generated-profiles.js";
import { QUALIFIED_ACPX_PROFILES } from "./qualified-profiles.js";
import type { AcpxRuntimePortIdentity } from "./runtime-host.js";

// External ACP peer only. Use the real command lease, admission, JSON-RPC, process retirement and files.
const peer = `#!${process.execPath}
if (process.argv[2] === '--version') { console.log('1.6.0'); process.exit(0); }
if (process.argv[2] === 'login' && process.argv[3] === '--status') process.exit(0);
const fs = require('node:fs');
const store = process.argv[process.argv.indexOf('--gemini-dir') + 1];
let pending;
require('node:readline').createInterface({input: process.stdin}).on('line', line => {
  const {id, method, params} = JSON.parse(line);
  const reply = (result, request = id) => console.log(JSON.stringify({jsonrpc:'2.0', id:request, result}));
  if (method === 'initialize') return reply({agentInfo:{name:'Antigravity ACP Server', version:process.env.TEST_VERSION},
    agentCapabilities:{_meta:{antigravity:{systemPrompt:{append:true}}}}});
  if (method === 'session/new' || method === 'session/resume') {
    const sessionId = params.sessionId || require('node:crypto').randomUUID();
    if (method === 'session/new') fs.writeFileSync(store + '/' + sessionId, 'opened', {flag:'wx'});
    else fs.accessSync(store + '/' + sessionId);
    return reply({sessionId, models:{currentModelId:'gemini-4-argon-medium'}});
  }
  if (method === 'session/prompt') {
    if (params.prompt[0].text === 'crash') process.exit(9);
    pending = id;
  }
  if (method === 'session/cancel') reply({stopReason:'cancelled'}, pending);
});
`;

it("requires both credit readbacks and preserves the last resumable conversation on failed publication", async () => {
  const home = await realpath(await mkdtemp(join(tmpdir(), "agy-account-")));
  try {
    const store = join(home, ".gemini"), stateDirectory = join(home, "runner-state");
    await mkdir(join(store, "antigravity-cli"), { recursive: true });
    await mkdir(join(store, "config"));
    await mkdir(stateDirectory);
    const cli = join(store, "antigravity-cli/settings.json"), shared = join(store, "config/config.json");
    await writeFile(cli, JSON.stringify({ useG1Credits: false }));
    await expect(assertAgyCreditsOff(home)).rejects.toMatchObject({ code: "AGY_CREDITS_NOT_OFF" });
    for (const value of [undefined, true, "false", null]) {
      await writeFile(shared, JSON.stringify({ userSettings: { useAiCredits: value } }));
      await expect(assertAgyCreditsOff(home)).rejects.toMatchObject({ code: "AGY_CREDITS_NOT_OFF" });
    }
    await writeFile(shared, JSON.stringify({ userSettings: { useAiCredits: false } }));
    for (const value of [undefined, true, "false", null]) {
      await writeFile(cli, JSON.stringify({ useG1Credits: value }));
      await expect(assertAgyCreditsOff(home)).rejects.toMatchObject({ code: "AGY_CREDITS_NOT_OFF" });
    }
    await writeFile(cli, JSON.stringify({ useG1Credits: false }));
    const agy = { home, path: join(home, "peer.cjs"), osUser: "test-seat", size: Buffer.byteLength(peer),
      sha256: createHash("sha256").update(peer).digest("hex") };
    await writeFile(agy.path, peer, { mode: 0o500 });
    const pointer = join(stateDirectory, "antigravity-session.json");
    async function exercise(operatorOwned: boolean, resumeIdentity?: AcpxRuntimePortIdentity, prompt?: "stop" | "crash") {
      const command = await agyInstallation(agy, () => ["--gemini-dir", store]).openCommand();
      try {
        const runtime = await openAntigravityAcpRuntime({
          profile: { ...QUALIFIED_ACPX_PROFILES.antigravity, reportedModelId: "gemini-4-argon-medium" },
          cwd: home, stateDirectory, command, resumeIdentity, ...(operatorOwned ? { agy } : {}),
          launchEnvironment: { TEST_VERSION: operatorOwned ? "1.6.0" : ANTIGRAVITY_RUNTIME_VERSION },
          permissionMode: "approve-all", permissionPolicy: { defaultAction: "approve" }, providerSessionKey: "test",
          credentialFenceFds: null, activateCredentialFenceOwner: null, systemInstructions: "", mcpServers: [],
          retainFailedAdmissionCleanup: () => {},
        });
        try {
          if (prompt) {
            const turn = runtime.startTurn({ requestId: prompt, text: prompt });
            await turn.promptStarted;
            if (prompt === "stop") await turn.cancel();
            expect(await turn.result).toMatchObject(prompt === "stop" ? { status: "cancelled" }
              : { status: "failed", error: { code: "ACPX_PROVIDER_PROCESS_LOST" } });
          }
          return await runtime.identity();
        } finally { await runtime.close({ reason: "test" }); }
      } finally { await command.close(); }
    }
    const identity = await exercise(true);
    const prior = await readFile(pointer, "utf8");
    expect(JSON.parse(prior).sessionId).toBe(identity.backendSessionId);
    await mkdir(`${pointer}.tmp`); // real EISDIR before atomic replacement
    await expect(exercise(true)).rejects.toMatchObject({ code: "AGY_SESSION_POINTER_WRITE_FAILED", retryable: false });
    // The existing managed path uses the same pointer and ACP lifecycle, without an OS account at prompt time.
    for (const prompt of ["stop", "crash"] as const) {
      expect(await exercise(false, identity, prompt)).toEqual(identity);
      expect(await readFile(pointer, "utf8")).toBe(prior);
      expect(await readFile(join(store, identity.backendSessionId!), "utf8")).toBe("opened");
    }
    expect(await exercise(true, identity)).toEqual(identity);
    await exercise(false); // ordinary managed sign-ins still admit with a best-effort pointer
  } finally { await rm(home, { recursive: true, force: true }); }
});
