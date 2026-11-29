import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rename, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { expect, it } from "vitest";
import { createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { nativeSha256 } from "./canonical.js";
import { assertNativePiOwnDiskPublication, inspectNativePiOwnDisk, prepareNativePiOwnDiskProjection } from "./native-pi-own-disk.js";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { spawn } from "node:child_process";

const digest = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
const fakeProvider = fileURLToPath(new URL("../../../../packages/paperclip-runner/runner/target/debug/fake-codex-app-server", import.meta.url));
const quote = (text: string) => `'${text.replaceAll("'", "'\\''")}'`;
const local: CommandManagedRuntimeRunner = { execute: async (request: { command: string; args: string[]; stdin: string }) => {
  const child = spawn(request.command, request.args, { stdio: ["pipe", "pipe", "pipe"] }); let stdout = "", stderr = "";
  child.stdout.on("data", data => { stdout += data; }); child.stderr.on("data", data => { stderr += data; }); child.stdin.end(request.stdin);
  const exitCode = await new Promise<number | null>((resolve, reject) => { child.once("error", reject); child.once("close", resolve); });
  return { exitCode, stdout, stderr, timedOut: false };
} } as unknown as CommandManagedRuntimeRunner;

// Native Runner + Pi-protocol proxy, NOT the real Pi driver, E1 producer, a real VM reboot or DB-authority proof.
// The raw ready snapshot is captured from Runner before graceful cleanup. Fixture hydration copies those exact
// control bytes back; it does not synthesize ready/suspended lifecycle fields. The generation marker and accepted
// receipt are explicit fault-injection inputs. Production authority is tested in the separate real-DB suite.
it.skipIf(!existsSync(fakeProvider))("rotates a checked carried-ready Pi cut through the native Runner without changing its protected trace", async () => {
  const base = await mkdtemp(join(tmpdir(), "pi-own-native-rotation-")), workspace = join(base, "workspace"), controller = join(base, "controller");
  await mkdir(workspace, { mode: 0o700 }); await mkdir(controller, { mode: 0o700 });
  const identity = { runnerInstanceId: `runner-${randomUUID()}`, environmentLeaseId: "stable-runner-lease", runId: "source-run",
    normalizedSessionId: "native-pi-own-conversation", turnId: "source-binding-turn", itemId: "source-binding-item" };
  const directory = join(workspace, ".paperclip-runtime", "paperclip-runner", "sessions", digest(identity.normalizedSessionId), "runner");
  const proxy = join(base, "pi-protocol-proxy"), calls = join(base, "calls.log");
  await writeFile(proxy, `#!/bin/sh\nexec ${[fakeProvider, "--state-file", join(base, "fake-provider-state.json"), "--call-log", calls].map(quote).join(" ")}\n`, { mode: 0o700 });
  const options = { provider: "pi_rpc" as const, runnerBinary: defaultCapabilityRunnerdBinary(), piProxyPath: proxy,
    stateDirectory: controller, runnerStateDirectory: directory, piRuntimeDirectory: directory,
    readRunnerState: async () => JSON.parse(await readFile(join(directory, "runner-state.json"), "utf8")),
    lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 }, runnerReconnectGraceMs: 2_000,
    environment: { PATH: "/usr/bin:/bin" }, piRpcModel: "example/model" };
  const first = createRunnerdCodexTransport({ ...options, prpIdentity: identity });
  let resumed: ReturnType<typeof createRunnerdCodexTransport> | undefined;
  try {
    const opened = await first.transport.request("thread/start", { cwd: workspace, model: "example/model", dynamicTools: [] });
    const notifications = first.transport.notifications()[Symbol.asyncIterator]();
    const completeTurn = async () => {
      await first.transport.request("turn/start", { input: [{ type: "text", text: "Complete the offline fixture turn." }] });
      let completed = false;
      for (let index = 0; index < 128 && !completed; index++) {
        let timer: ReturnType<typeof setTimeout> | undefined;
        try {
          const next = await Promise.race([notifications.next(), new Promise<never>((_, reject) => {
            timer = setTimeout(() => reject(new Error("fixture turn did not complete")), 5_000);
          })]);
          completed = next.value?.method === "turn/completed";
        } finally { if (timer) clearTimeout(timer); }
      }
      expect(completed).toBe(true);
    };
    await completeTurn();
    const sourceIdentity = { ...identity, runId: "source-final-run", turnId: "source-final-binding-turn", itemId: "source-final-binding-item" };
    await first.transport.attachRun!(sourceIdentity);
    await completeTurn();
    const runnerPath = join(directory, "runner-state.json"), providerPath = join(directory, "codex-provider-state.json");
    const controllerPath = join(controller, "control-plane", "control-plane-state.json");
    await expect.poll(async () => {
      const state = JSON.parse(await readFile(runnerPath, "utf8"));
      return state.lifecycle === "ready" && state.outbox.length === 0 && state.ackedSourceSeq === state.nextSourceSeq - 1;
    }, { timeout: 5_000 }).toBe(true);
    const [readyBytes, providerBytes, controlBytes] = await Promise.all([readFile(runnerPath), readFile(providerPath), readFile(controllerPath)]);
    const provider = JSON.parse(providerBytes.toString()), runnerPid = first.evidence().runnerPid;
    expect(provider.completedTurnAuthoritative).toBe(true);
    expect(typeof provider.completedProviderTurnId).toBe("string");
    await first.transport.close();
    // Simulated provider hydration of a carried READY snapshot; retain actual shutdown metadata too.
    await rename(runnerPath, join(directory, "closed-runner-state.fixture.json"));
    await rename(providerPath, join(directory, "closed-provider-state.fixture.json"));
    await writeFile(runnerPath, readyBytes, { mode: 0o600 }); await writeFile(providerPath, providerBytes, { mode: 0o600 });
    await writeFile(controllerPath, controlBytes, { mode: 0o600 });
    const root = join(directory, "pi-sessions", digest(identity.normalizedSessionId)); await mkdir(root, { recursive: true, mode: 0o700 });
    const tracePath = join(root, "session.jsonl"), text = JSON.stringify({ type: "session", id: provider.threadId, cwd: workspace }) + "\n"
      + JSON.stringify({ type: "message", id: "settled-entry", message: { role: "assistant", content: "protected offline history" } }) + "\n";
    await writeFile(tracePath, text, { mode: 0o600 });
    await writeFile(join(root, "identity.json"), JSON.stringify({ sessionId: provider.threadId, cwd: workspace, model: "example/model" }), { mode: 0o600 });
    await writeFile(join(root, "settled.json"), JSON.stringify({ schema: "paperclip.pi-settled.v1", piSessionId: provider.threadId,
      runnerInstanceId: sourceIdentity.runnerInstanceId, runId: sourceIdentity.runId, turnId: provider.completedProviderTurnId,
      sessionBytes: Buffer.byteLength(text), sessionSha256: digest(text), lastEntryId: "settled-entry", lastEntryType: "message", at: new Date().toISOString() }), { mode: 0o600 });
    await writeFile(join(directory, "runner-process.identity"), `${randomUUID()}\n${runnerPid}\n${new Date().toISOString()}\n${identity.runnerInstanceId}\nlinux:${randomUUID()}:123\n`, { mode: 0o600 });
    const expected = { identity: sourceIdentity, allocationRestartKey: "fixture-provider-new-machine",
      settled: { piSessionId: provider.threadId as string, runnerInstanceId: sourceIdentity.runnerInstanceId, runId: sourceIdentity.runId,
        turnId: provider.completedProviderTurnId as string, normalizedSessionId: identity.normalizedSessionId, remoteCwd: workspace } };
    const source = await inspectNativePiOwnDisk({ runner: local, runnerDirectory: directory, expected });
    const inode = (await stat(tracePath)).ino, controllerHash = `sha256:${nativeSha256(JSON.parse(controlBytes.toString()))}`;
    const cut = await prepareNativePiOwnDiskProjection({ runner: local, runnerDirectory: directory, expected, source,
      target: { runId: "target-run", leaseId: "current-db-lease", providerLeaseId: "same-provider-allocation",
        claimSha256: `sha256:${digest("fixture current DB owner")}`, controllerStateValueSha256: controllerHash }, revalidateAuthority: async () => {} });
    let pending = true;
    resumed = createRunnerdCodexTransport({ ...options,
      prpIdentity: { ...identity, runId: "target-run", turnId: "target-binding-turn", itemId: "target-binding-item" },
      resumeProviderSession: { driverSessionId: (opened.thread as { id: string }).id, providerSessionId: (opened.thread as { sessionId: string }).sessionId },
      get settledOwnDiskCut() { return pending ? cut : undefined; }, providerRecoveryPolicy: "same_session_only",
      prepareExternalRunnerState: () => assertNativePiOwnDiskPublication({ runner: local, runnerDirectory: directory, allowedProjection: cut.proof }),
      readRunnerState: async () => JSON.parse(await readFile(runnerPath, "utf8")),
      archiveExternalRunnerState: async ({ archiveKey }) => {
        const state = JSON.parse(await readFile(runnerPath, "utf8")), archive = join(directory, "authority-epochs", archiveKey);
        await mkdir(archive, { recursive: true, mode: 0o700 }); await rename(runnerPath, join(archive, "runner-state.json")); return state;
      },
    });
    const reopened = await resumed.transport.request("thread/read", {});
    expect((reopened.thread as { id: string }).id).toBe((opened.thread as { id: string }).id);
    expect(JSON.parse(await readFile(controllerPath, "utf8")).identity.runId).toBe("target-run");
    expect(await readFile(tracePath, "utf8")).toBe(text); expect((await stat(tracePath)).ino).toBe(inode);
    pending = false;
    await resumed.transport.attachRun!({ runId: "next-warm-run", turnId: "next-warm-turn", itemId: "next-warm-item" });
    expect(await readFile(tracePath, "utf8")).toBe(text);
    const commands = (await readFile(calls, "utf8")).trim().split(/\r?\n/);
    expect(commands.filter(command => command === "thread/start")).toHaveLength(1);
    expect(commands.filter(command => command === "turn/start")).toHaveLength(2);
  } finally {
    await Promise.allSettled([first.transport.close(), resumed?.transport.close()]);
    await rm(base, { recursive: true, force: true });
  }
}, 40_000);
