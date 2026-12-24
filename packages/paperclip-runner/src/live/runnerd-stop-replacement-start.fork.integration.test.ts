import { execFileSync } from "node:child_process";
import { writeFileSync } from "node:fs";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import type { ControlPlanePort } from "../contracts/control-plane-port.js";
import type { NativeExecutionInputV1 } from "../contracts/native-execution.js";
import type { PersistedNativeSession } from "../contracts/native-session-backend.js";
import { createNativeSessionBackend } from "../backends/native-backend-factory.js";
import { executeNativeSession } from "../native-session-runtime.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

/**
 * Fork: the provider has lost a saved conversation, and the policy allows a new one in its place. Pi's program has to load
 * for that too, from a disk that is still coming back. A person's Stop ends this start like every other one. Real runnerd
 * and controller, the fake app server as Pi's command, synthetic ids only.
 */
const quoted = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
const identity = (run: string) => ({ runnerInstanceId: "replace-runner", environmentLeaseId: "replace-lease", runId: `${run}-run`,
  normalizedSessionId: "replace-session", turnId: `${run}-turn`, itemId: `${run}-item` });

it("a person's Stop ends the start of the conversation that replaces a lost one", async () => {
  const root = await mkdtemp(join(tmpdir(), "runnerd-stop-replacement-"));
  const bundles: Array<ReturnType<typeof createCapabilityRunnerdCodexTransport>> = [];
  const calls = async (name: string) => (await readFile(join(root, `${name}.log`), "utf8").catch(() => "")).split(/\r?\n/);
  const execution = (run: string): NativeExecutionInputV1 => ({
    schema: "paperclip.native-execution-input.v1",
    binding: { companyId: "company", runId: identity(run).runId, issueId: "issue", agentId: "agent", executionWorkspaceId: "workspace" },
    task: { identifier: "TASK-1", title: "Answer the person", description: null, prompt: "Answer the person.", workMode: "standard" },
    workspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null },
    session: { normalizedSessionId: "replace-session", driverKind: "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
    provider: { kind: "pi_rpc", model: "example/model" },
    completionContract: { id: "contract", sha256: "contract-sha", schemaVersion: "paperclip.completion-contract.v1",
      contract: { revision: "1", objective: "Answer the person", criteria: [{ id: "objective", requirement: "An answer" }] } },
    interactionResponses: [], credentialBindings: [],
  });
  /** The server's own driver for a run. `args`: how Pi's command behaves when it opens a new conversation. */
  const backendOf = (run: string, args: string[]) => createNativeSessionBackend(execution(run), { runnerInstanceId: "replace-runner",
    codexTransportFactory: recovery => {
      // A saved conversation is opened by the command and in the folder of the run that began it.
      const saved = recovery?.persistedSession, name = saved ? "saved" : run, stateDirectory = join(root, name), command = join(root, `${name}-command`);
      if (!saved) writeFileSync(command, `#!/bin/sh\nmkdir -p ${quoted(join(root, `${name}-pi`))}\nexec ${[fakeCodex,
        ...fakeCodexArgs(join(root, `${name}-pi`), "--call-log", join(root, `${name}.log`), "--durable-turn-ids", ...args)].map(quoted).join(" ")}\n`, { mode: 0o700 });
      const bundle = createCapabilityRunnerdCodexTransport({ provider: "pi_rpc", stateDirectory, runnerBinary: defaultCapabilityRunnerdBinary(),
        codexCommand: command, codexArgs: [], piProxyPath: command, piRpcModel: "example/model",
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null }, prpIdentity: identity(run),
        ...(saved ? { resumeProviderSession: saved } : {}) });
      bundles.push(bundle);
      return bundle.transport;
    } });
  try {
    const binding = (run: string) => ({ companyId: "company", issueId: "issue", agentId: "agent", runId: identity(run).runId, sessionId: "replace-session" });
    const first = await backendOf("saved", ["--require-existing-resume-state"]).openSession({ identity: binding("saved"), workingDirectory: root });
    const saved = await first.snapshot();
    await first.close({ reason: "the first run is over" });
    await rm(join(root, "saved-pi", "fake-codex-state.json")); // The provider's own file of the conversation is lost.

    const checkpoint: PersistedNativeSession = { ...saved, identity: binding("next"), providerRecoveryPolicy: "allow_replacement_after_resume_failure" };
    const stop = new AbortController();
    const controlPlane: ControlPlanePort = { openRun: vi.fn(async () => undefined), appendEvent: vi.fn(), completeRun: vi.fn(),
      loadSessionCheckpoint: async () => structuredClone(checkpoint), replayEvents: async () => ({ events: [], highestContiguousSourceSeq: 0 }) };
    const ended = executeNativeSession({ input: execution("next"), backend: backendOf("next", ["--thread-start-delay-ms", "600000"]), controlPlane,
      runnerInstanceId: "replace-runner", controlPlaneInstanceId: "replace-controller", stopStart: stop.signal })
      .then(() => "it ran", (error: unknown) => `ended: ${String(error)}`);
    await Promise.race([vi.waitFor(async () => expect(await calls("next"), "the new conversation's start").toContain("thread/start"), { timeout: 30_000 }),
      ended.then(outcome => { throw new Error(`before the Stop: ${outcome}`); })]);
    expect(await calls("saved"), "the saved conversation was tried first").toContain("thread/resume");
    const pressed = performance.now();
    stop.abort(new Error("native_session_cancelled"));
    const outcome = await Promise.race([ended, new Promise<string>(resolve => setTimeout(resolve, 12_000, "still starting 12 s after the Stop"))]);
    expect(outcome, `after ${Math.round(performance.now() - pressed)} ms`).toMatch(/^ended: /);
    expect(controlPlane.openRun).not.toHaveBeenCalled();
  } finally {
    await Promise.allSettled(bundles.map(bundle => bundle.transport.close()));
    try { execFileSync("pkill", ["-9", "-f", root]); } catch { /* none left */ }
    await rm(root, { recursive: true, force: true });
  }
}, 180_000);
