import { execFileSync } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import type { ControlPlanePort } from "../contracts/control-plane-port.js";
import { createCodexTaskEnvelope } from "../contracts/codex.js";
import type { NativeExecutionInputV1 } from "../contracts/native-execution.js";
import type { NativeSessionBackend, PersistedNativeSession } from "../contracts/native-session-backend.js";
import { CodexAppServerDriver } from "../drivers/codex/codex-app-server-driver.js";
import { executeNativeSession } from "../native-session-runtime.js";
import { createCapabilityRunnerdCodexTransport, type CapabilityRunnerdCodexTransportOptions } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs, runnerKnowsStartWait } from "../../test/support/runnerd-transport.js";

/** An older Runner doesn't know the wait and ends Pi after 25 seconds, as before. */
const knowsWait = runnerKnowsStartWait();

/**
 * Fork: a saved conversation reopens slowly on a machine that has just woken, or not at all. A cold Runner reopens it
 * inside run.attach, with its own limit for each answer. The controller has to wait longer than that, and has to read
 * the Runner's report that no answer came: otherwise it replaces the conversation where the policy allows it. Real
 * runnerd and controller, the fake app server as Codex and as Pi's command, synthetic ids only.
 */

const ADMISSION_MS = 60_000;
type Provider = "codex" | "pi_rpc";

const identity = (run: string) => ({ runnerInstanceId: "deadline-runner", environmentLeaseId: "deadline-lease", runId: `${run}-run`,
  normalizedSessionId: "deadline-session", turnId: `${run}-turn`, itemId: `${run}-item` });

type Journal = { committedEvents?: Array<{ eventType: string; envelope: { payload?: { payload?: Record<string, unknown> } } }>;
  completedWarmTransition?: { command: { type: string; payload: Record<string, unknown> } };
  commands?: Array<{ commandId: string; type: string; status: string; payload: Record<string, unknown> }> };

const quoted = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
/** What the provider does on its second start, the one that reopens the conversation. Every other start is quick. */
const secondStart = {
  quick: (fake: string) => `exec ${fake}`,
  answersAfter35Seconds: (fake: string) => `sleep 15; exec ${fake} --thread-resume-delay-ms 20000`,
  neverInitializes: (fake: string) => `grep --line-buffered -v '"initialize"' | ${fake}`,
  neverReopens: (fake: string) => `exec ${fake} --thread-resume-delay-ms 600000`,
  neverReads: (fake: string) => `grep --line-buffered -v '"thread/read"' | ${fake}`,
  neverStarts: (fake: string) => `grep --line-buffered -v '"thread/start"' | ${fake}`,
};

/** A conversation whose first run ended. */
async function savedConversation(provider: Provider, second: keyof typeof secondStart) {
  const root = await mkdtemp(join(tmpdir(), "runnerd-resume-deadline-"));
  const calls = join(root, "calls.log");
  const command = join(root, "provider-command"), starts = join(root, "starts.log");
  const fake = [fakeCodex, ...fakeCodexArgs(root, "--call-log", calls, "--durable-turn-ids")].map(quoted).join(" ");
  await writeFile(command, `#!/bin/sh\necho start >> ${quoted(starts)}\nif [ "$(wc -l < ${quoted(starts)})" -eq 2 ]; then ${secondStart[second](fake)}\nelse exec ${fake}\nfi\n`, { mode: 0o700 });
  const journal = async (directory = root) => JSON.parse(await readFile(join(directory, "control-plane", "control-plane-state.json"), "utf8")) as Journal;
  const count = async (method: string) => (await readFile(calls, "utf8")).split(/\r?\n/).filter(line => line === method).length;
  const bundles: Array<ReturnType<typeof createCapabilityRunnerdCodexTransport>> = [];
  const open = (run: string, session?: { driverSessionId: string; providerSessionId: string }, options: CapabilityRunnerdCodexTransportOptions = {}) => {
    const bundle = createCapabilityRunnerdCodexTransport({
      provider, stateDirectory: root, runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: command, codexArgs: [],
      ...(provider === "pi_rpc" ? { piProxyPath: command, piRpcModel: "example/model" } : {}),
      lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 }, runnerReconnectGraceMs: 2_000,
      prpIdentity: identity(run), ...(session ? { resumeProviderSession: session } : {}), ...options,
    });
    bundles.push(bundle);
    return bundle;
  };
  const first = open("first");
  const thread = (await first.transport.request("thread/start", { cwd: root, model: "example/model" })).thread as { id: string; sessionId: string };
  await first.transport.request("turn/start", { input: [{ type: "text", text: "Answer the person." }] });
  await vi.waitFor(async () => expect((await journal()).committedEvents?.some(event => event.eventType === "turn.completed")).toBe(true), { timeout: 15_000 });
  await first.transport.close();
  const saved = { driverSessionId: thread.id, providerSessionId: thread.sessionId };
  /** The next run's driver on a cold Runner, as the server recovers a saved conversation. */
  const recover = async (run: string) => {
    const driver = new CodexAppServerDriver({ conversationMode: "direct",
      taskEnvelope: createCodexTaskEnvelope({ objective: "Answer the person", contractRevision: "fixture", criteria: [] }),
      transportFactory: () => open(run, saved).transport, workingDirectoryAuthority: "remote_runner", environment: { PAPERCLIP_WORKSPACE_CWD: root } });
    const startedAt = performance.now();
    const result = await driver.recoverSession({ driverKind: "codex_app_server", ...saved, runId: identity(run).runId,
      normalizedSessionId: identity(run).normalizedSessionId });
    return { result, elapsedMs: performance.now() - startedAt };
  };
  const cleanup = async () => {
    await Promise.allSettled(bundles.map(bundle => bundle.transport.close()));
    try { execFileSync("pkill", ["-9", "-f", root]); } catch { /* none left */ }
    await rm(root, { recursive: true, force: true });
  };
  return { root, thread, journal, count, recover, cleanup, open, saved };
}

it.concurrent("a warm attachment and ordinary commands do not inherit the cold opening's wait", async () => {
  const conversation = await savedConversation("pi_rpc", "quick");
  try {
    const { transport } = conversation.open("second", conversation.saved);
    await transport.request("thread/read", {});
    await transport.request("thread/read", {});
    const { commands } = await conversation.journal();
    expect(commands!.filter(command => command.payload.providerStartWaitMs !== undefined).map(command => command.type)).toEqual(["run.attach"]);
    await transport.attachRun!(identity("third"));
    const warm = (await conversation.journal()).completedWarmTransition!.command;
    expect(warm.type).toBe("run.attach");
    expect(warm.payload).not.toHaveProperty("providerStartWaitMs");
    expect(await conversation.count("thread/start")).toBe(1);
  } finally { await conversation.cleanup(); }
}, 120_000);

it.concurrent.each(["session.open", "runner.drain", "run.attach"] as const)("a successor waits for the original %s and hears the Runner's answer", async type => {
  const fresh = type === "session.open";
  const conversation = await savedConversation("pi_rpc", fresh ? "neverStarts" : "neverReads");
  const stateDirectory = fresh ? join(conversation.root, "fresh") : conversation.root;
  const run = type === "run.attach" ? "second" : "first";
  const relaunch = (options: CapabilityRunnerdCodexTransportOptions) => conversation.open(run, fresh ? undefined : conversation.saved, { ...options, stateDirectory });
  const method = fresh ? "thread/start" : "thread/read";
  // Hold the real Runner's upgrade until the old controller has detached and its successor owns the journal.
  const server = createServer();
  type Register = NonNullable<CapabilityRunnerdCodexTransportOptions["controlPlaneRegistration"]>;
  let admit: ((core: Parameters<Register>[0]) => void) | undefined;
  let disconnect: (() => void) | undefined;
  server.on("upgrade", (request, socket, head) => {
    disconnect = () => socket.destroy();
    admit = core => core.handleUpgrade(request, socket, "/runner", head);
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const route = { connectUrl: `ws://127.0.0.1:${(server.address() as { port: number }).port}/runner`, release: () => undefined };
  try {
    const prior = relaunch({ controlPlaneRegistration: async () => route });
    const opening = prior.transport.request(method, { cwd: conversation.root, model: "example/model" }).catch(() => null);
    await vi.waitFor(() => expect(admit).toBeDefined(), { timeout: 15_000 });
    const pid = prior.evidence().runnerPid!, startedAt = prior.transport.processInfo!().startedAt;
    const probe = (await conversation.journal(stateDirectory)).commands!.at(-1)!;
    expect(probe).toMatchObject({ type, payload: { providerStartWaitMs: ADMISSION_MS } });
    await prior.detachControllerForRestart();
    await opening;
    const successor = relaunch({ controlPlaneRegistration: async core => { admit!(core); return route; },
      adoptExistingRunner: { pid, processGroupId: pid, startedAt, isAlive: () => { try { return process.kill(pid, 0); } catch { return false; } } } });
    const error = await successor.transport.request(method, {}).then(() => null, (e: Error) => e);
    expect(error, String(error)).toMatchObject({ runnerCommandResult: { commandId: probe.commandId, commandType: type, status: "failed" } });
    expect(await conversation.count("thread/resume")).toBe(fresh ? 0 : 1);
  } finally { server.close(); await conversation.cleanup(); disconnect?.(); }
}, 120_000);

it.concurrent("a 35 second Pi startup uses the Runner's supported wait on the saved conversation", async () => {
  const provider = "pi_rpc";
  const conversation = await savedConversation(provider, "answersAfter35Seconds");
  try {
    const { result, elapsedMs } = await conversation.recover("second");
    if (!knowsWait) {
      expect(result.recovered).toBe(false);
      expect(result.reason).toContain("thread/resume response timed out");
      expect(elapsedMs).toBeGreaterThan(24_000);
      expect(elapsedMs).toBeLessThan(35_000);
      expect(await conversation.count("turn/start")).toBe(1);
      return;
    }
    expect(result.recovered, `after ${Math.round(elapsedMs)} ms: ${result.reason}`).toBe(true);
    expect(elapsedMs).toBeGreaterThanOrEqual(35_000);
    expect(result.session!.ids().driverSessionId).toBe(conversation.thread.id);
    expect(await conversation.count("thread/start")).toBe(1);
    expect(await conversation.count("thread/resume")).toBe(1);
    // The Runner learned this controller's wait, and wrote down how long the opening took.
    const { commands, committedEvents } = await conversation.journal();
    expect(commands?.filter(command => command.type === "run.attach").map(command => command.payload.providerStartWaitMs)).toEqual([ADMISSION_MS]);
    const timing = committedEvents?.map(event => event.envelope.payload?.payload).filter(payload => payload?.code === "provider_start_timing");
    expect(timing).toEqual([expect.objectContaining({ provider, waitMs: ADMISSION_MS, openedMs: expect.any(Number) })]);
    expect(timing![0]!.openedMs).toBeGreaterThanOrEqual(35_000);
    await result.session!.startTurn({ message: { role: "user", text: "Continue in this conversation." } });
    await vi.waitFor(async () => expect((await conversation.journal()).committedEvents?.some(event => event.eventType === "turn.completed")).toBe(true), { timeout: 15_000 });
    expect(await conversation.count("turn/start")).toBe(2);
    await result.session!.close({ reason: "test complete" });
  } finally {
    await conversation.cleanup();
  }
}, 180_000);

it.concurrent.each([["pi_rpc", "neverReopens", "second"], ["pi_rpc", "neverReads", "second"], ["pi_rpc", "neverReads", "first"]] as const)(
  "a silent provider (%s, %s, %s run) fails the run, and the conversation is not replaced", async (provider, second, run) => {
  const conversation = await savedConversation(provider, second);
  try {
    const runIdentity = { companyId: "company", issueId: "issue", agentId: "agent", runId: identity(run).runId, sessionId: identity(run).normalizedSessionId };
    const input: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId: runIdentity.companyId, runId: runIdentity.runId, issueId: runIdentity.issueId, agentId: runIdentity.agentId, executionWorkspaceId: "workspace" },
      task: { identifier: "TASK-1", title: "Answer the person", description: null, prompt: "Answer the person.", workMode: "standard" },
      workspace: { cwd: conversation.root, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: runIdentity.sessionId, driverKind: "codex_app_server", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      provider: { kind: "codex", model: null },
      completionContract: { id: "contract", sha256: "contract-sha", schemaVersion: "paperclip.completion-contract.v1",
        contract: { revision: "1", objective: "Answer the person", criteria: [{ id: "objective", requirement: "An answer" }] } },
      interactionResponses: [], credentialBindings: [],
    };
    const checkpoint: PersistedNativeSession = { backendKind: "runner", sessionId: conversation.thread.id, identity: runIdentity,
      providerSessionId: conversation.thread.sessionId, providerRecoveryPolicy: "allow_replacement_after_resume_failure",
      cursor: "0", activeTurnId: null, pendingRuntimeRequests: [], lineage: [] };
    let elapsedMs = 0, reason: string | undefined;
    const openReplacementSession = vi.fn(async () => { throw new Error("the conversation was replaced"); });
    const backend: NativeSessionBackend = {
      descriptor: async () => ({ kind: "runner", name: "fixture", version: "1",
        capabilities: { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true } }),
      openSession: vi.fn(), openReplacementSession,
      recoverSession: async () => {
        const recovery = await conversation.recover(run);
        elapsedMs = recovery.elapsedMs;
        reason = recovery.result.reason;
        return recovery.result as Awaited<ReturnType<NonNullable<NativeSessionBackend["recoverSession"]>>>;
      },
    };
    const controlPlane: ControlPlanePort = { openRun: vi.fn(async () => undefined), appendEvent: vi.fn(), completeRun: vi.fn(),
      loadSessionCheckpoint: async () => structuredClone(checkpoint), replayEvents: async () => ({ events: [], highestContiguousSourceSeq: 0 }) };
    const failure = await executeNativeSession({ input, backend, controlPlane, runnerInstanceId: "deadline-runner", controlPlaneInstanceId: "deadline-controller" })
      .catch((error: unknown) => error as Error);
    expect(openReplacementSession, `after ${Math.round(elapsedMs)} ms: ${reason}; ${String(failure)}`).not.toHaveBeenCalled();
    expect(failure).toMatchObject({ code: "native_provider_process_crashed", providerCrash: { kind: "timeout", failedStage: "thread_open" } });
    // The Runner reported it, before the controller stopped waiting.
    expect(elapsedMs).toBeGreaterThan(knowsWait ? 47_000 : 24_000);
    expect(elapsedMs).toBeLessThan(knowsWait ? ADMISSION_MS : 35_000);

    // Both Runner versions retain the error on a failed same-run restore, even for suspend.
    // Recover that exact authority before asking a different run to take it over.
    if (run === "first") {
      expect((await conversation.journal()).commands!.findLast(command => command.type === "runner.suspend")?.status).toBe("failed");
      const retry = await conversation.recover(run);
      expect(retry.result.recovered, retry.result.reason).toBe(true);
      expect(retry.result.session!.ids().driverSessionId).toBe(conversation.thread.id);
      await retry.result.session!.close({ reason: "test complete" });
      expect((await conversation.journal()).commands!.findLast(command => command.type === "runner.suspend")?.status).toBe("completed");
    }
    // The next run finds the conversation as it was.
    const next = await conversation.recover("third");
    expect(next.result.recovered, next.result.reason).toBe(true);
    expect(next.result.session!.ids().driverSessionId).toBe(conversation.thread.id);
    expect(await conversation.count("thread/start")).toBe(1);
    await next.result.session!.close({ reason: "test complete" });
  } finally {
    await conversation.cleanup();
  }
}, 240_000);

it.concurrent("a silent initialization can be retried in the same conversation", async () => {
  const conversation = await savedConversation("pi_rpc", "neverInitializes");
  try {
    const { result, elapsedMs } = await conversation.recover("second");
    expect(result).toMatchObject({ recovered: false, providerStartFailureKind: "timeout", providerFailedStage: "initialize" });
    expect(elapsedMs).toBeGreaterThan(knowsWait ? 47_000 : 24_000);
    expect(elapsedMs).toBeLessThan(knowsWait ? ADMISSION_MS : 35_000);
    const next = await conversation.recover("third");
    expect(next.result.recovered, next.result.reason).toBe(true);
    expect(next.result.session!.ids().driverSessionId).toBe(conversation.thread.id);
    expect(await conversation.count("thread/start")).toBe(1);
    await next.result.session!.close({ reason: "test complete" });
  } finally {
    await conversation.cleanup();
  }
}, 180_000);
