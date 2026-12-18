import { mkdir, mkdtemp, readFile, readdir, rename, rm, writeFile } from "node:fs/promises";
import { execFileSync } from "node:child_process";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { createCapabilityRunnerdCodexTransport, lostBoxEventDisposition, lostBoxPredecessorEventRefusal, readRunnerdArtifactBinding, type CapabilityRunnerdCodexTransportOptions } from "./runnerd-codex-transport.js";
import { DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import type { PrpEvent } from "../protocol/replay-contract.js";
import { createRunnerdNativeSessionBackend } from "../backends/codex-native-backend.js";
import type { NativeExecutionInputV1 } from "../contracts/native-execution.js";
import type { PersistedNativeSession } from "../contracts/native-session-backend.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

/**
 * A Pi session whose box is lost in the middle of a turn, with a real runnerd and the real transport.
 *
 * The cut run starts a turn, then every process of its box dies at once (the runner, the Pi proxy and the provider),
 * and nothing can start there again: no close, no suspend. Its journal ends at the completed turn start, its Runner
 * state is left not suspended, and the provider state keeps the open turn; the provider that comes back knows no
 * active turn. The next run of the same session must keep the conversation and lose only the cut turn.
 *
 * - The next run's transport, resuming straight away, rotates the authority and refuses the unsettled Runner
 *   (native_runner_authority_rotation_requires_settled_state), sending nothing again. That refusal stays.
 * - The order the repair needs: the cut run's OWN Runner is started once more, settle-only, under the cut run's
 *   authority. It ends the vanished turn (turn.failed, recorded in the cut run's journal, handed to the lost-box
 *   receiver and to no accounting) and is suspended. Then the next run's transport rotates the authority (the cut
 *   run's journal and suspended Runner state are archived whole), resumes the SAME thread, sends no turn again, and
 *   runs exactly one new turn of its own.
 */

const identity = (run: string) => ({
  runnerInstanceId: "cut-turn-runner",
  environmentLeaseId: "cut-turn-lease",
  runId: `${run}-run`,
  normalizedSessionId: "cut-turn-session",
  turnId: `${run}-turn`,
  itemId: `${run}-item`,
});
const COMPLETION_CONTRACT = { revision: "1", criterionIds: ["output"] };
const TASK_CONTEXT_TOOL = { name: "get_task_context", description: "Read current task", inputSchema: { type: "object", properties: {}, additionalProperties: false } };

type Journal = { identity?: { runId?: string }; commands?: Array<{ type: string; status: string }>; committedEvents?: Array<{ eventType: string }> };
type Bundle = ReturnType<typeof createCapabilityRunnerdCodexTransport>;

async function withTimeout<T>(promise: Promise<T>, ms: number): Promise<T | "timeout"> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<"timeout">(resolve => { timer = setTimeout(() => resolve("timeout"), ms); });
  try { return await Promise.race([promise, timeout]); } finally { clearTimeout(timer); }
}

/** Every process of the box, at once: the runner, the Pi proxy and the provider all name this state root. */
function loseTheBox(root: string) {
  try { execFileSync("pkill", ["-9", "-f", root]); } catch { /* none left */ }
}

function liveProcesses(root: string): number {
  try { return execFileSync("pgrep", ["-f", root]).toString().trim().split("\n").length; } catch { return 0; }
}

/** The cut: a Pi thread and a turn still open (optionally waiting on a Paperclip tool call) when the box is lost. */
/** The Pi execution of a run of this session, for the driver that persists and recovers its checkpoint. */
function piExecution(run: string, cwd: string): NativeExecutionInputV1 {
  return { schema: "paperclip.native-execution-input.v1",
    binding: { runId: `${run}-run`, companyId: "cut-turn-company", issueId: "cut-turn-issue", agentId: "cut-turn-agent", executionWorkspaceId: "cut-turn-workspace" },
    session: { normalizedSessionId: "cut-turn-session", driverKind: "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 } },
    task: { identifier: "CUT-1", title: "Run the long command", description: null, prompt: "Run the long command.", workMode: "standard" },
    workspace: { cwd, repoUrl: null, repoRef: null, branchName: null },
    provider: { kind: "pi_rpc", model: "example/model" },
    completionContract: { id: "cut-turn-contract", sha256: "digest", schemaVersion: "paperclip.completion-contract.v1",
      contract: { revision: "1", objective: "Run the long command", criteria: [{ id: "output", requirement: "Report the output" }] } },
    interactionResponses: [], credentialBindings: [] } as NativeExecutionInputV1;
}
const runIdentity = (run: string) => ({ runId: `${run}-run`, sessionId: "cut-turn-session", companyId: "cut-turn-company", issueId: "cut-turn-issue", agentId: "cut-turn-agent" });

async function cutPiTurn(options: { pendingToolCall?: boolean; heldResult?: boolean; finalReply?: string; completionContract?: boolean; providerCommand?: boolean; driver?: boolean; ownerClosesAfterCut?: boolean } = {}) {
  const root = await mkdtemp(join(tmpdir(), "runnerd-pi-cut-turn-"));
  const callsPath = join(root, "calls.log");
  const proxy = join(root, "pi-proxy");
  const piSessionFile = join(root, "pi-session.jsonl");
  if (options.finalReply) await writeFile(piSessionFile, `${JSON.stringify({ type: "session", version: 3, id: "codex-thread-1", cwd: root })}\n`);
  const providerArgs = [fakeCodex, ...fakeCodexArgs(root, "--call-log", callsPath, "--record-process-start",
    "--durable-turn-ids", "--linger-after-turn-start", ...(options.pendingToolCall ? ["--emit-tool-call"] : []),
    ...(options.heldResult ? ["--proxy-run-result-file", join(root, "report.json")] : []),
    // The Pi session file where Pi keeps it: its final assistant reply is written as the result is filed.
    ...(options.heldResult && options.finalReply ? ["--pi-session-file", piSessionFile, "--pi-session-final-reply", options.finalReply] : []),
    ...(options.providerCommand ? ["--start-provider-command-on-first-turn", join(root, "provider-command.log")] : []),
    // Pi reports its session as the thread itself; the driver's recovery checks the checkpoint against that.
    ...(options.driver ? ["--account-session-is-thread"] : []))];
  if (options.heldResult) {
    await writeFile(join(root, "report.json"), JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Done.",
      completionClaim: { contractRevision: "1", objectiveSatisfied: true, criteria: [{ criterionId: "output", status: "satisfied", evidenceRefs: [] }], remainingWork: [] },
      evidence: [], verification: [], attentionRequests: [], artifacts: [] }));
  }
  await writeFile(proxy, `#!/bin/sh\nexec ${providerArgs.map(arg => `'${arg.replaceAll("'", "'\\''")}'`).join(" ")}\n`, { mode: 0o700 });
  // The cut run's controller starts its Runner again when it dies; once the box is lost, nothing can start there.
  const boxLost = join(root, "box-lost");
  const cutRunnerBinary = join(root, "cut-runnerd");
  await writeFile(cutRunnerBinary, `#!/bin/sh\n[ -e '${boxLost}' ] && exit 1\nexec '${defaultCapabilityRunnerdBinary()}' "$@"\n`, { mode: 0o700 });
  const paths = {
    runnerState: join(root, "runner", "runner-state.json"),
    providerState: join(root, "runner", "codex-provider-state.json"),
    journal: join(root, "control-plane", "control-plane-state.json"),
  };
  const readJson = async <T = Record<string, unknown>>(path: string) => JSON.parse(await readFile(path, "utf8")) as T;
  const callLog = async () => (await readFile(callsPath, "utf8").catch(() => "")).split(/\r?\n/);
  const calls = async (method: string) => (await callLog()).filter(line => line === method).length;
  // Every committed event the transport hands to the server's accounting hooks, by hook and label.
  const accounting: Record<string, string[]> = {};
  // The box's Runner state, read and archived as the server reads a sandbox's.
  const external = {
    readRunnerState: () => readJson(paths.runnerState),
    prepareExternalRunnerState: async () => undefined,
    archiveExternalRunnerState: async (request: { archiveKey: string }) => {
      const state = await readJson(paths.runnerState);
      const directory = join(root, "authority-epochs", request.archiveKey);
      await mkdir(directory, { recursive: true });
      await rename(paths.runnerState, join(directory, "runner-state.json"));
      return state;
    },
  };
  const closable: Bundle[] = [];
  // The cut run's own controller: never closed during the case (a close would journal a stop and a suspend), closed at teardown.
  const cutControllers: Bundle[] = [];
  const open = (run: string, label: string, extra: Partial<CapabilityRunnerdCodexTransportOptions> = {}) => {
    const bundle = createCapabilityRunnerdCodexTransport({
      onAccountingEvent: async (event: PrpEvent) => { (accounting[`${label}:run`] ??= []).push(event.eventType); },
      onRecoveryAccountingEvent: async (event: PrpEvent) => { (accounting[`${label}:recovery`] ??= []).push(event.eventType); },
      provider: "pi_rpc", stateDirectory: root, runnerBinary: defaultCapabilityRunnerdBinary(),
      codexCommand: fakeCodex, codexArgs: fakeCodexArgs(root), piProxyPath: proxy, piRpcModel: "example/model",
      lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 }, runnerReconnectGraceMs: 2_000,
      ...(options.pendingToolCall ? { resumeDynamicTools: [TASK_CONTEXT_TOOL] } : {}),
      ...(options.heldResult || options.completionContract ? { resumeCompletionContract: COMPLETION_CONTRACT } : {}),
      prpIdentity: identity(run), ...external, ...extra,
    });
    (label === "cut" ? cutControllers : closable).push(bundle);
    return bundle;
  };
  const cleanup = async () => {
    // Every controller that wrote this root is closed, and its close is awaited, before the root is removed: a close left running (or a controller never closed) can still write
    // its journal into the directory while it is being removed, which fails the removal (ENOTEMPTY) at random. A close that does not finish leaves the root in place and says so.
    const closed = await Promise.all([...closable, ...cutControllers].map(bundle => withTimeout(bundle.transport.close().then(() => "closed" as const, () => "closed" as const), 30_000)));
    loseTheBox(root);
    if (closed.includes("timeout")) throw new Error(`a controller did not finish closing; ${root} is left in place`);
    await rm(root, { recursive: true, force: true });
  };
  try {
    // The cut run's controller dies with its run: it is never closed (a close would journal a stop and a suspend).
    const cut = open("cut", "cut", { runnerBinary: cutRunnerBinary });
    const pendingTool = vi.fn(() => new Promise<Record<string, unknown>>(() => undefined));
    if (options.pendingToolCall) cut.transport.setServerRequestHandler(pendingTool);
    // Through the driver the cut run also persists the checkpoint the product keeps (the open turn named in it).
    let checkpoint: PersistedNativeSession | undefined;
    let ownerSession: { close(input: { reason: string }): Promise<void> } | undefined;
    let thread: { id: string };
    if (options.driver) {
      const backend = createRunnerdNativeSessionBackend(piExecution("cut", root), { runnerInstanceId: "cut-turn-runner", transportFactory: () => cut.transport });
      const session = await backend.openSession({ identity: runIdentity("cut"), workingDirectory: root });
      await session.startTurn({ message: { role: "user", text: "Run the long command." } });
      checkpoint = await session.snapshot();
      ownerSession = session;
      thread = { id: String(checkpoint.sessionId) };
    } else {
      thread = (await cut.transport.request("thread/start", { cwd: root, model: "example/model",
        dynamicTools: options.pendingToolCall ? [TASK_CONTEXT_TOOL] : [],
        // A held result: Pi's proxy reports the turn's result (paperclip/runResult) while the provider turn stays open.
        ...(options.heldResult || options.completionContract ? { completionContract: COMPLETION_CONTRACT } : {}) })).thread as { id: string };
      await cut.transport.request("turn/start", { input: [{ type: "text", text: "Run the long command." }] });
    }
    if (options.pendingToolCall) await vi.waitFor(() => expect(pendingTool).toHaveBeenCalledOnce(), { timeout: 10_000 });
    if (options.providerCommand) {
      await vi.waitFor(async () => expect(await readFile(join(root, "provider-command.log"), "utf8").catch(() => "")).toBe("started\n"), { timeout: 10_000 });
    }
    if (options.heldResult) {
      await vi.waitFor(async () => expect(await callLog()).toContain("proxy-run-result:sent"), { timeout: 10_000 });
      await vi.waitFor(async () => expect((await readJson<Journal>(paths.journal)).committedEvents?.map(event => event.eventType))
        .toContain("run.result.proposed"), { timeout: 10_000 });
    }
    expect(await calls("turn/start")).toBe(1);
    await writeFile(boxLost, "");
    loseTheBox(root);
    await new Promise(resolve => setTimeout(resolve, 1_000));
    loseTheBox(root);
    await new Promise(resolve => setTimeout(resolve, 2_000));
    expect(liveProcesses(root)).toBe(0);
    // The cut run's own controller may outlive its box a moment and close its transport: that journals a stop (and a
    // suspension) for the open turn that no Runner will ever receive.
    if (options.ownerClosesAfterCut) {
      await withTimeout((ownerSession ? ownerSession.close({ reason: "run failed after its box was lost" }) : cut.transport.close()).catch(() => undefined), 30_000);
    }
    const cutJournal = await readJson<Journal>(paths.journal);
    expect(cutJournal.identity?.runId).toBe("cut-run");
    const cutCommands = cutJournal.commands?.map(command => `${command.type}:${command.status}`) ?? [];
    expect(cutCommands.slice(0, 3)).toEqual(["run.prepare:completed", "session.open:completed", "turn.start:completed"]);
    // A driver's cut run can also leave maintenance it queued and never delivered (the cut beat it; under load a drain too).
    expect(cutCommands.slice(3).filter(command => !((options.driver || options.ownerClosesAfterCut)
      && /^(runner\.suspend|runner\.drain|session\.snapshot|turn\.stop):pending$/.test(command)))).toEqual([]);
    expect((await readJson(paths.runnerState)).lifecycle).not.toBe("suspended");
    const cutProvider = await readJson<Record<string, unknown> & { config?: { provider?: string } }>(paths.providerState);
    expect(cutProvider.lifecycle).toBe("turn_active");
    expect(cutProvider.activeProviderTurnId).toEqual(expect.any(String));
    // The Runner runs it as Pi: a Pi turn lost on restore is failed, never continued (a Codex fixture would differ).
    expect(cutProvider.config?.provider).toBe("pi_rpc");
    // The provider process that comes back knows no active turn.
    const fakeState = join(root, "fake-codex-state.json");
    await writeFile(fakeState, JSON.stringify({ ...await readJson(fakeState), activeTurnId: null }));
    return { root, thread, checkpoint, paths, piSessionFile, readJson, callLog, calls, accounting, open, cleanup, cutJournal, cutProvider };
  } catch (error) {
    await cleanup();
    throw error;
  }
}

/** The next run after a settle, with the guard the executor gives its answering backend: the owner's run and vanished turn. */
function openNext(cut: Awaited<ReturnType<typeof cutPiTurn>>) {
  return cut.open("next", "next", { lostBoxPredecessor: { runId: identity("cut").runId, providerTurnId: String(cut.cutProvider.activeProviderTurnId) } });
}

/** The product fact behind a refused settle, read once the box is quiet: whatever the Runner did after the refusal (under
 * load it can still complete the settle's own suspension), the box never reads as settled to the server (a suspended
 * Runner with an empty outbox and no pending terminal delivery), and the refused event waits in its outbox. */
async function expectBoxNotSettled(cut: Awaited<ReturnType<typeof cutPiTurn>>, waiting: string) {
  await vi.waitFor(() => expect(liveProcesses(cut.root)).toBe(0), { timeout: 20_000 });
  const box = await cut.readJson<{ lifecycle?: string; outbox?: Array<{ eventType: string }>; pendingTerminalDelivery?: unknown }>(cut.paths.runnerState);
  expect(box.outbox?.map(item => item.eventType)).toContain(waiting);
  expect(box.lifecycle === "suspended" && (box.outbox ?? []).length === 0 && box.pendingTerminalDelivery == null).toBe(false);
}

/** A settle-only relaunch under the cut run's own identity and the next run's explicit authority, its events handed to `receive`. */
function openSettle(cut: Awaited<ReturnType<typeof cutPiTurn>>, receive: (event: PrpEvent, envelope: Record<string, unknown>) => Promise<void>,
  extra: Partial<CapabilityRunnerdCodexTransportOptions> = {}) {
  return cut.open("cut", "settle", { recoveryPurpose: "settle_only", lostBoxOwnerRunId: identity("cut").runId, onLostBoxEvent: receive,
    authorityRunId: identity("next").runId, lostBoxVanishedTurnId: String(cut.cutProvider.activeProviderTurnId), ...extra });
}

// Every product run binds a completion contract; for such a run the restored Runner closes the vanished turn with its own
// fallback result (claims nothing) before turn.failed and a failed run terminal after it.
it.each([["without", false], ["bound to", true]])("a Pi turn cut with its box (%s a completion contract): the next run's rotation refuses until the cut run's own Runner settles and suspends", async (_label, completionContract) => {
  const cut = await cutPiTurn({ completionContract });
  try {
    // The next run resuming straight away: the rotation refuses the unsettled Runner, and nothing is sent again.
    const direct = cut.open("next", "direct");
    await expect(direct.transport.request("thread/read", { threadId: cut.thread.id }))
      .rejects.toThrow("native_runner_authority_rotation_requires_settled_state");
    await withTimeout(direct.transport.close().catch(() => undefined), 10_000);
    expect(await cut.calls("turn/start")).toBe(1);

    // The cut run's own Runner, once more, settle-only: it ends the vanished turn and is suspended.
    const lostBoxEvents: string[] = [];
    const received: PrpEvent[] = [];
    const envelopes: Record<string, unknown>[] = [];
    const settle = openSettle(cut, async (event, envelope) => { lostBoxEvents.push(event.eventType); received.push(event); envelopes.push(envelope); });
    await settle.transport.request("thread/read", { threadId: cut.thread.id });
    await settle.transport.close();
    expect((await cut.readJson(cut.paths.runnerState)).lifecycle).toBe("suspended");
    const settledJournal = await cut.readJson<Journal>(cut.paths.journal);
    expect(settledJournal.identity?.runId).toBe("cut-run");
    const settledEvents = settledJournal.committedEvents?.map(event => event.eventType) ?? [];
    expect(settledEvents).toContain("turn.failed");
    expect(settledEvents).toContain("session.reconciled");
    expect(settledJournal.commands?.at(-1)).toMatchObject({ type: "runner.suspend", status: "completed" });
    // Every event the settle committed went to the lost-box receiver, in journal order, and none to either accounting route.
    expect(cut.accounting["settle:run"] ?? []).toEqual([]);
    expect(cut.accounting["settle:recovery"] ?? []).toEqual([]);
    expect(lostBoxEvents).toEqual(settledEvents.slice(cut.cutJournal.committedEvents?.length ?? 0));
    expect(lostBoxEvents).toContain("turn.failed");
    // Each event comes with the whole wire frame it arrived in, before its ACK: the frame's identity is the cut run's.
    const { turnId, itemId, ...frameIdentity } = identity("cut");
    expect(envelopes).toEqual(received.map(event => expect.objectContaining({ kind: "event", protocol: expect.any(String),
      ...frameIdentity, turnId, itemId, payload: event })));
    const closure = received.filter(event => ["run.result.proposed", "run.terminal"].includes(event.eventType));
    if (completionContract) {
      expect(lostBoxEvents.filter(type => ["run.result.proposed", "turn.failed", "run.terminal"].includes(type)))
        .toEqual(["run.result.proposed", "turn.failed", "run.terminal"]);
      expect(closure.map(event => event.payload)).toEqual([
        expect.objectContaining({ runnerFallback: true, reportedWorkDisposition: "needs_review",
          completionClaim: expect.objectContaining({ objectiveSatisfied: false }) }),
        expect.objectContaining({ runTerminalState: "failed", turnTerminalState: "failed", reportedWorkDisposition: "needs_review" }),
      ]);
    } else expect(closure).toEqual([]);
    expect((await cut.readJson<{ outbox?: unknown[] }>(cut.paths.runnerState)).outbox ?? []).toEqual([]);
    const settledProvider = await cut.readJson(cut.paths.providerState);
    expect(settledProvider.activeProviderTurnId ?? null).toBeNull();
    expect(settledProvider.threadId).toBe(cut.cutProvider.threadId);
    expect(await cut.calls("turn/start")).toBe(1);

    // Now the next run rotates the authority, resumes the same thread, and runs one turn of its own.
    const next = openNext(cut);
    expect((await next.transport.request("thread/read", { threadId: cut.thread.id })).thread).toMatchObject({ id: cut.thread.id });
    expect((await cut.readJson<Journal>(cut.paths.journal)).identity?.runId).toBe("next-run");
    // The cut run's journal (with the settle's events) and its suspended Runner state are archived whole.
    const epochs = await readdir(join(cut.root, "authority-epochs"));
    const archivedJournal = await cut.readJson<Journal>(join(cut.root, "authority-epochs", epochs.find(entry => entry.startsWith("epoch-"))!,
      "control-plane", "control-plane-state.json"));
    expect(archivedJournal.identity?.runId).toBe("cut-run");
    expect(archivedJournal.committedEvents?.map(event => event.eventType)).toEqual(settledEvents);
    const archivedRunner = await cut.readJson(join(cut.root, "authority-epochs", epochs.find(entry => !entry.startsWith("epoch-"))!, "runner-state.json"));
    expect(archivedRunner).toMatchObject({ lifecycle: "suspended", runId: "cut-run" });
    await next.transport.request("turn/start", { input: [{ type: "text", text: "What was the output?" }] });
    expect(await cut.calls("turn/start")).toBe(2);
    expect(await cut.calls("thread/start")).toBe(1);
    await next.transport.close();
  } finally {
    await cut.cleanup();
  }
}, 120_000);

it("a settle whose lost-box receiver refuses an event commits nothing past it and claims no suspension", async () => {
  const cut = await cutPiTurn();
  try {
    // The receiver admits only a known maintenance tail; here it refuses the vanished turn's end, as it refuses an
    // owner's usage.reported or any unknown event type. The refusal must stop the settle, never drop the event.
    const received: string[] = [];
    const settle = openSettle(cut, async event => {
      received.push(event.eventType);
      if (event.eventType === "turn.failed") throw new Error("fixture lost-box event refused");
    });
    await settle.transport.request("thread/read", { threadId: cut.thread.id }).catch(() => undefined);
    // The settle does not claim a suspension it could not save: its close fails.
    await expect(settle.transport.close()).rejects.toThrow("runner did not durably suspend before checkpoint");
    // A failed suspension reaps the cut run's Runner: it is not retained live.
    await vi.waitFor(() => expect(liveProcesses(cut.root)).toBe(0), { timeout: 10_000 });
    expect(received).toContain("turn.failed");
    // Nothing past the refused event is committed.
    const journal = await cut.readJson<Journal>(cut.paths.journal);
    expect(journal.committedEvents?.map(event => event.eventType)).not.toContain("turn.failed");
    // The refused event is not dropped: it is still unacknowledged in the box Runner's own outbox, so the server's
    // settled-state read (suspended AND an empty outbox) refuses this box, and no accounting saw it.
    await expectBoxNotSettled(cut, "turn.failed");
    expect(cut.accounting["settle:run"] ?? []).toEqual([]);
    expect(cut.accounting["settle:recovery"] ?? []).toEqual([]);
  } finally {
    await cut.cleanup();
  }
}, 120_000);

it("a settle-only relaunch never dispatches, recovers or answers a Paperclip tool call the cut turn left waiting", async () => {
  const cut = await cutPiTurn({ pendingToolCall: true });
  try {
    const recovered = vi.fn(async () => ({ result: { receipt: "must-not-be-recovered" }, isError: false }));
    const redispatched = vi.fn(async () => ({ success: true, contentItems: [] }));
    const settle = openSettle(cut, async () => undefined, { recoverSemanticToolInput: recovered });
    settle.transport.setServerRequestHandler(redispatched);
    await settle.transport.request("thread/read", { threadId: cut.thread.id });
    // The retained call keeps the settle from a durable suspension: its close says so. The server's B3 must refuse a
    // cut whose provider holds a pending Paperclip tool call (back to today's failure), never settle around it.
    await expect(settle.transport.close()).rejects.toThrow("runner did not durably suspend before checkpoint");
    const provider = await cut.readJson<{ toolBridge?: { pending?: Record<string, unknown> }; activeProviderTurnId?: unknown }>(cut.paths.providerState);
    expect(Object.keys(provider.toolBridge?.pending ?? {})).toEqual(["semantic-call-1"]);
    expect(provider.activeProviderTurnId ?? null).toBeNull();
    expect(recovered).not.toHaveBeenCalled();
    expect(redispatched).not.toHaveBeenCalled();
    // The provider never received an answer to the call: the tool ran zero times.
    expect((await cut.callLog()).filter(line => line.startsWith("tool-response:"))).toEqual([]);
  } finally {
    await cut.cleanup();
  }
}, 120_000);

it("a settle refuses a cut turn that had already filed its result: the owner's recovered completion is never set aside", async () => {
  const cut = await cutPiTurn({ heldResult: true });
  try {
    const received: string[] = [];
    const settle = openSettle(cut, async event => { received.push(event.eventType); });
    await settle.transport.request("thread/read", { threadId: cut.thread.id }).catch(() => undefined);
    // The restore finalizes the held result (run.terminal); the settle refuses it instead of setting it aside, so the
    // cut run's result stays for today's reconciliation and nothing claims a suspension.
    await expect(settle.transport.close()).rejects.toThrow();
    const journal = await cut.readJson<Journal>(cut.paths.journal);
    expect(journal.committedEvents?.map(event => event.eventType)).toContain("run.result.proposed");
    expect(received).not.toContain("run.terminal");
    expect(journal.committedEvents?.map(event => event.eventType)).not.toContain("run.terminal");
    await expectBoxNotSettled(cut, "run.terminal");
    expect(cut.accounting["settle:run"] ?? []).toEqual([]);
    expect(cut.accounting["settle:recovery"] ?? []).toEqual([]);
  } finally {
    await cut.cleanup();
  }
}, 120_000);

const FINAL_REPLY = "The output is ready: the long command finished.";

/** A value's shape: every key, and at each leaf its type ("null" for null). */
const keyTree = (value: unknown): unknown => Array.isArray(value) ? value.map(keyTree)
  : value && typeof value === "object" ? Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, keyTree(entry)]))
  : value === null ? "null" : typeof value;

/** Every event of the tail, as the Runner emits it: the frame around the event, and the event's own payload. */
const FRAME_TREE = { environmentLeaseId: "string", itemId: "string", kind: "string", normalizedSessionId: "string", protocol: "string",
  runId: "string", runnerInstanceId: "string", turnId: "string", version: "number",
  payload: { emittedAt: "string", eventType: "string", generation: "number", itemId: "string", normalizedSessionId: "string", priority: "number",
    runId: "string", schema: "string", schemaVersion: "number", sourceEventId: "string", sourceInstanceId: "string", sourceKind: "string",
    sourceSeq: "number", turnId: "string", payload: "(the event's body: HELD_RESULT_TAIL)" } };
const startupOwnership = (phase: "intent" | "spawned") => ({ code: "string", startup: {
  attemptedProcessGeneration: "number", authenticatedThreadId: "null", ...(phase === "intent" ? { beforeSpawn: "boolean" } : {}),
  command: { commandId: "string", commandType: "string", controllerSeq: "number" }, configurationFingerprint: "string",
  directChildExitObserved: "boolean", exitCode: "null", failedStage: "null", launchId: "string",
  origin: { itemId: "string", normalizedSessionId: "string", runId: "string", runnerInstanceId: "string", turnId: "string" },
  phase: "string", processGroupId: phase === "intent" ? "null" : "number", processId: phase === "intent" ? "null" : "number",
  processTreeRetired: "boolean", requestedThreadId: "string", schema: "string", signal: "null", trigger: "string" } });
/** What a relaunched Runner emits for a cut turn that had already filed its result: no turn.failed, no new result, no
 * fallback; the filed result is the cut run's (run.result.proposed in its journal) and the Runner finishes the run on it. */
const HELD_RESULT_TAIL: Array<[string, unknown]> = [
  ["runner.reconciled", { outcome: "string" }],
  ["harness.diagnostic", startupOwnership("intent")],
  ["harness.diagnostic", startupOwnership("spawned")],
  ["session.resumed", { processId: "number", provider: "string", providerAccountSessionId: "string", providerSessionId: "string" }],
  ["session.reconciled", { activeProviderTurnId: "null", previousProviderTurnId: "string", provider: "string", providerSessionId: "string" }],
  ["run.terminal", { provider: "string", reportedWorkDisposition: "string", runTerminalState: "string", schema: "string", turnTerminalState: "string" }],
];
const TERMINAL_BODY = { provider: "pi_rpc", reportedWorkDisposition: "done", runTerminalState: "succeeded", schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed" };

it("a held-result cut leaves the filed result in the Runner's provider state and the final assistant reply in the Pi session file", async () => {
  const cut = await cutPiTurn({ heldResult: true, finalReply: FINAL_REPLY });
  try {
    const entries = (await readFile(cut.piSessionFile, "utf8")).trim().split("\n").map(line => JSON.parse(line) as Record<string, unknown>);
    expect(entries[0]).toMatchObject({ type: "session", version: 3, id: "codex-thread-1" });
    // The turn's own prompt, then the reply hanging off it, as Pi links them.
    expect(entries.at(-2)).toMatchObject({ type: "message", parentId: null, message: { role: "user", content: "Run the long command." } });
    expect(entries.at(-1)).toMatchObject({ type: "message", parentId: entries.at(-2)!.id,
      message: { role: "assistant", content: [{ type: "text", text: FINAL_REPLY }], stopReason: "stop" } });
    // The reply is on disk before the result is filed, so it is there whenever the filed result is visible.
    const calls = await cut.callLog();
    expect(calls).toContain("pi-session-final-reply:written");
    expect(calls.indexOf("pi-session-final-reply:written")).toBeLessThan(calls.indexOf("proxy-run-result:sent"));
    // The Runner's provider state holds the filed result (fingerprint and disposition); its turn is still open, and the
    // Runner never saw the reply: only the Pi session file has it.
    expect(cut.cutProvider).toMatchObject({ lifecycle: "turn_active", activeProviderResultDisposition: "done",
      activeProviderResultFingerprint: expect.stringMatching(/^sha256:[0-9a-f]{64}$/) });
    expect(cut.cutProvider.lastAgentMessage ?? null).toBeNull();
    // The filed result itself (its body) is in the cut run's journal.
    const journal = await cut.readJson<{ committedEvents?: Array<{ eventType: string; envelope?: { payload?: { payload?: Record<string, unknown> } } }> }>(cut.paths.journal);
    expect(journal.committedEvents?.find(event => event.eventType === "run.result.proposed")?.envelope?.payload?.payload)
      .toMatchObject({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Done." });
  } finally {
    await cut.cleanup();
  }
}, 120_000);

it("the cut run's own Runner, relaunched on a held-result cut, finishes the run on the filed result: the tail, in order, with its key trees", async () => {
  const cut = await cutPiTurn({ heldResult: true, finalReply: FINAL_REPLY });
  try {
    type Entry = { sourceSeq: number; eventType: string; envelope: { payload: { payload: unknown } } };
    const before = (await cut.readJson<{ committedEvents: Entry[] }>(cut.paths.journal)).committedEvents;
    expect(before.map(event => event.eventType).at(-1)).toBe("run.result.proposed");
    const owner = cut.open("cut", "owner");
    await owner.transport.request("thread/read", { threadId: cut.thread.id });
    await owner.transport.close();
    const journal = await cut.readJson<{ committedEvents: Entry[] }>(cut.paths.journal);
    const tail = journal.committedEvents.slice(before.length);
    // In order, no gap: the Runner's next source sequence numbers.
    expect(tail.map(event => event.eventType)).toEqual(HELD_RESULT_TAIL.map(([type]) => type));
    expect(tail.map(event => event.sourceSeq)).toEqual(tail.map((_, index) => before.at(-1)!.sourceSeq + 1 + index));
    expect(tail.map(event => keyTree(event.envelope.payload.payload))).toEqual(HELD_RESULT_TAIL.map(([, tree]) => tree));
    for (const event of tail) expect(keyTree({ ...event.envelope, payload: { ...event.envelope.payload, payload: "(the event's body: HELD_RESULT_TAIL)" } })).toEqual(
      { ...FRAME_TREE, payload: { ...FRAME_TREE.payload, payload: "string" } });
    expect(tail.at(-1)!.envelope.payload.payload).toEqual(TERMINAL_BODY);
    expect(tail[0]!.envelope.payload.payload).toEqual({ outcome: "same_durable_session_resumed" });
    expect(tail.slice(1, 3).map(event => (event.envelope.payload.payload as { code: string; startup: { phase: string; trigger: string } })))
      .toEqual([expect.objectContaining({ code: "provider_startup_ownership", startup: expect.objectContaining({ phase: "intent", trigger: "restore" }) }),
        expect.objectContaining({ code: "provider_startup_ownership", startup: expect.objectContaining({ phase: "spawned", trigger: "restore" }) })]);
    expect(tail[4]!.envelope.payload.payload).toMatchObject({ activeProviderTurnId: null, previousProviderTurnId: String(cut.cutProvider.activeProviderTurnId) });
    // No second provider turn, no tool call: the filed result stands, and the Runner ends suspended with nothing owed.
    expect(await cut.calls("turn/start")).toBe(1);
    const box = await cut.readJson<{ lifecycle?: string; outbox?: unknown[]; pendingTerminalDelivery?: unknown }>(cut.paths.runnerState);
    expect(box).toMatchObject({ lifecycle: "suspended", outbox: [], pendingTerminalDelivery: null });
    // The Pi session file is untouched by the relaunch: its last line is still the final reply.
    expect(JSON.parse((await readFile(cut.piSessionFile, "utf8")).trim().split("\n").at(-1)!)).toMatchObject({ message: { role: "assistant" } });
  } finally {
    await cut.cleanup();
  }
}, 120_000);

it("a settle-only relaunch of a held-result cut is handed the tail up to the Runner's run.terminal, which waits, whole, in the Runner's outbox", async () => {
  const cut = await cutPiTurn({ heldResult: true, finalReply: FINAL_REPLY });
  try {
    const received: Array<{ type: string; envelope: Record<string, unknown> }> = [];
    const settle = openSettle(cut, async (event, envelope) => { received.push({ type: event.eventType, envelope }); });
    await settle.transport.request("thread/read", { threadId: cut.thread.id }).catch(() => undefined);
    await expect(settle.transport.close()).rejects.toThrow("runner did not durably suspend before checkpoint");
    await vi.waitFor(() => expect(liveProcesses(cut.root)).toBe(0), { timeout: 20_000 });
    // Everything before the terminal is handed over, in the Runner's order, each with its whole frame.
    expect(received.map(entry => entry.type)).toEqual(HELD_RESULT_TAIL.slice(0, -1).map(([type]) => type));
    expect(received.map(entry => keyTree((entry.envelope.payload as { payload: unknown }).payload))).toEqual(HELD_RESULT_TAIL.slice(0, -1).map(([, tree]) => tree));
    // The terminal is the Runner's own, not yet delivered: whole in its outbox, with the Runner suspended around it.
    const box = await cut.readJson<{ lifecycle?: string; outbox?: Array<{ eventType: string; sourceSeq: number; envelope?: { payload?: { payload?: unknown } } }>; pendingTerminalDelivery?: { commandType?: string } }>(cut.paths.runnerState);
    expect(box.lifecycle).toBe("suspended");
    expect(box.outbox?.map(item => item.eventType)).toEqual(["run.terminal"]);
    expect(box.outbox?.[0]?.sourceSeq).toBe(received.length + (cut.cutJournal.committedEvents?.length ?? 0) + 1);
    expect(box.outbox?.[0]?.envelope?.payload?.payload).toEqual(TERMINAL_BODY);
    expect(box.pendingTerminalDelivery?.commandType).toBe("runner.suspend");
    expect(cut.accounting["settle:run"] ?? []).toEqual([]);
    expect(cut.accounting["settle:recovery"] ?? []).toEqual([]);
  } finally {
    await cut.cleanup();
  }
}, 120_000);

/** A settle-only relaunch of a held-result cut that holds the filed result: the Runner's run.terminal is admitted. */
const HELD = { lostBoxHeldResult: { proposalDisposition: "done" } };

it("a settle that holds the filed result admits the Runner's run.terminal: its drain and suspension complete and the box reads settled", async () => {
  const cut = await cutPiTurn({ heldResult: true, finalReply: FINAL_REPLY });
  try {
    const before = (await cut.readJson<Journal>(cut.paths.journal)).committedEvents!.length;
    const received: PrpEvent[] = [];
    const envelopes: Record<string, unknown>[] = [];
    const settle = openSettle(cut, async (event, envelope) => { received.push(event); envelopes.push(envelope); }, HELD);
    await settle.transport.request("thread/read", { threadId: cut.thread.id });
    await settle.transport.close();
    // The whole tail is handed to the lost-box receiver, the terminal last, each with the frame it arrived in; no accounting route.
    expect(received.map(event => event.eventType)).toEqual(HELD_RESULT_TAIL.map(([type]) => type));
    expect(received.at(-1)!.payload).toEqual(TERMINAL_BODY);
    const { turnId, itemId, ...frameIdentity } = identity("cut");
    expect(envelopes).toEqual(received.map(event => expect.objectContaining({ kind: "event", ...frameIdentity, turnId, itemId, payload: event })));
    expect(cut.accounting["settle:run"] ?? []).toEqual([]);
    expect(cut.accounting["settle:recovery"] ?? []).toEqual([]);
    // Committed in the cut run's journal, and the Runner suspended with nothing owed: the box reads settled.
    const journal = await cut.readJson<Journal>(cut.paths.journal);
    expect(journal.committedEvents?.slice(before).map(event => event.eventType)).toEqual(HELD_RESULT_TAIL.map(([type]) => type));
    expect(journal.commands?.at(-1)).toMatchObject({ type: "runner.suspend", status: "completed" });
    expect(await cut.readJson(cut.paths.runnerState)).toMatchObject({ lifecycle: "suspended", outbox: [], pendingTerminalDelivery: null });
    expect(await cut.calls("turn/start")).toBe(1);
  } finally {
    await cut.cleanup();
  }
}, 120_000);

it("a settle that holds a result for a cut that never filed one refuses the lost turn's closure and claims no suspension", async () => {
  const cut = await cutPiTurn({ completionContract: true });
  try {
    const received: string[] = [];
    const settle = openSettle(cut, async event => { received.push(event.eventType); }, HELD);
    await settle.transport.request("thread/read", { threadId: cut.thread.id }).catch(() => undefined);
    await expect(settle.transport.close()).rejects.toThrow("runner did not durably suspend before checkpoint");
    // The Runner closes the vanished turn with its own fallback (no filed result exists): refused, kept whole in its outbox.
    expect(received).not.toContain("run.result.proposed");
    expect(received).not.toContain("turn.failed");
    expect(received).not.toContain("run.terminal");
    await expectBoxNotSettled(cut, "run.result.proposed");
    expect(cut.accounting["settle:run"] ?? []).toEqual([]);
    expect(cut.accounting["settle:recovery"] ?? []).toEqual([]);
  } finally {
    await cut.cleanup();
  }
}, 120_000);

it("a held-result settle, then the next run attaches and suspends without a turn, then a third run resumes the same thread and runs its one turn", async () => {
  const cut = await cutPiTurn({ heldResult: true, finalReply: FINAL_REPLY });
  try {
    const settle = openSettle(cut, async () => undefined, HELD);
    await settle.transport.request("thread/read", { threadId: cut.thread.id });
    await settle.transport.close();
    expect(await cut.readJson(cut.paths.runnerState)).toMatchObject({ lifecycle: "suspended", outbox: [], pendingTerminalDelivery: null });
    // The next run (H) rotates the authority and attaches to the SAME thread; it runs no turn and suspends.
    const next = openNext(cut);
    expect((await next.transport.request("thread/read", { threadId: cut.thread.id })).thread).toMatchObject({ id: cut.thread.id });
    expect((await cut.readJson<Journal>(cut.paths.journal)).identity?.runId).toBe("next-run");
    await next.transport.close();
    expect(await cut.readJson(cut.paths.runnerState)).toMatchObject({ lifecycle: "suspended", outbox: [], runId: "next-run" });
    expect(await cut.calls("turn/start")).toBe(1);
    // A third run attaches to the kept session and runs its one turn: the conversation is the cut run's thread, never restarted.
    const third = cut.open("third", "third");
    expect((await third.transport.request("thread/read", { threadId: cut.thread.id })).thread).toMatchObject({ id: cut.thread.id });
    expect((await cut.readJson<Journal>(cut.paths.journal)).identity?.runId).toBe("third-run");
    await third.transport.request("turn/start", { input: [{ type: "text", text: "What was the output?" }] });
    expect(await cut.calls("turn/start")).toBe(2);
    expect(await cut.calls("thread/start")).toBe(1);
    const journal = await cut.readJson<{ committedEvents?: Array<{ eventType: string; envelope?: { runId?: string } }> }>(cut.paths.journal);
    expect(journal.committedEvents?.map(event => event.eventType)).toEqual(expect.arrayContaining(["turn.accepted", "turn.started"]));
    // The third run's journal holds its own events only; H's accounting holds its attachment and none of the owner's closure.
    expect(new Set(journal.committedEvents?.map(event => event.envelope?.runId))).toEqual(new Set(["third-run"]));
    expect(cut.accounting["next:run"]).toContain("run.attached");
    expect(cut.accounting["third:run"]).toContain("run.attached");
    for (const label of ["next:run", "next:recovery"]) {
      expect((cut.accounting[label] ?? []).filter(type => ["run.result.proposed", "turn.failed", "turn.completed", "run.terminal", "session.reconciled"].includes(type)), label).toEqual([]);
    }
    await third.transport.close();
  } finally {
    await cut.cleanup();
  }
}, 180_000);

it("a settle-only Runner runs no business turn under the cut run: the successor's authority admits only maintenance", async () => {
  const cut = await cutPiTurn();
  try {
    const settle = openSettle(cut, async () => undefined);
    await settle.transport.request("thread/read", { threadId: cut.thread.id });
    // Without the successor's authority the same Runner ran this turn under the cut run (a second provider turn).
    await expect(settle.transport.request("turn/start", { input: [{ type: "text", text: "Run it again." }] }))
      .rejects.toThrow("native_runner_source_attachment_pending");
    expect(await cut.calls("turn/start")).toBe(1);
    await withTimeout(settle.transport.close().catch(() => undefined), 10_000);
  } finally {
    await cut.cleanup();
  }
}, 120_000);

it("relaunches a lost Pi predecessor under the successor's authority only to settle it: ordinary recovery is still refused", async () => {
  const cut = await cutPiTurn();
  try {
    const ordinary = cut.open("cut", "ordinary", { authorityRunId: identity("next").runId });
    await expect(ordinary.transport.request("thread/read", { threadId: cut.thread.id }))
      .rejects.toThrow("native_runner_recovery_integrity_unsupported");
    expect(await cut.calls("turn/start")).toBe(1);
  } finally {
    await cut.cleanup();
  }
}, 120_000);

it("a stale settler launches nothing: not after the first settle suspended the box, and never rotates the authority back after the next run", async () => {
  const cut = await cutPiTurn({ completionContract: true });
  try {
    const settle = openSettle(cut, async () => undefined);
    await settle.transport.request("thread/read", { threadId: cut.thread.id });
    await settle.transport.close();
    const resumes = await cut.calls("thread/resume");
    // A second settle of the same owner: its Runner is already suspended, so nothing is launched again.
    const second = openSettle(cut, async () => undefined);
    await expect(second.transport.request("thread/read", { threadId: cut.thread.id })).rejects.toThrow("native_runner_lost_box_settle_runner_not_cut");
    await withTimeout(second.transport.close().catch(() => undefined), 15_000);
    expect(await cut.calls("thread/resume")).toBe(resumes);
    expect((await cut.readJson<Journal>(cut.paths.journal)).identity?.runId).toBe("cut-run");
    expect((await cut.readJson(cut.paths.runnerState)).lifecycle).toBe("suspended");

    // The next run rotates, runs its turn and suspends; a settle of the cut run arriving after that is refused before
    // anything moves: the authority stays the next run's (before this guard it rotated back to the cut run).
    const next = openNext(cut);
    await next.transport.request("thread/read", { threadId: cut.thread.id });
    await next.transport.request("turn/start", { input: [{ type: "text", text: "What was the output?" }] });
    await next.transport.close();
    const nextRunner = await cut.readJson(cut.paths.runnerState);
    const stale = openSettle(cut, async () => undefined);
    await expect(stale.transport.request("thread/read", { threadId: cut.thread.id })).rejects.toThrow("native_runner_lost_box_settle_owner_mismatch");
    await withTimeout(stale.transport.close().catch(() => undefined), 15_000);
    expect((await cut.readJson<Journal>(cut.paths.journal)).identity?.runId).toBe("next-run");
    expect(await cut.readJson(cut.paths.runnerState)).toEqual(nextRunner);
    expect(await cut.calls("turn/start")).toBe(2);
  } finally {
    await cut.cleanup();
  }
}, 180_000);

it("a turn cut while a provider command runs: the settle fails the turn and nothing runs the command again", async () => {
  const cut = await cutPiTurn({ completionContract: true, providerCommand: true });
  const commandRuns = async () => (await readFile(join(cut.root, "provider-command.log"), "utf8")).split("\n").filter(Boolean);
  try {
    // The cut killed the command with the box: it started once and never finished.
    expect(await commandRuns()).toEqual(["started"]);
    const received: string[] = [];
    const settle = openSettle(cut, async event => { received.push(event.eventType); });
    await settle.transport.request("thread/read", { threadId: cut.thread.id });
    await settle.transport.close();
    process.stdout.write(`MID_TOOL settle received ${received.join(",")}\n`);
    expect(received).toEqual(expect.arrayContaining(["run.result.proposed", "turn.failed", "run.terminal"]));
    expect((await cut.readJson<{ lifecycle?: string; outbox?: unknown[] }>(cut.paths.runnerState))).toMatchObject({ lifecycle: "suspended", outbox: [] });
    expect(cut.accounting["settle:run"] ?? []).toEqual([]);
    expect(await commandRuns()).toEqual(["started"]);
    // The next run resumes the same thread: nothing re-runs the command on its own, and its own turn is the only new one.
    const next = openNext(cut);
    expect((await next.transport.request("thread/read", { threadId: cut.thread.id })).thread).toMatchObject({ id: cut.thread.id });
    expect(await commandRuns()).toEqual(["started"]);
    await next.transport.request("turn/start", { input: [{ type: "text", text: "Did the command finish?" }] });
    expect(await cut.calls("turn/start")).toBe(2);
    expect(await cut.calls("thread/start")).toBe(1);
    await next.transport.close();
    expect(await commandRuns()).toEqual(["started"]);
  } finally {
    await cut.cleanup();
  }
}, 180_000);

it.each([["the cut turn itself", true, false], ["the cut turn, with a stop the dead owner queued and never delivered", true, true],
  ["a turn its history does not hold", false, false]])("recovers the cut run's checkpoint only against the provider's own history: %s", async (_label, sameTurn, owedStop) => {
  const cut = await cutPiTurn({ completionContract: true, driver: true });
  try {
    if (owedStop) {
      // The owner's controller outlived its box and closed its transport: a stop of the open turn, queued as that close
      // queues it (its own command id, delivered at once to a listening Runner). Delivered on the settle, it stopped the
      // restored provider's turn before the driver reconciled it: the history then lacked the checkpointed turn.
      const artifact = readRunnerdArtifactBinding(defaultCapabilityRunnerdBinary());
      const owner = new DurablePrpControlPlane({ stateDirectory: join(cut.root, "control-plane"), identity: identity("cut"),
        expectedRunnerVersion: artifact.version, expectedRunnerDigest: artifact.digest });
      owner.queueCommand("turn.stop", { reason: "transport closing after durable run terminal" }, `command_close_stop_${"1".repeat(32)}`, true);
      await owner.stop();
    }
    const checkpoint = { ...cut.checkpoint!, ...(sameTurn ? {} : { activeTurnId: "provider-turn-9" }) };
    if (sameTurn) expect(checkpoint.activeTurnId).toBe("provider-turn-1");
    const received: string[] = [];
    // The settle's Runner restores the turn its own state names; only the driver's checkpoint differs in the second case.
    const settle = openSettle(cut, async event => { received.push(event.eventType); }, { resumeActiveTurnId: cut.checkpoint!.activeTurnId });
    const backend = createRunnerdNativeSessionBackend(piExecution("cut", cut.root), { runnerInstanceId: "cut-turn-runner", transportFactory: () => settle.transport });
    const recovery = await backend.recoverSession!(checkpoint, { signal: new AbortController().signal })
      .catch((error: Error) => ({ recovered: false as const, cause: error, session: undefined }));
    process.stdout.write(`M4 ${sameTurn ? "same" : "missing"} recovered=${recovery.recovered} cause=${String((recovery as { cause?: unknown }).cause ?? "").slice(0, 200)} received=${received.join(",")}\n`);
    if (sameTurn) {
      // The driver reconciles the checkpointed turn with the history the settle's thread/read reports: failed, not active.
      expect(recovery.recovered).toBe(true);
      expect((await recovery.session!.snapshot()).activeTurnId ?? null).toBeNull();
      await recovery.session!.close({ reason: "lost-box settle" });
      expect(await cut.readJson(cut.paths.runnerState)).toMatchObject({ lifecycle: "suspended", outbox: [] });
      expect(received).toEqual(expect.arrayContaining(["run.result.proposed", "turn.failed", "run.terminal"]));
    } else {
      // A checkpointed turn the history lacks is never reconciled as anything: the recovery fails closed (the history
      // read refuses, or the Runner is gone before it: either way no session is handed on).
      expect(recovery.recovered).toBe(false);
      expect((recovery as { session?: unknown }).session).toBeUndefined();
    }
    expect(await cut.calls("turn/start")).toBe(1);
  } finally {
    await cut.cleanup();
  }
}, 180_000);

// The cut run's own controller can outlive its box a moment: its transport close journals a suspension (or, through the
// executor, a stop of the open turn) that no Runner receives. The settle must still close the vanished turn itself.
it.each([["a suspension", "suspend"], ["a stop of the open turn", "stop"]] as const)("a settle after the dead owner journaled %s closes the vanished turn itself, and none of it reaches the next run", async (_label, owed) => {
  const cut = await cutPiTurn({ completionContract: true, ownerClosesAfterCut: owed === "suspend" });
  try {
    if (owed === "stop") {
      const artifact = readRunnerdArtifactBinding(defaultCapabilityRunnerdBinary());
      const owner = new DurablePrpControlPlane({ stateDirectory: join(cut.root, "control-plane"), identity: identity("cut"),
        expectedRunnerVersion: artifact.version, expectedRunnerDigest: artifact.digest });
      // Queued the way the owner's transport close queues it: its own command id, delivered at once when a Runner listens.
      owner.queueCommand("turn.stop", { reason: "transport closing after durable run terminal" }, `command_close_stop_${"0".repeat(32)}`, true);
      await owner.stop();
    }
    expect((await cut.readJson<Journal>(cut.paths.journal)).commands?.at(-1))
      .toMatchObject({ type: owed === "suspend" ? "runner.suspend" : "turn.stop", status: "pending" });
    const received: string[] = [];
    const settle = openSettle(cut, async event => { received.push(event.eventType); });
    await settle.transport.request("thread/read", { threadId: cut.thread.id });
    await settle.transport.close();
    // Before the settle withdrew the owed suspension, it reached the relaunched Runner first: it suspended without closing
    // the turn (the lost-box receiver saw only runner.reconciled), and the closure arrived with the next run's attachment.
    expect(received).toEqual(expect.arrayContaining(["session.reconciled", "run.result.proposed", "turn.failed", "run.terminal"]));
    expect(await cut.readJson(cut.paths.runnerState)).toMatchObject({ lifecycle: "suspended", outbox: [] });
    // The owed command was withdrawn, never delivered: the settle's own suspension is the only one that completed.
    const settledCommands = (await cut.readJson<Journal>(cut.paths.journal)).commands?.map(command => command.type) ?? [];
    expect(settledCommands.filter(type => type === "turn.stop")).toEqual([]);
    expect(settledCommands.filter(type => type === "runner.suspend")).toEqual(["runner.suspend"]);
    expect(await cut.calls("turn/interrupt")).toBe(0);
    const next = openNext(cut);
    expect((await next.transport.request("thread/read", { threadId: cut.thread.id })).thread).toMatchObject({ id: cut.thread.id });
    await next.transport.request("turn/start", { input: [{ type: "text", text: "What was the output?" }] });
    await withTimeout(next.transport.close().catch(() => undefined), 20_000);
    for (const type of ["session.reconciled", "run.result.proposed", "turn.failed", "run.terminal"]) expect(cut.accounting["next:run"] ?? []).not.toContain(type);
    expect(cut.accounting["settle:run"] ?? []).toEqual([]);
    expect(await cut.calls("turn/start")).toBe(2);
  } finally {
    await cut.cleanup();
  }
}, 180_000);

// Defence in depth: whatever order a future change gets wrong, the next run's attachment never takes the owner's vanished
// turn as its own. The slip is re-created by relaunching the owner without withdrawing its owed suspension (the order
// before the settle withdrew it): the Runner suspends before closing the turn, and the closure reaches the next run's attachment.
it.each([["without the guard: the closure is the next run's", false], ["with the guard: the next run fails closed", true]])("an ordering slip that brings the owner's vanished turn to the next run, %s", async (_label, guarded) => {
  const cut = await cutPiTurn({ completionContract: true, ownerClosesAfterCut: true });
  try {
    const slip = cut.open("cut", "slip");
    await expect(slip.transport.request("thread/read", { threadId: cut.thread.id })).rejects.toThrow();
    await withTimeout(slip.transport.close().catch(() => undefined), 15_000);
    expect(await cut.readJson(cut.paths.runnerState)).toMatchObject({ lifecycle: "suspended", outbox: [] });
    const next = cut.open("next", "next", guarded
      ? { lostBoxPredecessor: { runId: identity("cut").runId, providerTurnId: String(cut.cutProvider.activeProviderTurnId) } } : {});
    const read = next.transport.request("thread/read", { threadId: cut.thread.id });
    const closure = ["session.reconciled", "run.result.proposed", "turn.failed", "run.terminal"];
    if (guarded) {
      await expect(read).rejects.toThrow("native_runner_lost_box_predecessor_event_refused");
      for (const type of closure) expect(cut.accounting["next:run"] ?? []).not.toContain(type);
      expect(await cut.calls("turn/start")).toBe(1);
    } else {
      await read;
      expect(cut.accounting["next:run"]).toEqual(expect.arrayContaining(closure));
    }
  } finally {
    await cut.cleanup();
  }
}, 180_000);

it("refuses in the next run's attachment the owner's run, its vanished turn, and any turn or run end before its own turn", () => {
  const predecessor = { runId: "cut-run", providerTurnId: "provider-turn-1" };
  expect(lostBoxPredecessorEventRefusal({ runId: "next-run", eventType: "turn.failed" }, undefined, false)).toBeNull();
  expect(lostBoxPredecessorEventRefusal({ runId: "cut-run", eventType: "harness.diagnostic" }, predecessor, true)).toBe("owner_run");
  expect(lostBoxPredecessorEventRefusal({ runId: "next-run", eventType: "session.reconciled", payload: { previousProviderTurnId: "provider-turn-1" } }, predecessor, false)).toBe("owner_turn");
  expect(lostBoxPredecessorEventRefusal({ runId: "next-run", eventType: "turn.failed", payload: { providerTurnId: "provider-turn-1" } }, predecessor, true)).toBe("owner_turn");
  for (const eventType of ["run.result.proposed", "run.terminal", "turn.failed", "turn.completed"]) {
    expect(lostBoxPredecessorEventRefusal({ runId: "next-run", eventType, payload: {} }, predecessor, false)).toBe("before_own_turn");
    expect(lostBoxPredecessorEventRefusal({ runId: "next-run", eventType, payload: { providerTurnId: "provider-turn-2" } }, predecessor, true)).toBeNull();
  }
  for (const eventType of ["harness.diagnostic", "session.resumed", "run.attached", "turn.accepted", "turn.started"]) {
    expect(lostBoxPredecessorEventRefusal({ runId: "next-run", eventType, payload: {} }, predecessor, false)).toBeNull();
  }
  const base = { provider: "pi_rpc" as const, stateDirectory: tmpdir(), prpIdentity: identity("next") };
  expect(() => createCapabilityRunnerdCodexTransport({ ...base, lostBoxPredecessor: predecessor })).not.toThrow();
  for (const lostBoxPredecessor of [{ runId: "", providerTurnId: null }, { runId: "next-run", providerTurnId: null }]) {
    expect(() => createCapabilityRunnerdCodexTransport({ ...base, lostBoxPredecessor })).toThrow("native_runner_lost_box_predecessor_options_invalid");
  }
});

it("sets aside only the lost-box owner's events, and refuses the ones that must never be set aside", () => {
  const owner = "cut-run";
  const tail = (journal: Array<ReturnType<typeof committed>> = []) => ({ vanishedTurnId: "provider-turn-1", journal });
  expect(lostBoxEventDisposition({ runId: "next-run", eventType: "turn.failed" }, owner, tail())).toBe("ordinary");
  expect(lostBoxEventDisposition({ runId: owner, eventType: "turn.failed" }, undefined)).toBe("ordinary");
  for (const eventType of ["runner.reconciled", "harness.diagnostic", "session.resumed", "session.reconciled"]) {
    expect(lostBoxEventDisposition({ runId: owner, eventType }, owner, tail())).toBe("lost_box");
  }
  // A result or completed turn the owner had already filed, credentials it rotated, or usage it reported.
  for (const eventType of ["turn.completed", "run.terminal", "run.result.proposed", "auth.credentials.updated", "usage.reported"]) {
    expect(lostBoxEventDisposition({ runId: owner, eventType }, owner, tail())).toBe("refuse");
  }
  // The Runner's own closure of the vanished turn claims nothing; any result or terminal that claims more refuses.
  const fallback = { runnerFallback: true, reportedWorkDisposition: "needs_review", completionClaim: { objectiveSatisfied: false } };
  const failed = { runTerminalState: "failed", turnTerminalState: "failed", reportedWorkDisposition: "needs_review" };
  for (const payload of [{ ...fallback, runnerFallback: undefined }, { ...fallback, reportedWorkDisposition: "done" },
    { ...fallback, completionClaim: { objectiveSatisfied: true } }, { ...fallback, completionClaim: undefined }]) {
    expect(lostBoxEventDisposition(event(2, "run.result.proposed", payload), owner, tail([committed(1, "session.reconciled")]))).toBe("refuse");
  }
  const vanished = { providerTurnId: "provider-turn-1", status: "failed" };
  const proposed = committed(2, "run.result.proposed", fallback), turnFailed = committed(3, "turn.failed", vanished);
  for (const payload of [{ ...failed, runTerminalState: "succeeded" }, { ...failed, turnTerminalState: "completed" },
    { ...failed, reportedWorkDisposition: "done" }, { ...failed, runTerminalState: "cancelled" }]) {
    expect(lostBoxEventDisposition(event(4, "run.terminal", payload), owner, tail([proposed, turnFailed]))).toBe("refuse");
  }
  expect(lostBoxEventDisposition(event(4, "turn.completed", failed), owner, tail([proposed, turnFailed]))).toBe("refuse");
});

/** A committed journal entry as the control plane keeps it: the wire frame around the event. */
function committed(sourceSeq: number, eventType: string, payload: Record<string, unknown> = {}, runId = "cut-run") {
  return { sourceSeq, sourceEventId: `event-${sourceSeq}`, eventType, envelope: { runId, payload: { runId, sourceSeq, eventType, payload } } };
}
function event(sourceSeq: number, eventType: string, payload: Record<string, unknown> = {}, runId = "cut-run") {
  return { runId, eventType, payload, sourceSeq, sourceEventId: `event-${sourceSeq}` };
}

it("sets aside the owner's closure only for the vanished turn, in the Runner's exact order, once", () => {
  const owner = "cut-run";
  const tail = (journal: Array<ReturnType<typeof committed>>) => ({ vanishedTurnId: "provider-turn-1", journal });
  const fallback = { runnerFallback: true, reportedWorkDisposition: "needs_review", completionClaim: { objectiveSatisfied: false } };
  const failed = { runTerminalState: "failed", turnTerminalState: "failed", reportedWorkDisposition: "needs_review" };
  const vanished = { providerTurnId: "provider-turn-1", status: "failed" };
  const head = [committed(1, "session.reconciled", { previousProviderTurnId: "provider-turn-1" })];
  const proposed = committed(2, "run.result.proposed", fallback), turnFailed = committed(3, "turn.failed", vanished);
  // The Runner's own order for a contract-bound cut: the fallback proposal, the vanished turn's failure, the failed terminal.
  expect(lostBoxEventDisposition(event(2, "run.result.proposed", fallback), owner, tail(head))).toBe("lost_box");
  expect(lostBoxEventDisposition(event(3, "turn.failed", vanished), owner, tail([...head, proposed]))).toBe("lost_box");
  expect(lostBoxEventDisposition(event(4, "run.terminal", failed), owner, tail([...head, proposed, turnFailed]))).toBe("lost_box");
  // Without a contract the failure stands alone.
  expect(lostBoxEventDisposition(event(2, "turn.failed", vanished), owner, tail(head))).toBe("lost_box");
  // A replayed, already committed event is the same event again.
  expect(lostBoxEventDisposition(event(3, "turn.failed", vanished), owner, tail([...head, proposed, turnFailed]))).toBe("lost_box");
  // Never correlated with nothing: no vanished turn named, no closure set aside.
  for (const [type, payload] of [["turn.failed", vanished], ["run.result.proposed", fallback], ["run.terminal", failed]] as const) {
    expect(lostBoxEventDisposition(event(2, type, payload), owner)).toBe("refuse");
  }
  // A failure of any other turn, or a second failure of the vanished one.
  expect(lostBoxEventDisposition(event(2, "turn.failed", { providerTurnId: "provider-turn-0" }), owner, tail(head))).toBe("refuse");
  expect(lostBoxEventDisposition(event(4, "turn.failed", vanished), owner, tail([...head, committed(3, "turn.failed", vanished)]))).toBe("refuse");
  // The fallback proposal must be followed at once by the vanished turn's failure, and come before it, once.
  expect(lostBoxEventDisposition(event(3, "harness.diagnostic"), owner, tail([...head, proposed]))).toBe("refuse");
  expect(lostBoxEventDisposition(event(3, "turn.failed", { providerTurnId: "provider-turn-0" }), owner, tail([...head, proposed]))).toBe("refuse");
  expect(lostBoxEventDisposition(event(4, "run.result.proposed", fallback), owner, tail([...head, turnFailed]))).toBe("refuse");
  expect(lostBoxEventDisposition(event(5, "run.result.proposed", fallback), owner, tail([...head, proposed, committed(3, "harness.diagnostic")]))).toBe("refuse");
  // The failed terminal comes only right after the vanished turn's failure that followed the fallback proposal, once.
  expect(lostBoxEventDisposition(event(3, "run.terminal", failed), owner, tail([...head, committed(2, "turn.failed", vanished)]))).toBe("refuse");
  expect(lostBoxEventDisposition(event(5, "run.terminal", failed), owner, tail([...head, proposed, turnFailed, committed(4, "harness.diagnostic")]))).toBe("refuse");
  expect(lostBoxEventDisposition(event(5, "run.terminal", failed), owner, tail([...head, proposed, turnFailed, committed(4, "run.terminal", failed)]))).toBe("refuse");
});

it("admits a held result's run.terminal only on the Runner's exact held-result tail, once, and only for a settle that holds the result", () => {
  const owner = "cut-run";
  const held = { proposalDisposition: "done" };
  const tail = (journal: Array<ReturnType<typeof committed>>, heldResult: { proposalDisposition: string } | null = held) =>
    ({ vanishedTurnId: "provider-turn-1", journal, ...(heldResult ? { heldResult } : {}) });
  const filed = { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Done." };
  const startup = { code: "provider_startup_ownership" };
  const reconciled = { previousProviderTurnId: "provider-turn-1", activeProviderTurnId: null };
  const body = { provider: "pi_rpc", reportedWorkDisposition: "done", runTerminalState: "succeeded", schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed" };
  // The cut run's journal, then the Runner's held-result tail (a replay of any of it is the same event again).
  const sequence = (...entries: Array<[string, Record<string, unknown>?]>) => entries.map(([type, payload], index) => committed(index + 1, type, payload));
  const tailEntries: Array<[string, Record<string, unknown>?]> = [["runner.reconciled", { outcome: "same_durable_session_resumed" }],
    ["harness.diagnostic", startup], ["harness.diagnostic", startup], ["session.resumed"], ["session.reconciled", reconciled]];
  const journal = sequence(["turn.started"], ["run.result.proposed", filed], ...tailEntries);
  const terminal = (payload: Record<string, unknown> = body, sourceSeq = journal.length + 1) => event(sourceSeq, "run.terminal", payload);
  expect(lostBoxEventDisposition(terminal(), owner, tail(journal))).toBe("lost_box");
  // Today's behavior without the option: the terminal of a filed result is never set aside.
  expect(lostBoxEventDisposition(terminal(), owner, tail(journal, null))).toBe("refuse");
  // A replay of the admitted terminal is admitted again; a second, different terminal is not.
  const settled = [...journal, committed(journal.length + 1, "run.terminal", body)];
  expect(lostBoxEventDisposition(terminal(body, journal.length + 1), owner, tail(settled))).toBe("lost_box");
  expect(lostBoxEventDisposition({ ...terminal(body, journal.length + 2), sourceEventId: "another" }, owner, tail(settled))).toBe("refuse");
  // The body is exactly the finished run: this proposal's disposition, succeeded, the turn completed, Pi's, the terminal schema.
  for (const changed of [{ reportedWorkDisposition: "needs_review" }, { runTerminalState: "failed" }, { runTerminalState: "cancelled" },
    { turnTerminalState: "failed" }, { provider: "codex" }, { schema: "paperclip.prp.other.v1" }, { summary: "Done." }, { schema: undefined },
    { provider: undefined }]) {
    expect(lostBoxEventDisposition(terminal({ ...body, ...changed }), owner, tail(journal))).toBe("refuse");
  }
  expect(lostBoxEventDisposition(terminal(), owner, tail(journal, { proposalDisposition: "needs_review" }))).toBe("refuse");
  // The journal is exactly: the owner's own filed proposal, then the five-event tail, nothing between or after.
  const variant = (entries: Array<[string, Record<string, unknown>?]>) => sequence(["turn.started"], ["run.result.proposed", filed], ...entries);
  const refused: Array<[string, Array<ReturnType<typeof committed>>]> = [
    ["a different event after the tail", [...journal, committed(journal.length + 1, "harness.diagnostic", startup)]],
    ["a tail missing its first diagnostic", variant([tailEntries[0]!, tailEntries[2]!, tailEntries[3]!, tailEntries[4]!])],
    ["a tail with a third diagnostic", variant([tailEntries[0]!, tailEntries[1]!, tailEntries[1]!, tailEntries[2]!, tailEntries[3]!, tailEntries[4]!])],
    ["a tail out of order", variant([tailEntries[0]!, tailEntries[3]!, tailEntries[1]!, tailEntries[2]!, tailEntries[4]!])],
    ["a tail without the reconciliation of the run", variant(tailEntries.slice(1))],
    ["diagnostics of another kind", variant([tailEntries[0]!, ["harness.diagnostic", { code: "other" }], tailEntries[2]!, tailEntries[3]!, tailEntries[4]!])],
    ["a reconciliation of another turn", variant([...tailEntries.slice(0, 4), ["session.reconciled", { ...reconciled, previousProviderTurnId: "provider-turn-0" }]])],
    ["a reconciliation with a turn still active", variant([...tailEntries.slice(0, 4), ["session.reconciled", { ...reconciled, activeProviderTurnId: "provider-turn-1" }]])],
    ["the vanished turn's failure inside the tail", variant([...tailEntries.slice(0, 4), ["turn.failed", { providerTurnId: "provider-turn-1", status: "failed" }], tailEntries[4]!])],
    ["no proposal before the tail", sequence(["turn.started"], ["harness.diagnostic"], ...tailEntries)],
    ["the Runner's fallback proposal instead of the filed one", sequence(["turn.started"], ["run.result.proposed", { runnerFallback: true, reportedWorkDisposition: "needs_review", completionClaim: { objectiveSatisfied: false } }], ...tailEntries)],
    ["a proposal of another disposition", sequence(["turn.started"], ["run.result.proposed", { ...filed, reportedWorkDisposition: "blocked" }], ...tailEntries)],
    ["an earlier terminal of the run", [committed(0, "run.terminal", body), ...journal]],
  ];
  for (const [, entries] of refused) expect(lostBoxEventDisposition(terminal(body, entries.length + 1), owner, tail(entries))).toBe("refuse");
  // With the option the other shape (a lost turn's closure) is refused: no failure of the turn, no fallback proposal, no new proposal.
  const fallback = { runnerFallback: true, reportedWorkDisposition: "needs_review", completionClaim: { objectiveSatisfied: false } };
  const early = sequence(["turn.started"], ["run.result.proposed", filed], ["runner.reconciled"], ["session.reconciled", reconciled]);
  expect(lostBoxEventDisposition(event(5, "turn.failed", { providerTurnId: "provider-turn-1", status: "failed" }), owner, tail(early))).toBe("refuse");
  expect(lostBoxEventDisposition(event(5, "run.result.proposed", fallback), owner, tail(early))).toBe("refuse");
  expect(lostBoxEventDisposition(event(5, "run.result.proposed", filed), owner, tail(early))).toBe("refuse");
  for (const eventType of ["turn.completed", "auth.credentials.updated", "usage.reported"]) {
    expect(lostBoxEventDisposition(event(5, eventType), owner, tail(early))).toBe("refuse");
  }
  // The rest of the tail is handed over as before, and another run's events take the ordinary routes.
  for (const eventType of ["runner.reconciled", "harness.diagnostic", "session.resumed", "session.reconciled"]) {
    expect(lostBoxEventDisposition(event(5, eventType), owner, tail(early))).toBe("lost_box");
  }
  expect(lostBoxEventDisposition({ runId: "next-run", eventType: "run.terminal", payload: body }, owner, tail(journal))).toBe("ordinary");
});

it("a settle naming another turn as the vanished one sets nothing aside past the closure it cannot bind, and claims no suspension", async () => {
  const cut = await cutPiTurn({ completionContract: true });
  try {
    const received: string[] = [];
    const settle = openSettle(cut, async received_event => { received.push(received_event.eventType); }, { lostBoxVanishedTurnId: "provider-turn-9" });
    await settle.transport.request("thread/read", { threadId: cut.thread.id }).catch(() => undefined);
    await expect(settle.transport.close()).rejects.toThrow();
    // The fallback proposal was admitted before its successor arrived; the successor did not close the named turn, so the
    // settle stopped there. The proposal reached only the lost-box receiver (custody), never an accounting route, and no
    // terminal followed it: the run gains no result, and the box is left unsettled for the server's fresh fallback.
    expect(received).toContain("run.result.proposed");
    expect(received).not.toContain("turn.failed");
    expect(received).not.toContain("run.terminal");
    const journal = await cut.readJson<Journal>(cut.paths.journal);
    expect(journal.committedEvents?.map(entry => entry.eventType)).not.toContain("turn.failed");
    await expectBoxNotSettled(cut, "turn.failed");
    expect(cut.accounting["settle:run"] ?? []).toEqual([]);
    expect(cut.accounting["settle:recovery"] ?? []).toEqual([]);
  } finally {
    await cut.cleanup();
  }
}, 120_000);

it("diverts a run's events from accounting only for the lost-box owner's own Pi Runner, settle-only, under the successor's authority", () => {
  const base = { provider: "pi_rpc" as const, stateDirectory: tmpdir(), prpIdentity: identity("cut") };
  const receiver = async () => undefined;
  const valid = { recoveryPurpose: "settle_only" as const, lostBoxOwnerRunId: "cut-run", onLostBoxEvent: receiver, authorityRunId: "next-run",
    lostBoxVanishedTurnId: "provider-turn-1" };
  expect(() => createCapabilityRunnerdCodexTransport({ ...base, ...valid })).not.toThrow();
  for (const options of [
    { ...valid, recoveryPurpose: undefined },
    { ...valid, recoveryPurpose: "stop_cleanup" as const },
    { ...valid, lostBoxOwnerRunId: undefined },
    { ...valid, onLostBoxEvent: undefined },
    { ...valid, lostBoxOwnerRunId: "" },
    { recoveryPurpose: "settle_only" as const, authorityRunId: "next-run" },
    // The successor's authority is required, and is never the owner's own.
    { ...valid, authorityRunId: undefined },
    { ...valid, authorityRunId: " " },
    { ...valid, authorityRunId: "cut-run" },
    // The owner is the Runner's own identity, and the settle is Pi's.
    { ...valid, lostBoxOwnerRunId: "other-run" },
    { ...valid, provider: "codex" as const },
    // The vanished turn is named, or no closure can be bound to it.
    { ...valid, lostBoxVanishedTurnId: undefined },
    { ...valid, lostBoxVanishedTurnId: " " },
    // A held result is a settle's option, and names the filed proposal's disposition.
    { ...valid, lostBoxHeldResult: { proposalDisposition: "" } },
    { ...valid, lostBoxHeldResult: { proposalDisposition: " " } },
    { ...valid, lostBoxHeldResult: {} as { proposalDisposition: string } },
    { ...valid, recoveryPurpose: undefined, lostBoxHeldResult: { proposalDisposition: "done" } },
    { recoveryPurpose: undefined, lostBoxHeldResult: { proposalDisposition: "done" } },
  ]) {
    expect(() => createCapabilityRunnerdCodexTransport({ ...base, ...options })).toThrow("native_runner_lost_box_settle_options_invalid");
  }
  expect(() => createCapabilityRunnerdCodexTransport({ ...base, ...valid, lostBoxHeldResult: { proposalDisposition: "done" } })).not.toThrow();
});

it("keeps a restored copy of a retired authority's journal when a resumed rotation sets it aside (never deletes it)", async () => {
  const root = await mkdtemp(join(tmpdir(), "runnerd-retired-control-plane-"));
  const prior = identity("retired");
  const desired = identity("successor");
  const controlPlaneState = { schema: "paperclip.runner.durable.control-plane-state.v1", identity: prior, ackedSourceSeq: 7 };
  let runnerState: Record<string, unknown> | null = { schema: "paperclip.runner.durable.state.v1", ...prior, lifecycle: "suspended" };
  let archived: Record<string, unknown> | null = null;
  const archive = {
    read: async () => { if (!runnerState) throw new Error("runner state moved"); return runnerState; },
    archive: async () => { if (runnerState) { archived = runnerState; runnerState = null; } return archived!; },
  };
  const { runnerdRecoveryInternals } = await import("./runnerd-codex-transport.js");
  try {
    await mkdir(join(root, "control-plane"), { recursive: true });
    await writeFile(join(root, "control-plane", "control-plane-state.json"), JSON.stringify(controlPlaneState));
    await runnerdRecoveryInternals.rotateAuthorityEpoch(root, controlPlaneState, desired, archive);
    // A retry's preparation restores the retired run's controller checkpoint into the root (other bytes, same authority).
    const restored = JSON.stringify({ schema: controlPlaneState.schema, identity: prior }, null, 2);
    await mkdir(join(root, "control-plane"), { recursive: true });
    await writeFile(join(root, "control-plane", "control-plane-state.json"), restored);
    await expect(runnerdRecoveryInternals.rotateAuthorityEpoch(root, controlPlaneState, desired, archive)).resolves.toEqual(controlPlaneState);
    await expect(readFile(join(root, "control-plane", "control-plane-state.json"), "utf8")).rejects.toMatchObject({ code: "ENOENT" });
    // The restored copy is set aside whole, outside authority-epochs (which holds only epoch archives).
    const epochKeys = await readdir(join(root, "retired-control-planes"));
    expect(epochKeys).toHaveLength(1);
    expect(epochKeys[0]).toMatch(/^[a-f0-9]{24}$/);
    expect(await readdir(join(root, "authority-epochs"))).toContain(`epoch-${epochKeys[0]}`);
    const copies = await readdir(join(root, "retired-control-planes", epochKeys[0]!));
    expect(copies).toHaveLength(1);
    expect(copies[0]).toMatch(/^\d+-[0-9a-f-]{36}$/);
    expect(await readFile(join(root, "retired-control-planes", epochKeys[0]!, copies[0]!, "control-plane", "control-plane-state.json"), "utf8")).toBe(restored);
    expect((await readdir(join(root, "authority-epochs"))).every(entry => entry.startsWith("epoch-"))).toBe(true);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

it("keeps the unattached successor's journal when a relaunch rotation is reverted (never deletes it)", async () => {
  const root = await mkdtemp(join(tmpdir(), "runnerd-retired-revert-"));
  const prior = identity("source");
  const desired = identity("unattached");
  const source = { schema: "paperclip.runner.durable.control-plane-state.v1", identity: prior };
  const { runnerdRecoveryInternals, revertUnattachedRelaunchRotation } = await import("./runnerd-codex-transport.js");
  try {
    await mkdir(join(root, "control-plane"), { recursive: true });
    await writeFile(join(root, "control-plane", "control-plane-state.json"), JSON.stringify(source));
    const unavailable = async () => { throw new Error("the host archives this state"); };
    await runnerdRecoveryInternals.rotateAuthorityEpoch(root, source, desired, { archivedByLaunch: true, read: unavailable, archive: unavailable });
    const successor = JSON.stringify({ schema: "paperclip.runner.external-control-plane-state.v1", identity: desired });
    await mkdir(join(root, "control-plane"), { recursive: true });
    await writeFile(join(root, "control-plane", "control-plane-state.json"), successor);
    expect(revertUnattachedRelaunchRotation(root, prior)).toBe(true);
    expect(JSON.parse(await readFile(join(root, "control-plane", "control-plane-state.json"), "utf8")).identity).toEqual(prior);
    const [epochKey] = await readdir(join(root, "retired-control-planes"));
    const [copy] = await readdir(join(root, "retired-control-planes", epochKey!));
    expect(await readFile(join(root, "retired-control-planes", epochKey!, copy!, "control-plane", "control-plane-state.json"), "utf8")).toBe(successor);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

it("keeps a byte-identical second copy of an archived Runner state instead of deleting it", async () => {
  const root = await mkdtemp(join(tmpdir(), "runnerd-retired-runner-state-"));
  const prior = identity("archived");
  const state = JSON.stringify({ schema: "paperclip.runner.durable.state.v1", ...prior, lifecycle: "suspended" });
  const archiveKey = "0123456789abcdef01234567";
  const { runnerdRecoveryInternals } = await import("./runnerd-codex-transport.js");
  try {
    await mkdir(join(root, "runner"), { recursive: true });
    await mkdir(join(root, "authority-epochs", `epoch-${archiveKey}`), { recursive: true });
    await writeFile(join(root, "runner", "runner-state.json"), state);
    await writeFile(join(root, "authority-epochs", `epoch-${archiveKey}`, "runner-state.json"), state);
    await runnerdRecoveryInternals.localRunnerStateArchive(root).archive({ archiveKey, priorIdentity: prior });
    await expect(readFile(join(root, "runner", "runner-state.json"), "utf8")).rejects.toMatchObject({ code: "ENOENT" });
    expect(await readFile(join(root, "authority-epochs", `epoch-${archiveKey}`, "runner-state.json"), "utf8")).toBe(state);
    const [copy] = await readdir(join(root, "retired-control-planes", archiveKey));
    expect(await readFile(join(root, "retired-control-planes", archiveKey, copy!, "runner-state.json"), "utf8")).toBe(state);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
