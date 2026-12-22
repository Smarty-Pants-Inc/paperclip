// Fork-only: a Runner can end itself after its provider's turn completed and
// before it recorded that end (its usage accounting never got quiet). Its
// replacement restores no provider and reports nothing. The controller must
// end that turn: from its result when it has one, else as a restart loss that
// the same conversation continues. A turn a provider still runs is left alone.
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo, Socket } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { expect, it, vi } from "vitest";
import { createRunnerdNativeSessionBackend } from "../backends/codex-native-backend.js";
import type { NativeExecutionInputV1 } from "../contracts/native-execution.js";
import type { PersistedNativeSession } from "../contracts/native-session-backend.js";
import type { DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { executeNativeSession } from "../native-session-runtime.js";
import type { PrpEvent } from "../protocol/replay-contract.js";
import { createRunnerdCodexTransport, defaultCapabilityRunnerdBinary, runnerdTurnOutcome } from "./runnerd-codex-transport.js";

const fixture = resolve(import.meta.dirname, "../../test/fixtures/fake-late-accounting-codex-app-server.mjs");
const RESTORED = "runner process restored its durable PRP session";
const ACCOUNTING_FAILED = "failed to retain completed Codex accounting";
const QUIET_MS = 400;

type FirstTurn = "result" | "no-result" | "working" | "open-finish" | "open-block" | "open-step" | "live-step";
interface RunOptions {
  tools?: Pick<NonNullable<Parameters<typeof createRunnerdNativeSessionBackend>[1]>, "completionFeedback" | "dynamicTools" | "dynamicToolHandler">;
  quietMs?: number;
  bounds?: NonNullable<Parameters<typeof createRunnerdCodexTransport>[0]>["openTurnBounds"];
  /** What happens to the Runner when the controller sends the stop of the open turn: its connection is cut, or it freezes. */
  atStop?: "cut" | "freeze";
  /** The replacement freezes when the controller first asks whether it has a provider. */
  freezeAtQuestion?: boolean;
}

async function withRun(firstTurn: FirstTurn, provider: "codex" | "pi_rpc", body: (run: {
  completion: Promise<Awaited<ReturnType<typeof executeNativeSession>>>;
  events: PrpEvent[];
  checkpoints: PersistedNativeSession[];
  diagnostics: string[];
  /** When the controller committed each command's result. */
  completedAt: ReadonlyMap<string, number>;
  journal(): DurablePrpControlPlane["store"]["state"];
  provider(): Promise<{ threadId: string; processes: number; turns: Record<string, string>; resumed: string[] }>;
  killRunner(): void;
  /** When `atStop` happened, and letting a cut Runner connect again. */
  stopSentAt(): number | null;
  reconnect(): void;
  /** Lets a Runner that froze at the question go on. */
  thaw(): void;
}) => Promise<void>, options: RunOptions = {}): Promise<void> {
  const root = await mkdtemp(join(tmpdir(), "runnerd-replaced-runner-open-turn-"));
  const id = randomUUID();
  const identity = { runnerInstanceId: "runner-open-turn", environmentLeaseId: "lease-open-turn", runId: `run-open-turn-${id}`,
    normalizedSessionId: `session-open-turn-${id}`, turnId: "turn-open-turn", itemId: "item-open-turn" };
  const execution: NativeExecutionInputV1 = {
    schema: "paperclip.native-execution-input.v1",
    binding: { runId: identity.runId, companyId: "company-open-turn", issueId: `issue-open-turn-${id}`, agentId: "agent-open-turn", executionWorkspaceId: "workspace-open-turn" },
    session: { normalizedSessionId: identity.normalizedSessionId, driverKind: provider === "codex" ? "codex_app_server" : "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
    task: { identifier: "TEST-1", title: "Finish checks", description: null, prompt: "Finish the request.", workMode: "standard" },
    workspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null },
    provider: provider === "codex" ? { kind: "codex", model: null } : { kind: "pi_rpc", model: "fixture/no-model" },
    completionContract: { id: "contract-open-turn", sha256: "digest", schemaVersion: "paperclip.completion-contract.v1", contract: {
      revision: "1", objective: "Finish checks", criteria: [{ id: "checks", requirement: "Check the outcome" }],
    } },
    interactionResponses: [], credentialBindings: [],
  };
  const providerState = join(root, "provider.json");
  const piProxyPath = join(root, "pi-proxy");
  if (provider === "pi_rpc") {
    const command = [process.execPath, fixture, providerState, firstTurn].map(part => `'${part.replaceAll("'", "'\\''")}'`).join(" ");
    await writeFile(piProxyPath, `#!/bin/sh\nexec ${command}\n`, { mode: 0o700 });
  }
  const events: PrpEvent[] = [];
  const checkpoints: PersistedNativeSession[] = [];
  const diagnostics: string[] = [];
  const completedAt = new Map<string, number>();
  let core: DurablePrpControlPlane | null = null;
  const sockets = new Set<Socket>();
  let cutOff = false, stopSentAt: number | null = null, frozen = false;
  const server = createServer();
  server.on("upgrade", (request, socket: Socket, head) => {
    if (cutOff || core === null) { socket.destroy(); return; }
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
    core.handleUpgrade(request, socket, "/runner", head);
  });
  await new Promise<void>(listening => server.listen(0, "127.0.0.1", listening));
  const bundle = createRunnerdCodexTransport({
    runnerBinary: defaultCapabilityRunnerdBinary(),
    codexCommand: process.execPath, codexArgs: [fixture, providerState, firstTurn],
    ...(provider === "pi_rpc" ? { provider, piProxyPath } : {}),
    stateDirectory: root, prpIdentity: identity,
    runnerReconnectGraceMs: 10_000, replacedRunnerTurnQuietMs: options.quietMs ?? QUIET_MS,
    openTurnBounds: options.bounds,
    onDiagnostic: message => { diagnostics.push(message); },
    controlPlaneRegistration: async registered => {
      core = registered;
      registered.onReadableStateChange(() => {
        for (const command of registered.store.state.commands) {
          if (options.freezeAtQuestion && !frozen && command.type === "session.snapshot" && diagnostics.includes(RESTORED)) {
            frozen = true;
            process.kill(bundle.evidence().runnerPid!, "SIGSTOP");
          }
          if (options.atStop && stopSentAt === null && command.commandId.startsWith("command_open_turn_stop_")) {
            stopSentAt = Date.now();
            if (options.atStop === "freeze") process.kill(bundle.evidence().runnerPid!, "SIGSTOP");
            else {
              cutOff = true;
              for (const socket of sockets) socket.destroy();
            }
          }
          if (command.status === "completed" && !completedAt.has(command.commandId)) completedAt.set(command.commandId, Date.now());
        }
      });
      return { connectUrl: `ws://127.0.0.1:${(server.address() as AddressInfo).port}/runner`, release: () => undefined };
    },
  });
  const completion = executeNativeSession({
    input: execution,
    backend: createRunnerdNativeSessionBackend(execution, { ...options.tools, runnerInstanceId: identity.runnerInstanceId, transportFactory: () => bundle.transport }),
    runnerInstanceId: identity.runnerInstanceId, controlPlaneInstanceId: "controller-open-turn", timeoutMs: 25_000,
    controlPlane: {
      async openRun() {},
      async checkpointSession(snapshot) { checkpoints.push(structuredClone(snapshot)); },
      async appendEvent(event) {
        if (!("sourceSeq" in event)) throw new Error("Expected a durable PRP event");
        events.push(event);
        return { cursor: events.length, highestContiguousSourceSeq: event.sourceSeq, disposition: "committed" };
      },
      async replayEvents(request) {
        const source = events.filter(event => event.sourceInstanceId === request.sourceInstanceId);
        return { events: source.filter(event => event.sourceSeq > request.afterSourceSeq), highestContiguousSourceSeq: source.at(-1)?.sourceSeq ?? 0 };
      },
      async completeRun() {},
    },
  });
  completion.catch(() => undefined);
  try {
    await body({
      completion, events, checkpoints, diagnostics, completedAt,
      journal: () => core!.store.state,
      provider: async () => JSON.parse(await readFile(providerState, "utf8")),
      killRunner: () => { process.kill(bundle.evidence().runnerPid!, "SIGKILL"); },
      stopSentAt: () => stopSentAt,
      reconnect: () => { cutOff = false; },
      thaw: () => { process.kill(bundle.evidence().runnerPid!, "SIGCONT"); },
    });
  } finally {
    await bundle.transport.close().catch(() => undefined);
    const { runnerPid, providerPid } = bundle.evidence();
    for (const pid of [runnerPid, providerPid]) if (pid) { try { process.kill(pid, "SIGKILL"); } catch {} }
    await completion.catch(() => undefined);
    server.close();
    await rm(root, { recursive: true, force: true });
  }
}

const count = (events: readonly PrpEvent[], eventType: string) => events.filter(event => event.eventType === eventType).length;
const answers = (events: readonly PrpEvent[]) => events
  .filter(event => event.eventType === "item.completed" && event.payload.kind === "agentMessage").map(event => event.payload.text);
const stopsOfOpenTurn = (state: DurablePrpControlPlane["store"]["state"]) => state.commands
  .filter(command => command.type === "turn.stop" && command.commandId.startsWith("command_open_turn_stop_"));

it.each(["codex", "pi_rpc"] as const)("ends a %s turn that has its result and answer when its Runner ended itself over late accounting", async provider => {
  await withRun("result", provider, async run => {
    const completed = await run.completion;
    expect(run.diagnostics.some(message => message.includes(ACCOUNTING_FAILED))).toBe(true);
    expect(run.diagnostics.filter(message => message === RESTORED)).toHaveLength(1);
    expect(completed).toMatchObject({ turnId: "late-turn-1", result: { reportedWorkDisposition: "done", summary: "Result of late-turn-1." },
      terminal: { runTerminalState: "succeeded" } });
    expect(answers(run.events)).toEqual(["Answer of late-turn-1."]);
    expect(count(run.events, "run.result.proposed")).toBe(1);
    expect(count(run.events, "turn.completed")).toBe(1);
    expect(count(run.events, "turn.failed")).toBe(0);
    expect(count(run.events, "run.terminal")).toBe(1);
    // The Runner's journal holds the accepted finish call but no proposed
    // result, so alone it calls the stopped turn lost. The result this run's
    // driver holds for exactly that turn makes its end a completion.
    expect(run.journal().committedEvents.some(event => event.eventType === "run.result.proposed")).toBe(false);
    expect(runnerdTurnOutcome(run.journal(), "late-turn-1")).toMatchObject({ recorded: false,
      terminal: { status: "failed", error: { code: "provider_turn_lost_on_restore", recoverable: true } } });
    // The finished turn is neither run again nor resumed.
    expect(await run.provider()).toMatchObject({ processes: 1, turns: { "late-turn-1": "completed" } });
    const [stop, ...others] = stopsOfOpenTurn(run.journal());
    expect(others).toEqual([]);
    // The quiet time starts only when the replacement reported that no
    // provider process holds the turn, not at the last event before that.
    const reports = run.journal().commands.filter(command => command.type === "session.snapshot" && command.controllerSeq < stop!.controllerSeq);
    expect(reports).toHaveLength(2);
    expect(Date.parse(stop!.issuedAt) - run.completedAt.get(reports[0]!.commandId)!).toBeGreaterThanOrEqual(QUIET_MS);
    // The saved conversation names the settled turn and no open one.
    expect(run.checkpoints.at(-1)).toMatchObject({ sessionId: "late-accounting-thread", semanticResult: { summary: "Result of late-turn-1." } });
    expect(run.checkpoints.at(-1)!.activeTurnId ?? null).toBeNull();
  });
}, 60_000);

it.each(["codex", "pi_rpc"] as const)("continues the same %s conversation when the turn its Runner left open has no result", async provider => {
  await withRun("no-result", provider, async run => {
    const completed = await run.completion;
    expect(run.diagnostics.some(message => message.includes(ACCOUNTING_FAILED))).toBe(true);
    const failed = run.events.filter(event => event.eventType === "turn.failed");
    expect(failed).toHaveLength(1);
    expect(failed[0]).toMatchObject({ turnId: "late-turn-1", payload: { error: { code: "provider_turn_lost_on_restore", recoverable: true } } });
    expect(completed).toMatchObject({ turnId: "late-turn-2", result: { summary: "Result of late-turn-2." }, terminal: { runTerminalState: "succeeded" } });
    expect(answers(run.events)).toEqual(["Answer of late-turn-1.", "Answer of late-turn-2."]);
    expect(await run.provider()).toMatchObject({ processes: 2, resumed: ["late-accounting-thread"],
      turns: { "late-turn-1": "completed", "late-turn-2": "completed" } });
    expect(stopsOfOpenTurn(run.journal())).toHaveLength(1);
  });
}, 60_000);

it("ends the open turn once when the replacement is lost and replaced too", async () => {
  await withRun("result", "codex", async run => {
    await vi.waitFor(() => expect(run.diagnostics.filter(message => message === RESTORED)).toHaveLength(1), { timeout: 20_000 });
    run.killRunner();
    const completed = await run.completion;
    expect(run.diagnostics.filter(message => message === RESTORED)).toHaveLength(2);
    expect(completed).toMatchObject({ turnId: "late-turn-1", result: { summary: "Result of late-turn-1." }, terminal: { runTerminalState: "succeeded" } });
    expect(answers(run.events)).toEqual(["Answer of late-turn-1."]);
    expect(count(run.events, "turn.completed")).toBe(1);
    expect(stopsOfOpenTurn(run.journal())).toHaveLength(1);
    expect(await run.provider()).toMatchObject({ processes: 1 });
  });
}, 60_000);

it("never stops a turn the replacement's provider still runs, however long it is quiet", async () => {
  await withRun("working", "codex", async run => {
    await vi.waitFor(() => expect(count(run.events, "turn.started")).toBe(1), { timeout: 20_000 });
    run.killRunner();
    // The restored provider reports nothing for several quiet times, then ends its turn.
    const completed = await run.completion;
    expect(run.diagnostics.filter(message => message === RESTORED)).toHaveLength(1);
    expect(completed).toMatchObject({ turnId: "late-turn-1", result: { summary: "Result of late-turn-1." }, terminal: { runTerminalState: "succeeded" } });
    expect(count(run.events, "turn.failed")).toBe(0);
    expect(stopsOfOpenTurn(run.journal())).toEqual([]);
    expect(await run.provider()).toMatchObject({ processes: 2, turns: { "late-turn-1": "completed" } });
  });
}, 60_000);

/** An answer the server works on for two seconds, and until `afterStopMs` after the open turn was stopped meanwhile. */
function slowAnswer(afterStopMs = 0) {
  let stopped!: () => void;
  const stop = new Promise<void>(resolve => { stopped = resolve; });
  const calls: string[] = [];
  return {
    calls, stopped,
    async answer(name: string) {
      calls.push(name);
      const lasts = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));
      await Promise.all([stop.then(() => lasts(afterStopMs)), lasts(2_000)]);
    },
  };
}
const recordStep = { dynamicTools: [{ name: "record_step", description: "Records one step.",
  inputSchema: { type: "object", properties: { step: { type: "string" } }, required: ["step"], additionalProperties: false } }] };
const stopIsConfirmed = (journal: () => DurablePrpControlPlane["store"]["state"]) => vi.waitFor(() => {
  expect(stopsOfOpenTurn(journal()).map(command => command.status)).toEqual(["completed"]);
}, { timeout: 20_000, interval: 20 });

it.each([["finish", "done"], ["block", "blocked"]] as const)("accepts a %s the server was still checking when the open turn was stopped, also after the limit for other calls", async (operation, disposition) => {
  const slow = slowAnswer(800);
  await withRun(`open-${operation}`, "codex", async run => {
    await vi.waitFor(() => expect(slow.calls).toHaveLength(1), { timeout: 20_000 });
    await stopIsConfirmed(run.journal);
    slow.stopped();
    const completed = await run.completion;
    expect(run.diagnostics.some(message => message.includes(ACCOUNTING_FAILED))).toBe(true);
    expect(run.events.map(event => event.eventType).filter(type => ["run.result.proposed", "turn.completed", "turn.failed"].includes(type)))
      .toEqual(["run.result.proposed", "turn.completed"]);
    expect(completed).toMatchObject({ turnId: "late-turn-1", result: { reportedWorkDisposition: disposition, summary: "Result of late-turn-1." } });
    // Finished work is not started again.
    expect(slow.calls).toEqual([operation]);
    expect(await run.provider()).toMatchObject({ processes: 1, turns: { "late-turn-1": "completed" } });
  }, { bounds: { answerMs: 300 }, tools: { completionFeedback: async () => { await slow.answer(operation); return "Accepted."; } } });
}, 60_000);

it("ends the open turn after the answer of a tool the server was still working on", async () => {
  const slow = slowAnswer();
  await withRun("open-step", "codex", async run => {
    await vi.waitFor(() => expect(slow.calls).toHaveLength(1), { timeout: 20_000 });
    await stopIsConfirmed(run.journal);
    slow.stopped();
    const completed = await run.completion;
    expect(run.diagnostics.some(message => message.includes(ACCOUNTING_FAILED))).toBe(true);
    // The turn that continues the conversation starts when the step's outcome is known.
    const step = (event: PrpEvent) => event.payload.kind === "dynamicToolCall" ? `${event.eventType} step` : event.eventType;
    expect(run.events.map(step).filter(type => ["item.started step", "item.completed step", "turn.failed", "turn.started"].includes(type)))
      .toEqual(["turn.started", "item.started step", "item.completed step", "turn.failed", "turn.started"]);
    expect(slow.calls).toEqual(["record_step"]);
    expect(completed).toMatchObject({ turnId: "late-turn-2", terminal: { runTerminalState: "succeeded" } });
  }, { tools: { ...recordStep, dynamicToolHandler: async call => { await slow.answer(call.tool); return { recorded: true }; } } });
}, 60_000);

it("keeps an answer that is ready before the open turn is stopped until the Runner can take it", async () => {
  let answered!: () => void;
  const answer = new Promise<void>(resolve => { answered = resolve; });
  await withRun("open-step", "codex", async run => {
    await vi.waitFor(() => expect(run.diagnostics).toContain(RESTORED), { timeout: 20_000 });
    answered();
    const completed = await run.completion;
    const [stop] = stopsOfOpenTurn(run.journal());
    const saved = run.journal().commands.find(command => command.type === "semantic_tool.result" && command.payload.callId === "step-late-turn-1");
    expect(saved).toMatchObject({ status: "completed" });
    expect(saved!.controllerSeq).toBeGreaterThan(stop!.controllerSeq);
    expect(completed).toMatchObject({ turnId: "late-turn-2", terminal: { runTerminalState: "succeeded" } });
  }, { quietMs: 1_500, tools: { ...recordStep, dynamicToolHandler: async () => { await answer; return { recorded: true }; } } });
}, 60_000);

it("ends the open turn without an answer that never comes", async () => {
  let release!: () => void;
  const never = new Promise<void>(resolve => { release = resolve; });
  await withRun("open-step", "codex", async run => {
    // The Runner starts no further turn while the call is open, so the run fails and says so.
    try { await expect(run.completion).rejects.toThrow(/tool calls are active \(pending: 1 \[record_step/); } finally { release(); }
    expect(count(run.events, "turn.failed")).toBe(1);
    expect(run.diagnostics.filter(message => message.includes("waited too long for the answer to a Paperclip call"))).toHaveLength(1);
  }, { bounds: { answerMs: 300 }, tools: { ...recordStep, dynamicToolHandler: async () => { await never; return { recorded: true }; } } });
}, 60_000);

it("does not count the time a Runner is cut off while it owes the answer to the stop", async () => {
  await withRun("result", "codex", async run => {
    await vi.waitFor(() => expect(Date.now() - (run.stopSentAt() ?? Infinity)).toBeGreaterThan(1_500), { timeout: 20_000 });
    expect(stopsOfOpenTurn(run.journal()).map(command => command.status)).toEqual(["pending"]);
    run.reconnect();
    expect(await run.completion).toMatchObject({ turnId: "late-turn-1", result: { summary: "Result of late-turn-1." }, terminal: { runTerminalState: "succeeded" } });
    expect(stopsOfOpenTurn(run.journal())).toHaveLength(1);
    expect(count(run.events, "turn.completed")).toBe(1);
  }, { atStop: "cut", bounds: { stopConnectedMs: 1_000 } });
}, 60_000);

it("ends the open turn once when the Runner is lost while it owes the answer to the stop", async () => {
  await withRun("result", "codex", async run => {
    await vi.waitFor(() => expect(run.stopSentAt()).not.toBeNull(), { timeout: 20_000 });
    run.killRunner();
    run.reconnect();
    expect(await run.completion).toMatchObject({ turnId: "late-turn-1", terminal: { runTerminalState: "succeeded" } });
    expect(run.diagnostics.filter(message => message === RESTORED)).toHaveLength(2);
    expect(stopsOfOpenTurn(run.journal())).toHaveLength(1);
    expect(count(run.events, "turn.completed")).toBe(1);
  }, { atStop: "cut" });
}, 60_000);

it.each([
  ["stays cut off", { atStop: "cut", bounds: { stopTotalMs: 1_000 } }],
  ["is connected and does not answer", { atStop: "freeze", bounds: { stopConnectedMs: 1_000 } }],
] as const)("fails the run with a named error when the Runner %s after the stop was sent", async (_name, options) => {
  await withRun("result", "codex", async run => {
    await expect(run.completion).rejects.toThrow("a replaced runner left its turn open and it could not be ended: the runner did not answer in time");
    expect(stopsOfOpenTurn(run.journal()).map(command => command.status)).toEqual(["pending"]);
  }, options);
}, 60_000);

it("gives a provider that still runs its answer when the Runner is slow to say that it has one", async () => {
  let answered!: () => void;
  const answer = new Promise<void>(resolve => { answered = resolve; });
  const calls: string[] = [];
  await withRun("live-step", "codex", async run => {
    await vi.waitFor(() => expect(calls).toHaveLength(1), { timeout: 20_000 });
    run.killRunner();
    const question = () => run.journal().commands.find(command => command.type === "session.snapshot");
    await vi.waitFor(() => expect(question()).toBeDefined(), { timeout: 20_000 });
    answered();
    await vi.waitFor(() => expect(run.journal().commands.filter(command => command.type === "semantic_tool.result")).toHaveLength(1), { timeout: 5_000 });
    expect(question()).toMatchObject({ status: "pending" });
    run.thaw();
    expect(await run.completion).toMatchObject({ turnId: "late-turn-1", terminal: { runTerminalState: "succeeded" } });
    expect(calls).toEqual(["record_step"]);
    expect(stopsOfOpenTurn(run.journal())).toEqual([]);
  }, { freezeAtQuestion: true, bounds: { questionMs: 500 },
    tools: { ...recordStep, dynamicToolHandler: async call => { calls.push(call.tool); await answer; return { recorded: true }; } } });
}, 60_000);
