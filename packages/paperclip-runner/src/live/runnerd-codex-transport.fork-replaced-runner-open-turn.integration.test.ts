// Fork-only: a Runner can end itself after its provider's turn completed and
// before it recorded that end (its usage accounting never got quiet). Its
// replacement restores no provider and reports nothing. The controller must
// end that turn: from its result when it has one, else as a restart loss that
// the same conversation continues. A turn a provider still runs is left alone.
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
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

type FirstTurn = "result" | "no-result" | "working";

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
}) => Promise<void>): Promise<void> {
  const root = await mkdtemp(join(tmpdir(), "runnerd-replaced-runner-open-turn-"));
  const identity = { runnerInstanceId: "runner-open-turn", environmentLeaseId: "lease-open-turn", runId: "run-open-turn",
    normalizedSessionId: "session-open-turn", turnId: "turn-open-turn", itemId: "item-open-turn" };
  const execution: NativeExecutionInputV1 = {
    schema: "paperclip.native-execution-input.v1",
    binding: { runId: identity.runId, companyId: "company-open-turn", issueId: "issue-open-turn", agentId: "agent-open-turn", executionWorkspaceId: "workspace-open-turn" },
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
  const bundle = createRunnerdCodexTransport({
    runnerBinary: defaultCapabilityRunnerdBinary(),
    codexCommand: process.execPath, codexArgs: [fixture, providerState, firstTurn],
    ...(provider === "pi_rpc" ? { provider, piProxyPath } : {}),
    stateDirectory: root, prpIdentity: identity,
    runnerReconnectGraceMs: 10_000, replacedRunnerTurnQuietMs: QUIET_MS,
    onDiagnostic: message => { diagnostics.push(message); },
    controlPlaneRegistration: async registered => {
      core = registered;
      registered.onReadableStateChange(() => {
        for (const command of registered.store.state.commands) {
          if (command.status === "completed" && !completedAt.has(command.commandId)) completedAt.set(command.commandId, Date.now());
        }
      });
      await registered.start();
      return { connectUrl: registered.connectUrl, release: () => undefined };
    },
  });
  const completion = executeNativeSession({
    input: execution,
    backend: createRunnerdNativeSessionBackend(execution, { runnerInstanceId: identity.runnerInstanceId, transportFactory: () => bundle.transport }),
    runnerInstanceId: identity.runnerInstanceId, controlPlaneInstanceId: "controller-open-turn", timeoutMs: 15_000,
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
    });
  } finally {
    await bundle.transport.close().catch(() => undefined);
    const { runnerPid, providerPid } = bundle.evidence();
    for (const pid of [runnerPid, providerPid]) if (pid) { try { process.kill(pid, "SIGKILL"); } catch {} }
    await completion.catch(() => undefined);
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
}, 30_000);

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
}, 30_000);

it("ends the open turn once when the replacement is lost and replaced too", async () => {
  await withRun("result", "codex", async run => {
    await vi.waitFor(() => expect(run.diagnostics.filter(message => message === RESTORED)).toHaveLength(1), { timeout: 10_000 });
    run.killRunner();
    const completed = await run.completion;
    expect(run.diagnostics.filter(message => message === RESTORED)).toHaveLength(2);
    expect(completed).toMatchObject({ turnId: "late-turn-1", result: { summary: "Result of late-turn-1." }, terminal: { runTerminalState: "succeeded" } });
    expect(answers(run.events)).toEqual(["Answer of late-turn-1."]);
    expect(count(run.events, "turn.completed")).toBe(1);
    expect(stopsOfOpenTurn(run.journal())).toHaveLength(1);
    expect(await run.provider()).toMatchObject({ processes: 1 });
  });
}, 30_000);

it("never stops a turn the replacement's provider still runs, however long it is quiet", async () => {
  await withRun("working", "codex", async run => {
    await vi.waitFor(() => expect(count(run.events, "turn.started")).toBe(1), { timeout: 10_000 });
    run.killRunner();
    // The restored provider reports nothing for several quiet times, then ends its turn.
    const completed = await run.completion;
    expect(run.diagnostics.filter(message => message === RESTORED)).toHaveLength(1);
    expect(completed).toMatchObject({ turnId: "late-turn-1", result: { summary: "Result of late-turn-1." }, terminal: { runTerminalState: "succeeded" } });
    expect(count(run.events, "turn.failed")).toBe(0);
    expect(stopsOfOpenTurn(run.journal())).toEqual([]);
    expect(await run.provider()).toMatchObject({ processes: 2, turns: { "late-turn-1": "completed" } });
  });
}, 30_000);
