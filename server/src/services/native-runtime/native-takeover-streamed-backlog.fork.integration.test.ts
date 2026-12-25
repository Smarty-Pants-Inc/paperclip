// Two servers and one database: the second takes a run over in the middle of a turn. The Runner went on in between, and what it
// kept is mostly small streamed pieces of text. The task's record holds everything once. The real Runner, its provider scripted.
import { randomUUID } from "node:crypto";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { expect } from "vitest";
import { codexSemanticToolSpecs } from "@paperclipai/paperclip-runner";
import { completionContracts, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, processAlive, realProcessIt, stopOwnedProcessGroup, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { canonicalNativeRuntimeContextDigest, createNativeSessionBackend, createRunnerdCodexTransport, executeNativeSession, type DurablePrpControlPlane, type PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { registerNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { appliedRunnerEventIds, recordedRunnerTurnItemIds, recordRunnerJournalGap, runnerApplicationFrontier } from "./runner-turn-frontier.js";

const provider = resolve(import.meta.dirname, "../../../../packages/paperclip-runner/test/fixtures/fake-streaming-codex-app-server.mjs");
const numbers = (text: unknown) => (String(text).match(/<\d+>/g) ?? []).map(number => Number(number.slice(1, -1)));
const pieces = (events: PrpEvent[]) => events.flatMap(event => event.eventType === "item.delta" ? numbers(event.payload.text)
  : event.eventType === "tool.execution.progressed" ? numbers(event.payload.output) : []);
const upTo = (count: number) => Array.from({ length: count }, (_, index) => index);

/** The limit counts from the last thing that moved: a debug Runner on a full machine takes its time over so much. */
async function waitWhileItMoves(description: string, look: () => Promise<{ done: boolean; at: string }>, pauseMs = 25, stillMs = 60_000): Promise<void> {
  for (let at: string | null = null, moved = Date.now(); ;) {
    const seen = await look();
    if (seen.done) return;
    if (seen.at !== at) { at = seen.at; moved = Date.now(); }
    else if (Date.now() - moved > stillMs) throw new Error(`Waited for ${description}, and nothing moved for ${stillMs / 1_000} seconds`);
    await new Promise<void>(resolve => setTimeout(resolve, pauseMs));
  }
}

describeEmbeddedPostgres("a second server takes a run over in the middle of a turn", () => {
  const environment = nativeRestartFixture();

  const bytes = 24, perItem = 100, parts = [{ pieces: 400, by: "message" }, { pieces: 2_300, by: "message" }, { pieces: 200, by: "both" }];
  const count = 2_900;

  // The journal of a run that goes on in a kept conversation begins with a run.attach.
  realProcessIt.each(["first", "second"])("and the record of the conversation's %s run holds everything once", async (ordinal) => {
    const kept = ordinal === "second";
    const { companyId, agentId, runtimeRoot, successor } = environment.current;
    const fixture = await environment.seedRun(`TAKEOVER-${randomUUID()}`);
    const { db, issueId, runId, native } = fixture;
    const root = join(runtimeRoot, `session-${native.normalizedSessionId}`), home = join(runtimeRoot, `home-${native.normalizedSessionId}`), gates = join(home, "gates"), stateDirectory = join(home, "state");
    await mkdir(root, { recursive: true });
    await mkdir(home);
    await mkdir(gates);
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Complete only the controlled fixture task.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution = buildNativeExecutionInput({ companyId, agentId, runId, provider: "codex",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Work for a while.", workspace: { id: runId, cwd: root, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...fixture.preparedProfile, nativeExecutionInput: execution } }).where(eq(heartbeatRuns.id, runId));
    const finish = { reportedWorkDisposition: "done", summary: "Completed.", completionClaim: { contractRevision: execution.completionContract.contract.revision,
      objectiveSatisfied: true, criteria: execution.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })),
      remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] };
    const base = environment.transportOptions(fixture, stateDirectory);
    const binding = { companyId, issueId, runId }, runnerInstanceId = native.runnerInstanceId;
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));

    const providerOptions = { codexCommand: process.execPath, codexArgs: [provider, gates, JSON.stringify({ workTurn: kept ? 2 : 1, bytes, perItem, parts, finish })],
      environment: { CODEX_HOME: home, PATH: process.env.PATH }, sourceCodexHome: home, runtimeContext, runnerRuntimeContext: runtimeContext };
    let conversation: { sessionId: string; providerSessionId: string } | null = null;
    if (kept) {
      const earlierRunId = randomUUID();
      let earlierCore!: DurablePrpControlPlane;
      const earlier = createRunnerdCodexTransport({ ...base, ...providerOptions,
        prpIdentity: { ...base.prpIdentity, runId: earlierRunId, turnId: `turn-${earlierRunId}`, itemId: `item-${earlierRunId}` },
        controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId: earlierRunId, authority: earlierCore = authority }) });
      const thread = (await earlier.transport.request("thread/start", { cwd: root, dynamicTools: codexSemanticToolSpecs(),
        baseInstructions: runtimeContext.prompt.text })).thread as { id: string; sessionId: string };
      await earlier.transport.request("turn/start", { input: [{ type: "text", text: "Say hello." }] });
      await waitForCondition("the earlier run's turn", () => earlierCore.store.state.committedEvents.some(event => event.eventType === "turn.completed"));
      await earlier.transport.close();
      conversation = { sessionId: thread.id, providerSessionId: thread.sessionId };
    }

    /** One server: its own lease, its own connection to the Runner, and the product's own way from the Runner to the database. */
    const abandoned = new AbortController();
    const serve = async (adopt?: { pid: number; processGroupId: number | null; startedAt: string }) => {
      const bootId = randomUUID(), leaseOwner = randomUUID();
      await db.update(nativeRunFinalizations).set({ controllerBootId: bootId, controllerGeneration: adopt ? 2 : 1, leaseOwner,
        leaseExpiresAt: new Date(Date.now() + 600_000) }).where(eq(nativeRunFinalizations.runId, runId));
      const port = new PaperclipControlPlanePort(db, { ...binding, agentId, sessionId: native.normalizedSessionId, sourceInstanceId: runnerInstanceId,
        controlPlaneSourceInstanceId: `${runnerInstanceId}:control`, completionContractId: run!.completionContractId!,
        completionContractSha256: run!.completionContractSha256! } as never);
      const persistedSession = adopt ? await port.loadSessionCheckpoint() : conversation && {
        schema: "paperclip.native-session-checkpoint.v1", backendKind: "runner", driverKind: "codex_app_server", ...conversation, workingDirectory: root,
        activeTurnId: null, pendingRuntimeRequests: [], identity: { ...binding, agentId, sessionId: native.normalizedSessionId } };
      let core!: DurablePrpControlPlane, bundle!: ReturnType<typeof createRunnerdCodexTransport>;
      const backend = createNativeSessionBackend(execution, { runnerInstanceId, environment: { CODEX_HOME: home, PATH: process.env.PATH },
        codexTransportFactory: (recovery?: { persistedSession?: { activeTurnId?: string | null } }) => { bundle = createRunnerdCodexTransport({ ...base, ...providerOptions,
          runnerReconnectGraceMs: 120_000,
          controlPlaneRegistration: async (authority: DurablePrpControlPlane) => {
            core = authority;
            await registerNativeRunnerCheckpoint({ db, authority, bootId, binding, authorityRunId: runId });
            return registerRunnerPrpAuthority({ companyId, runId, authority });
          },
          ...(persistedSession ? { resumeDynamicTools: [], resumeActiveTurnId: recovery?.persistedSession?.activeTurnId ?? null,
            resumeProviderSession: recovery?.persistedSession } : {}),
          ...(adopt ? {
            applicationFrontier: () => runnerApplicationFrontier(db, binding, runnerInstanceId),
            appliedRunnerEvents: (after: number) => appliedRunnerEventIds(db, binding, runnerInstanceId, after),
            recordedTurnItemIds: (turnId: string, itemIds: readonly string[]) => recordedRunnerTurnItemIds(db, binding, turnId, itemIds),
            onJournalGap: (gap: { from: number; through: number }) => void recordRunnerJournalGap(db, { ...binding, agentId }, runnerInstanceId, gap),
            runnerProcessLauncher: () => { throw new Error("duplicate runner spawn attempted"); },
            adoptExistingRunner: { ...adopt, signal: () => true, isAlive: () => processAlive(adopt.pid) },
          } : {}),
        } as never); return bundle.transport; } } as never);
      const outcome = executeNativeSession({ input: execution, backend, controlPlane: port, runnerInstanceId, controlPlaneInstanceId: `${runnerInstanceId}:control`,
        timeoutMs: 120_000, ...(persistedSession ? { persistedSession } : {}), ...(adopt ? { retainedRunnerReattachment: true } : { signal: abandoned.signal }) } as never)
        .then(result => ({ result, error: null }), (error: Error) => ({ result: null, error }));
      return { outcome, core: () => core, bundle: () => bundle };
    };
    const rows = async () => (await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq)))
      .flatMap(row => row.payload?.prpEvent ? [row.payload.prpEvent as PrpEvent] : []);
    let pid: number | null = null;
    try {
      await writeFile(join(gates, "part-0"), "");
      const first = await serve();
      await Promise.race([first.outcome.then(({ error }) => { throw error ?? new Error("the first server's run has ended"); }),
        waitWhileItMoves("the transcript to be in the middle of the first part", async () => {
          const written = (await rows()).filter(event => event.eventType === "item.delta").length;
          return { done: written > 150, at: `${written}` };
        })]);
      expect(first.core().store.state.commands.some(command => command.type === "run.attach")).toBe(kept);
      const { runnerPid, runnerProcessGroupId } = first.bundle().evidence(), { startedAt } = first.bundle().transport.processInfo!();
      pid = runnerPid;
      // This server is gone, in the middle of its writes; the Runner goes on.
      await first.bundle().detachControllerForRestart();
      const acknowledged = pieces(first.core().store.state.committedEvents.map(event => event.envelope.payload as PrpEvent));
      await writeFile(join(gates, "part-1"), "");
      await waitWhileItMoves("the Runner to keep what its provider wrote", async () => {
        const { outbox } = JSON.parse(await readFile(join(stateDirectory, "runner", "runner-state.json"), "utf8")) as { outbox: unknown[] };
        const newest = JSON.stringify(outbox.slice(-2));
        return { done: newest.includes("<2699>"), at: `${outbox.length} ${newest}` };
      }, 250); // Reading so much without a pause would take the processor from the Runner.
      await rm(join(stateDirectory, "control-plane"), { recursive: true, force: true });
      await restoreNativeRunnerCheckpoint(db, binding, stateDirectory, native.normalizedSessionId);
      // The transcript can be ahead of the Runner's receipt: the streamed events it holds after any point are named, and no others.
      const deliveries = (await rows()).filter(event => event.sourceInstanceId === runnerInstanceId).flatMap(event => event.runnerDelivery ? [event.runnerDelivery] : []);
      const newest = deliveries.at(-1)!.sourceSeq;
      for (const after of [newest, newest - 1, newest - 40, 0]) {
        expect(new Set(await appliedRunnerEventIds(db, binding, runnerInstanceId, after)))
          .toEqual(new Set(deliveries.filter(delivery => delivery.sourceSeq > after).map(delivery => delivery.sourceEventId)));
      }
      const adopted = { pid: pid!, processGroupId: runnerProcessGroupId, startedAt };
      let second = await serve(adopted);
      await writeFile(join(gates, "part-2"), "");
      let { result, error } = await second.outcome;
      // A debug Runner on a full machine can need more than a command's 30 seconds for its receipts of so much. A server tries again, and goes on from there.
      for (let tried = 1; tried < 3 && error?.message.includes("session.snapshot timed out"); tried += 1) {
        await second.bundle().detachControllerForRestart();
        acknowledged.push(...pieces(second.core().store.state.committedEvents.map(event => event.envelope.payload as PrpEvent)));
        await rm(join(stateDirectory, "control-plane"), { recursive: true, force: true });
        await restoreNativeRunnerCheckpoint(db, binding, stateDirectory, native.normalizedSessionId);
        second = await serve(adopted);
        ({ result, error } = await second.outcome);
      }
      if (error) throw error;
      expect(result).toMatchObject({ terminal: { runTerminalState: "succeeded" } });

      const record = await rows();
      // One record without a gap for each of its two writers.
      for (const writer of new Set(record.map(event => event.sourceInstanceId))) {
        const written = record.filter(event => event.sourceInstanceId === writer);
        expect(written.map(event => event.sourceSeq)).toEqual(written.map((_, index) => index + 1));
      }
      // Every message and every command, whole and once, in order.
      const text = record.filter(event => event.eventType === "item.completed" && event.payload.kind === "agentMessage").map(event => numbers(event.payload.text)).filter(held => held.length > 0);
      expect(text.flat()).toEqual(upTo(count - perItem));
      expect(record.filter(event => event.eventType === "tool.execution.completed").map(event => numbers(event.payload.output)[0])).toEqual([undefined, count - perItem]);
      expect(record.filter(event => event.eventType === "turn.started" || event.eventType === "turn.completed").map(event => event.eventType)).toEqual(["turn.started", "turn.completed"]);
      // The streamed pieces come once and in order as well. No checkpoint keeps them: of those the first server had acknowledged, some can be missing.
      const streamed = pieces(record), there = new Set(streamed);
      expect(streamed).toEqual([...there].sort((a, b) => a - b));
      const missing = upTo(count).filter(piece => !there.has(piece));
      expect(missing.filter(piece => !acknowledged.includes(piece))).toEqual([]);
      // The journal held everything here. Where it doesn't, the run's own record says so.
      const gapRows = () => db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "native.journal_gap")));
      expect(await gapRows()).toEqual([]);
      await recordRunnerJournalGap(db, { ...binding, agentId }, runnerInstanceId, { from: 502, through: 2_209 });
      expect(await gapRows()).toMatchObject([{ companyId, agentId, level: "warn", message: expect.stringContaining("502 to 2209"),
        payload: { runnerInstanceId, fromSourceSeq: 502, throughSourceSeq: 2_209 } }]);
      expect(await runnerApplicationFrontier(db, binding, runnerInstanceId), "it is no event of the Runner's").toMatchObject({ sourceSeq: expect.any(Number) });
    } finally {
      abandoned.abort(new Error("the first server is gone"));
      await stopOwnedProcessGroup(pid, stateDirectory).catch(() => undefined);
      await db.$client.end();
    }
  }, 480_000);
});
