// Fork: a run waits while another run of the same task works, fails, is stopped or is asked again. The state that was
// SAVED LAST is the one the next turn goes on from, for every kind of end. Creation and first claim do not order runs.
import { randomUUID } from "node:crypto";
import { appendFileSync } from "node:fs";
import { and, eq } from "drizzle-orm";
import { beforeEach, expect, it } from "vitest";
import {
  agentTaskSessions, agents, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations,
  statusDecisions, workAssessments,
} from "@paperclipai/db";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "../../__tests__/helpers/route-test-harness.js";
import { buildNativeModelEnvelope, type NativeExecutionInput, type PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { toEnvironmentLease } from "../environments.js";
import { requeueConfigurationSupersession } from "../heartbeat/configuration-supersession.js";
import { createHeartbeatRunPreparation } from "../heartbeat/run-preparation.js";
import { selectHeartbeatRuntime } from "../heartbeat/runtime-selection.js";
import { prepareHeartbeatTaskContext } from "../heartbeat/task-context.js";
import { issueService } from "../issues.js";
import { PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { applyRunnerGoalPrpEvent } from "../runner-goals.js";
import { finalizeNativeRun, recordNativeFinalizationFailure } from "./native-run-finalizer.js";
import { pinKeptRestart } from "./kept-restart-source.fork.js";
import { resolveNativeControllerRecovery } from "./native-controller-recovery.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";
import { taskSessionLinkReplaceable } from "./native-task-session-publication.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { untouchedWriter } from "./person-retry-checkpoint.fork.js";
import { preTurnRetrySession } from "./pre-turn-session.js";
import { resolveHeartbeatNativeRuntimeMode } from "./runtime-mode.js";

type End = "succeeded" | "failed" | "cancelled" | "interrupted" | "lost unsaved";
const ENDS: End[] = ["succeeded", "failed", "cancelled", "interrupted", "lost unsaved"];
const ORDERS = ["made in order", "made before the run that ran first", "put back with its old start",
  "made first and put back", "made before a Retry"] as const;
type Order = typeof ORDERS[number];
/** What the next turn says beside messages that it tells again after a turn that did not end well. */
const CUT_TURN_NOTE = "These messages may already stand in the turn that was cut.";
const count = (text: string, part: string) => text.split(part).length - 1;

describeEmbeddedPostgres("the state saved last is the one the next turn goes on from", () => {
  const ctx = useEmbeddedPostgres("paperclip-saved-last-");
  beforeEach(() => {
    const home = createIsolatedTestHome(), previous = process.env.PAPERCLIP_HOME;
    process.env.PAPERCLIP_HOME = home.home;
    return () => {
      if (previous === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = previous;
      home.cleanup();
    };
  });

  async function seed() {
    const { companyId, userId } = await seedCompanyWithBoardAccess(ctx.db, "Saved last");
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Worker", role: "engineer", status: "running",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "paperclip/first-model", piRpcThinkingLevel: "high" },
      runtimeConfig: {}, permissions: {} }).returning();
    const issueId = randomUUID();
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Count the coins", status: "in_progress", priority: "medium",
      workMode: "standard", assigneeAgentId: agent!.id, responsibleUserId: userId });
    return { companyId, userId, agentId: agent!.id, issueId, preparation: createHeartbeatRunPreparation(ctx.db) };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  const readRun = async (id: string) => (await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;
  const readPointer = async (f: Fixture) => (await ctx.db.select().from(agentTaskSessions).where(and(
    eq(agentTaskSessions.companyId, f.companyId), eq(agentTaskSessions.agentId, f.agentId),
    eq(agentTaskSessions.adapterType, "paperclip_runner"), eq(agentTaskSessions.taskKey, f.issueId))))[0];
  /** Two moments of this test are never the same millisecond. */
  const tick = async () => { const now = Date.now(); while (Date.now() <= now + 1) await new Promise(resolve => setImmediate(resolve)); };

  async function queue(f: Fixture, body: string, options: { retryOfRunId?: string } = {}) {
    const now = new Date(), id = randomUUID();
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body, createdAt: now, updatedAt: now }).returning();
    await ctx.db.insert(heartbeatRuns).values({ id, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, nativeIssueId: f.issueId,
      status: "queued", invocationSource: "automation", triggerDetail: "system", createdAt: new Date(), responsibleUserId: f.userId,
      retryOfRunId: options.retryOfRunId ?? null, contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented",
        wakeCommentId: comment!.id, wakeCommentIds: [comment!.id], source: "issue.comment" } });
    await tick();
    return id;
  }
  /** As the claim writes it: a start time that is there already stays (queue.ts). */
  async function claim(f: Fixture, id: string, when?: Date) {
    const run = await readRun(id);
    await ctx.db.update(issues).set({ status: "in_progress", executionRunId: id }).where(eq(issues.id, f.issueId));
    await ctx.db.update(heartbeatRuns).set({ status: "running", startedAt: run.startedAt ?? when ?? new Date() }).where(eq(heartbeatRuns.id, id));
    await tick();
  }
  /** Claimed, then put back into the queue by the product because the settings changed under it. */
  async function putBack(f: Fixture, id: string) {
    await claim(f, id);
    const original = await readRun(id);
    await ctx.db.update(heartbeatRuns).set({ status: "scheduled_retry", errorCode: "configuration_superseded",
      scheduledRetryReason: "configuration_superseded", scheduledRetryAt: new Date(), resultJson: { configurationSupersession: {
        attempt: 1, state: "cleanup_pending", originalProfile: original.runnerProfileJson } } }).where(eq(heartbeatRuns.id, id));
    expect(await requeueConfigurationSupersession(ctx.db, original)).toBe(true);
    await tick();
  }

  async function start(f: Fixture, runId: string) {
    const db = ctx.db, run = await readRun(runId);
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const issueContext = await f.preparation.getIssueExecutionContext(f.companyId, f.issueId);
    const context: Record<string, unknown> = { ...(run.contextSnapshot as Record<string, unknown>) };
    const pointer = await readPointer(f), taskResumeSessionId = pointer ? String(pointer.sessionParamsJson?.sessionId) : null;
    const source = taskResumeSessionId ? await findNativeSessionResumeRun(db, { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      normalizedSessionId: taskResumeSessionId, currentRunId: runId, beforeCreatedAt: run.createdAt }) : null;
    const prepared = await prepareHeartbeatTaskContext(db, { run, agent: agent!, task: { issueRef: issueContext, issueContext, context,
      taskSession: pointer ? { lastRunId: pointer.lastRunId, sessionParamsJson: pointer.sessionParamsJson, sessionDisplayId: pointer.sessionDisplayId } : null },
    policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {} },
    services: { issuesSvc: issueService(db), getPinnedSkillTestContext: f.preparation.getPinnedSkillTestContext } });
    await db.update(heartbeatRuns).set({ contextSnapshot: context }).where(eq(heartbeatRuns.id, runId));
    const [lease] = await db.insert(environmentLeases).values({ companyId: f.companyId, issueId: f.issueId, heartbeatRunId: runId }).returning();
    const profile = run.runnerProfileJson ?? {};
    const selected = await selectHeartbeatRuntime(db, { run, agent,
      nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run, enabled: true, runtimeConfig: {},
        adapterConfig: agent!.adapterConfig, agent: agent!, issue: issue!, target: null, workspaceId: null }),
      task: { issueRef: issue!, issueContext, context, ...prepared, acceptedPlanContinuationWake: false },
      session: { persistedNativeExecutionInput: (profile.nativeExecutionInput ?? null) as NativeExecutionInput | null, persistedRunnerProfile: profile,
        taskResumeSessionId, isFailedChatRunRetry: false, getFreshSessionHandoff: undefined },
      workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: process.env.PAPERCLIP_HOME!, repoUrl: null, repoRef: null, branchName: null },
        executionTarget: null, isDotRun: false, projectRepositoryPaths: [], activeEnvironmentLease: { lease: toEnvironmentLease(lease!) } },
      config: { runtimeConfig: {}, runtimeSkillEntries: [], runScopedMentionedSkillKeys: [], instructionCopy: null, agentIdentity: undefined,
        issueAssigneeOverrides: null, resolvedConfig: {}, managedAiRuntime: undefined },
      recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null }, issuesSvc: issueService(db), runtimeEnv: {},
      onAdapterEvent: async () => {}, onNativeLifecycleSelected() {}, onProviderResourceDisposition() {}, onNativeOwnershipHeld() {}, stopControllerLease() {} });
    if (!selected.selected || !selected.nativeExecution) throw new Error("expected native selection");
    const saved = ((await readRun(runId)).runnerProfileJson as Record<string, any>).sessionCheckpoint ?? null;
    // What the Runner gives the provider, by its own builder.
    const text = JSON.stringify(saved
      ? buildNativeModelEnvelope(selected.nativeExecution, { resumedSession: true }) : buildNativeModelEnvelope(selected.nativeExecution));
    return { execution: selected.nativeExecution, leaseId: lease!.id, sessionId: selected.nativeExecution.session.normalizedSessionId!, sourceId: source?.id ?? null,
      state: (saved?.lineage?.[0]?.nickname ?? null) as string | null, thread: (saved?.providerSessionId ?? null) as string | null, text };
  }

  /** The turn runs and ends through the control plane port and the finalizer; a stop and a loss write what heartbeat writes. */
  async function end(f: Fixture, runId: string, begun: Awaited<ReturnType<typeof start>>, nickname: string, how: End,
    beforeFinalizing?: () => Promise<unknown>, runnerSkewMs = 0, bufferStart = false) {
    const db = ctx.db, { companyId, agentId, issueId } = f, row = await readRun(runId), adapterType = "paperclip_runner";
    const runner = row.runnerInstanceId!, { sessionId, execution } = begun, providerSessionId = begun.thread ?? `provider-${sessionId}`;
    const identity = { companyId, agentId, issueId, runId, sessionId };
    const owner = { companyId, issueId, runId, authorityRunId: runId, bootId: randomUUID(), generation: 1, leaseOwner: randomUUID() };
    const coordinator = and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId));
    await db.update(nativeRunFinalizations).set({ phase: "observed", controllerBootId: owner.bootId, controllerGeneration: 1,
      leaseOwner: owner.leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000) }).where(coordinator);
    const observe = async (event: PrpEvent) => { await applyRunnerGoalPrpEvent(db, { companyId, agentId, issueId, adapterType },
      { eventType: event.eventType, sourceRunId: runId, sourceInstanceId: runner, sourceSeq: event.sourceSeq, payload: event.payload }); };
    const port = new PaperclipControlPlanePort(db, { ...identity, sourceInstanceId: runner, controlPlaneSourceInstanceId: randomUUID(),
      completionContractId: row.completionContractId!, completionContractSha256: row.completionContractSha256! }, {
      taskSessionPublicationOwner: owner, taskSessionPublication: { adapterType, taskKey: issueId, sessionParamsJson: null },
      onCommittedEvent: observe, onDuplicateEvent: observe });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity, sourceInstanceId: runner });
    let seq = 0;
    const append = (eventType: PrpEvent["eventType"], payload: Record<string, unknown>,
      emittedAt = new Date(Date.now() + runnerSkewMs).toISOString()) => { seq += 1; return port.appendEvent({
      schema: "paperclip.prp.event.v2", schemaVersion: 2, sourceEventId: `${runner}:${runId}:${seq}`, sourceInstanceId: runner, sourceSeq: seq,
      sourceKind: "runner", runId, normalizedSessionId: sessionId, turnId: "turn", eventType, priority: 0, emittedAt, payload }); };
    await append(begun.thread ? "session.resumed" : "session.started", { providerSessionId });
    const bufferedAt = bufferStart ? new Date(Date.now() + runnerSkewMs).toISOString() : undefined;
    const deliverStart = async () => {
      await append("turn.started", {}, bufferedAt);
      await append("turn.accepted", {}, bufferedAt);
    };
    if (!bufferStart) await deliverStart();
    const lineage = [{ threadId: providerSessionId, providerSessionId, parentThreadId: null, depth: 0, nickname, role: null, status: "completed" as const }];
    if (how === "succeeded" || how === "failed") {
      const failed = how === "failed";
      await append(failed ? "turn.failed" : "turn.completed", { status: failed ? "failed" : "completed" });
      const terminal = failed ? { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, turnTerminalState: "failed" as const, runTerminalState: "failed" as const }
        : CONTROL_PLANE_CONFORMANCE_TERMINAL;
      const contract = execution.completionContract.contract;
      const result = { ...CONTROL_PLANE_CONFORMANCE_RESULT, summary: `Completed ${nickname}.`, completionClaim: {
        ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim!, contractRevision: contract.revision,
        criteria: contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied" as const, evidenceRefs: ["event:2"] })) } };
      await port.completeRun({ result, terminal, turnId: "turn" });
      await port.checkpointSession({ backendKind: "runner", identity, driverKind: execution.session.driverKind, sessionId, providerSessionId,
        activeTurnId: null, pendingRuntimeRequests: [], goal: null, lineage, semanticResult: result, terminal });
      await db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null }).where(coordinator);
      await beforeFinalizing?.();
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    } else {
      const errorCode = how === "cancelled" ? "operator_interrupted" : "process_lost";
      if (how !== "lost unsaved") await append(how === "cancelled" ? "turn.cancelled" : "turn.interrupted", { status: how });
      const profile = (await readRun(runId)).runnerProfileJson as Record<string, any>;
      await db.update(heartbeatRuns).set({ status: how === "lost unsaved" ? "failed" : how, errorCode, finishedAt: new Date(), nativePhase: "terminal_failure",
        ...(how === "lost unsaved" ? {} : { runnerProfileJson: { ...profile, sessionCheckpoint: { ...(profile.sessionCheckpoint ?? {}), backendKind: "runner",
          driverKind: execution.session.driverKind, sessionId: profile.sessionCheckpoint?.sessionId ?? sessionId, providerSessionId, identity, cursor: "2",
          activeTurnId: null, pendingRuntimeRequests: [], goal: null, semanticResult: null, terminalTurns: [], lineage,
          terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: how, runTerminalState: how === "cancelled" ? "cancelled" : "failed" } } } }),
      }).where(eq(heartbeatRuns.id, runId));
      await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", failureCode: errorCode, leaseOwner: null, leaseExpiresAt: null }).where(coordinator);
      const pointer = await readPointer(f);
      if (how !== "lost unsaved" && pointer) await db.transaction(async tx => {
        if (await taskSessionLinkReplaceable(tx, pointer.lastRunId, { companyId, agentId, issueId, runId, startedAt: row.startedAt })) {
          await tx.update(agentTaskSessions).set({ sessionParamsJson: { sessionId }, sessionDisplayId: providerSessionId, lastRunId: runId, updatedAt: new Date() })
            .where(eq(agentTaskSessions.id, pointer.id));
        }
      });
    }
    await tick();
    // The dead Runner's final event may be observed or delivered long after its last turn.
    if (how === "lost unsaved") {
      const interruptedAt = new Date().toISOString();
      return async (observedLate: boolean) => {
        if (bufferStart) await deliverStart();
        return append("turn.interrupted", { status: "interrupted" }, observedLate ? undefined : interruptedAt);
      };
    }
  }

  const arrivals = ["on time", "delivered late", "observed late", "stored late with the whole turn"] as const;
  it.each(arrivals)("keeps the next answer when an earlier turn's interruption is %s", async when => {
    const f = await seed(), z = await queue(f, "Zero: hello.");
    await claim(f, z);
    await end(f, z, await start(f, z), "Z", "succeeded");
    const y = await queue(f, "One: count green coins.");
    await claim(f, y);
    const first = await start(f, y);
    const interrupt = await end(f, y, first, "Y", "lost unsaved");
    if (!interrupt) throw new Error("missing lost turn");
    if (when === "on time") await interrupt(false);
    const w = await queue(f, "Two: count blue coins.");
    await claim(f, w);
    const next = await start(f, w);
    expect(next.sessionId).toBe(first.sessionId);
    await end(f, w, next, "W", "succeeded");
    if (when !== "on time") await interrupt(when === "observed late");
    if (when === "stored late with the whole turn") {
      // Only the Runner's delivery time still says when Y worked: both the write and server settlement came later.
      await ctx.db.update(heartbeatRunEvents).set({ createdAt: new Date() }).where(eq(heartbeatRunEvents.runId, y));
      await ctx.db.update(heartbeatRuns).set({ finishedAt: new Date() }).where(eq(heartbeatRuns.id, y));
    }
    const n = await queue(f, "Three: count amber coins.");
    await claim(f, n);
    expect((await readPointer(f))?.lastRunId).toBe(w);
    expect(await start(f, n)).toMatchObject({ sourceId: w, state: "W", sessionId: next.sessionId });
  }, 120_000);

  it.each([-10, 10])("keeps the answer saved before an older Runner's start arrives with %i minutes of skew", async skew => {
    const f = await seed(), z = await queue(f, "Zero: hello.");
    await claim(f, z);
    await end(f, z, await start(f, z), "Z", "succeeded");
    const y = await queue(f, "One: count green coins.");
    await claim(f, y);
    const first = await start(f, y);
    const flush = await end(f, y, first, "Y", "lost unsaved", undefined, skew * 60_000, true);
    if (!flush) throw new Error("missing buffered turn");
    const w = await queue(f, "Two: count blue coins.");
    await claim(f, w);
    const next = await start(f, w);
    expect(next.sessionId).toBe(first.sessionId);
    // The logical Runner follows the session; the new lease has its own clock.
    expect(next.leaseId).not.toBe(first.leaseId);
    await end(f, w, next, "W", "succeeded");
    await flush(false);
    expect((await readPointer(f))?.lastRunId).toBe(w);
    const n = await queue(f, "Three: count amber coins.");
    await claim(f, n);
    expect(await start(f, n)).toMatchObject({ sourceId: w, state: "W", sessionId: next.sessionId });
  }, 120_000);

  async function play(order: Order, first: End, waiting: End, change: "none" | "model") {
    const f = await seed(), names = new Map<string, string>();
    const name = (id: string | null) => id === null ? "-" : names.get(id) ?? id;
    const z = await queue(f, "Zero: hello."); names.set(z, "Z");
    await claim(f, z);
    const beganZ = await start(f, z);
    await end(f, z, beganZ, "Z", order === "made before a Retry" ? "failed" : "succeeded");
    let y: string, w: string;
    const green = "One: count the green coins.", blue = "Two: count the blue coins.";
    if (order === "made in order") { y = await queue(f, green); w = await queue(f, blue); }
    else if (order === "made before the run that ran first") { w = await queue(f, blue); y = await queue(f, green); }
    else if (order === "made before a Retry") { w = await queue(f, blue); y = await queue(f, green, { retryOfRunId: z }); }
    else if (order === "put back with its old start") { y = await queue(f, green); w = await queue(f, blue); await putBack(f, w); }
    else { w = await queue(f, blue); await putBack(f, w); y = await queue(f, green); }
    names.set(y, "Y"); names.set(w, "W");
    await claim(f, y);
    const beganY = await start(f, y);
    if (change === "model") await ctx.db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "paperclip/second-model", piRpcThinkingLevel: "low" } })
      .where(eq(agents.id, f.agentId));
    await end(f, y, beganY, "Y", first);
    await claim(f, w);
    const beganW = await start(f, w);
    await end(f, w, beganW, "W", waiting);
    const pointer = await readPointer(f);
    const n = await queue(f, "Three: count the amber coins."); names.set(n, "N");
    await claim(f, n);
    const beganN = await start(f, n);
    const heard = (text: string) => `green ${count(text, "green coins")} blue ${count(text, "blue coins")} amber ${count(text, "amber coins")}`;
    const row = { order, first, waiting, change,
      yTook: name(beganY.sourceId), wTook: name(beganW.sourceId), wSame: beganW.sessionId === beganY.sessionId && beganW.thread !== null, wText: heard(beganW.text),
      pointer: name(pointer?.lastRunId ?? null), nTook: name(beganN.sourceId), nState: beganN.state,
      nSame: beganN.sessionId === beganW.sessionId && beganN.thread !== null, nText: heard(beganN.text), nNote: beganN.text.includes(CUT_TURN_NOTE) };
    if (process.env.SAVED_LAST_TABLE) appendFileSync(process.env.SAVED_LAST_TABLE, `${JSON.stringify(row)}\n`);
    return row;
  }

  // The change of settings alternates over the pairs; SAVED_LAST_TABLE plays and prints each pair both ways.
  it.each(ORDERS)("goes on from the last save for every pair of ends when the waiting run was %s", async order => {
    const clean: End[] = ["succeeded", "failed", "cancelled"];
    for (const [i, first] of ENDS.entries()) for (const [j, waiting] of ENDS.entries()) {
      for (const change of process.env.SAVED_LAST_TABLE ? ["none", "model"] as const : [(i + j) % 2 ? "model" as const : "none" as const]) {
        const row = await play(order, first, waiting, change);
        expect.soft({ wTook: row.wTook, wSame: row.wSame, nTook: row.nTook, nSame: row.nSame }, JSON.stringify(row))
          .toEqual({ wTook: "Y", wSame: true, nTook: "W", nSame: true });
        expect.soft(row.wText, JSON.stringify(row)).toContain("blue 1");
        // The pointer names the turn that ran last, however early its run was made or claimed. What a turn carried is not told again
        // after it ended well. After one that failed or was stopped it may be, and then the text says that the turn was cut.
        if (clean.includes(first) && clean.includes(waiting)) {
          expect.soft(row.pointer, JSON.stringify(row)).toBe("W");
          const again = `green ${first === "succeeded" ? 0 : 1} blue 1 amber 1`;
          expect.soft([row.nText, row.nNote], JSON.stringify(row)).toEqual(waiting !== "succeeded" && row.nNote ? [again, true] : ["green 0 blue 0 amber 1", false]);
        }
      }
    }
  }, 300_000);

  /** Z, then Y and W of the same conversation, up to the start of W. */
  async function waitingStarted(order: "after" | "before") {
    const f = await seed(), z = await queue(f, "Zero: hello.");
    await claim(f, z);
    await end(f, z, await start(f, z), "Z", "succeeded");
    let w = order === "before" ? await queue(f, "Two: count the blue coins.") : "";
    const y = await queue(f, "One: count the green coins.");
    if (order === "after") w = await queue(f, "Two: count the blue coins.");
    await claim(f, y);
    await end(f, y, await start(f, y), "Y", "succeeded");
    await claim(f, w);
    return { f, y, w, begun: await start(f, w) };
  }
  it.each([-10, 10])("keeps the newest answer when a waiting run's sandbox clock is off by %i minutes", async skew => {
    const { f, w, begun } = await waitingStarted("before");
    expect(begun.state).toBe("Y");
    await end(f, w, begun, "W", "succeeded", undefined, skew * 60_000);
    const n = await queue(f, "Three: count the amber coins.");
    await claim(f, n);
    const next = await start(f, n);
    // A slow clock must not lose W's answer; a fast one must not keep it ahead of N's.
    expect(next).toMatchObject({ sourceId: w, state: "W", sessionId: begun.sessionId });
    await end(f, n, next, "N", "succeeded");
    const m = await queue(f, "Four: count the red coins.");
    await claim(f, m);
    expect(await start(f, m)).toMatchObject({ sourceId: n, state: "N", sessionId: begun.sessionId });
  }, 120_000);

  const recovery = (f: Fixture, runId: string, normalizedSessionId: string) => resolveNativeControllerRecovery(ctx.db, {
    companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, normalizedSessionId, currentRunId: runId });

  it("lets the Runner of a run made earlier restore what a later-made run left", async () => {
    const inOrder = await waitingStarted("after"), made = await waitingStarted("before");
    const expected = await recovery(inOrder.f, inOrder.w, inOrder.begun.sessionId);
    expect(expected).not.toMatchObject({ reason: "newer_progress_barrier" });
    expect(await recovery(made.f, made.w, made.begun.sessionId)).toEqual(expected);
  }, 120_000);

  it("still refuses the Runner of a run whose own turn is older than another run's", async () => {
    const { f, y, w, begun } = await waitingStarted("after");
    await end(f, w, begun, "W", "succeeded");
    // Y has delivered a turn of its own, and W worked after it: Y's Runner may not take W's state for its predecessor's.
    expect(await recovery(f, y, begun.sessionId)).toMatchObject({ reason: "newer_progress_barrier" });
  }, 120_000);

  it("takes nothing past a run of the conversation that has not ended", async () => {
    const { f, y, w, begun } = await waitingStarted("after");
    await end(f, w, begun, "W", "succeeded");
    const n = await queue(f, "Three: count the amber coins.");
    const source = async () => (await findNativeSessionResumeRun(ctx.db, { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      normalizedSessionId: begun.sessionId, currentRunId: n, beforeCreatedAt: (await readRun(n)).createdAt }))?.id ?? null;
    expect(await source()).toBe(w);
    // The last-made run works again, though its last sign of work is older than the other's save.
    await ctx.db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, w));
    await ctx.db.update(heartbeatRunEvents).set({ createdAt: new Date() }).where(eq(heartbeatRunEvents.runId, y));
    expect(await source()).toBeNull();
  }, 120_000);

  it.each(["execution input", "phase", "process start", "claim", "open older run"])("gives no state of a later-made run past a sign of other work: %s", async sign => {
    const f = await seed(), z = await queue(f, "Zero: hello.");
    await claim(f, z);
    await end(f, z, await start(f, z), "Z", "succeeded");
    const w = await queue(f, "Two: count the blue coins."), y = await queue(f, "One: count the green coins.");
    await claim(f, y);
    const begun = await start(f, y);
    await end(f, y, begun, "Y", "succeeded");
    await claim(f, w);
    const source = async () => (await findNativeSessionResumeRun(ctx.db, { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      normalizedSessionId: begun.sessionId, currentRunId: w, beforeCreatedAt: (await readRun(w)).createdAt }))?.id ?? null;
    expect(await source()).toBe(y);
    // Another run of the conversation that has not ended, made before both, stands in the way as well.
    if (sign === "open older run") await ctx.db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, z));
    if (sign === "execution input") await ctx.db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: { schema: "admitted" } } }).where(eq(heartbeatRuns.id, w));
    if (sign === "phase") await ctx.db.update(heartbeatRuns).set({ nativePhase: "observed" }).where(eq(heartbeatRuns.id, w));
    if (sign === "process start") await ctx.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: w, seq: 1, eventType: PROCESS_START_REQUESTED, payload: {} });
    if (sign === "claim") await ctx.db.insert(nativeRunFinalizations).values({ runId: w, companyId: f.companyId, issueId: f.issueId, phase: "observed" });
    expect(await source()).toBeNull();
  }, 120_000);

  const decidedBy = async (f: Fixture) => (await ctx.db.select({ runId: workAssessments.runId }).from(issues)
    .innerJoin(statusDecisions, eq(statusDecisions.id, issues.lastStatusDecisionId))
    .innerJoin(workAssessments, eq(workAssessments.id, statusDecisions.assessmentId)).where(eq(issues.id, f.issueId)))[0]?.runId ?? null;
  const readCoordinator = async (runId: string) => (await ctx.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;

  it.each(["after", "before"] as const)("applies the result of a run made %s the one that decided last, although its finalizing failed once", async made => {
    const { f, y, w, begun } = await waitingStarted(made);
    expect(await decidedBy(f)).toBe(y);
    let failed: { phase: string; failureCode: string | null } | undefined;
    await end(f, w, begun, "W", "succeeded", async () => {
      await recordNativeFinalizationFailure({ db: ctx.db, runId: w, error: new Error("native_finalization_interrupted"), projectRunStatus: true });
      const { phase, failureCode } = await readCoordinator(w);
      failed = { phase, failureCode };
      // Its next attempt is due.
      await ctx.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, w));
    });
    expect(failed).toEqual({ phase: "retryable_failure", failureCode: "native_finalization_interrupted" });
    expect(await readCoordinator(w)).toMatchObject({ phase: "committed" });
    expect((await readRun(w)).status).toBe("succeeded");
    expect(await decidedBy(f)).toBe(w);
  }, 120_000);

  it("keeps a later delivered answer over an earlier decision recorded only by its claim", async () => {
    const { f, y, w, begun } = await waitingStarted("before");
    expect(await decidedBy(f)).toBe(y);
    // Only the deciding run lacks delivery history. Creation would put Y after W, but W delivered last.
    await ctx.db.delete(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, f.companyId), eq(heartbeatRunEvents.runId, y)));
    await end(f, w, begun, "W", "succeeded", async () => {
      await recordNativeFinalizationFailure({ db: ctx.db, runId: w, error: new Error("native_finalization_interrupted"), projectRunStatus: true });
      expect(await readCoordinator(w)).toMatchObject({ phase: "retryable_failure" });
      await ctx.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, w));
    });
    expect(await decidedBy(f)).toBe(w);
  }, 120_000);

  it.each(["after", "before"] as const)("retires the late finalizer of the run that worked first when the deciding run was made %s it", async made => {
    const { f, y, w, begun } = await waitingStarted(made);
    await end(f, w, begun, "W", "succeeded");
    expect(await decidedBy(f)).toBe(w);
    await ctx.db.update(nativeRunFinalizations).set({ phase: "workspace_finalizing", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, y));
    await recordNativeFinalizationFailure({ db: ctx.db, runId: y, error: new Error("native_finalization_interrupted"), projectRunStatus: true });
    expect(await readCoordinator(y)).toMatchObject({ phase: "terminal_failure", failureCode: "native_finalization_superseded" });
    expect(await decidedBy(f)).toBe(w);
  }, 120_000);

  // Three ways on after a refused start: the server's own continuation, a person's Retry, and the pin of the failed start.
  it.each((["after", "before"] as const).flatMap(made => (["server", "person", "failed start"] as const).map(road => [made, road] as const)))(
    "finds the run that worked before a refused start of a run made %s it: %s", async (made, road) => {
      const { f, y, w, begun } = await waitingStarted(made), { companyId, agentId, issueId } = f;
      expect(begun.state).toBe("Y");
      // W's Runner never came up: the store refused its upload. It holds only the staged copy of Y's state.
      const error = "Boat signed upload failed: the transfer was refused", errorCode = "native_session_interrupted";
      await ctx.db.update(heartbeatRuns).set({ status: "failed", errorCode, error, finishedAt: new Date(), nativePhase: "terminal_failure" }).where(eq(heartbeatRuns.id, w));
      await ctx.db.update(nativeRunFinalizations).set({ phase: "terminal_failure", failureCode: errorCode, leaseOwner: null, leaseExpiresAt: null })
        .where(eq(nativeRunFinalizations.runId, w));
      await tick();
      if (road === "server") {
        const failed = await readRun(w);
        expect(await pinKeptRestart(ctx.db, failed, failed.runnerProfileJson?.sessionCheckpoint, true)).toMatchObject({ writerId: y, uploads: [w] });
      } else if (road === "person") {
        expect(await untouchedWriter(ctx.db, { companyId, agentId, issueId, sourceId: w })).toMatchObject({ writerId: y, uploads: [w] });
      } else {
        expect(await preTurnRetrySession(ctx.db, { companyId, agentId, issueId, runId: w, retry: "task" })).toMatchObject({ lastRunId: y, sessionId: begun.sessionId });
      }
      const n = await queue(f, "Three: count the amber coins.");
      await claim(f, n);
      expect(await start(f, n)).toMatchObject({ sourceId: y, state: "Y", sessionId: begun.sessionId });
    }, 120_000);

  // The preparation of W fails before it has a conversation or a claim record of its own. Y was made first in the ordinary
  // order, but claimed only after W was made.
  it.each(["after", "before"] as const)("finds the run that worked when the preparation of a run made %s it failed", async made => {
    const f = await seed(), z = await queue(f, "Zero: hello.");
    await claim(f, z);
    await end(f, z, await start(f, z), "Z", "succeeded");
    const queued = made === "after" ? ["Y", "W"] : ["W", "Y"], ids: Record<string, string> = {};
    for (const name of queued) ids[name] = await queue(f, name === "Y" ? "One: count the green coins." : "Two: count the blue coins.");
    const y = ids.Y!, w = ids.W!;
    await claim(f, y);
    const begun = await start(f, y);
    await end(f, y, begun, "Y", "succeeded");
    await claim(f, w);
    await ctx.db.update(heartbeatRuns).set({ status: "failed", errorCode: "setup_failed", error: "The folder could not be prepared", finishedAt: new Date(),
      runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).where(eq(heartbeatRuns.id, w));
    await tick();
    expect(await preTurnRetrySession(ctx.db, { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId: w, retry: "task" }))
      .toMatchObject({ lastRunId: y, sessionId: begun.sessionId });
  }, 120_000);

  it("keeps the order when the servers' clocks differ by a second", async () => {
    const f = await seed(), shift = (date: Date | null, ms: number) => date && new Date(date.getTime() + ms);
    const z = await queue(f, "Zero: hello.");
    await claim(f, z);
    await end(f, z, await start(f, z), "Z", "succeeded");
    const y = await queue(f, "One: count the green coins."), w = await queue(f, "Two: count the blue coins.");
    await claim(f, y);
    await end(f, y, await start(f, y), "Y", "succeeded");
    // Y ran on a server whose clock is ahead, W runs on one whose clock is behind.
    const ranY = await readRun(y);
    await ctx.db.update(heartbeatRuns).set({ startedAt: shift(ranY.startedAt, 1_000), finishedAt: shift(ranY.finishedAt, 1_000) }).where(eq(heartbeatRuns.id, y));
    await claim(f, w, new Date(Date.now() - 1_000));
    const begunW = await start(f, w);
    expect(begunW.state).toBe("Y");
    await end(f, w, begunW, "W", "succeeded");
    const ranW = await readRun(w);
    await ctx.db.update(heartbeatRuns).set({ finishedAt: shift(ranW.finishedAt, -1_000) }).where(eq(heartbeatRuns.id, w));
    expect((await readPointer(f))?.lastRunId).toBe(w);
    const n = await queue(f, "Three: count the amber coins.");
    await claim(f, n);
    expect(await start(f, n)).toMatchObject({ sourceId: w, state: "W", sessionId: begunW.sessionId });
  }, 120_000);
});
