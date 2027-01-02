import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, authUsers, companyMemberships, createDb, heartbeatRuns, issueComments, issues,
  issueThreadInteractions, nativeRunFinalizations, statusDecisions } from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, NativeSessionBackend, PrpEvent } from "@paperclipai/paperclip-runner";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { nativeRestartFixture, waitForCondition } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";

const support = await getRecoveryPostgresSupport({});

function gate() {
  let open!: () => void;
  const opened = new Promise<void>(resolve => { open = resolve; });
  return { open, opened };
}

/** The scripted provider: one turn with the final text "Done.", if `says` has no other for its run, and an accepted report. */
function completingBackend(db: ReturnType<typeof createDb>, says: (runId: string) => string): NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> {
  return execution => {
    let identity: NativeRunIdentity;
    let sourceInstanceId = "";
    let turnId = "";
    const criteria = execution.completionContract.contract.criteria;
    const result = { ...CONTROL_PLANE_CONFORMANCE_RESULT, completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim,
      contractRevision: execution.completionContract.contract.revision,
      criteria: criteria.map((criterion) => ({ criterionId: criterion.id, status: "satisfied" as const, evidenceRefs: ["event:2"] })) } };
    let turn = Promise.withResolvers<string>();
    const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
    const session: NativeSession = {
      identity: () => identity,
      capabilities: async () => capabilities,
      attachRun: async input => { identity = input.identity; },
      startTurn: async () => {
        turnId = randomUUID();
        turn.resolve(turnId);
        return { turnId };
      },
      async *events() {
        const turnId = await turn.promise;
        const event = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({
          schema: "paperclip.prp.event.v1", sourceKind: "runner", sourceInstanceId,
          sourceEventId: `${sourceInstanceId}:${identity.runId}:${sourceSeq}`, sourceSeq,
          runId: identity.runId, normalizedSessionId: identity.sessionId, turnId,
          schemaVersion: 1, priority: 0, emittedAt: new Date().toISOString(), eventType, payload,
        });
        yield event(1, "turn.started", {});
        yield event(2, "item.completed", { kind: "agentMessage", channel: "final", text: says(identity.runId) });
        turn = Promise.withResolvers<string>();
        yield event(3, "turn.completed", { status: "completed" });
      },
      result: async () => ({ result, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId }),
      snapshot: async () => ({ backendKind: "mock", sessionId: "scripted-session", identity,
        providerSessionId: "scripted-provider-session", cursor: null, activeTurnId: null, pendingRuntimeRequests: [], lineage: [] }),
      close: async () => {},
    };
    const backend: NativeSessionBackend = {
      descriptor: async () => {
        const [run] = await db.select({ runnerInstanceId: heartbeatRuns.runnerInstanceId }).from(heartbeatRuns)
          .where(eq(heartbeatRuns.id, execution.binding.runId));
        if (!run?.runnerInstanceId) throw new Error("Normal native admission did not persist a runner identity");
        sourceInstanceId = run.runnerInstanceId;
        return { kind: "mock", name: "scripted", version: "1", capabilities,
          runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } };
      },
      openSession: async input => { identity = input.identity; return session; },
      recoverSession: async snapshot => { identity = snapshot.identity; return { recovered: true, session }; },
    };
    return backend;
  };
}

// A person writes on a task. The agent answers and closes its turn with "yielded" (wait for the next reply). The answer
// is a comment on the task, whether the message started its run itself or waited first and was promoted later.
// Real server services and a real database; only the model provider is scripted.
describe.skipIf(!support.supported)("the answer to a promoted message shows on the task (fork)", () => {
  const fixture = nativeRestartFixture({});
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let companyId: string, agentId: string, userId: string;
  // What the scripted model does in the turn of each run.
  let onTurn: (runId: string) => Promise<void>;
  let beforeReport: (runId: string) => Promise<void>;
  let waitsFor: "response_wake" | "monitor";
  let says: (runId: string) => string;

  const backend: () => NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> = () => (execution, context) => {
    const scripted = completingBackend(db, runId => says(runId))(execution, context);
    // A warm session serves the next run too, so the run is the one attached now.
    const script = (session: Awaited<ReturnType<typeof scripted.openSession>>) => ({
      ...session,
      startTurn: async (...args: Parameters<typeof session.startTurn>) => {
        await onTurn(session.identity().runId);
        return session.startTurn(...args);
      },
      result: async () => {
        const { runId } = session.identity();
        await beforeReport(runId);
        const turn = (await session.result())!;
        return { ...turn,
          terminal: { ...turn.terminal, reportedWorkDisposition: "yielded" as const },
          result: { ...turn.result, reportedWorkDisposition: "yielded" as const, summary: "Done.", evidence: [], verification: [],
            attentionRequests: [], continuation: { kind: waitsFor, summary: "Wait for a reply.",
              idempotencyKey: `reply-${runId}` } } };
      },
    });
    return {
      ...scripted,
      openSession: async input => script(await scripted.openSession(input)),
      recoverSession: async (snapshot, options) => {
        const recovery = await scripted.recoverSession!(snapshot, options);
        return recovery.recovered ? { ...recovery, session: script(recovery.session!) } : recovery;
      },
    };
  };

  beforeEach(async () => {
    ({ companyId, agentId } = fixture.current);
    db = createDb(fixture.current.temporary.connectionString, { maxConnections: 8 });
    onTurn = async () => {};
    beforeReport = async () => {};
    waitsFor = "response_wake";
    says = () => "Done.";
    userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active",
      membershipRole: "owner" });
    await db.update(agents).set({ status: "idle", adapterConfig: { provider: "codex" } }).where(eq(agents.id, agentId));
    await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true });
    heartbeat = heartbeatService(db, { nativeSessionBackendFactory: backend() });
  });

  afterEach(async () => {
    await heartbeat.drainActiveRunExecutions();
    await closeIdleWarmNativeSessionsForRestart();
    await db.$client.end();
  });

  async function task() {
    const [issue] = await db.insert(issues).values({ companyId, title: "Report", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId }).returning();
    return issue!.id;
  }

  async function write(issueId: string) {
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Is the report ready?" }).returning();
    return comment!.id;
  }

  // The wake the board's comment route sends (routes/issues.ts).
  const wake = (issueId: string, commentId: string) => heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system",
    reason: "issue_commented", requestedByActorType: "user", requestedByActorId: userId,
    payload: { issueId, commentId, mutation: "comment" },
    contextSnapshot: { issueId, taskKey: issueId, commentId, wakeCommentId: commentId, source: "issue.comment",
      wakeReason: "issue_commented" } });

  const wakeOf = async (runId: string) =>
    (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, runId)))[0]!;

  const quiet = () => waitForCondition("the runs to settle", async () => heartbeat.getTaskDrainStatus().quiescent &&
    (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)))
      .every(run => run.status !== "queued" && run.status !== "running"), 30_000);

  /** What a person and the board see of one run. */
  async function outcome(runId: string) {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [finalization] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    const replies = await db.select({ body: issueComments.body }).from(issueComments)
      .where(and(eq(issueComments.companyId, companyId), eq(issueComments.createdByRunId, runId)));
    return { status: run!.status, phase: finalization?.phase, decision: decision?.reasonCode, replies: replies.map(row => row.body) };
  }
  const shown = { status: "succeeded", phase: "committed", decision: "board_response_waiting", replies: ["Done."] };

  /** A run on the task is at work, the person writes, and the message waits until that run ends. */
  async function promotedBehindARun(issueId: string, saveMessage: (commentId: string) => Promise<unknown> = id => wake(issueId, id)) {
    const started = gate(), release = gate();
    let holderId: string | null = null;
    let promotedId = "";
    onTurn = async runId => {
      if (!holderId || runId === holderId) {
        holderId = runId;
        started.open();
        await release.opened;
      } else {
        promotedId = runId;
      }
    };
    await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId }, contextSnapshot: { issueId, taskKey: issueId } });
    await started.opened;
    const commentId = await write(issueId);
    await saveMessage(commentId);
    release.open();
    await quiet();
    expect(await wakeOf(promotedId)).toMatchObject({ reason: "issue_execution_promoted", requestedByActorType: "user" });
    return promotedId;
  }

  it("shows the answer to a message that starts its own run (control)", async () => {
    const issueId = await task();
    const run = await wake(issueId, await write(issueId));
    await quiet();
    expect(await outcome(run!.id)).toEqual(shown);
  }, 60_000);

  it("shows the answer to a message that waited behind a run and was promoted", async () => {
    expect(await outcome(await promotedBehindARun(await task()))).toEqual(shown);
  }, 60_000);

  // A card for the person is that turn's visible answer: no comment beside it, as before.
  it("stays quiet when the promoted run waits on a card it made for the person", async () => {
    const issueId = await task();
    let asked = false;
    beforeReport = async run => {
      if (asked || (await wakeOf(run)).reason !== "issue_execution_promoted") return;
      asked = true;
      await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions", status: "pending",
        sourceRunId: run, createdByAgentId: agentId, continuationPolicy: "wake_assignee",
        payload: { version: 1, questions: [{ id: "format", prompt: "Which format?", selectionMode: "single", required: true,
          options: [{ id: "pdf", label: "PDF" }] }] } });
    };
    const runId = await promotedBehindARun(issueId);
    expect(await outcome(runId)).toMatchObject({ status: "succeeded", phase: "committed", replies: [] });
  }, 60_000);

  // A monitor wait keeps its own decision, and its closing message shows once, as before.
  it("leaves a promoted run that waits on a monitor as it was", async () => {
    const issueId = await task();
    beforeReport = async runId => {
      if ((await wakeOf(runId)).reason !== "issue_execution_promoted") return;
      waitsFor = "monitor";
      await new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId }).execute({ tool: "set_task_monitor",
        callId: randomUUID(), arguments: { idempotencyKey: "next-check", monitor: {
          nextCheckAt: new Date(Date.now() + 3_600_000).toISOString(), notes: "Check later." } } });
    };
    expect(await outcome(await promotedBehindARun(issueId)))
      .toEqual({ status: "succeeded", phase: "committed", decision: "scheduled_monitor_waiting", replies: ["Done."] });
  }, 60_000);

  // A message that a Stop gave back is saved with the source "issue" (person-stop-before-turn.ts).
  it("answers a message saved after a Stop once", async () => {
    const issueId = await task();
    // Each turn writes a text of its own, so a text that stands there twice can't pass for the other turn's.
    let started: string | undefined;
    says = runId => runId === (started ??= runId) ? "I've started on the report." : "Done.";
    const runId = await promotedBehindARun(issueId, commentId => db.insert(agentWakeupRequests).values({ companyId, agentId,
      source: "issue", triggerDetail: "comment", reason: "issue_commented", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: userId, idempotencyKey: `person-stop-postpress:${randomUUID()}:${commentId}`,
      payload: { issueId, commentId, _paperclipWakeContext: { issueId, wakeReason: "issue_commented", commentId,
        wakeCommentId: commentId, wakeCommentIds: [commentId], forceFreshSession: false } } }));
    expect(await outcome(runId)).toEqual(shown);
    await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    await quiet();
    // The run before hers had no message to answer. Since it ends waiting, its own closing message shows, too.
    const replies = await db.select({ runId: issueComments.createdByRunId, body: issueComments.body }).from(issueComments)
      .where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), eq(issueComments.authorType, "agent")))
      .orderBy(issueComments.createdAt);
    const ran = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`));
    const [before, ...more] = ran.filter(run => run.id !== runId);
    expect(more, "nothing else ran").toEqual([]);
    expect(replies, "her message is answered once").toEqual([
      { runId: before!.id, body: "I've started on the report." }, { runId, body: "Done." }]);
  }, 60_000);
});
