import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { returnedByPersonStop } from "../steered-wake-release.js";
import { agentRoutes } from "../../routes/agents.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../native-runtime/completion-contracts.js";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions,
  issues, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { heartbeatService } from "../heartbeat.js";
import { issueService } from "../issues.js";
import { createHeartbeatRunState } from "./run-state.js";
import { EXECUTION_FINALIZATION_DEADLINE_EXCEEDED } from "../execution-control-deadline.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./run-admission.js";

/** What another request does to the task between the look at a waiting message and the queue's own transaction. */
const beforeAdmission = vi.hoisted(() => ({ change: null as null | (() => Promise<void>), asked: 0 }));
vi.mock("../../modules/wake-queue/index.js", async importOriginal => {
  const real = await importOriginal<typeof import("../../modules/wake-queue/index.js")>();
  return { ...real, createWakeQueue: (...args: Parameters<typeof real.createWakeQueue>) => {
    const queue = real.createWakeQueue(...args);
    return { ...queue, admitIssueWake: async (...input: Parameters<typeof queue.admitIssueWake>) => { const { change } = beforeAdmission; beforeAdmission.asked++; beforeAdmission.change = null; await change?.(); return queue.admitIssueWake(...input); } } as typeof queue;
  } };
});

// A person writes while a run works, and the run falls. Its recovery hold can be settled before the message is looked at. Then nothing
// is left to recover from, yet the message was put down as waiting for the recovery, without a name of what it waited for: no pass
// came back to it, and it was never answered. Real PostgreSQL and the product's own look and pass; no run starts here.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported).each([["one server", ""], ["several servers", "true"]])("a message behind a run that fell, %s", (_name, shared) => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  const companyId = randomUUID(), person = randomUUID(), otherPerson = randomUUID(), agentId = randomUUID(), otherAgentId = randomUUID();
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("settled-hold-message-");
    db = createDb(database.connectionString) as unknown as Db;
    await db.insert(authUsers).values({ id: person, name: "Member", email: `${person}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Team", issuePrefix: "SHM", defaultResponsibleUserId: person });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    await db.insert(agents).values([[agentId, "Worker"], [otherAgentId, "Other"]].map(([id, name]) => ({ id: id!, companyId, name: name!, role: "engineer" as const,
      status: "idle" as const, adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "example/model" }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } })));
  }, 120_000);
  afterAll(async () => { await (db as unknown as ReturnType<typeof createDb>)?.$client.end(); await database?.cleanup(); });
  beforeEach(() => { vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared); closeProcessRunAdmission(); });
  afterEach(() => { beforeAdmission.change = null; resetProcessRunAdmissionForTests(); vi.unstubAllEnvs(); });

  type Shape = { /** "unconfirmed": the hold of a Stop that nobody confirmed, which turned out to hold nothing. */ hold: "restored" | "unconfirmed" | "blocked" | "board" | "person_blocked" | "restored_then_person_blocked"; continued?: Record<string, unknown>; wait?: "nameless" | "none" | "named"; stopped?: boolean;
    /** Minutes ago that a person pressed Stop while the run was ending. The run then failed, and no cancellation is on record. */
    pressed?: number; /** And pressed it again. The run's mark keeps the first press. */ pressedAgain?: number; later?: boolean; newer?: boolean; task?: "done" | "moved";
    /** The message was written just before the press, and its request was saved just after it. */ savedAfterPress?: boolean;
    /** Somebody else pressed Stop, and the message came back to the queue for it (crash-start-returned.fork.ts). */ returned?: boolean };
  async function saved({ hold, continued, wait = "none", stopped, pressed, pressedAgain, later, newer, task, savedAfterPress, returned }: Shape) {
    const issueId = randomUUID(), runId = randomUUID(), presser = returned ? otherPerson : person, at = (minutes: number) => new Date(Date.now() - minutes * 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: task === "done" ? "done" : "in_progress", assigneeAgentId: task === "moved" ? otherAgentId : agentId, responsibleUserId: person });
    const run = { companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", invocationSource: "automation", triggerDetail: "system",
      responsibleUserId: person, contextSnapshot: { issueId } };
    await db.insert(heartbeatRuns).values({ ...run, id: runId, status: stopped ? "cancelled" : "failed", createdAt: at(30), startedAt: at(30), finishedAt: at(20),
      errorCode: stopped ? "cancelled" : "native_continuation_requires_reconciliation", nativePhase: "terminal_failure", nativeSessionId: randomUUID(),
      runnerInstanceId: randomUUID(), ...(stopped ? { resultJson: { cancelledByActorType: "user", cancelledByUserId: presser, cancellation: {
        source: "operator", expected: true, initiator: { type: "user", id: presser }, reason: "Stopped", recordedAt: at(21).toISOString() } } } : {}),
      ...(pressed ? { resultJson: { personStop: { requestedAt: at(pressed).toISOString(), userId: person },
        ...(pressedAgain ? { personStopPresses: [pressed, pressedAgain].map(minutes => ({ pressId: randomUUID(), requestId: null, userId: person,
          pressedAt: at(minutes).toISOString(), target: "finalization", attemptId: null })) } : {}) } } : {}) });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", attempt: 1, failureCode: "native_continuation_requires_reconciliation" });
    if (newer) await db.insert(heartbeatRuns).values({ ...run, status: "succeeded", createdAt: at(15), startedAt: at(15), finishedAt: at(12), nativePhase: "committed" });
    const action = { companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${runId}`, returnOwnerAgentId: agentId, nextAction: "Check the run.", createdAt: at(20) };
    // A person can end a hold with "blocked". Only the outcome says so: the server's own evidence of a blocked recovery is absent.
    if (hold.endsWith("person_blocked")) await db.insert(issueRecoveryActions).values({ ...action, ownerType: "board", status: "resolved", outcome: "blocked", resolvedAt: at(13), evidence: { runId } } as never);
    if (hold !== "person_blocked") await db.insert(issueRecoveryActions).values({ ...action,
      ...(hold === "board" ? { ownerType: "board", status: "active" } : { ownerType: "system", status: "resolved", outcome: hold === "blocked" ? hold : hold === "unconfirmed" ? "false_positive" : "restored", resolvedAt: at(15) }),
      ...(hold === "unconfirmed" ? { cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED } : {}),
      evidence: { runId, ...continued, ...(hold === "blocked" ? { automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked",
        actionOutcome: "unknown", recordedAt: at(15).toISOString() } } : {}) } } as never);
    const write = async (body: string, minutes: number, requested = minutes) => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: person, body, createdAt: at(minutes), updatedAt: at(minutes) }).returning();
      const id = randomUUID();
      await db.insert(agentWakeupRequests).values({ id, companyId, agentId, source: "automation", triggerDetail: "system", status: "deferred_issue_execution",
        reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person, requestedAt: at(requested), createdAt: at(requested), updatedAt: at(10),
        payload: { issueId, mutation: "comment", commentId: comment!.id, ...(returned ? { crashStartReturned: runId } : {}), ...(wait === "none" ? {} : { executionWait: { reason: "execution_recovery", message: "Waiting for execution recovery. Your message is saved.",
            ...(wait === "named" ? { recoveryActionId: (await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)))[0]!.id } : {}) } }),
          _paperclipWakeContext: { issueId, taskId: issueId, wakeReason: "issue_commented", wakeCommentIds: [comment!.id], wakeCommentId: comment!.id } } } as never);
      return { id, commentId: comment!.id };
    };
    const first = await (savedAfterPress ? write("Look at April too.", pressed! + 0.001, pressed! - 0.001) : write("Look at April too.", 25)), second = later ? await write("And at May.", 21) : null;
    const heartbeat = heartbeatService(db);
    const starts = async () => (await db.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, sql`${heartbeatRuns.contextSnapshot} ? 'wakeReason'`)));
    const request = async () => (await db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, first.id)))[0]!;
    /** Every request on record for the task, whatever became of it. */
    const records = async () => (await db.select({ status: agentWakeupRequests.status, reason: agentWakeupRequests.reason }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)));
    return { issueId, runId, requestId: first.id, records, request, commentId: first.commentId, laterId: second?.commentId, starts,
      /** What the end of the run, its sandbox given back and the end of its recovery do. */
      look: async () => {
        const [ended] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        await heartbeat.resumeRemoteStopComments(ended!);
      },
      /** The same look by the server's pass over messages behind a standing hold. It reads the run as a shortened row, and the hold can be settled
       * right after it was read. */
      passLook: async () => {
        const read = await createHeartbeatRunState(db).getRunExecutionWait(companyId, runId);
        await heartbeat.resumeRemoteStopComments(read!);
      },
      pass: async () => { for (const wake of [first, second]) if (wake) await heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: wake.id }); } };
  }

  it("starts once when it is looked at after the recovery has ended", async () => {
    const t = await saved({ hold: "restored" });
    await t.look();
    const [start, ...more] = await t.starts();
    expect(more).toEqual([]);
    expect(start?.context).toMatchObject({ wakeReason: "issue_commented", wakeCommentId: t.commentId });
    await t.look();
    await t.pass();
    expect(await t.starts()).toHaveLength(1);
  }, 60_000);

  it.each(["nameless", "none"] as const)("starts once on the next pass when it already lies there (%s)", async wait => {
    const t = await saved({ hold: "restored", wait });
    await t.pass();
    expect((await t.starts()).map(start => start.context?.wakeCommentId)).toEqual([t.commentId]);
    await t.pass();
    expect(await t.starts()).toHaveLength(1);
  }, 60_000);

  it.each([
    ["a recovery that ended with a question to a person", { hold: "blocked" }],
    ["a hold that a person has to answer", { hold: "board" }],
    ["a hold that a person ended with \"blocked\"", { hold: "person_blocked" }],
    ["a hold that a person ended with \"blocked\" after another one was settled", { hold: "restored_then_person_blocked" }],
    ["a person's Stop that came after it", { hold: "restored", stopped: true }],
    ["a person's Stop during the end of the run, which then failed", { hold: "restored", pressed: 22 }],
    ["a second Stop that came after it, when the first came before", { hold: "restored", pressed: 27, pressedAgain: 22 }],
    ["a Stop pressed between the message and the saving of its request", { hold: "restored", pressed: 22, savedAfterPress: true }],
    ["the end of its task", { hold: "restored", task: "done" }],
  ] as [string, Shape][])("stays as it is after %s", async (_what, shape) => {
    for (const wait of ["none", "nameless"] as const) {
      const t = await saved({ ...shape, wait });
      await t.look();
      await t.passLook();
      await t.pass();
      expect(await t.starts()).toEqual([]);
    }
  }, 60_000);

  it.each(["look", "passLook", "pass"] as const)("starts when it was written after a Stop during the end of the run (%s)", async way => {
    for (const wait of ["none", "nameless"] as const) {
      const t = await saved({ hold: "restored", pressed: 27, wait });
      await t[way]();
      expect((await t.starts()).map(start => start.context?.wakeCommentId)).toEqual([t.commentId]);
    }
  }, 60_000);

  // Who writes again after a Stop starts the task again: only then may the older message go along, as with every saved message.
  it.each(["look", "passLook", "pass"] as const)("starts once, for the message after the Stop, when another one came before it (%s)", async way => {
    for (const wait of ["none", "nameless"] as const) {
      const t = await saved({ hold: "restored", pressed: 22, later: true, wait });
      await t[way]();
      expect((await t.starts()).map(start => start.context?.wakeCommentId)).toEqual([t.laterId]);
    }
  }, 60_000);

  it.each([["the hold itself went on in", { freshContinuation: { delivery: "saved_input" } }],
    ["the hold was folded into", { continuationDelivery: "coalesced", coalescedIntoRecoveryActionId: randomUUID() }],
  ] as const)("is left to the fresh continuation that %s", async (_what, continued) => {
    for (const wait of ["none", "nameless"] as const) {
      const t = await saved({ hold: "restored", continued, wait });
      await t.pass();
      expect(await t.starts()).toEqual([]);
    }
  }, 60_000);

  // The last word on the task is a person's. The message is kept, the page says why, and it starts once when the task is open again.
  it.each(["look", "passLook", "pass"] as const)("waits on a task that a person set to Blocked after it, and starts once after that (%s)", async way => {
    const t = await saved({ hold: "restored" }), tasks = issueService(db);
    await tasks.update(t.issueId, { status: "blocked", actorUserId: person });
    await t[way]();
    await t.pass();
    expect(await t.starts()).toEqual([]);
    const [waiting] = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      sql`${agentWakeupRequests.payload}->>'commentId' = ${t.commentId}`));
    expect(waiting?.payload?.executionWait).toMatchObject({ reason: "task_blocked", message: "Your message waits: the task is set to Blocked." });
    await tasks.update(t.issueId, { status: "in_progress", actorUserId: person });
    await t.pass();
    await t.pass();
    expect((await t.starts()).map(start => start.context?.wakeCommentId)).toEqual([t.commentId]);
  }, 60_000);

  // It was saved while the hold still stood, so its wait names that hold. The person's decision is then written into the same wait, and the name stays in it.
  it.each((["look", "passLook"] as const).flatMap(way => ([["blocked"], ["backlog"], ["blocked", "backlog"]] as const).map(set => [way, set] as const)))(
    "whose wait names its hold waits after that hold as long as a person keeps the task closed, and starts once after that (%s, %j)", async (way, set) => {
      const t = await saved({ hold: "restored", wait: "named" }), tasks = issueService(db);
      const wait = async () => (await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        sql`${agentWakeupRequests.payload}->>'commentId' = ${t.commentId}`))).map(row => row.payload?.executionWait);
      for (const status of set) {
        await tasks.update(t.issueId, { status, actorUserId: otherPerson });
        await t[way]();
        await t.pass();
        await t.pass();
        expect(await t.starts(), status).toEqual([]);
        if (set[0] === "blocked") expect(await wait()).toEqual([expect.objectContaining({ reason: "task_blocked",
          message: status === "blocked" ? "Your message waits: the task is set to Blocked." : "Your message waits: the task is in the backlog." })]);
      }
      await tasks.update(t.issueId, { status: "in_progress", actorUserId: otherPerson });
      await t.pass();
      await t.pass();
      expect((await t.starts()).map(start => start.context?.wakeCommentId)).toEqual([t.commentId]);
    }, 60_000);

  it.each(["look", "passLook", "pass"] as const)("starts at once on a task that the server set to Blocked when the run fell (%s)", async way => {
    const t = await saved({ hold: "restored" });
    await db.update(issues).set({ status: "blocked", blockedTransitionAt: new Date(Date.now() - 20 * 60_000) }).where(eq(issues.id, t.issueId));
    await t[way]();
    expect((await t.starts()).map(start => start.context?.wakeCommentId)).toEqual([t.commentId]);
  }, 60_000);

  it.each(["look", "passLook", "pass"] as const)("starts when a person had set the task to Blocked before it was written (%s)", async way => {
    const t = await saved({ hold: "restored" }), before = new Date(Date.now() - 26 * 60_000);
    await issueService(db).update(t.issueId, { status: "blocked", actorUserId: person });
    await db.update(issues).set({ blockedTransitionAt: before }).where(eq(issues.id, t.issueId));
    expect(await db.update(activityLog).set({ details: { blockedAt: before.toISOString() } }).where(and(eq(activityLog.companyId, companyId),
      eq(activityLog.entityId, t.issueId), eq(activityLog.action, "issue.blocked_by_person"))).returning()).toHaveLength(1);
    await t[way]();
    expect((await t.starts()).map(start => start.context?.wakeCommentId)).toEqual([t.commentId]);
  }, 60_000);

  // The one cancelled run that releases what somebody else wrote behind it: its stopped turn never ended (native-session-executor.ts, confirmedStop).
  it.each([["the server itself", otherPerson, 0, true], ["a person, after the server", otherPerson, 1, false], ["the server itself, and the writer had pressed Stop", person, 0, false]] as const)(
    "behind a stopped turn that never ended, whose hold %s ended", async (_who, presser, later, tried) => {
      const t = await saved({ hold: "blocked", stopped: true });
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.nativeIssueId, t.issueId)), hold = and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, t.issueId));
      const stoppedAt = new Date(Date.now() - 24 * 60_000).toISOString();
      await db.update(heartbeatRuns).set({ resultJson: { ...run!.resultJson, cancelledByUserId: presser, turnStoppedAt: stoppedAt, personStop: { requestedAt: stoppedAt, userId: presser },
        cancellation: { source: "operator", expected: true, initiator: { type: "user", id: presser }, reason: "Stopped", recordedAt: stoppedAt } } }).where(eq(heartbeatRuns.id, run!.id));
      const [action] = await db.select().from(issueRecoveryActions).where(hold), recordedAt = new Date(Date.now() - 15 * 60_000);
      await db.update(issueRecoveryActions).set({ resolvedAt: new Date(recordedAt.getTime() + later * 60_000),
        evidence: { ...action!.evidence, automaticRecovery: { ...(action!.evidence.automaticRecovery as object), recordedAt: recordedAt.toISOString() } } }).where(hold);
      await t.pass();
      await t.pass();
      // Tried or not is this pass's decision: then the message's wait names the hold. Whether it starts is ordinary admission's, and this run has no proof of its stop.
      const [waiting] = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'commentId' = ${t.commentId}`);
      expect((waiting?.payload?.executionWait as { recoveryActionId?: string } | undefined)?.recoveryActionId).toBe(tried ? action!.id : undefined);
    }, 60_000);

  it.each(["backlog", "blocked"] as const)("behind a stopped turn that never ended waits on a task that a person then set to %s, and is tried after that", async status => {
    const t = await saved({ hold: "blocked", stopped: true }), hold = and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, t.issueId)), tasks = issueService(db);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.nativeIssueId, t.issueId)), stoppedAt = new Date(Date.now() - 24 * 60_000).toISOString();
    await db.update(heartbeatRuns).set({ resultJson: { ...run!.resultJson, cancelledByUserId: otherPerson, turnStoppedAt: stoppedAt, personStop: { requestedAt: stoppedAt, userId: otherPerson },
      cancellation: { source: "operator", expected: true, initiator: { type: "user", id: otherPerson }, reason: "Stopped", recordedAt: stoppedAt } } }).where(eq(heartbeatRuns.id, run!.id));
    const [action] = await db.select().from(issueRecoveryActions).where(hold), recordedAt = new Date(Date.now() - 15 * 60_000);
    await db.update(issueRecoveryActions).set({ resolvedAt: recordedAt,
      evidence: { ...action!.evidence, automaticRecovery: { ...(action!.evidence.automaticRecovery as object), recordedAt: recordedAt.toISOString() } } }).where(hold);
    const waits = async () => (await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
      .where(sql`${agentWakeupRequests.payload}->>'commentId' = ${t.commentId}`)).map(row => (row.payload?.executionWait as { recoveryActionId?: string } | undefined)?.recoveryActionId);
    const reason = async () => (await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
      .where(sql`${agentWakeupRequests.payload}->>'commentId' = ${t.commentId}`)).map(row => (row.payload?.executionWait as { message?: string } | undefined)?.message);
    await tasks.update(t.issueId, { status, actorUserId: otherPerson });
    beforeAdmission.asked = 0;
    await t.pass();
    await t.pass();
    expect(beforeAdmission.asked, "how often the queue was asked").toBe(0);
    // It says why, and names the hold that lets it go on.
    expect(await waits()).toEqual([action!.id]);
    expect(await reason()).toEqual([status === "blocked" ? "Your message waits: the task is set to Blocked." : "Your message waits: the task is in the backlog."]);
    expect(await t.starts()).toEqual([]);
    await tasks.update(t.issueId, { status: "in_progress", actorUserId: otherPerson });
    await t.pass();
    // Tried: whether it starts is ordinary admission's, as above.
    expect(beforeAdmission.asked).toBeGreaterThan(0);
  }, 60_000);

  it("behind a run that simply fell waits in the backlog too, when a later message names the hold that a person ended", async () => {
    const t = await saved({ hold: "person_blocked", later: true });
    const [action] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, t.issueId)));
    const of = (commentId: string) => sql`${agentWakeupRequests.payload}->>'commentId' = ${commentId}`;
    const [later] = await db.select().from(agentWakeupRequests).where(of(t.laterId!));
    await db.update(agentWakeupRequests).set({ payload: { ...later!.payload, executionWait: { reason: "execution_recovery", message: "Recovering saved work.", recoveryActionId: action!.id } } }).where(of(t.laterId!));
    await issueService(db).update(t.issueId, { status: "backlog", actorUserId: otherPerson });
    beforeAdmission.asked = 0;
    await t.pass();
    // The earlier message is picked in place of the one that names the hold. Both wait until the task is open again.
    expect(beforeAdmission.asked).toBe(0);
    expect(await t.starts()).toEqual([]);
    const [first] = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(of(t.commentId));
    expect(first!.payload?.executionWait).toMatchObject({ message: "Your message waits: the task is in the backlog." });
    await issueService(db).update(t.issueId, { status: "in_progress", actorUserId: otherPerson });
    await t.pass();
    await t.pass();
    expect(await t.starts()).toHaveLength(1);
  }, 60_000);

  it.each(["look", "passLook", "pass"] as const)("waits in the backlog behind a fallen run and starts once when opened (%s)", async way => {
    const t = await saved({ hold: "restored", wait: "nameless" }), tasks = issueService(db);
    await tasks.update(t.issueId, { status: "backlog", actorUserId: person });
    await t[way]();
    expect(await t.starts()).toEqual([]);
    expect(await t.request()).toEqual({ status: "deferred_issue_execution", runId: null });
    await tasks.update(t.issueId, { status: "in_progress", actorUserId: person });
    await t.pass();
    await t.pass();
    expect((await t.starts()).map(start => start.context?.wakeCommentId)).toEqual([t.commentId]);
  }, 60_000);

  it.each(["look", "passLook", "pass"] as const)("keeps a message blocked between the look and the task lock (%s)", async way => {
    const t = await saved({ hold: "restored" }), tasks = issueService(db);
    beforeAdmission.change = async () => { await tasks.update(t.issueId, { status: "blocked", actorUserId: person }); };
    await t[way]();
    expect(beforeAdmission.change).toBeNull();
    expect(await t.starts()).toEqual([]);
    expect(await t.request()).toEqual({ status: "deferred_issue_execution", runId: null });
    await tasks.update(t.issueId, { status: "in_progress", actorUserId: person });
    await t.pass();
    await t.pass();
    expect((await t.starts()).map(start => start.context?.wakeCommentId)).toEqual([t.commentId]);
  }, 60_000);

  it.each(["look", "passLook", "pass"] as const)("uses the message time when Blocked came before the request was saved (%s)", async way => {
    const t = await saved({ hold: "restored" });
    await issueService(db).update(t.issueId, { status: "blocked", actorUserId: person });
    await db.update(agentWakeupRequests).set({ requestedAt: new Date() }).where(eq(agentWakeupRequests.id, t.requestId));
    await t[way]();
    expect(await t.starts()).toEqual([]);
    await issueService(db).update(t.issueId, { status: "in_progress", actorUserId: person });
    await t.pass();
    expect(await t.starts()).toHaveLength(1);
  }, 60_000);

  it.each(["look", "pass"] as const)("keeps a message when another hold ended blocked between message and request (%s)", async way => {
    const t = await saved({ hold: "restored_then_person_blocked" });
    await db.update(issueRecoveryActions).set({ evidence: { runId: randomUUID() } }).where(and(eq(issueRecoveryActions.sourceIssueId, t.issueId), eq(issueRecoveryActions.outcome, "blocked")));
    await db.update(agentWakeupRequests).set({ requestedAt: new Date() }).where(eq(agentWakeupRequests.id, t.requestId));
    await t[way]();
    expect(await t.starts()).toEqual([]);
  }, 60_000);

  it.each(["look", "passLook"] as const)("leaves the message to a later run even after it was stopped (%s)", async way => {
    const t = await saved({ hold: "restored", newer: true });
    await db.update(heartbeatRuns).set({ status: "cancelled", nativeIssueId: way === "look" ? t.issueId : null,
      resultJson: { cancelledByActorType: "user", cancelledByUserId: person } }).where(and(eq(heartbeatRuns.nativeIssueId, t.issueId), eq(heartbeatRuns.status, "succeeded")));
    await t[way]();
    expect(await t.starts()).toEqual([]);
  }, 60_000);

  // Press the board's real Stop twice before the run ends. Only a press that takes effect counts.
  it.each(["between", "after", "missed", "held"] as const)("reads the last effective press from the Stop route (%s)", async order => {
    const t = await saved({ hold: "restored" }), app = express();
    app.use((req, _res, next) => { req.actor = { type: "board", userId: person, source: "session", companyIds: [companyId] } as never; next(); });
    app.use("/api", agentRoutes(db));
    const press = () => request(app).post(`/api/heartbeat-runs/${t.runId}/cancel`).expect(order === "held" ? 202 : 200);
    const run = eq(heartbeatRuns.id, t.runId), finish = eq(nativeRunFinalizations.runId, t.runId);
    await db.update(heartbeatRuns).set({ status: "running", finishedAt: null, resultJson: { firstTurnDispatchCommitted: true },
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } }).where(run);
    const scope = { companyId, issueId: t.issueId, runId: t.runId };
    if (order !== "held") {
      const [contract] = await db.insert(completionContracts).values({ companyId, issueId: t.issueId, revision: 1,
        schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter",
        incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
        createdByActorType: "system", createdByActorId: "test" }).returning();
      await db.update(heartbeatRuns).set({ completionContractId: contract!.id }).where(run);
      const [result] = await db.insert(nativeRunResults).values({ ...scope, completionContractId: contract!.id, serverFingerprint: t.runId,
        schemaStatus: "accepted", canonicalSha256: randomUUID(), resultJson: { terminal: { runTerminalState: "failed", turnTerminalState: "failed" } } }).returning();
      await db.update(nativeRunFinalizations).set({ phase: "observed", resultId: result!.id }).where(finish);
    } else await db.update(nativeRunFinalizations).set({ phase: "observed" }).where(finish);
    const write = async () => {
      const now = new Date();
      await db.update(issueComments).set({ createdAt: now }).where(eq(issueComments.id, t.commentId));
      await db.update(agentWakeupRequests).set({ requestedAt: now, status: "deferred_issue_execution" }).where(eq(agentWakeupRequests.id, t.requestId));
    };
    try {
      // Not written yet when the presses come: a press gives its author's own waiting words back.
      if (order === "after") await db.update(agentWakeupRequests).set({ status: "completed" }).where(eq(agentWakeupRequests.id, t.requestId));
      await press();
      if (order !== "after") await write();
      if (order === "missed") {
        await db.update(nativeRunFinalizations).set({ resultId: null }).where(finish);
        await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: t.runId, seq: 1, eventType: "turn.completed" });
      }
      await press();
      if (order === "after") await write();
    } finally {
      await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(run);
      await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", resultId: null }).where(finish);
    }
    await t.look();
    await t.pass();
    expect((await t.starts()).map(start => start.context?.wakeCommentId)).toEqual(order === "after" || order === "missed" ? [t.commentId] : []);
  }, 60_000);

  // A Pause that follows the Stop doesn't undo it: a Pause alone never writes this receipt. What is sent later than that is new.
  it.each(["a Stop", "a Stop, then a Pause of the task", "a Stop before it was sent again"])("the run's receipt takes the message back until it is sent again (%s)", async what => {
    const t = await saved({ hold: "restored" }), [message] = await db.select({ sent: sql<string>`${issueComments.createdAt}::text` }).from(issueComments).where(eq(issueComments.id, t.commentId));
    await db.update(heartbeatRuns).set({ resultJson: { personStop: { userId: person, requestedAt: message!.sent, returned: [t.commentId], returnedSentAt: { [t.commentId]: message!.sent } },
      ...(what.endsWith("task") ? { treeHoldTurnStop: { holdId: randomUUID() } } : {}) } }).where(eq(heartbeatRuns.id, t.runId));
    if (what.endsWith("again")) await db.update(issueComments).set({ createdAt: new Date() }).where(eq(issueComments.id, t.commentId));
    expect([...await returnedByPersonStop(db, companyId, [t.commentId])]).toEqual(what.endsWith("again") ? [] : [t.commentId]);
  }, 60_000);

  it.each(["blocked", "backlog"] as const)("a colleague's message survives a refused first try after %s", async status => {
    const t = await saved({ hold: "blocked", stopped: true }), tasks = issueService(db);
    const stoppedAt = new Date(Date.now() - 24 * 60_000).toISOString();
    await db.update(heartbeatRuns).set({ resultJson: { cancelledByActorType: "user", cancelledByUserId: otherPerson,
      turnStoppedAt: stoppedAt, personStop: { requestedAt: stoppedAt, userId: otherPerson },
      cancellation: { source: "operator", expected: true, initiator: { type: "user", id: otherPerson }, reason: "Stopped", recordedAt: stoppedAt } } }).where(eq(heartbeatRuns.id, t.runId));
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: t.runId, seq: 1, eventType: "turn.started" });
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    await db.update(issueRecoveryActions).set({ resolvedAt: new Date(String((action!.evidence.automaticRecovery as { recordedAt: string }).recordedAt)) }).where(eq(issueRecoveryActions.id, action!.id));
    const wait = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, t.requestId)))[0]!.payload?.executionWait;
    await tasks.update(t.issueId, { status, actorUserId: otherPerson });
    await t.pass();
    expect(await wait()).toMatchObject({ reason: "task_blocked", recoveryActionId: action!.id });
    // Force the first admission to lack the proof that this was a stopped turn. It must save the named recovery wait.
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - 'turnStoppedAt'` }).where(eq(heartbeatRuns.id, t.runId));
    await tasks.update(t.issueId, { status: "in_progress", actorUserId: otherPerson });
    await t.pass();
    expect(await t.starts()).toEqual([]);
    expect(await wait()).toMatchObject({ reason: "execution_recovery", recoveryActionId: action!.id });
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || jsonb_build_object('turnStoppedAt', ${stoppedAt}::text)` }).where(eq(heartbeatRuns.id, t.runId));
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: t.runId, seq: 2, eventType: "native.local_process_stopped" });
    await t.pass();
    await t.pass();
    expect((await t.starts()).map(start => start.context?.wakeCommentId)).toEqual([t.commentId]);
  }, 60_000);

  it("shows a message still waiting when the task is done as its hold ends", async () => {
    const t = await saved({ hold: "restored", wait: "named", task: "done" });
    await t.pass();
    expect(await t.starts()).toEqual([]);
    expect(await t.request()).toEqual({ status: "deferred_issue_execution", runId: null });
    const [savedWake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, t.requestId));
    expect(savedWake!.payload?.executionWait).toMatchObject({ message: "Waiting for execution recovery. Your message is saved." });
  }, 60_000);

  it("is left to a later run of the task by the pass", async () => {
    const t = await saved({ hold: "restored", newer: true });
    await t.pass();
    expect(await t.starts()).toEqual([]);
  }, 60_000);

  it("starts nothing for the agent that no longer has the task", async () => {
    for (const wait of ["none", "nameless"] as const) {
      const t = await saved({ hold: "restored", task: "moved", wait });
      await t.look();
      await t.pass();
      expect((await t.starts()).filter(start => start.agentId === agentId)).toEqual([]);
    }
  }, 60_000);

  // The look finds an open task that the agent has. Before the queue takes the message, somebody hands the task over or closes it.
  it.each([["handed over", { assigneeAgentId: otherAgentId }], ["closed", { status: "done" }], ["cancelled", { status: "cancelled" }]] as const)(
    "starts nothing when the task is %s while the message is let in, and keeps the message saved", async (_what, change) => {
      for (const wait of ["none", "nameless"] as const) {
        const t = await saved({ hold: "restored", wait });
        let changed = 0;
        beforeAdmission.change = async () => { changed += (await db.update(issues).set(change).where(eq(issues.id, t.issueId)).returning({ id: issues.id })).length; };
        await t.look();
        expect(changed, "the look let the message in").toBe(1);
        expect(await t.starts()).toEqual([]);
        expect(await t.request()).toEqual({ status: "deferred_issue_execution", runId: null });
        const [task] = await db.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId }).from(issues).where(eq(issues.id, t.issueId));
        expect(task).toMatchObject(change);
      }
    }, 60_000);

  // Somebody else stopped the start that the message waited for. It came back, and the same look lets it in by a road of its own.
  it("starts once when it came back from a start that somebody else stopped", async () => {
    for (const wait of ["none", "nameless"] as const) {
      const t = await saved({ hold: "restored", stopped: true, returned: true, wait });
      await t.look();
      expect((await t.starts()).map(start => start.context?.wakeCommentId)).toEqual([t.commentId]);
    }
  }, 60_000);

  it.each([["handed over", { assigneeAgentId: otherAgentId }], ["closed", { status: "done" }], ["cancelled", { status: "cancelled" }]] as const)(
    "starts nothing when the task is %s while a message that came back is let in, and keeps it saved", async (_what, change) => {
      for (const wait of ["none", "nameless"] as const) {
        const t = await saved({ hold: "restored", stopped: true, returned: true, wait });
        let changed = 0;
        beforeAdmission.change = async () => { changed += (await db.update(issues).set(change).where(eq(issues.id, t.issueId)).returning({ id: issues.id })).length; };
        await t.look();
        expect(changed, "the look let the message in").toBe(1);
        expect(await t.starts()).toEqual([]);
        expect(await t.request()).toEqual({ status: "deferred_issue_execution", runId: null });
      }
    }, 60_000);

  // The server's pass over saved messages comes to the same door later. It must find the task as it is then.
  it.each([["handed over", { assigneeAgentId: otherAgentId }], ["closed", { status: "done" }], ["cancelled", { status: "cancelled" }]] as const)(
    "starts nothing when the task is %s while the pass lets the message in, and keeps the message saved", async (_what, change) => {
      for (const wait of ["none", "nameless"] as const) {
        const t = await saved({ hold: "restored", wait });
        let changed = 0;
        beforeAdmission.change = async () => { changed += (await db.update(issues).set(change).where(eq(issues.id, t.issueId)).returning({ id: issues.id })).length; };
        await t.pass();
        expect(changed, "the pass let the message in").toBe(1);
        expect(await t.starts()).toEqual([]);
        expect(await t.request()).toEqual({ status: "deferred_issue_execution", runId: null });
      }
    }, 60_000);

  // The pass comes by every few seconds, for as long as the task is not open. The saved message is the record of itself: nothing is written
  // beside it, and the queue, which takes the task's lock, is not asked each time.
  it.each([
    ["a person set to Blocked", "restored", { status: "blocked", actorUserId: person }],
    ["a person set to Blocked after an unconfirmed Stop", "unconfirmed", { status: "blocked", actorUserId: person }],
    ["somebody else set to Blocked after an unconfirmed Stop", "unconfirmed", { status: "blocked", actorAgentId: otherAgentId }],
    ["a person put in the backlog after an unconfirmed Stop", "unconfirmed", { status: "backlog", actorUserId: person }],
  ] as const)("leaves no new record at any pass on a task that %s, and starts once after that", async (_what, hold, change) => {
    for (const wait of ["none", "nameless"] as const) {
      const t = await saved({ hold, wait }), tasks = issueService(db);
      await tasks.update(t.issueId, change);
      beforeAdmission.asked = 0;
      for (let pass = 0; pass < 10; pass++) await t.pass();
      expect(await t.records()).toEqual([{ status: "deferred_issue_execution", reason: "issue_commented" }]);
      expect(beforeAdmission.asked, "how often the queue was asked").toBe(0);
      expect(await t.starts()).toEqual([]);
      await tasks.update(t.issueId, { status: "in_progress", actorUserId: person });
      await t.pass();
      await t.pass();
      expect((await t.starts()).map(start => start.context?.wakeCommentId)).toEqual([t.commentId]);
    }
  }, 60_000);

  // Here the pass finds an open task, and the queue finds it closed. It says no, and the message stays the one record.
  it.each([["look", "restored", "done"], ["pass", "restored", "cancelled"], ["pass", "unconfirmed", "blocked"], ["pass", "unconfirmed", "backlog"]] as const)(
    "leaves no new record when the queue finds the task changed (%s, %s, %s)", async (way, hold, status) => {
      for (const wait of ["none", "nameless"] as const) {
        const t = await saved({ hold, wait });
        let changed = 0;
        beforeAdmission.change = async () => { changed += (await db.update(issues).set({ status }).where(eq(issues.id, t.issueId)).returning({ id: issues.id })).length; };
        await t[way]();
        expect(changed, "the message was let in").toBe(1);
        expect(await t.records()).toEqual([{ status: "deferred_issue_execution", reason: "issue_commented" }]);
        expect(await t.starts()).toEqual([]);
      }
    }, 60_000);
});
