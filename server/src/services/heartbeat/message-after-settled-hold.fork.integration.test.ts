import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issueRecoveryActions,
  issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { heartbeatService } from "../heartbeat.js";
import { createHeartbeatRunState } from "./run-state.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./run-admission.js";

/** What another request does to the task between the look at a waiting message and the queue's own transaction. */
const beforeAdmission = vi.hoisted(() => ({ change: null as null | (() => Promise<void>) }));
vi.mock("../../modules/wake-queue/index.js", async importOriginal => {
  const real = await importOriginal<typeof import("../../modules/wake-queue/index.js")>();
  return { ...real, createWakeQueue: (...args: Parameters<typeof real.createWakeQueue>) => {
    const queue = real.createWakeQueue(...args);
    return { ...queue, admitIssueWake: async (...input: Parameters<typeof queue.admitIssueWake>) => { const { change } = beforeAdmission; beforeAdmission.change = null; await change?.(); return queue.admitIssueWake(...input); } } as typeof queue;
  } };
});

// A person writes while a run works, and the run falls. Its recovery hold can be settled before the message is looked at. Then nothing
// is left to recover from, yet the message was put down as waiting for the recovery, without a name of what it waited for: no pass
// came back to it, and it was never answered. Real PostgreSQL and the product's own look and pass; no run starts here.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported).each([["one server", ""], ["several servers", "true"]])("a message behind a run that fell, %s", (_name, shared) => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  const companyId = randomUUID(), person = randomUUID(), agentId = randomUUID(), otherAgentId = randomUUID();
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

  type Shape = { hold: "restored" | "blocked" | "board" | "person_blocked" | "restored_then_person_blocked"; continued?: Record<string, unknown>; wait?: "nameless" | "none"; stopped?: boolean;
    /** Minutes ago that a person pressed Stop while the run was ending. The run then failed, and no cancellation is on record. */
    pressed?: number; /** And pressed it again. The run's mark keeps the first press. */ pressedAgain?: number; later?: boolean; newer?: boolean; task?: "done" | "moved" };
  async function saved({ hold, continued, wait = "none", stopped, pressed, pressedAgain, later, newer, task }: Shape) {
    const issueId = randomUUID(), runId = randomUUID(), at = (minutes: number) => new Date(Date.now() - minutes * 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: task === "done" ? "done" : "in_progress", assigneeAgentId: task === "moved" ? otherAgentId : agentId, responsibleUserId: person });
    const run = { companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", invocationSource: "automation", triggerDetail: "system",
      responsibleUserId: person, contextSnapshot: { issueId } };
    await db.insert(heartbeatRuns).values({ ...run, id: runId, status: stopped ? "cancelled" : "failed", createdAt: at(30), startedAt: at(30), finishedAt: at(20),
      errorCode: stopped ? "cancelled" : "native_continuation_requires_reconciliation", nativePhase: "terminal_failure", nativeSessionId: randomUUID(),
      runnerInstanceId: randomUUID(), ...(stopped ? { resultJson: { cancelledByActorType: "user", cancelledByUserId: person, cancellation: {
        source: "operator", expected: true, initiator: { type: "user", id: person }, reason: "Stopped", recordedAt: at(21).toISOString() } } } : {}),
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
      ...(hold === "board" ? { ownerType: "board", status: "active" } : { ownerType: "system", status: "resolved", outcome: hold === "blocked" ? hold : "restored", resolvedAt: at(15) }),
      evidence: { runId, ...continued, ...(hold === "blocked" ? { automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked",
        actionOutcome: "unknown", recordedAt: at(15).toISOString() } } : {}) } } as never);
    const write = async (body: string, minutes: number) => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: person, body, createdAt: at(minutes), updatedAt: at(minutes) }).returning();
      const id = randomUUID();
      await db.insert(agentWakeupRequests).values({ id, companyId, agentId, source: "automation", triggerDetail: "system", status: "deferred_issue_execution",
        reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person, requestedAt: at(minutes), createdAt: at(minutes), updatedAt: at(10),
        payload: { issueId, mutation: "comment", commentId: comment!.id, ...(wait === "nameless" ? { executionWait: { reason: "execution_recovery", message: "Waiting for execution recovery. Your message is saved." } } : {}),
          _paperclipWakeContext: { issueId, taskId: issueId, wakeReason: "issue_commented", wakeCommentIds: [comment!.id], wakeCommentId: comment!.id } } } as never);
      return { id, commentId: comment!.id };
    };
    const first = await write("Look at April too.", 25), second = later ? await write("And at May.", 21) : null;
    const heartbeat = heartbeatService(db);
    const starts = async () => (await db.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, sql`${heartbeatRuns.contextSnapshot} ? 'wakeReason'`)));
    const request = async () => (await db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, first.id)))[0]!;
    return { issueId, request, commentId: first.commentId, laterId: second?.commentId, starts,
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
});
