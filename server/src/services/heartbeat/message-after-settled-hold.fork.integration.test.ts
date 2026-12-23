import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issueRecoveryActions,
  issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { heartbeatService } from "../heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./run-admission.js";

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
  afterEach(() => { resetProcessRunAdmissionForTests(); vi.unstubAllEnvs(); });

  type Shape = { hold: "restored" | "blocked" | "board"; wait?: "nameless" | "none"; stopped?: boolean; newer?: boolean; task?: "done" | "moved" };
  async function saved({ hold, wait = "none", stopped, newer, task }: Shape) {
    const issueId = randomUUID(), runId = randomUUID(), wakeId = randomUUID(), at = (minutes: number) => new Date(Date.now() - minutes * 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: task === "done" ? "done" : "in_progress", assigneeAgentId: task === "moved" ? otherAgentId : agentId, responsibleUserId: person });
    const run = { companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", invocationSource: "automation", triggerDetail: "system",
      responsibleUserId: person, contextSnapshot: { issueId } };
    await db.insert(heartbeatRuns).values({ ...run, id: runId, status: stopped ? "cancelled" : "failed", createdAt: at(30), startedAt: at(30), finishedAt: at(20),
      errorCode: stopped ? "cancelled" : "native_continuation_requires_reconciliation", nativePhase: "terminal_failure", nativeSessionId: randomUUID(),
      runnerInstanceId: randomUUID(), ...(stopped ? { resultJson: { cancelledByActorType: "user", cancelledByUserId: person, cancellation: {
        source: "operator", expected: true, initiator: { type: "user", id: person }, reason: "Stopped", recordedAt: at(21).toISOString() } } } : {}) });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", attempt: 1, failureCode: "native_continuation_requires_reconciliation" });
    if (newer) await db.insert(heartbeatRuns).values({ ...run, status: "succeeded", createdAt: at(15), startedAt: at(15), finishedAt: at(12), nativePhase: "committed" });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${runId}`, returnOwnerAgentId: agentId, nextAction: "Check the run.", createdAt: at(20),
      ...(hold === "board" ? { ownerType: "board", status: "active" } : { ownerType: "system", status: "resolved", outcome: hold, resolvedAt: at(15) }),
      evidence: { runId, ...(hold === "blocked" ? { automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked",
        actionOutcome: "unknown", recordedAt: at(15).toISOString() } } : {}) } } as never);
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: person, body: "Look at April too.", createdAt: at(25), updatedAt: at(25) }).returning();
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "automation", triggerDetail: "system", status: "deferred_issue_execution",
      reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person, requestedAt: at(25), createdAt: at(25), updatedAt: at(10),
      payload: { issueId, mutation: "comment", commentId: comment!.id, ...(wait === "nameless" ? { executionWait: { reason: "execution_recovery", message: "Waiting for execution recovery. Your message is saved." } } : {}),
        _paperclipWakeContext: { issueId, taskId: issueId, wakeReason: "issue_commented", wakeCommentIds: [comment!.id], wakeCommentId: comment!.id } } } as never);
    const heartbeat = heartbeatService(db);
    const starts = async () => (await db.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, sql`${heartbeatRuns.contextSnapshot} ? 'wakeReason'`)));
    return { commentId: comment!.id, starts,
      /** What the end of the run, its sandbox given back and the end of its recovery do. */
      look: async () => {
        const [ended] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        await heartbeat.resumeRemoteStopComments(ended!);
      },
      pass: () => heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: wakeId }) };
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
    ["a person's Stop that came after it", { hold: "restored", stopped: true }],
    ["the end of its task", { hold: "restored", task: "done" }],
  ] as [string, Shape][])("stays as it is after %s", async (_what, shape) => {
    for (const wait of ["none", "nameless"] as const) {
      const t = await saved({ ...shape, wait });
      await t.look();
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
});
