// test-budget:allow-standalone-db: fork-only real-Postgres cases kept out of the upstream recovery suites so upstream syncs merge cleanly
// A turn that a person stopped can still end its run as failed, as when its computer is lost before the files are saved. Two passes then look at
// the task: the recovery of stranded tasks, and the sweep of assigned work, which starts a task again that stands still.
import { randomUUID as id } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns as runs, issueComments, issueRecoveryActions, issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase, type EmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { heartbeatService } from "../heartbeat.js";

let database: EmbeddedPostgresTestDatabase;
let db: Db;
const connections: ReturnType<typeof createDb>[] = [];
beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("stopped-run-failed-");
  db = createDb(database.connectionString);
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
afterEach(async () => { for (const one of connections.splice(0)) await one.$client.end({ timeout: 5 }); });
afterAll(async () => {
  await db?.$client.end({ timeout: 5 });
  await database?.cleanup();
});

const MIN = 60_000, ago = (minutes: number) => new Date(Date.now() - minutes * MIN);
type Failed = { status?: string; errorCode?: string; resultJson?: Record<string, unknown>; endedMinutesAgo?: number };

/** A person said yes on a card while this run's turn was at work. The run then ended as it says here. */
async function task({ status = "failed", errorCode = "native_workspace_sync_out_retry_exhausted", resultJson = {}, endedMinutesAgo = 3 }: Failed, issueStatus = "in_progress") {
  const companyId = id(), issueId = id(), agentId = id(), person = id(), runId = id();
  await db.insert(authUsers).values({ id: person, name: "Avery", email: `${person}@example.test`, createdAt: ago(60), updatedAt: ago(60) });
  await db.insert(companies).values({ id: companyId, name: "Stop", issuePrefix: `S${companyId.slice(0, 5).toUpperCase()}`, defaultResponsibleUserId: person, requireBoardApprovalForNewAgents: false });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "process", runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
  // The agent's one place is taken, so what a recovery starts stays in line instead of running.
  await db.insert(runs).values({ companyId, agentId, invocationSource: "automation", triggerDetail: "system", status: "running", startedAt: new Date(), contextSnapshot: { wakeReason: "busy_slot" } });
  await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: issueStatus, assigneeAgentId: agentId, responsibleUserId: person, createdAt: ago(50), updatedAt: ago(endedMinutesAgo) });
  await db.insert(issueThreadInteractions).values({ companyId, issueId, createdByAgentId: agentId, kind: "request_confirmation", status: "accepted", continuationPolicy: "wake_assignee",
    resolvedByUserId: person, resolvedAt: ago(20), updatedAt: ago(20), payload: { version: 1, prompt: "File the ledger?" }, result: { version: 1, outcome: "accepted" } });
  // An earlier turn of the task, whose conversation is saved.
  await db.insert(runs).values({ companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status: "succeeded", invocationSource: "issue", createdAt: ago(45), startedAt: ago(45), finishedAt: ago(40), contextSnapshot: { issueId } });
  await db.insert(runs).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status, errorCode, error: "The files could not be saved.",
    invocationSource: "issue", triggerDetail: "comment", createdAt: ago(30), startedAt: ago(30), finishedAt: ago(endedMinutesAgo), responsibleUserId: person, contextSnapshot: { issueId }, resultJson });
  // A server of its own for each task: one server starts at most ten such tasks a minute.
  const own = createDb(database.connectionString, { maxConnections: 4 });
  connections.push(own);
  const heartbeat = heartbeatService(own);
  /** What a pass has put in line for this task. */
  const started = async () => (await db.select().from(runs).where(eq(runs.companyId, companyId))).map(run => run.contextSnapshot as Record<string, unknown>)
    .filter(context => context.issueId === issueId && context.source).map(context => context.source);
  return { companyId, issueId, runId, agentId, person, started,
    stranded: () => heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId }),
    assignedWork: async () => (await heartbeat.checkAssignedWorkInvariant({ companyId, issueId }))! };
}
const press = { userId: "avery", requestedAt: ago(4).toISOString() };
const stopped = { personStop: { ...press, interrupt: { turnId: id(), state: "acknowledged" } } };
const settling = { personStop: { ...press, pending: [id()] } };
const wasStarted = ["issue.assigned_work_invariant"], waitsForPerson = { kind: "ok", clause: "waiting", reason: "user_stop" };

describe.each(["in_progress", "blocked"])("a task whose last run failed (%s)", issueStatus => {
  it.each(["failed", "timed_out", "interrupted"])("waits for the person who had stopped that run's turn (%s)", async status => {
    const t = await task({ status, resultJson: stopped }, issueStatus);
    expect((await t.assignedWork()).verdict).toEqual(waitsForPerson);
    await t.stranded();
    expect(await t.started()).toEqual([]);
  });

  const goesOn: Record<string, Failed> = {
    "nobody stopped it": {},
    "a Pause of the task ended the turn, and its Resume is over": { resultJson: { ...stopped, treeHoldTurnStop: { holdId: id(), stoppedAt: press.requestedAt } } },
    "a Pause of the agent ended the turn, and its Resume is over": { resultJson: { ...stopped, pauseTurnStop: { requestedAt: press.requestedAt } } },
    "a Pause cancelled the turn that a Stop had met, and its Resume is over": { resultJson: { ...stopped, pauseStop: { holds: ["manual"] } } },
    "the Stop found no turn, and its mark only keeps the messages it gave back": { resultJson: { personStop: { ...press, pending: [], returned: [id()] } } },
    "the server that had to settle the Stop is gone for more than five minutes": { resultJson: settling, endedMinutesAgo: 6 },
  };
  it.each(Object.keys(goesOn))("goes on by itself: %s", async why => {
    const t = await task(goesOn[why]!, issueStatus);
    await t.stranded();
    expect((await t.assignedWork()).outcome).toBe("repaired");
    expect(await t.started()).toEqual(wasStarted);
  });

  /** Something that a person said waits on the task, since that many minutes. The Stop came four minutes ago, or earlier. */
  async function waits(t: Awaited<ReturnType<typeof task>>, minutes: number, comments: number[] = [minutes], requestedByActorType = "user") {
    const said = await db.insert(issueComments).values(comments.map(at => ({ companyId: t.companyId, issueId: t.issueId, authorType: "user" as const, authorUserId: t.person, body: "Check May.", createdAt: ago(at), updatedAt: ago(at) }))).returning();
    await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", triggerDetail: "system", reason: "issue_execution_deferred", status: "deferred_issue_execution",
      requestedByActorType, requestedByActorId: t.person, requestedAt: ago(minutes), createdAt: ago(minutes), updatedAt: ago(minutes),
      payload: { issueId: t.issueId, commentId: said[0]!.id, _paperclipWakeContext: { issueId: t.issueId, wakeCommentIds: said.map(one => one.id), wakeCommentId: said.at(-1)!.id } } });
  }
  const longAgo = { resultJson: { personStop: { ...stopped.personStop, requestedAt: ago(20).toISOString() } }, endedMinutesAgo: 15 };
  it.each([["a message that they write after the Stop", 10, [10]], ["a message after the Stop that joined an older one", 30, [30, 10]]] as const)("goes on for %s", async (_what, since, comments) => {
    const t = await task(longAgo, issueStatus);
    await waits(t, since, [...comments]);
    await t.stranded();
    expect((await t.assignedWork()).outcome).toBe("repaired");
    expect(await t.started()).toEqual(wasStarted);
  });
  it.each([["a message from before the Stop", 30, "user"], ["a wake that no person asked for", 10, "system"]] as const)("doesn't go on for %s", async (_what, since, by) => {
    const t = await task(longAgo, issueStatus);
    await waits(t, since, [30], by);
    await t.stranded();
    expect((await t.assignedWork()).verdict).toEqual(waitsForPerson);
    expect(await t.started()).toEqual([]);
  });

  it("is left alone while the Stop is still being settled", async () => {
    const t = await task({ resultJson: settling }, issueStatus);
    await t.stranded();
    expect((await t.assignedWork()).verdict).toEqual({ kind: "settling", recheckAt: expect.any(Date) });
    expect(await t.started()).toEqual([]);
  });

  it("still gets the stopped turn's files saved, and then waits for the person", async () => {
    const t = await task({ resultJson: stopped, endedMinutesAgo: 30 }, issueStatus);
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog", ownerType: "system", status: "active",
      cause: "native_workspace_sync_out_retry_exhausted", fingerprint: `files:${t.runId}`, nextAction: "Save the files.", evidence: { runId: t.runId,
        systemRecovery: { schema: "paperclip.system-recovery.v1", policyVersion: 1, sourceRunId: t.runId, generationId: id(), revision: 1, state: "scheduled", attempts: 0, nextAttemptAt: ago(20).getTime() },
        workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: t.runId, status: "queued" } } }).returning();
    const check = await t.assignedWork();
    expect([check.verdict, check.outcome]).toEqual([{ kind: "violation", reason: "saved_work_recovery_overdue", stale: false }, "started_saved_work_recovery"]);
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date() }).where(eq(issueRecoveryActions.id, hold!.id));
    expect((await t.assignedWork()).verdict).toEqual(waitsForPerson);
    expect(await t.started()).toEqual([]);
  });
});

it("no later start is booked for a run that a person stopped and that then met a usage limit", async () => {
  const limit = { errorCode: "provider_quota", resultJson: { errorFamily: "provider_quota", providerQuotaRetryNotBefore: new Date(Date.now() + 60 * MIN).toISOString() } };
  const booked = async (failed: Failed) => {
    const t = await task(failed);
    const seen = await t.stranded();
    const [issue] = await db.select().from(issues).where(eq(issues.id, t.issueId));
    return { booked: issue!.monitorNextCheckAt !== null, exempted: seen.operatorCancelExempted };
  };
  expect(await booked(limit)).toEqual({ booked: true, exempted: 0 });
  expect(await booked({ ...limit, resultJson: { ...limit.resultJson, ...stopped } })).toEqual({ booked: false, exempted: 1 });
});
