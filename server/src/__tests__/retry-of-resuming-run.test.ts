// Fork-only: a person's Retry of a failed native run that waits for its own same-run resume joins that resume.
// Real Postgres, the real requestTaskRetry, the real wake queue and drain; nothing mocked.
//
// A's first start fails on a held port and the run persists a same-run resume; while it waits it reads `failed` and
// keeps the task (queue.ts, pendingResumeHold). A Retry pressed then used to be parked `deferred_issue_execution`
// behind that run; when the resumed run finished and answered, the drain promoted it into a second run, which
// answered the same message again. The resume is the retry of that input, so the Retry now joins it.
import { randomUUID } from "node:crypto";
import { and, eq, ne } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueRelations, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

suite("a Retry of a failed run that waits for its own same-run resume", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-retry-of-resuming-run-");
    db = createDb(temporary.connectionString);
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end();
    await temporary?.cleanup();
  });

  /** A failed native run holding the task and waiting for its same-run resume: finalization `retryable_failure`, no result. */
  async function waitingForResume(options: { resume?: boolean } = {}) {
    const [company] = await db.insert(companies).values({ name: "Resume fixture", issuePrefix: `R${Math.floor(Math.random() * 1e6)}`,
      defaultResponsibleUserId: "owner" }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Resume agent", adapterType: "process", status: "idle",
      lifecycleState: "ready", adapterConfig: { command: process.execPath, args: ["-e", "0"], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true, maxConcurrentRuns: 1 } } }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Resume task", status: "in_progress",
      priority: "medium", assigneeAgentId: agent.id, responsibleUserId: "owner" }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, issueId: issue.id,
      nativeIssueId: issue.id, runtimeMode: "native", invocationSource: "on_demand", status: "failed", finishedAt: new Date(),
      errorCode: "native_session_transport_interrupted", contextSnapshot: { issueId: issue.id } }).returning();
    await db.update(issues).set({ executionRunId: run.id }).where(eq(issues.id, issue.id));
    if (options.resume !== false) await db.insert(nativeRunFinalizations).values({ runId: run.id, companyId: company.id,
      issueId: issue.id, phase: "retryable_failure" });
    return { company, agent, issue, run };
  }

  /** The drain's release of a finished run: promotes whatever is parked behind it. */
  const releaseRun = (f: Awaited<ReturnType<typeof waitingForResume>>) => createReleaseIssueExecution({
    issueLock: createPostgresWakeQueueAdapter(db, {
      resolveResponsibleUserId: async () => "owner",
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      resolveSessionBeforeForWakeup: async () => null,
    }),
    recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
  })({ companyId: f.company.id, runId: f.run.id, now: new Date(), suppressImmediateRecovery: true });

  const press = (f: Awaited<ReturnType<typeof waitingForResume>>, key = randomUUID()) => requestTaskRetry({ db, companyId: f.company.id,
    issueId: f.issue.id, actorId: "owner", actorSource: "session", idempotencyKey: key, observedRunId: f.run.id });
  const wakeOf = async (requestId: string) => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, requestId)))[0]!;
  const otherRuns = (f: Awaited<ReturnType<typeof waitingForResume>>) => db.select().from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.issueId, f.issue.id), ne(heartbeatRuns.id, f.run.id)));

  it("joins the resume: saved coalesced on the run, nothing parked, no second run", async () => {
    const f = await waitingForResume();
    const receipt = await press(f);
    expect(receipt).toMatchObject({ accepted: true, stale: false, observedRunId: f.run.id });
    expect(await wakeOf(receipt.requestId!)).toMatchObject({ status: "coalesced", runId: f.run.id });
    expect(await otherRuns(f)).toEqual([]);
  });

  it("starts nothing when the resumed run finishes: the release finds no parked Retry to promote", async () => {
    const f = await waitingForResume();
    const receipt = await press(f);
    // The resume settles: the run succeeds and the drain releases the task.
    await db.update(heartbeatRuns).set({ status: "succeeded", errorCode: null, finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.run.id));
    await db.update(nativeRunFinalizations).set({ phase: "committed" }).where(eq(nativeRunFinalizations.runId, f.run.id));
    const result = await releaseRun(f);
    expect(result.outcome.kind).not.toBe("promoted");
    expect(await wakeOf(receipt.requestId!)).toMatchObject({ status: "coalesced", runId: f.run.id });
    expect(await otherRuns(f)).toEqual([]);
  });

  // The guarantee that nothing is lost: pressing Retry while the resume waits is absorbed, not satisfied. If the resume
  // itself ends failed, the run is an ordinary failed run again: the next Retry is accepted and handled exactly as the
  // Retry of a failed run that never had a resume (same wake, same release outcome).
  it("offers Retry again when the resume ends failed, and handles it as the Retry of any failed run", async () => {
    const resumed = await waitingForResume();
    const first = await press(resumed);
    expect(await wakeOf(first.requestId!)).toMatchObject({ status: "coalesced" });
    // The resume ends failed for good: its finalization settles with nothing left to resume.
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure" }).where(eq(nativeRunFinalizations.runId, resumed.run.id));
    const again = await press(resumed);
    expect(again).toMatchObject({ accepted: true, stale: false, observedRunId: resumed.run.id });
    expect(again.requestId).not.toBe(first.requestId);
    const afterResume = await wakeOf(again.requestId!);
    const outcomeAfterResume = (await releaseRun(resumed)).outcome.kind;

    const plain = await waitingForResume({ resume: false });
    const plainReceipt = await press(plain);
    const plainWake = await wakeOf(plainReceipt.requestId!);
    const plainOutcome = (await releaseRun(plain)).outcome.kind;

    expect(afterResume).toMatchObject({ status: plainWake.status, runId: plainWake.runId });
    expect(afterResume.status).not.toBe("coalesced");
    expect(outcomeAfterResume).toBe(plainOutcome);
    expect((await wakeOf(again.requestId!)).status).toBe((await wakeOf(plainReceipt.requestId!)).status);
  }, 60_000);

  // The resume that WILL NOT run: a run that only holds the lock for a candidate resume the reconciler would refuse (here
  // the task waits on a blocker). Joining it would swallow the person's Retry: dispatch ignores a coalesced receipt and the
  // page offers the same Retry again. It is saved and parked as before.
  it("does not join a resume the reconciler would refuse: a task waiting on a blocker keeps its parked Retry", async () => {
    const f = await waitingForResume();
    const [blocker] = await db.insert(issues).values({ companyId: f.company.id, title: "Blocker", status: "todo", priority: "medium" }).returning();
    await db.insert(issueRelations).values({ companyId: f.company.id, issueId: blocker.id, relatedIssueId: f.issue.id, type: "blocks" });
    const receipt = await press(f);
    expect(receipt).toMatchObject({ accepted: true, stale: false });
    const wake = await wakeOf(receipt.requestId!);
    expect(wake.status).toBe("deferred_issue_execution");
    expect(wake.runId).toBeNull();
  });

  it("does not join a resume whose agent can no longer be invoked", async () => {
    const f = await waitingForResume();
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agent.id));
    const receipt = await press(f);
    expect(receipt).toMatchObject({ accepted: true, stale: false });
    expect((await wakeOf(receipt.requestId!)).status).not.toBe("coalesced");
  });

  it("pressing twice while the resume waits is one request", async () => {
    const f = await waitingForResume();
    const key = randomUUID();
    const first = await press(f, key), second = await press(f, key);
    expect(second.requestId).toBe(first.requestId);
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.company.id))).toHaveLength(1);
  });

  it("a Retry of a failed run that is NOT waiting for a resume is parked or started as before", async () => {
    const f = await waitingForResume({ resume: false });
    const receipt = await press(f);
    expect(receipt).toMatchObject({ accepted: true });
    expect((await wakeOf(receipt.requestId!)).status).not.toBe("coalesced");
  });

  it("a Retry of a run whose resume is pending but whose task another run now owns is stale", async () => {
    const f = await waitingForResume();
    const [other] = await db.insert(heartbeatRuns).values({ companyId: f.company.id, agentId: f.agent.id, issueId: f.issue.id,
      invocationSource: "on_demand", status: "running", startedAt: new Date(), contextSnapshot: { issueId: f.issue.id } }).returning();
    await db.update(issues).set({ executionRunId: other.id }).where(eq(issues.id, f.issue.id));
    const receipt = await press(f);
    expect(receipt).toMatchObject({ accepted: false, stale: true });
  });
});
