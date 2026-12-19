// Fork-only: a person's Retry of a failed native run that waits for its own same-run resume is consumed when that resume
// is CLAIMED. Real Postgres, the real requestTaskRetry, the real claim (claimNativeSessionResumptions) and the real drain
// release; nothing mocked except three lookups of the wake-queue adapter's constructor (see releaseRun).
//
// A's first start fails on a held port and the run persists a same-run resume; while it waits it reads `failed` and keeps
// the task (queue.ts, pendingResumeHold). A Retry pressed then is parked `deferred_issue_execution` behind that run.
// When the resumed run finished and answered, the drain promoted the parked Retry into a second run, which answered
// the same message again. The resume is the retry of that input, so the claim of the resume now takes the parked Retry
// in the same transaction. A resume that is refused or deferred never claims, so its Retry stays parked and explained.
import { randomUUID } from "node:crypto";
import { and, eq, ne } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueRelations, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { claimNativeSessionResumptions } from "../services/native-runtime/native-finalization-reconciler.js";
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
  async function waitingForResume() {
    const [company] = await db.insert(companies).values({ name: "Resume fixture", issuePrefix: `R${Math.floor(Math.random() * 1e6)}`,
      defaultResponsibleUserId: "owner" }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Resume agent", adapterType: "process", status: "idle",
      lifecycleState: "ready", adapterConfig: { command: process.execPath, args: ["-e", "0"], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true, maxConcurrentRuns: 1 } } }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Resume task", status: "in_progress",
      priority: "medium", assigneeAgentId: agent.id, responsibleUserId: "owner" }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, issueId: issue.id,
      nativeIssueId: issue.id, runtimeMode: "native", invocationSource: "on_demand", status: "failed", finishedAt: new Date(),
      errorCode: "native_session_transport_interrupted", contextSnapshot: { issueId: issue.id },
      runnerProfileJson: { nativeExecutionInput: { prompt: "A" } } }).returning();
    await db.update(issues).set({ executionRunId: run.id }).where(eq(issues.id, issue.id));
    await db.insert(nativeRunFinalizations).values({ runId: run.id, companyId: company.id, issueId: issue.id, phase: "retryable_failure",
      attempt: 1, failureDetail: { recoveryMode: "bootstrap_retry", providerSessionEstablished: false } });
    return { company, agent, issue, run };
  }
  type Fixture = Awaited<ReturnType<typeof waitingForResume>>;

  const press = (f: Fixture, key = randomUUID()) => requestTaskRetry({ db, companyId: f.company.id, issueId: f.issue.id,
    actorId: "owner", actorSource: "session", idempotencyKey: key, observedRunId: f.run.id });
  const wakeOf = async (requestId: string) => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, requestId)))[0]!;
  const otherRuns = (f: Fixture) => db.select().from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.issueId, f.issue.id), ne(heartbeatRuns.id, f.run.id)));
  /** The real claim of the run's same-run resume (the reconciler's own). */
  const claim = (f: Fixture) => claimNativeSessionResumptions({ db, runnerInstanceId: "test-runner", runIds: [f.run.id], now: new Date() });
  /** The drain's release of a finished run: promotes whatever is parked behind it. (The adapter's three lookups are stand-ins.) */
  const releaseRun = (f: Fixture) => createReleaseIssueExecution({
    issueLock: createPostgresWakeQueueAdapter(db, {
      resolveResponsibleUserId: async () => "owner",
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      resolveSessionBeforeForWakeup: async () => null,
    }),
    recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
  })({ companyId: f.company.id, runId: f.run.id, now: new Date(), suppressImmediateRecovery: true });

  it("is parked while the resume waits (the person's Retry is accepted and kept)", async () => {
    const f = await waitingForResume();
    const receipt = await press(f);
    expect(receipt).toMatchObject({ accepted: true, stale: false, observedRunId: f.run.id });
    expect(await wakeOf(receipt.requestId!)).toMatchObject({ status: "deferred_issue_execution", runId: null });
  });

  it("is taken by the claim of the resume, in the same transaction: coalesced on the run, no second run", async () => {
    const f = await waitingForResume();
    const receipt = await press(f);
    expect(await claim(f)).toHaveLength(1);
    expect(await wakeOf(receipt.requestId!)).toMatchObject({ status: "coalesced", runId: f.run.id });
    expect(await otherRuns(f)).toEqual([]);
  });

  it("leaves nothing to promote when the resumed run finishes: no second answer", async () => {
    const f = await waitingForResume();
    const receipt = await press(f);
    expect(await claim(f)).toHaveLength(1);
    await db.update(heartbeatRuns).set({ status: "succeeded", errorCode: null, finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.run.id));
    await db.update(nativeRunFinalizations).set({ phase: "committed" }).where(eq(nativeRunFinalizations.runId, f.run.id));
    const released = await releaseRun(f);
    expect(released.outcome.kind).not.toBe("promoted");
    expect(await wakeOf(receipt.requestId!)).toMatchObject({ status: "coalesced", runId: f.run.id });
    expect(await otherRuns(f)).toEqual([]);
  });

  // A resume that WILL NOT run never claims. The review's shapes: the task waits on a blocker (a blocker that reopened after
  // the Retry was accepted), the agent can no longer be invoked. The Retry stays parked, as on base, and explained.
  it("keeps the parked Retry when the resume is refused: a task waiting on a blocker", async () => {
    const f = await waitingForResume();
    const receipt = await press(f);
    const [blocker] = await db.insert(issues).values({ companyId: f.company.id, title: "Blocker", status: "todo", priority: "medium" }).returning();
    await db.insert(issueRelations).values({ companyId: f.company.id, issueId: blocker.id, relatedIssueId: f.issue.id, type: "blocks" });
    expect(await claim(f)).toEqual([]);
    expect(await wakeOf(receipt.requestId!)).toMatchObject({ status: "deferred_issue_execution", runId: null });
  });

  it("keeps the parked Retry when the resume is refused: the agent can no longer be invoked", async () => {
    const f = await waitingForResume();
    const receipt = await press(f);
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agent.id));
    expect(await claim(f)).toEqual([]);
    expect(await wakeOf(receipt.requestId!)).toMatchObject({ status: "deferred_issue_execution", runId: null });
  });

  // The review's stored state: an older remote bootstrap failure keeps a runner PID with no runner-exit proof. Direct
  // reconciliation excludes a retained PID and remote recovery needs the missing proof, so nothing claims it: the Retry
  // must stay parked and explained, not be finished at the press.
  it("keeps the parked Retry when the run keeps a runner PID without exit proof and no claim can take it", async () => {
    const f = await waitingForResume();
    await db.update(heartbeatRuns).set({ processPid: 4242 }).where(eq(heartbeatRuns.id, f.run.id));
    const receipt = await press(f);
    expect(await wakeOf(receipt.requestId!)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect(await claim(f)).toEqual([]);
    expect(await wakeOf(receipt.requestId!)).toMatchObject({ status: "deferred_issue_execution", runId: null });
  });

  it("keeps a Retry that carries more than the person's click", async () => {
    const f = await waitingForResume();
    const receipt = await press(f);
    const wake = await wakeOf(receipt.requestId!);
    await db.update(agentWakeupRequests).set({ payload: { ...wake.payload, queuedCommentIds: [randomUUID()] } }).where(eq(agentWakeupRequests.id, wake.id));
    expect(await claim(f)).toHaveLength(1);
    expect(await wakeOf(receipt.requestId!)).toMatchObject({ status: "deferred_issue_execution", runId: null });
  });

  // Nothing is lost: the claim takes the press, but if that resume itself then ends failed the run is an ordinary failed run
  // again and the next Retry is accepted and handled exactly as the Retry of a failed run that never had a resume.
  it("offers Retry again when the claimed resume ends failed, handled as any failed run's Retry", async () => {
    const resumed = await waitingForResume();
    const first = await press(resumed);
    expect(await claim(resumed)).toHaveLength(1);
    expect(await wakeOf(first.requestId!)).toMatchObject({ status: "coalesced" });
    await db.update(heartbeatRuns).set({ status: "failed", errorCode: "native_session_recovery_failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, resumed.run.id));
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure" }).where(eq(nativeRunFinalizations.runId, resumed.run.id));
    const again = await press(resumed);
    expect(again).toMatchObject({ accepted: true, stale: false, observedRunId: resumed.run.id });
    expect(again.requestId).not.toBe(first.requestId);
    const afterResume = await wakeOf(again.requestId!);
    const outcomeAfterResume = (await releaseRun(resumed)).outcome.kind;

    const plain = await waitingForResume();
    await db.delete(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, plain.run.id));
    const plainReceipt = await press(plain);
    const plainWake = await wakeOf(plainReceipt.requestId!);
    const plainOutcome = (await releaseRun(plain)).outcome.kind;

    expect(afterResume).toMatchObject({ status: plainWake.status, runId: plainWake.runId });
    expect(afterResume.status).not.toBe("coalesced");
    expect(outcomeAfterResume).toBe(plainOutcome);
  }, 60_000);

  it("pressing twice with one key is one request", async () => {
    const f = await waitingForResume();
    const key = randomUUID();
    const first = await press(f, key), second = await press(f, key);
    expect(second.requestId).toBe(first.requestId);
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.company.id))).toHaveLength(1);
  });

  it("does not take the Retry of another run", async () => {
    const f = await waitingForResume();
    const receipt = await press(f);
    const wake = await wakeOf(receipt.requestId!);
    const other = { ...(wake.payload as Record<string, unknown>) } as { taskRetry: Record<string, unknown> };
    await db.update(agentWakeupRequests).set({ payload: { ...wake.payload, taskRetry: { ...other.taskRetry, sourceRunId: randomUUID() } } })
      .where(eq(agentWakeupRequests.id, wake.id));
    expect(await claim(f)).toHaveLength(1);
    expect((await wakeOf(receipt.requestId!)).status).toBe("deferred_issue_execution");
  });
});
