import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import { environmentResumeErrorData, JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueRecoveryActions,
  issues } from "@paperclipai/db";
import { ENVIRONMENT_PROVIDER_WAIT, ENVIRONMENT_PROVIDER_WAIT_KEY, readEnvironmentProviderWait } from "../services/environment-provider-wait.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { heartbeatService } from "../services/heartbeat.js";
import { ReusableSandboxResumeError } from "../services/reusable-sandbox-resume-error.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A provider outage uses up the two quick retries, and the task then waits patiently: up to twelve tries in thirty minutes.
// The provider can answer one of these tries by refusing to resume the task's saved sandbox. That is the same outage.
describe("a task that waits for its environment provider", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const userId = "task-owner";
  let companyCount = 0;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("patient-wait-");
    db = createDb(temporary.connectionString, { maxConnections: 6 });
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: "owner@example.invalid", createdAt: new Date(), updatedAt: new Date() });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  }, 60_000);

  /** What the provider answers: it starts no sandbox (HTTP 502), or it refuses to resume the saved one. */
  const outage = () => new JsonRpcCallError({ code: -32000, message: "Sandbox creation failed (HTTP 502)",
    data: { schema: "paperclip/environment-acquire-error/v1", providerDiagnostic: { httpStatus: 502 } } });
  const refusedResume = (message: string, status: number) => () => new ReusableSandboxResumeError({ provider: "stand-in", providerLeaseId: "saved-sandbox",
    cause: Object.assign(new Error(message), { status }) });
  /** A provider plugin's own timeout: only the typed code says so, not the text. */
  const typedTimeout = () => new ReusableSandboxResumeError({ provider: "stand-in", providerLeaseId: "saved-sandbox",
    cause: new JsonRpcCallError({ code: -32000, message: "The sandbox did not answer", data: environmentResumeErrorData({ code: "ETIMEDOUT" }) }) });
  const RESUME_OUTAGE = refusedResume("Service unavailable", 503);
  const settling = "The stopped Daytona sandbox is still settling cancelled work. Retry shortly.";
  const resumeSettling = () => new ReusableSandboxResumeError({ provider: "daytona", providerLeaseId: "saved-sandbox",
    cause: new JsonRpcCallError({ code: -32000, message: settling }) });

  async function fixture() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const prefix = `PW${String.fromCharCode(65 + companyCount++)}`;
    await db.insert(companies).values({ id: companyId, name: "Patient wait", issuePrefix: prefix, defaultResponsibleUserId: userId,
      defaultDecisionOwnerUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('task-turn')"], cwd: process.cwd() } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the notes", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId, issueNumber: 1, identifier: `${prefix}-1` });

    const answers: Array<() => Error> = [];
    const local = environmentRuntimeService(db).getDriver("local")!;
    const heartbeat = heartbeatService(db, { environmentRuntime: environmentRuntimeService(db, { drivers: [{ ...local,
      async acquireRunLease(input) {
        // A retry that an earlier case left waiting can come due here. It takes none of this case's answers.
        const answer = input.companyId === companyId ? answers.shift() : undefined;
        if (answer) throw answer();
        return local.acquireRunLease(input);
      } }] }) });
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)).orderBy(asc(heartbeatRuns.createdAt));
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    const settle = async () => {
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
    };
    /** The task's first run, and then `retries` of its scheduled retries, each at its due time. The provider gives `given`, one per run. */
    const start = async (...given: Array<() => Error>) => {
      answers.push(...given);
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId } });
      await settle();
      for (let retry = 1; retry < given.length; retry += 1) await next();
      expect(answers).toEqual([]);
    };
    const next = async (...given: Array<() => Error>) => {
      answers.push(...given);
      const [scheduled] = (await runs()).filter(run => run.status === "scheduled_retry");
      expect(scheduled).toBeDefined();
      const due = new Date();
      await db.update(heartbeatRuns).set({ scheduledRetryAt: due }).where(eq(heartbeatRuns.id, scheduled!.id));
      await heartbeat.promoteDueScheduledRetries(due);
      await settle();
      return (await runs()).find(run => run.id === scheduled!.id)!;
    };
    /** The wait of the retry that is due next. */
    const waiting = async () => {
      const [scheduled] = (await runs()).filter(run => run.status === "scheduled_retry");
      return { reason: scheduled?.scheduledRetryReason, attempt: scheduled?.scheduledRetryAttempt,
        since: readEnvironmentProviderWait(scheduled?.contextSnapshot)?.waitingSince };
    };
    /** The wait began `ms` ago. */
    const waited = async (ms: number) => {
      const [scheduled] = (await runs()).filter(run => run.status === "scheduled_retry");
      await db.update(heartbeatRuns).set({ contextSnapshot: { ...scheduled!.contextSnapshot, [ENVIRONMENT_PROVIDER_WAIT_KEY]: {
        ...readEnvironmentProviderWait(scheduled!.contextSnapshot), waitingSince: new Date(Date.now() - ms).toISOString() } } })
        .where(eq(heartbeatRuns.id, scheduled!.id));
    };
    const holds = () => db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.status, "active")));
    const handedOver = async () => {
      if ((await task()).status !== "blocked") await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
      return { status: (await task()).status, holds: (await holds()).map(hold => hold.ownerType) };
    };
    return { start, next, waiting, waited, runs, task, holds, handedOver };
  }

  it.each([
    { refusal: "with a server error", answer: RESUME_OUTAGE },
    { refusal: "because it limits requests", answer: refusedResume("Too many requests", 429) },
    { refusal: "with a typed timeout", answer: typedTimeout },
    { refusal: "while the sandbox still changes its state", answer: refusedResume("Sandbox state change in progress", 400) },
    { refusal: "while Daytona settles cancelled work", answer: resumeSettling },
    { refusal: "while Daytona settles cancelled work with conflict status", answer: refusedResume(settling, 409) },
  ])("goes on waiting when the provider refuses the resume $refusal", async ({ answer }) => {
    const f = await fixture();
    await f.start(outage, outage, outage);
    const began = await f.waiting();
    expect(began).toMatchObject({ reason: "environment_provider_wait", attempt: 1 });
    await f.next(answer);
    expect((await f.runs()).filter(run => run.status === "failed").map(run => run.errorCode)).toEqual([
      ...Array(3).fill("environment_provider_unavailable"), "reusable_sandbox_resume_failed"]);
    // The same wait: its next try, counted from the same start.
    expect(await f.waiting()).toEqual({ reason: "environment_provider_wait", attempt: 2, since: began.since });
    expect(await f.holds()).toEqual([]);
    expect((await f.task()).status).toBe("in_progress");
    expect(await taskInterruptionPresentation(db, await f.task())).toMatchObject({ state: "working", canRetry: false,
      retryWait: { reason: "environment_provider_wait", message: expect.stringContaining("\"Local\"") } });
    expect(await f.next()).toMatchObject({ status: "succeeded" });
  }, 120_000);

  it("begins to wait when the quick retries end with a refused resume", async () => {
    const f = await fixture();
    await f.start(RESUME_OUTAGE, RESUME_OUTAGE, RESUME_OUTAGE);
    expect(await f.waiting()).toMatchObject({ reason: "environment_provider_wait", attempt: 1 });
    expect(await f.holds()).toEqual([]);
  }, 120_000);

  it.each([
    { refusal: "outage", cause: Object.assign(new Error("Service unavailable"), { status: 503 }) },
    { refusal: "settling", cause: new Error("Resume refused", { cause: new Error(settling) }) },
  ])("tries again when the time of the sandbox's last writer is over, not before ($refusal)", async ({ cause }) => {
    const f = await fixture();
    await f.start(outage, outage, outage);
    const deadline = new Date(Date.now() + 7 * 60_000);
    await f.next(() => new ReusableSandboxResumeError({ provider: "stand-in", providerLeaseId: "saved-sandbox", retryNotBefore: deadline,
      cause }));
    expect(await f.waiting()).toMatchObject({ reason: "environment_provider_wait", attempt: 2 });
    expect((await f.runs()).find(run => run.status === "scheduled_retry")?.scheduledRetryAt).toEqual(deadline);
  }, 120_000);

  it.each([{ refusal: "outage", answer: RESUME_OUTAGE }, { refusal: "settling", answer: resumeSettling }])(
    "asks a person when the resume is still refused after thirty minutes ($refusal)", async ({ answer }) => {
    const f = await fixture();
    await f.start(outage, outage, outage);
    await f.waited(ENVIRONMENT_PROVIDER_WAIT.ceilingMs + 60_000);
    await f.next(answer);
    expect(await f.waiting()).toMatchObject({ reason: undefined });
    expect(await f.handedOver()).toEqual({ status: "blocked", holds: ["board"] });
  }, 120_000);

  it.each([
    { refusal: "the provider denies access", answer: refusedResume("Forbidden: request timed out for this key", 403) },
    { refusal: "the provider's status is final, whatever its text says", answer: refusedResume("Not found: the idle timeout deleted it", 404) },
    { refusal: "the reason is unknown", answer: refusedResume("Sandbox configuration is not valid", 400) },
  ])("asks a person at once when $refusal", async ({ answer }) => {
    const f = await fixture();
    await f.start(outage, outage, outage);
    await f.next(answer);
    expect(await f.waiting()).toMatchObject({ reason: undefined });
    expect(await f.handedOver()).toEqual({ status: "blocked", holds: ["board"] });
  }, 120_000);
});
