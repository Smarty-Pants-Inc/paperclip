// test-budget:allow-standalone-db: fork-only caught RED for Retry advice and the recovery stop time in the execution blocker; the owning suite execution-blocker-read.test.ts is an upstream file that fork cases may not extend
import { randomUUID } from "node:crypto";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { NATIVE_SANDBOX_DISK_FULL_ACTION } from "./native-runtime/native-sandbox-disk-full.js";
import { REMOTE_WORKSPACE_CAPTURE_POLICY_VERSION } from "./remote-workspace-snapshot-archive.js";
import { CONTINUE_FROM_SAVED_STATE_TEXT, createSystemRecovery, readSystemRecovery, systemRecoverySchema } from "./system-recovery-state.js";
import { updateSystemRecovery } from "./system-recovery.js";
import { workspaceRecoverySchema } from "./workspace-recovery-receipt.js";

// Retry advice shows only beside an offered Retry, and its facts and other routes stay. A saved-work recovery in
// progress names the latest time it stops waiting, and never a time already past.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("execution blocker Retry advice and recovery stop time", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("execution-blocker-retry-advice-");
    db = createDb(database.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  // A task held by a recovery action. A running source run offers no Retry; a failed one does.
  async function held(runStatus: "running" | "failed" | "cancelled", nextAction: string, evidence: (runId: string) => Record<string, unknown> = () => ({}),
    runPatch: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Advice fixture", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Advice agent", adapterType: "process", status: "active" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Advice task", status: "blocked", assigneeAgentId: agentId });
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: runStatus, runtimeMode: "legacy",
      startedAt: new Date("2020-01-01T00:00:00Z"), contextSnapshot: { issueId },
      ...(runStatus === "failed" ? { finishedAt: new Date("2020-01-01T00:01:00Z"), errorCode: "adapter_failed", error: "Fixture failure" } : {}),
      ...runPatch,
    }).returning();
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "legacy_execution_requires_reconciliation", fingerprint: run!.id, status: "active", nextAction,
      evidence: { runId: run!.id, ...evidence(run!.id) } });
    return { companyId, agentId, issueId, runId: run!.id };
  }
  const blockerOf = async (f: { companyId: string; issueId: string }) => (await getExecutionBlocker(db, f.companyId, f.issueId))!;
  const system = (runId: string, patch: Record<string, unknown>) => ({ schema: systemRecoverySchema.shape.schema.value, policyVersion: 1,
    capturePolicyVersion: REMOTE_WORKSPACE_CAPTURE_POLICY_VERSION, phase: "preserve_files", state: "scheduled", attempts: 1, intentId: null,
    revision: 1, attemptId: null, retriesUsed: 1, sourceRunId: runId, generationId: randomUUID(), nextAttemptAt: null,
    freshAttemptRunId: null, providerCooldownAt: null, preservationOperationIds: [],
    failure: { code: "export_interrupted", retryClass: "retry_transient", evidenceFingerprint: "c".repeat(64) }, ...patch });
  const recovery = (runId: string, status: "recovering" | "blocked", patch: Record<string, unknown> = {}) => ({
    schema: workspaceRecoverySchema.shape.schema.value, runId, stage: "restoring_files", status, attempt: 1, requestIds: [], ...patch });

  it.each([
    ["Saving the agent's files failed. Retry to try again.", "Saving the agent's files failed."],
    [CONTINUE_FROM_SAVED_STATE_TEXT, CONTINUE_FROM_SAVED_STATE_TEXT.replace("Retry, or your next message, tries", "Your next message tries")],
    ["Choose a supported model for this agent, then retry the task. Automatic retries are stopped.",
      "Choose a supported model for this agent. Automatic retries are stopped."],
    ["Retry restored the last saved files. Send a message to continue.", "Retry restored the last saved files. Send a message to continue."],
    ["Inspect the source run. Retry or send a message to continue.", "Inspect the source run. Send a message to continue."],
  ])("keeps the facts and other routes while Retry is not offered: %s", async (stored, shown) => {
    const blocker = await blockerOf(await held("running", stored));
    expect(blocker).toMatchObject({ canRetry: false, nextAction: shown });
  });

  it("keeps the facts of a run error that advises Retry while Retry is not offered: the full disk", async () => {
    const blocker = await blockerOf(await held("running", "Inspect the source run.", undefined, { error: NATIVE_SANDBOX_DISK_FULL_ACTION }));
    expect(blocker.canRetry).toBe(false);
    expect(blocker.runError).toBe(NATIVE_SANDBOX_DISK_FULL_ACTION.replace(", then press Retry.", "."));
  });

  it.each([
    ["Retry is unavailable while the files are saved.", "Retry is unavailable while the files are saved."],
    ["Retry-After: 60. Inspect the source run.", "Retry-After: 60. Inspect the source run."],
    ["You can retry your request, or contact us. Inspect the source run.", "You can retry your request, or contact us. Inspect the source run."],
  ])("keeps facts about Retry that advise nothing: %s", async (stored, shown) => {
    expect((await blockerOf(await held("running", stored))).nextAction).toBe(shown);
  });

  const wait = "A message is waiting. The agent starts as soon as it can.";
  const inspect = "Automatic recovery stopped. Inspect the run before sending a new message to request continuation.";
  it.each([
    ["queued", 0, wait], ["scheduled_retry", 0, wait], ["running", 0, "The agent is working on this task."],
    ["queued wake", 0, wait], ["deferred", 1, wait], ["settling", 1, wait], ["automatic", 0, "The task continues as soon as it can."],
    ["before Stop", 1, inspect], ["input only", 1, inspect], ["unverified", 1, inspect], ["none", 0, inspect],
  ] as const)("after Stop, asks for a message only without a start: %s", async (plan, savedMessageCount, expected) => {
    const stopped = new Date("2020-01-01T00:01:00Z");
    const f = await held("cancelled", "Automatic recovery stopped.", undefined, {
      createdAt: new Date(stopped.getTime() - 1000), startedAt: null, finishedAt: stopped, errorCode: "cancelled", resultJson: { cancellation: {
        source: "operator", initiator: { type: "user" }, expected: true, reason: "Stopped by the user", recordedAt: stopped.toISOString(),
      } },
    });
    const { companyId, agentId, issueId } = f;
    if (plan === "automatic") {
      await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, scopeKind: "issue", status: "queued", contextSnapshot: { issueId } });
    } else if (plan !== "none") {
      const requestedAt = plan === "before Stop" ? new Date(stopped.getTime() - 1) : new Date();
      const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "reader",
        createdAt: requestedAt, body: "Only May, please." }).returning();
      if (plan === "queued" || plan === "scheduled_retry" || plan === "running") {
        // A queued run does not take the task's execution lock until it starts.
        await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, scopeKind: "issue", status: plan,
          contextSnapshot: { issueId, wakeReason: "issue_commented", wakeCommentId: message!.id },
          scheduledRetryAt: plan === "scheduled_retry" ? new Date(Date.now() + 60_000) : null });
      } else {
        await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: "reader", status: plan === "queued wake" ? "queued" : "deferred_issue_execution",
          requestedAt, payload: { issueId, commentId: message!.id, preDispatchInputOnly: plan === "input only",
            executionWait: plan === "deferred" ? undefined : { reason: plan === "unverified" ? "previous_execution_unverified" : "execution_settling" } } });
      }
    }
    const blocker = await blockerOf(f);
    expect(blocker).toMatchObject({ runId: f.runId, runStatus: "cancelled", canContinue: false, canRetry: false, savedMessageCount });
    expect(blocker.nextAction).toBe(expected);
  });

  it("keeps a Retry advice beside an offered Retry", async () => {
    const blocker = await blockerOf(await held("failed", "Saving the agent's files failed. Retry to try again."));
    expect(blocker.canRetry).toBe(true);
    expect(blocker.nextAction).toMatch(/^Saving the agent's files failed\. Retry to try again\. A person can use Retry/);
  });

  it("keeps the outcome of a blocked saved-work recovery that offers no Retry", async () => {
    const now = Date.now();
    const f = await held("running", "Inspect the source run.", runId => ({
      workspaceRecovery: recovery(runId, "blocked", { retryable: false }),
      systemRecovery: system(runId, { state: "exhausted", attempts: 6, revision: 6, retriesUsed: 5, attemptId: randomUUID(),
        deadlineAt: now - 60_000, firstFailureAt: now - 31 * 60_000 }) }));
    const blocker = await blockerOf(f);
    expect(blocker).toMatchObject({ canRetry: false, workspaceRecovery: { status: "blocked", canRetry: false } });
    const shown = "Paperclip could not recover the agent's saved files after 6 tries. The agent will not repeat its work.";
    expect(blocker.workspaceRecovery!.message).toBe(shown);
    expect(blocker.nextAction).toBe(shown);
  });

  it("names the latest time a saved-work recovery in progress stops waiting", async () => {
    const now = Date.now();
    const deadlineAt = now + 20 * 60_000;
    const generationId = randomUUID();
    const f = await held("failed", "Inspect the source run.", runId => ({ workspaceRecovery: recovery(runId, "recovering"),
      systemRecovery: system(runId, { deadlineAt, firstFailureAt: deadlineAt - 30 * 60_000, nextAttemptAt: now + 60_000, generationId }) }));
    // The window names the saved-work recovery generation it belongs to: a person's later request starts another.
    expect((await blockerOf(f)).workspaceRecovery).toMatchObject({ status: "recovering", message: "Recovering saved work…",
      waitUntil: new Date(deadlineAt).toISOString(), generationId });
    // A hold with no saved-work recovery: the fresh-continuation fallback's bound from its first pending check.
    const firstPendingAt = now - 5 * 60_000;
    const g = await held("failed", "Inspect the source run.", runId => ({ workspaceRecovery: recovery(runId, "recovering"),
      freshContinuationCheck: { kind: "exact_recovery_pending", firstPendingAt } }));
    expect((await blockerOf(g)).workspaceRecovery).toMatchObject({ waitUntil: new Date(firstPendingAt + 30 * 60_000).toISOString() });
  });

  it("names no stop and no delay for a recovery a person's Retry re-armed, until the new attempt fails", async () => {
    const now = Date.now();
    // An exhausted recovery from an hour ago, with the fallback's old pending check.
    const f = await held("failed", "Inspect the source run.", runId => ({ workspaceRecovery: recovery(runId, "blocked", { retryable: true }),
      systemRecovery: system(runId, { state: "exhausted", attempts: 6, revision: 6, retriesUsed: 5, attemptId: randomUUID(),
        deadlineAt: now - 30 * 60_000, firstFailureAt: now - 60 * 60_000 }),
      freshContinuationCheck: { kind: "exact_recovery_pending", firstPendingAt: now - 40 * 60_000 } }));
    // The person's Retry starts a new generation with a fresh budget, as task Retry writes it.
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    const previous = readSystemRecovery(action!.evidence)!;
    const intentId = randomUUID();
    await updateSystemRecovery(db, { companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: action!.id }, previous,
      { ...createSystemRecovery(previous.sourceRunId, intentId), revision: previous.revision + 1,
        preservationOperationIds: previous.preservationOperationIds, providerCooldownAt: previous.providerCooldownAt,
        nextAttemptAt: previous.providerCooldownAt });
    const blocker = await blockerOf(f);
    expect(blocker.workspaceRecovery).toMatchObject({ status: "queued", message: "Recovering saved work…" });
    expect(blocker.workspaceRecovery).not.toHaveProperty("waitUntil");
    expect(blocker.workspaceRecovery).not.toHaveProperty("overdue");
    expect(blocker.nextAction).not.toMatch(/taking longer/i);
  });

  it("never names a stop time already past: a re-armed recovery says it is taking longer", async () => {
    const now = Date.now();
    // A hold from 10:00 re-armed at 11:00 with no pending check: its stop time from the first failure is long past.
    const f = await held("failed", "Inspect the source run.", runId => ({ workspaceRecovery: recovery(runId, "recovering"),
      systemRecovery: system(runId, { deadlineAt: now - 30 * 60_000, firstFailureAt: now - 60 * 60_000, nextAttemptAt: now + 60_000 }) }));
    const blocker = await blockerOf(f);
    expect(blocker.workspaceRecovery).toMatchObject({ status: "recovering",
      message: "Still recovering saved work; this is taking longer than expected.", overdue: true });
    expect(blocker.workspaceRecovery).not.toHaveProperty("waitUntil");
  });
});
