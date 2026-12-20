import { randomUUID } from "node:crypto";
import { and, desc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueRecoveryActions, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { heartbeatService } from "../heartbeat.js";

// An Antigravity launch that refuses for an account setting (credits not off
// or sign-in required) fails the same way every time. It must fail once and
// wait for a person with the reason, never schedule retries; a real transient
// spawn timeout still retries.
describe("Google Antigravity account refusal at session.open", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  const companyId = randomUUID(), owner = randomUUID();

  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("antigravity-account-refusal-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Antigravity refusals", issuePrefix: "AGY", defaultResponsibleUserId: owner });
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end().catch(() => undefined);
    await temporary?.cleanup();
    home?.cleanup();
    vi.unstubAllEnvs();
  });

  async function newAgentAndIssue(tag: string) {
    const agentId = randomUUID(), issueId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: `Antigravity agent ${tag}`, role: "engineer", status: "active",
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "acpx", acpxAgent: "antigravity", model: "gemini-3.8-flash-low",
        env: { GEMINI_API_KEY: "test-agy-key" }, cwd: home.home },
      runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: `Task ${tag}`, status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner });
    return { agentId, issueId };
  }

  // An older Runner reports an untyped providerFailure beside its structured
  // rejection code; the classifier must follow the code. A current Runner types
  // the refusal itself (it gives AGY_SIGN_IN_REQUIRED only for a definite
  // signed-out status).
  const untypedFailure = (code: string, text: string) => ({ schema: "paperclip.provider-failure.v1", provider: "antigravity",
    phase: "startup", category: "unknown", message: `${code}: ${text}`, retryability: "unknown" });
  const typedFailure = (code: string, category: string, message: string) => ({ schema: "paperclip.provider-failure.v1",
    provider: "antigravity", phase: "startup", category, message, retryability: "requires_action", providerCode: code });
  const refusalError = (code: string, text: string,
    options: { retryable?: boolean; providerFailure?: boolean; sent?: Record<string, unknown> } = {}) => {
    const message = `${code}: ${text}`;
    const providerFailure = options.providerFailure === false ? undefined : options.sent ?? untypedFailure(code, text);
    const commandResult = { commandId: "command_prp_00000002", commandType: "session.open", controllerSeq: 2,
      result: { code: "command_execution_failed",
        message: `failed to start ACPX provider: ACPX sidecar command session.open was rejected (retryable=${options.retryable === true}, classification=${code.toLowerCase()})`,
        ...(providerFailure ? { providerFailure } : {}), sidecarRejection: { command: "session.open", code, message } }, status: "failed" };
    const reported = { ...commandResult, result: { code: "command_execution_failed", message: "Provider request failed" } };
    return Object.defineProperty(new Error(`PRP command session.open failed: ${JSON.stringify(reported)}`),
      "runnerCommandResult", { value: commandResult, enumerable: false });
  };

  async function runToRest(issueId: string, launch: (open: number) => unknown) {
    let opens = 0;
    const heartbeat = heartbeatService(db, {
      nativeSessionBackendFactory: () => ({
        descriptor: async () => ({ kind: "mock" as const, name: "antigravity-refusal", version: "1",
          capabilities: { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true },
          runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }),
        openSession: async () => { opens += 1; throw launch(opens); },
      }) as never,
    });
    try {
      const [agent] = await db.select().from(agents).where(eq(agents.id, (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.assigneeAgentId!));
      await heartbeat.wakeup(agent!.id, { source: "on_demand", triggerDetail: "manual", reason: "manual",
        payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      for (let round = 0; round < 6; round += 1) {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)).orderBy(desc(heartbeatRuns.createdAt));
        const [ownerRow] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run!.id));
        if (ownerRow?.phase !== "retryable_failure") break;
        await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
          .where(eq(nativeRunFinalizations.runId, run!.id));
        heartbeat.scheduleNativeSessionResumeDispatch(run!.id, new Date());
        const before = opens;
        await expect.poll(() => opens, { timeout: 15_000 }).toBeGreaterThan(before);
        await heartbeat.drainActiveRunExecutions();
      }
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
    const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.issueId, issueId))).orderBy(desc(heartbeatRuns.createdAt));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, companyId),
      eq(nativeRunFinalizations.issueId, issueId))).orderBy(desc(nativeRunFinalizations.updatedAt));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const holds = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId)));
    return { opens, runs, coordinator, issue, holds };
  }

  const signInSent = typedFailure("AGY_SIGN_IN_REQUIRED", "authentication",
    "Google Antigravity sign-in is required on this host. Sign in to the signed-in Google account again, then Retry.");
  it.each([
    { code: "AGY_CREDITS_NOT_OFF", text: "Check the signed-in user's settings. Antigravity requires useG1Credits and userSettings.useAiCredits off.",
      category: "permission", reason: /useG1Credits.*useAiCredits/, sent: undefined },
    { code: "AGY_SIGN_IN_REQUIRED", text: "Antigravity sign-in is required on this host.",
      category: "authentication", reason: /sign-in is required/, sent: signInSent },
  ])("$code stops after one refused launch and blocks the task for a person", async ({ code, text, category, reason, sent }) => {
    const { issueId } = await newAgentAndIssue(code);
    const result = await runToRest(issueId, () => refusalError(code, text, { sent }));
    const run = result.runs[0]!;
    const retryRows = result.runs
      .filter(row => row.retryOfRunId !== null || row.scheduledRetryReason !== null || row.scheduledRetryAttempt !== 0)
      .map(row => ({ scheduledRetryReason: row.scheduledRetryReason, scheduledRetryAttempt: row.scheduledRetryAttempt,
        retryOfRunId: row.retryOfRunId }));
    const recordedRows = result.runs.map(row => ({ id: row.id, status: row.status, errorCode: row.errorCode,
      scheduledRetryReason: row.scheduledRetryReason, scheduledRetryAttempt: row.scheduledRetryAttempt,
      retryOfRunId: row.retryOfRunId }));
    const history = (result.coordinator?.recoveryHistory ?? []) as Array<{ disposition?: string }>;
    expect({
      opens: result.opens,
      retryRows,
      recordedRows,
      historyDispositions: history.map(entry => entry.disposition),
      run: { status: run.status, errorCode: run.errorCode, retryOfRunId: run.retryOfRunId,
        scheduledRetryReason: run.scheduledRetryReason, scheduledRetryAttempt: run.scheduledRetryAttempt },
      coordinator: { phase: result.coordinator?.phase, failureCode: result.coordinator?.failureCode,
        attempt: result.coordinator?.attempt, nextAttemptAt: result.coordinator?.nextAttemptAt, hasResult: Boolean(result.coordinator?.resultId) },
      providerFailure: (run.resultJson as Record<string, unknown> | null)?.providerFailure,
      issue: { status: result.issue?.status },
      holds: result.holds.map(hold => ({ kind: hold.kind, status: hold.status, ownerType: hold.ownerType,
        cause: hold.cause, nextAction: hold.nextAction })),
    }).toMatchObject({
      opens: 1,
      retryRows: [],
      historyDispositions: ["terminal_failure"],
      run: { status: "failed", errorCode: "native_provider_startup_rejected", retryOfRunId: null,
        scheduledRetryReason: null, scheduledRetryAttempt: 0 },
      coordinator: { phase: "terminal_failure", failureCode: "native_provider_startup_rejected", attempt: 1,
        nextAttemptAt: null, hasResult: false },
      providerFailure: { schema: "paperclip.provider-failure.v1", provider: "antigravity", phase: "startup",
        category, retryability: "requires_action", providerCode: code, message: expect.stringMatching(reason) },
      issue: { status: "blocked" },
      holds: [expect.objectContaining({ kind: "active_run_watchdog", status: "active", ownerType: "board",
        cause: "native_provider_startup_rejected", nextAction: expect.stringMatching(reason) })],
    });
    expect(run.error).toMatch(reason);
    expect(run.error).not.toContain("PRP command session.open");
    // The typed failure is stored as the run's providerFailure, and the failure
    // the Runner sent is kept beside it as received, on the run and on the
    // terminal attempt's record.
    const received = sent ?? untypedFailure(code, text);
    expect((run.resultJson as Record<string, unknown> | null)?.receivedProviderFailure).toEqual(received);
    expect((result.coordinator?.failureDetail as Record<string, unknown> | null)?.receivedProviderFailure).toEqual(received);
  }, 120_000);

  it("retries an older Runner's sign-in refusal that has no typed evidence, as a timeout may have caused it", async () => {
    // An older Runner named every failed sign-in check AGY_SIGN_IN_REQUIRED, a
    // timeout too, and typed none of them. Without the Runner's typed failure the
    // code proves nothing about the account, so the launch is retried as before.
    const { issueId } = await newAgentAndIssue("older-runner-sign-in");
    const result = await runToRest(issueId, () => refusalError("AGY_SIGN_IN_REQUIRED", "Antigravity sign-in is required on this host."));
    const history = (result.coordinator?.recoveryHistory ?? []) as Array<{ disposition?: string }>;
    expect(result.opens).toBeGreaterThan(1);
    expect(history.filter(entry => entry.disposition === "retryable_failure").length).toBeGreaterThanOrEqual(1);
    expect(result.runs[0]!.errorCode).not.toBe("native_provider_startup_rejected");
  }, 120_000);

  it("still retries a sign-in status check that ended without an answer", async () => {
    const { issueId } = await newAgentAndIssue("status-unknown");
    const result = await runToRest(issueId, () => refusalError("AGY_SIGN_IN_STATUS_UNKNOWN",
      "Could not confirm the Antigravity sign-in on this host.", { retryable: true, providerFailure: false }));
    const history = (result.coordinator?.recoveryHistory ?? []) as Array<{ disposition?: string }>;
    expect(result.opens).toBeGreaterThan(1);
    expect(history.filter(entry => entry.disposition === "retryable_failure").length).toBeGreaterThanOrEqual(1);
    expect(result.runs[0]!.errorCode).not.toBe("native_provider_startup_rejected");
    expect(JSON.stringify(result.runs[0]!.resultJson ?? {})).not.toContain("AGY_SIGN_IN_REQUIRED");
  }, 120_000);

  it("still retries a spawn timeout that is not an account refusal", async () => {
    const { issueId } = await newAgentAndIssue("timeout");
    const result = await runToRest(issueId, () => new Error("runner_local_connect_failed: PRP command session.open timed out"));
    const history = (result.coordinator?.recoveryHistory ?? []) as Array<{ disposition?: string }>;
    expect(result.opens).toBeGreaterThan(1);
    expect(history.filter(entry => entry.disposition === "retryable_failure").length).toBeGreaterThanOrEqual(1);
  }, 120_000);
});
