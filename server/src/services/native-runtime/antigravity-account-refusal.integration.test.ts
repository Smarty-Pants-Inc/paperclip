import { randomUUID } from "node:crypto";
import { and, desc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueRecoveryActions, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { isAiAuthenticationActionRequired, isProviderAccessActionRequired, providerAccessFailureSql } from "../ai-auth-failure.js";
import { heartbeatService } from "../heartbeat.js";
import { strandedHoldRunColumns } from "../recovery/assigned-work-sweep.js";
import { recoveryRunResultColumn } from "../recovery/run-result-read.js";
import { strandedRunCauseIsTemporary } from "../recovery/stranded-hold-continuation.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";

// An Antigravity launch that refuses for an account setting (credits not off
// or sign-in required) fails the same way every time. It must fail once and
// wait for a person with the reason, never schedule retries. A sign-in check
// without a definite answer is proven retryable on the real sidecar transport
// (antigravity-acp-runtime.agy-account-refusal.integration.test.ts).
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

  // A token-shaped secret in what the provider printed (the sign-in check's output, say) and in the failure the
  // Runner sent. Neither record of the received failure may keep it.
  const CANARY = `ghp_Canary${"7".repeat(30)}`;
  const signInSent = typedFailure("AGY_SIGN_IN_REQUIRED", "authentication",
    `Google Antigravity sign-in is required on this host. agy login --status printed ${CANARY}`);
  it.each([
    { code: "AGY_CREDITS_NOT_OFF",
      text: `Check the signed-in user's settings. Antigravity requires useG1Credits and userSettings.useAiCredits off. ${CANARY}`,
      category: "permission", reason: /useG1Credits.*useAiCredits/, sent: undefined },
    { code: "AGY_SIGN_IN_REQUIRED", text: `Antigravity sign-in is required on this host. agy login --status printed ${CANARY}`,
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
    // terminal attempt's record, with the secret in it redacted.
    const received = sent ?? untypedFailure(code, text);
    expect(String(received.message)).toContain(CANARY);
    const kept = {
      run: (run.resultJson as Record<string, unknown> | null)?.receivedProviderFailure,
      attempt: (result.coordinator?.failureDetail as Record<string, unknown> | null)?.receivedProviderFailure,
    };
    // Booleans, not the text: the test environment masks a token in its own output.
    expect({ run: JSON.stringify(kept.run ?? null).includes(CANARY), attempt: JSON.stringify(kept.attempt ?? null).includes(CANARY) })
      .toEqual({ run: false, attempt: false });
    expect(kept).toEqual({
      run: { ...received, message: String(received.message).replace(CANARY, "***REDACTED***") },
      attempt: { ...received, message: String(received.message).replace(CANARY, "***REDACTED***") },
    });
    expect(JSON.stringify({ runs: result.runs, coordinator: result.coordinator, holds: result.holds })).not.toContain(CANARY);
  }, 120_000);

  // providerFailure keeps the first attempt's failure, as for any retried run. A typed account refusal that then ends
  // the run is stored beside it, and the board and recovery read that.
  const typedSignIn = typedFailure("AGY_SIGN_IN_REQUIRED", "authentication", "Google Antigravity sign-in is required on this host.");
  const storedRefusal = (code: string, category: string, reason: RegExp) => ({
    failure: { schema: "paperclip.provider-failure.v1", provider: "antigravity", phase: "startup",
      category, retryability: "requires_action", providerCode: code, message: expect.stringMatching(reason) },
    observedAt: expect.any(String),
  });

  /**
   * What reads the run after it ends: the board's task presentation (as the issue routes return it), the recovery
   * projection with its JS access decision, the stranded-hold projection with its JS decisions, and the SQL access
   * decision of the continuation queries.
   */
  async function readers(issueId: string, runId: string) {
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const board = await taskInterruptionPresentation(db, issue as never);
    const [projected] = await db.select({ errorCode: heartbeatRuns.errorCode, resultJson: recoveryRunResultColumn })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [stranded] = await db.select(strandedHoldRunColumns).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [decided] = await db.execute(sql`select ${providerAccessFailureSql("hr")} as "accessRefused" from heartbeat_runs hr where hr.id = ${runId}`);
    return {
      board: { responsibility: board?.responsibility, state: board?.state, userAction: board?.userAction ?? null, canRetry: board?.canRetry },
      recoveryAccessRefused: isProviderAccessActionRequired(projected!),
      strandedAccessRefused: isProviderAccessActionRequired({ errorCode: stranded!.errorCode,
        resultJson: { providerFailure: stranded!.providerFailure, providerAccountRefusal: stranded!.providerAccountRefusal } }),
      strandedContinuesAutomatically: strandedRunCauseIsTemporary(stranded! as never),
      sqlAccessRefused: (decided as { accessRefused: boolean }).accessRefused,
    };
  }

  it("keeps an earlier untyped failure and stores the typed sign-in refusal beside it, so the board offers Reconnect", async () => {
    const { issueId } = await newAgentAndIssue("typed-after-untyped");
    const result = await runToRest(issueId, open => open === 1
      ? refusalError("AGY_SIGN_IN_REQUIRED", "Antigravity sign-in status check gave no answer.")
      : refusalError("AGY_SIGN_IN_REQUIRED", "Antigravity sign-in is required on this host.", { sent: typedSignIn }));
    const run = result.runs[0]!;
    const resultJson = run.resultJson as Record<string, unknown> | null;
    expect(result.opens).toBe(2);
    expect(run.errorCode).toBe("native_provider_startup_rejected");
    expect(resultJson?.providerFailure).toMatchObject({ provider: "antigravity", phase: "startup", category: "unknown",
      message: expect.stringMatching(/gave no answer/) });
    expect(resultJson?.providerAccountRefusal).toMatchObject(storedRefusal("AGY_SIGN_IN_REQUIRED", "authentication", /sign-in is required/));
    expect(resultJson?.receivedProviderFailure).toEqual(typedSignIn);
    expect(isAiAuthenticationActionRequired(run)).toBe(true);
    expect(await readers(issueId, run.id)).toEqual({
      // Reconnect is the action; Retry would meet the same refusal until the account is fixed.
      board: { responsibility: "user", state: "waiting_for_user", userAction: "reconnect", canRetry: false },
      recoveryAccessRefused: true, strandedAccessRefused: true, strandedContinuesAutomatically: false, sqlAccessRefused: true,
    });
  }, 120_000);

  it.each([
    { code: "AGY_SIGN_IN_REQUIRED", category: "authentication", text: "Antigravity sign-in is required on this host.",
      reason: /sign-in is required/, sent: typedSignIn },
    { code: "AGY_CREDITS_NOT_OFF", category: "permission",
      text: "Check the signed-in user's settings. Antigravity requires useG1Credits and userSettings.useAiCredits off.",
      reason: /useG1Credits.*useAiCredits/, sent: undefined },
  ])("keeps an earlier Antigravity RPC timeout unchanged when $code ends the run, and every reader sees the refusal", async ({ code, category, text, reason, sent }) => {
    // What the Runner sends for an ACP request that got no answer: an untyped startup failure.
    const timeout = { schema: "paperclip.provider-failure.v1", provider: "antigravity", phase: "startup",
      category: "unknown", message: "Antigravity did not answer session/new in time.", retryability: "unknown" };
    const refused = await newAgentAndIssue(`refused-first-${code}`);
    const refusedFirst = await runToRest(refused.issueId, () => refusalError(code, text, { sent }));
    const timedOut = await newAgentAndIssue(`timeout-then-${code}`);
    const result = await runToRest(timedOut.issueId, open => open === 1
      ? refusalError("ANTIGRAVITY_RPC_TIMEOUT", "Antigravity did not answer session/new in time.", { sent: timeout })
      : refusalError(code, text, { sent }));
    const run = result.runs[0]!;
    const resultJson = run.resultJson as Record<string, unknown> | null;
    expect(result.opens).toBe(2);
    expect(resultJson?.providerFailure).toEqual(timeout);
    expect(resultJson?.providerAccountRefusal).toMatchObject(storedRefusal(code, category, reason));
    // The board and the recovery decisions are the ones for a run refused at its first attempt.
    const expected = await readers(refused.issueId, refusedFirst.runs[0]!.id);
    expect(expected).toMatchObject({ recoveryAccessRefused: true, strandedAccessRefused: true,
      strandedContinuesAutomatically: false, sqlAccessRefused: true });
    if (code === "AGY_SIGN_IN_REQUIRED") expect(expected.board.userAction).toBe("reconnect");
    expect(await readers(timedOut.issueId, run.id)).toEqual(expected);
  }, 180_000);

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
});
