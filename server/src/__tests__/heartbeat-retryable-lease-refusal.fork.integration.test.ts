// Fork-only guards (Smarty-Pants-Inc/paperclip). Re-homed from the fork's
// heartbeat-process-recovery.helper.ts when the upstream merge took upstream's
// file byte for byte. Keep upstream's test file untouched.
//
// Guards:
// - A provider-marked retryable lease refusal is retried twice with the
//   bootstrap backoff, then rests on the system-owned provider action.
// - False, absent and 403 controls hold at once on today's stranded action.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
} from "@paperclipai/db";
import { environmentAcquireErrorData, JsonRpcCallError } from "@paperclipai/plugin-sdk";
import type { AdapterExecutionContext, AdapterExecutionResult } from "../adapters/index.ts";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import * as environmentOrchestrator from "../services/environment-run-orchestrator.js";
import { heartbeatService } from "../services/heartbeat.ts";
import { BOUNDED_TRANSIENT_HEARTBEAT_RETRY_MAX_ATTEMPTS } from "../services/heartbeat/retries.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const mockAdapterExecute = vi.hoisted(() =>
  vi.fn(async (_input: AdapterExecutionContext): Promise<AdapterExecutionResult> => ({
    exitCode: 0,
    signal: null,
    timedOut: false,
    errorMessage: null,
    summary: "Recovered stranded heartbeat work.",
    provider: "test",
    model: "test-model",
  })),
);

vi.mock("../adapters/index.ts", async () => {
  const actual = await vi.importActual<typeof import("../adapters/index.ts")>(
    "../adapters/index.ts",
  );
  return {
    ...actual,
    getServerAdapter: vi.fn(() => ({
      supportsLocalAgentJwt: false,
      execute: mockAdapterExecute,
    })),
  };
});

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("provider-marked retryable lease refusal (fork)", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-retryable-lease-");
    db = createDb(tempDb.connectionString);
    const now = new Date();
    await db.insert(authUsers).values({
      id: "responsible-user",
      name: "Responsible User",
      email: "responsible-user@example.test",
      emailVerified: true,
      createdAt: now,
      updatedAt: now,
    }).onConflictDoNothing();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterEach(() => {
    vi.clearAllMocks();
    mockAdapterExecute.mockReset();
    mockAdapterExecute.mockImplementation(async () => ({
      exitCode: 0,
      signal: null,
      timedOut: false,
      errorMessage: null,
      summary: "Recovered stranded heartbeat work.",
      provider: "test",
      model: "test-model",
    }));
  });

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await tempDb?.cleanup();
  });

  async function seedRecoveryCompany(
    companyId: string,
    issuePrefix: (typeof companies.$inferInsert)["issuePrefix"],
  ) {
    await db.insert(companies).values({
      id: companyId,
      name: "Paperclip",
      issuePrefix,
      defaultResponsibleUserId: "responsible-user",
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: "responsible-user",
      status: "active",
      membershipRole: "member",
    });
  }

  async function seedQueuedIssueRunFixture() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const runId = randomUUID();
    const wakeupRequestId = randomUUID();
    const issueId = randomUUID();
    const now = new Date("2026-03-19T00:00:00.000Z");
    const issuePrefix = `T${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`;
    await seedRecoveryCompany(companyId, issuePrefix);

    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "CodexCoder",
      role: "engineer",
      status: "idle",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {
        heartbeat: {
          wakeOnDemand: true,
          maxConcurrentRuns: 1,
        },
      },
      permissions: {},
    });

    await db.insert(agentWakeupRequests).values({
      id: wakeupRequestId,
      companyId,
      agentId,
      source: "assignment",
      triggerDetail: "system",
      reason: "issue_assigned",
      payload: { issueId },
      status: "queued",
      runId,
      requestedAt: now,
      updatedAt: now,
    });

    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      invocationSource: "assignment",
      triggerDetail: "system",
      status: "queued",
      wakeupRequestId,
      contextSnapshot: {
        issueId,
        taskId: issueId,
        wakeReason: "issue_assigned",
      },
      updatedAt: now,
      createdAt: now,
    });

    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Retry transient Codex failure without blocking",
      description:
        "Verify the successful-run handoff and choose an honest disposition.",
      status: "in_progress",
      priority: "medium",
      assigneeAgentId: agentId,
      checkoutRunId: runId,
      executionRunId: runId,
      responsibleUserId: "responsible-user",
      issueNumber: 1,
      identifier: `${issuePrefix}-1`,
      startedAt: now,
    });

    await db.update(heartbeatRuns)
      .set({ scopeKind: "issue", issueId })
      .where(eq(heartbeatRuns.id, runId));

    return { companyId, agentId, runId, wakeupRequestId, issueId };
  }

  function selectRecoveryActionsForIssue(issueId: (typeof issueRecoveryActions.$inferSelect)["sourceIssueId"]) {
    return db
      .select()
      .from(issueRecoveryActions)
      .where(eq(issueRecoveryActions.sourceIssueId, issueId));
  }

  async function waitForValue<T>(
    read: () => Promise<T | null | undefined>,
    timeoutMs = 3_000,
  ) {
    const deadline = Date.now() + timeoutMs;
    let latest: T | null | undefined = null;
    while (Date.now() < deadline) {
      latest = await read();
      if (latest) return latest;
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    return latest ?? null;
  }

  type LeaseFault = (input: { companyId: string; environment: { id: string }; heartbeatRunId?: string | null }) => Error;

  function failLeaseAcquisition(times: number, fault: LeaseFault) {
    let remaining = times;
    const acquisitions = { refused: 0, delegated: 0 };
    const originalFactory = environmentOrchestrator.environmentRunOrchestrator;
    const factory = vi.spyOn(environmentOrchestrator, "environmentRunOrchestrator").mockImplementation((database, options = {}) => {
      const runtime = originalFactory(database, options).runtime;
      return originalFactory(database, { ...options, environmentRuntime: { ...runtime, acquireRunLease: async (input) => {
        if (remaining > 0) {
          remaining -= 1;
          acquisitions.refused += 1;
          throw fault(input);
        }
        acquisitions.delegated += 1;
        return runtime.acquireRunLease(input);
      } } });
    });
    return { acquisitions, restore: () => factory.mockRestore() };
  }

  async function runsFor(agentId: string) {
    const rows = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId));
    return rows.sort((left, right) => left.createdAt.getTime() - right.createdAt.getTime());
  }

  async function promoteLatestScheduledRetry(heartbeat: ReturnType<typeof heartbeatService>, agentId: string) {
    const scheduled = (await runsFor(agentId)).filter(run => run.status === "scheduled_retry");
    expect(scheduled).toHaveLength(1);
    // Let the backoff elapse, as it would in real time, before promotion.
    const due = new Date();
    await db.update(heartbeatRuns).set({ scheduledRetryAt: due }).where(eq(heartbeatRuns.id, scheduled[0]!.id));
    await heartbeat.promoteDueScheduledRetries(due);
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    return scheduled[0]!;
  }

  const refusalWith = (fields: Record<string, unknown>) => {
    const message = "creator_logins_box_refused (reason: not_waitable)";
    return new JsonRpcCallError({ code: -32000, message,
      data: environmentAcquireErrorData(Object.assign(new Error(message), fields)) });
  };

  it("retries a provider-marked retryable lease refusal twice with bootstrap backoff, then holds on the system provider action", async () => {
    const { agentId, runId, issueId } = await seedQueuedIssueRunFixture();
    const lease = failLeaseAcquisition(BOUNDED_TRANSIENT_HEARTBEAT_RETRY_MAX_ATTEMPTS + 1, () => refusalWith({ retryable: true }));
    try {
      const heartbeat = heartbeatService(db);
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();

      const first = await runsFor(agentId);
      expect(first.map(run => [run.status, run.errorCode, run.scheduledRetryReason])).toEqual([
        ["failed", "environment_provider_unavailable", null],
        ["scheduled_retry", null, "transient_failure"],
      ]);
      expect(first[0]!.resultJson).toMatchObject({ environmentProvider: { retryable: true },
        executionRecovery: { kind: "bootstrap", providerWorkStarted: false } });
      expect(first[1]).toMatchObject({ retryOfRunId: runId, scheduledRetryAttempt: 1, scheduledRetryReason: "transient_failure" });
      const firstDelay = first[1]!.scheduledRetryAt!.getTime() - first[1]!.createdAt.getTime();
      expect(firstDelay).toBeGreaterThanOrEqual(24_000);
      expect(firstDelay).toBeLessThanOrEqual(36_000);
      const [waiting] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(waiting).toMatchObject({ status: "in_progress", executionRunId: first[1]!.id });
      expect(await getExecutionBlocker(db, waiting!.companyId, issueId)).toBeNull();

      await promoteLatestScheduledRetry(heartbeat, agentId);
      const second = await runsFor(agentId);
      expect(second.map(run => [run.status, run.errorCode, run.scheduledRetryReason])).toEqual([
        ["failed", "environment_provider_unavailable", null],
        ["failed", "environment_provider_unavailable", "transient_failure"],
        ["scheduled_retry", null, "transient_failure"],
      ]);
      expect(second[1]!.resultJson).toMatchObject({ environmentProvider: { retryable: true } });
      expect(second[2]).toMatchObject({ scheduledRetryAttempt: 2, scheduledRetryReason: "transient_failure" });
      const secondDelay = second[2]!.scheduledRetryAt!.getTime() - second[2]!.createdAt.getTime();
      expect(secondDelay).toBeGreaterThanOrEqual(48_000);
      expect(secondDelay).toBeLessThanOrEqual(72_000);

      await promoteLatestScheduledRetry(heartbeat, agentId);
      const exhausted = await runsFor(agentId);
      expect(exhausted.map(run => [run.status, run.errorCode, run.scheduledRetryReason])).toEqual([
        ["failed", "environment_provider_unavailable", null],
        ["failed", "environment_provider_unavailable", "transient_failure"],
        ["failed", "environment_provider_unavailable", "transient_failure"],
      ]);
      expect(exhausted.filter(run => run.status === "scheduled_retry")).toEqual([]);
      expect(exhausted.at(-1)!.resultJson).toMatchObject({ environmentProvider: { retryable: true } });
      expect(lease.acquisitions.refused).toBe(3);
      expect(mockAdapterExecute).not.toHaveBeenCalled();

      const blocked = await waitForValue(async () => {
        const [row] = await db.select().from(issues).where(eq(issues.id, issueId));
        return row?.status === "blocked" ? row : null;
      });
      const presentation = await taskInterruptionPresentation(db, blocked!);
      expect(presentation).toMatchObject({ state: "failed", responsibility: "system", canRetry: true,
        observedRunId: exhausted.at(-1)!.id, providerFailure: { phase: "startup", retryability: "transient" } });
      expect((await selectRecoveryActionsForIssue(issueId)).map(action => [action.ownerType, action.cause]))
        .toEqual([["system", "environment_provider_unavailable"]]);
    } finally {
      lease.restore();
      mockAdapterExecute.mockClear();
    }
  }, 90_000);

  it.each([
    ["retryable false", { retryable: false }],
    ["retryable absent", {}],
    ["a 403 policy refusal even with retryable true", { status: 403, retryable: true }],
  ] as const)("holds at once with today's stranded action for %s", async (_label, fields) => {
    const { agentId, issueId } = await seedQueuedIssueRunFixture();
    const lease = failLeaseAcquisition(1, () => refusalWith(fields));
    try {
      const heartbeat = heartbeatService(db);
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      const runs = await runsFor(agentId);
      expect(runs.map(run => [run.status, run.errorCode])).toEqual([["failed", "setup_failed"]]);
      expect(runs.filter(run => run.status === "scheduled_retry")).toEqual([]);
      expect(lease.acquisitions.refused).toBe(1);
      expect(mockAdapterExecute).not.toHaveBeenCalled();

      const blocked = await waitForValue(async () => {
        const [row] = await db.select().from(issues).where(eq(issues.id, issueId));
        return row?.status === "blocked" ? row : null;
      });
      expect(blocked).not.toBeNull();
      expect((await selectRecoveryActionsForIssue(issueId)).map(action => [action.ownerType, action.cause]))
        .toEqual([["board", "stranded_assigned_issue"]]);
    } finally {
      lease.restore();
      mockAdapterExecute.mockClear();
    }
  }, 60_000);
});
