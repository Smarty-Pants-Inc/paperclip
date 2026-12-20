import { randomUUID } from "node:crypto";
import { and, desc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  environments,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issues,
} from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { registerServerAdapter, unregisterServerAdapter } from "../adapters/index.js";
import { drainHeartbeatRunsToQuiescence } from "./helpers/drain-heartbeat-runs.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import {
  ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE,
  ENVIRONMENT_PROVIDER_UNAVAILABLE_UNTIL_TOTAL_MAX_MS,
} from "../services/environment-provider-unavailable-error.js";
import {
  ENVIRONMENT_PROVIDER_WAIT,
  ENVIRONMENT_PROVIDER_WAIT_KEY,
  ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON,
} from "../services/environment-provider-wait.js";
import {
  agentHasProviderLimitEvidence,
  agentProviderLimitCooldown,
} from "../services/native-runtime/native-startup-retry.js";
import { isProviderQuotaActionRequired } from "../services/provider-quota-reset.js";
import { sharedContinuationAttempts } from "../services/recovery/continuation-ledger.js";
import { taskAutomaticAttempts } from "../services/recovery/task-automatic-attempts.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;
const AI_RATE_LIMIT_TEST_ADAPTER = "ai_rate_limit_control";
const RATE_LIMIT_BACKOFF = { minMs: 30_000, maxMs: 120_000 } as const;

async function waitForRunToFinish(
  heartbeat: ReturnType<typeof heartbeatService>,
  runId: string,
  timeoutMs = 10_000,
) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const run = await heartbeat.getRun(runId);
    if (run && !["queued", "running"].includes(run.status)) return run;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  return await heartbeat.getRun(runId);
}

describeEmbeddedPostgres("environment provider rate-limit backoff", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-environment-rate-limit-");
    db = createDb(tempDb.connectionString);
    registerServerAdapter({
      type: AI_RATE_LIMIT_TEST_ADAPTER,
      execute: async () => ({
        exitCode: 1,
        signal: null,
        timedOut: false,
        errorMessage: "Provider rate limit exceeded",
        errorCode: "adapter_failed",
        errorFamily: "transient_upstream",
        resultJson: {
          executionRecovery: { kind: "bootstrap", providerWorkStarted: false },
          providerFailure: {
            schema: "paperclip.provider-failure.v1",
            provider: "anthropic",
            phase: "turn",
            category: "rate_limit",
            message: "Provider rate limit exceeded",
            httpStatus: 429,
            retryability: "transient",
          },
        },
      }),
      testEnvironment: async () => ({
        adapterType: AI_RATE_LIMIT_TEST_ADAPTER,
        status: "pass",
        checks: [],
        testedAt: new Date().toISOString(),
      }),
    });
  }, 20_000);

  afterAll(async () => {
    unregisterServerAdapter(AI_RATE_LIMIT_TEST_ADAPTER);
    await tempDb?.cleanup();
  });

  /** A sandbox provider lease refusal; no `unavailableUntil` unless one is passed. */
  function sandboxRefusal(httpStatus: number, unavailableUntil?: string) {
    return new JsonRpcCallError({
      code: -32000,
      message: `Daytona sandbox creation failed (HTTP ${httpStatus})`,
      data: {
        schema: "paperclip/environment-acquire-error/v1",
        providerDiagnostic: { httpStatus, ...(unavailableUntil ? { unavailableUntil } : {}) },
      },
    });
  }

  async function seedFixture(input: { sandbox?: boolean; adapterType?: string } = {}) {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const environmentId = randomUUID();
    const issueId = randomUUID();
    const environmentName = `Daytona Sandbox ${environmentId.slice(0, 8)}`;
    const now = new Date();
    const sandbox = input.sandbox ?? true;
    await db.insert(companies).values({
      id: companyId,
      name: "Sandbox 429 Co",
      issuePrefix: `S${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
      defaultResponsibleUserId: "responsible-user",
      createdAt: now,
      updatedAt: now,
    });
    await db.insert(authUsers).values({
      id: "responsible-user",
      name: "Fixture owner",
      email: "responsible@example.test",
      createdAt: now,
      updatedAt: now,
    }).onConflictDoNothing();
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: "responsible-user",
      status: "active",
      membershipRole: "owner",
    });
    await db.insert(environments).values({
      id: environmentId,
      name: environmentName,
      driver: "sandbox",
      status: "active",
      config: { provider: "daytona", image: "node:20" },
      createdAt: now,
      updatedAt: now,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "SandboxCoder",
      role: "engineer",
      status: "idle",
      adapterType: input.adapterType ?? "codex_local",
      adapterConfig: {},
      defaultEnvironmentId: sandbox ? environmentId : null,
      runtimeConfig: {
        heartbeat: {
          enabled: true,
          intervalSec: 3600,
          wakeOnDemand: true,
          maxConcurrentRuns: 1,
        },
      },
      permissions: {},
      createdAt: now,
      updatedAt: now,
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Start work on sandbox",
      status: "in_progress",
      priority: "medium",
      assigneeAgentId: agentId,
      responsibleUserId: "responsible-user",
      issueNumber: 1,
      identifier: `${companyId.slice(0, 6)}-1`,
      createdAt: now,
      updatedAt: now,
    });
    return { companyId, agentId, environmentId, environmentName, issueId };
  }

  function serviceFor(acquireRunLease: () => Promise<never>) {
    return heartbeatService(db, {
      environmentRuntime: {
        acquireRunLease,
        releaseRunLeases: async () => [],
      } as never,
    });
  }

  async function seedFailedEnvironment429(input: {
    companyId: string;
    agentId: string;
    environmentId: string;
    environmentName: string;
    issueId: string;
    now: Date;
  }) {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId: input.companyId,
      agentId: input.agentId,
      scopeKind: "issue",
      issueId: input.issueId,
      invocationSource: "timer",
      triggerDetail: "system",
      status: "failed",
      error: "Environment provider for \"Daytona Sandbox\" was temporarily unavailable (HTTP 429).",
      errorCode: ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE,
      finishedAt: input.now,
      createdAt: input.now,
      updatedAt: input.now,
      contextSnapshot: { issueId: input.issueId, wakeReason: "issue_assigned" },
      resultJson: {
        executionRecovery: { kind: "bootstrap", providerWorkStarted: false },
        providerFailure: {
          schema: "paperclip.provider-failure.v1",
          provider: "sandbox",
          phase: "startup",
          category: "rate_limit",
          message: "The provider for \"Daytona Sandbox\" was temporarily unavailable (HTTP 429).",
          httpStatus: 429,
          retryability: "transient",
        },
        environmentProvider: {
          environmentId: input.environmentId,
          environmentName: input.environmentName,
        },
      },
    });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, input.issueId));
    return runId;
  }

  async function childRetries(runId: string) {
    return db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId))
      .orderBy(desc(heartbeatRuns.createdAt));
  }

  it("does not turn a sandbox startup 429 into an AI-provider wake pause", async () => {
    const { companyId, agentId, issueId } = await seedFixture();
    const heartbeat = serviceFor(async () => { throw sandboxRefusal(429); });
    try {
      const firstWake = await heartbeat.invoke(agentId, "timer", { issueId, wakeReason: "issue_assigned" }, "system", {
        actorType: "system",
        actorId: "heartbeat_scheduler",
      });
      expect(firstWake).not.toBeNull();
      const failed = await waitForRunToFinish(heartbeat, firstWake!.id);
      expect(failed).toMatchObject({
        status: "failed",
        errorCode: ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE,
        resultJson: {
          providerFailure: { category: "rate_limit", httpStatus: 429, phase: "startup" },
        },
      });

      // An unrelated timer wake for the same agent must not be cancelled by an
      // AI-provider cooldown drawn from the sandbox's HTTP 429.
      const timerWake = await heartbeat.invoke(agentId, "timer", { wakeReason: "heartbeat_timer" }, "system", {
        actorType: "system",
        actorId: "heartbeat_scheduler",
      });
      expect(timerWake).not.toBeNull();
      const nextRun = await waitForRunToFinish(heartbeat, timerWake!.id);
      expect(nextRun?.status).toBe("failed");
      expect(nextRun?.errorCode).toBe(ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE);
      expect(nextRun?.resultJson ?? {}).not.toHaveProperty("providerLimitWait");
      expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId),
        eq(heartbeatRuns.agentId, agentId),
        eq(heartbeatRuns.errorCode, "provider_limit_wait"),
      ))).toHaveLength(0);

      // The transient provider refusal schedules its next attempt through the
      // environment wait lane, backs off briefly, leaves the task and agent
      // where they were, and does not record an AI-provider limit.
      expect(await agentHasProviderLimitEvidence(db, { companyId, agentId, now: new Date() }))
        .toBe(false);
      await expect.poll(async () => (await childRetries(firstWake!.id)).length,
        { timeout: 5_000, interval: 20 }).toBe(1);
      const [retry] = await childRetries(firstWake!.id);
      expect(retry).toMatchObject({
        status: "scheduled_retry",
        scheduledRetryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON,
      });
      const retryDelayMs = retry!.scheduledRetryAt!.getTime() - failed!.finishedAt!.getTime();
      expect(retryDelayMs).toBeGreaterThanOrEqual(RATE_LIMIT_BACKOFF.minMs - 500);
      expect(retryDelayMs).toBeLessThanOrEqual(RATE_LIMIT_BACKOFF.maxMs + 500);
      await expect.poll(async () => {
        const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
        const running = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, companyId),
          eq(heartbeatRuns.agentId, agentId),
          eq(heartbeatRuns.status, "running"),
        ));
        return `${agent?.status}:${running.length}`;
      }, { timeout: 5_000, interval: 20 }).toBe("idle:0");
      const [agentAfterFailure] = await db.select().from(agents).where(eq(agents.id, agentId));
      const [issueAfterFailure] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(agentAfterFailure).toMatchObject({ status: "idle", errorReason: null });
      expect(issueAfterFailure).toMatchObject({ status: "in_progress" });
    } finally {
      await drainHeartbeatRunsToQuiescence(db, heartbeat);
    }
  });

  it("keeps a real AI-provider 429 cooldown", async () => {
    const { companyId, agentId, issueId } = await seedFixture({ sandbox: false, adapterType: AI_RATE_LIMIT_TEST_ADAPTER });
    const heartbeat = heartbeatService(db);
    try {
      const firstWake = await heartbeat.invoke(agentId, "timer", { issueId, wakeReason: "issue_assigned" }, "system", {
        actorType: "system",
        actorId: "heartbeat_scheduler",
      });
      expect(firstWake).not.toBeNull();
      const failed = await waitForRunToFinish(heartbeat, firstWake!.id);
      expect(failed).toMatchObject({ status: "failed", errorCode: "adapter_failed" });
      expect(failed!.resultJson).toMatchObject({
        providerFailure: { provider: "anthropic", category: "rate_limit", httpStatus: 429 },
      });
      expect(await agentHasProviderLimitEvidence(db, { companyId, agentId, now: new Date() }))
        .toBe(true);
      const cooldown = await agentProviderLimitCooldown(db, {
        companyId, agentId, credential: { kind: "host" }, now: new Date(),
      });
      expect(cooldown).toMatchObject({ resetReported: false, category: "rate_limit" });
      expect(cooldown!.resetAt.getTime() - Date.now()).toBeGreaterThan(55 * 60_000);

      const timerWake = await heartbeat.invoke(agentId, "timer", { wakeReason: "heartbeat_timer" }, "system", {
        actorType: "system",
        actorId: "heartbeat_scheduler",
      });
      expect(timerWake).not.toBeNull();
      const nextRun = await waitForRunToFinish(heartbeat, timerWake!.id);
      expect(nextRun).toMatchObject({
        status: "cancelled",
        errorCode: "provider_limit_wait",
        resultJson: { providerLimitWait: { category: "rate_limit" } },
      });
    } finally {
      await drainHeartbeatRunsToQuiescence(db, heartbeat);
    }
  });

  it("still continues a sandbox 429 with an unavailableUntil at that time", async () => {
    const { companyId, agentId, issueId } = await seedFixture();
    const unavailableUntil = new Date(Date.now() + 20 * 60_000).toISOString();
    const heartbeat = serviceFor(async () => { throw sandboxRefusal(429, unavailableUntil); });
    try {
      const firstWake = await heartbeat.invoke(agentId, "timer", { issueId, wakeReason: "issue_assigned" }, "system", {
        actorType: "system",
        actorId: "heartbeat_scheduler",
      });
      const failed = await waitForRunToFinish(heartbeat, firstWake!.id);
      expect(failed).toMatchObject({
        status: "failed",
        errorCode: ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE,
        resultJson: { environmentProvider: { environmentId: expect.any(String), unavailableUntil } },
      });
      await expect.poll(async () => (await childRetries(firstWake!.id)).length,
        { timeout: 5_000, interval: 20 }).toBe(1);
      const [retry] = await childRetries(firstWake!.id);
      expect(retry).toMatchObject({
        status: "scheduled_retry",
        scheduledRetryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON,
      });
      expect(retry!.scheduledRetryAt!.toISOString()).toBe(unavailableUntil);
      expect(await agentHasProviderLimitEvidence(db, { companyId, agentId, now: new Date() }))
        .toBe(false);
    } finally {
      await drainHeartbeatRunsToQuiescence(db, heartbeat);
    }
  });

  it("leaves quota_exhausted AI-provider behavior unchanged and never reads it from an environment failure", async () => {
    const { companyId, agentId, environmentId, issueId } = await seedFixture();
    const now = new Date();
    const resetAt = new Date(now.getTime() + 2 * 60 * 60_000);
    const quotaRunId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: quotaRunId,
      companyId,
      agentId,
      invocationSource: "assignment",
      status: "failed",
      errorCode: "native_provider_usage_limit",
      startedAt: new Date(now.getTime() - 60_000),
      finishedAt: now,
      createdAt: now,
      updatedAt: now,
      resultJson: {
        providerFailure: {
          schema: "paperclip.provider-failure.v1",
          provider: "anthropic",
          phase: "turn",
          category: "quota_exhausted",
          message: "You've hit your weekly limit.",
          retryAt: resetAt.toISOString(),
          retryability: "requires_action",
        },
      },
    });
    expect(await agentHasProviderLimitEvidence(db, { companyId, agentId, now })).toBe(true);
    expect(await agentProviderLimitCooldown(db, {
      companyId, agentId, credential: { kind: "host" }, now,
    })).toMatchObject({ resetAt, resetReported: true, category: "quota_exhausted" });

    // Even if an environment refusal carried quota_exhausted, the error code
    // keeps it out of the AI-provider quota and cooldown paths.
    const envFailure = {
      schema: "paperclip.provider-failure.v1",
      provider: "sandbox",
      phase: "startup",
      category: "quota_exhausted",
      message: "Sandbox quota",
      retryability: "transient",
    } as const;
    expect(isProviderQuotaActionRequired({
      errorCode: ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE,
      resultJson: { providerFailure: envFailure, executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
    })).toBe(false);
    expect(await agentProviderLimitCooldown(db, {
      companyId,
      agentId: randomUUID(),
      failure: envFailure,
      errorCode: ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE,
      credential: { kind: "host" },
      now,
    })).toBeNull();

    // A clean agent whose only failure is the environment refusal has no limit.
    const other = await db.insert(agents).values({
      companyId,
      name: "Other SandboxCoder",
      role: "engineer",
      status: "idle",
      adapterType: "codex_local",
      adapterConfig: {},
      defaultEnvironmentId: environmentId,
      runtimeConfig: {},
      permissions: {},
      createdAt: now,
      updatedAt: now,
    }).returning();
    const otherRunId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: otherRunId,
      companyId,
      agentId: other[0]!.id,
      scopeKind: "issue",
      issueId,
      invocationSource: "timer",
      status: "failed",
      errorCode: ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE,
      startedAt: new Date(now.getTime() - 30_000),
      finishedAt: now,
      createdAt: now,
      updatedAt: now,
      resultJson: {
        executionRecovery: { kind: "bootstrap", providerWorkStarted: false },
        providerFailure: envFailure,
      },
    });
    expect(await agentHasProviderLimitEvidence(db, { companyId, agentId: other[0]!.id, now })).toBe(false);
    expect(await agentProviderLimitCooldown(db, {
      companyId, agentId: other[0]!.id, credential: { kind: "host" }, now,
    })).toBeNull();
  });

  it("ends a persistent sandbox 429 once its retry budget is spent without marking the agent errored", async () => {
    const { companyId, agentId, environmentId, environmentName, issueId } = await seedFixture();
    const heartbeat = serviceFor(async () => { throw sandboxRefusal(429); });
    const runId = randomUUID();
    const now = new Date();
    try {
      // A queued retry at the end of the environment-wait budget: the provider
      // still answers 429, so this run spends the last scheduled attempt.
      await db.insert(heartbeatRuns).values({
        id: runId,
        companyId,
        agentId,
        scopeKind: "issue",
        issueId,
        invocationSource: "timer",
        triggerDetail: "system",
        status: "scheduled_retry",
        scheduledRetryAt: new Date(now.getTime() - 1_000),
        scheduledRetryAttempt: ENVIRONMENT_PROVIDER_WAIT.maxAttempts,
        scheduledRetryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON,
        createdAt: now,
        updatedAt: now,
        contextSnapshot: {
          issueId,
          wakeReason: "issue_assigned",
          [ENVIRONMENT_PROVIDER_WAIT_KEY]: {
            environmentId,
            environmentName,
            waitingSince: new Date(now.getTime() - 31 * 60_000).toISOString(),
          },
        },
      });
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));

      await heartbeat.promoteDueScheduledRetries(new Date());
      await heartbeat.resumeQueuedRuns();

      const finalRun = await waitForRunToFinish(heartbeat, runId);
      expect(finalRun).toMatchObject({
        status: "failed",
        errorCode: ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE,
        resultJson: {
          executionRecovery: { kind: "bootstrap", providerWorkStarted: false },
          providerFailure: { category: "rate_limit", httpStatus: 429, phase: "startup" },
        },
      });
      expect(finalRun!.resultJson ?? {}).not.toHaveProperty("providerLimitWait");
      expect(await childRetries(runId)).toHaveLength(0);
      const loadExhaustionEvents = async () => (await db.select().from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "lifecycle"))))
        .filter(event => (event.payload as Record<string, unknown> | null)?.retryReason === ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON);
      await expect.poll(async () => (await loadExhaustionEvents()).length,
        { timeout: 5_000, interval: 20 }).toBe(1);
      const exhaustionEvents = await loadExhaustionEvents();
      expect(exhaustionEvents).toHaveLength(1);
      expect(exhaustionEvents[0]!.message).toContain("Bounded retry exhausted");
      expect(exhaustionEvents[0]!.payload).toMatchObject({
        retryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON,
        scheduledRetryAttempt: ENVIRONMENT_PROVIDER_WAIT.maxAttempts,
        maxAttempts: ENVIRONMENT_PROVIDER_WAIT.maxAttempts,
      });
      await expect.poll(async () => {
        const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
        return agent?.lastHeartbeatAt !== null;
      }, { timeout: 5_000, interval: 20 }).toBe(true);
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(agent).toMatchObject({ status: "idle", errorReason: null });
      expect(issue).toMatchObject({ status: "in_progress" });
      expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId),
        eq(heartbeatRuns.agentId, agentId),
        eq(heartbeatRuns.errorCode, "provider_limit_wait"),
      ))).toHaveLength(0);
    } finally {
      await drainHeartbeatRunsToQuiescence(db, heartbeat);
    }
  });

  it("still fails a non-transient sandbox refusal as today", async () => {
    const { companyId, agentId, issueId } = await seedFixture();
    const heartbeat = serviceFor(async () => { throw sandboxRefusal(403); });
    try {
      const firstWake = await heartbeat.invoke(agentId, "timer", { issueId, wakeReason: "issue_assigned" }, "system", {
        actorType: "system",
        actorId: "heartbeat_scheduler",
      });
      const failed = await waitForRunToFinish(heartbeat, firstWake!.id);
      expect(failed).toMatchObject({ status: "failed", errorCode: "setup_failed" });
      expect(await childRetries(firstWake!.id)).toHaveLength(0);
      await expect.poll(async () => {
        const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
        return agent?.status;
      }, { timeout: 1_000, interval: 20 }).toBe("error");
      expect(await agentHasProviderLimitEvidence(db, { companyId, agentId, now: new Date() })).toBe(false);
    } finally {
      await drainHeartbeatRunsToQuiescence(db, heartbeat);
    }
  });

  it("bounds a sandbox 429 that never recovers with jittered short backoff and no AI-provider cooldown", async () => {
    const { companyId, agentId, environmentId, environmentName, issueId } = await seedFixture();
    const heartbeat = heartbeatService(db);
    const startedAt = new Date("2026-12-20T12:00:00.000Z");
    const sourceRunId = await seedFailedEnvironment429({
      companyId, agentId, environmentId, environmentName, issueId, now: startedAt,
    });
    let predecessor = (await heartbeat.getRun(sourceRunId))!;
    let nowMs = startedAt.getTime();
    const delays: number[] = [];
    for (let attempt = 1; attempt <= ENVIRONMENT_PROVIDER_WAIT.maxAttempts; attempt += 1) {
      const scheduled = await heartbeat.scheduleBoundedRetry(predecessor.id, {
        now: new Date(nowMs),
        random: () => 0.25,
      });
      expect(scheduled).toMatchObject({
        outcome: "scheduled",
        attempt,
        run: { status: "scheduled_retry", scheduledRetryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON },
      });
      if (scheduled.outcome !== "scheduled") throw new Error("expected a scheduled retry");
      const delayMs = scheduled.dueAt.getTime() - nowMs;
      expect(delayMs).toBeGreaterThanOrEqual(RATE_LIMIT_BACKOFF.minMs);
      expect(delayMs).toBeLessThanOrEqual(RATE_LIMIT_BACKOFF.maxMs);
      delays.push(delayMs);
      nowMs = scheduled.dueAt.getTime();
      const child = scheduled.run;
      await db.update(heartbeatRuns).set({
        status: "failed",
        error: "Environment provider for \"Daytona Sandbox\" was temporarily unavailable (HTTP 429).",
        errorCode: ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE,
        finishedAt: new Date(nowMs),
        updatedAt: new Date(nowMs),
        resultJson: {
          executionRecovery: { kind: "bootstrap", providerWorkStarted: false },
          providerFailure: {
            schema: "paperclip.provider-failure.v1",
            provider: "sandbox",
            phase: "startup",
            category: "rate_limit",
            message: "The provider for \"Daytona Sandbox\" was temporarily unavailable (HTTP 429).",
            httpStatus: 429,
            retryability: "transient",
          },
          environmentProvider: { environmentId, environmentName },
        },
      }).where(eq(heartbeatRuns.id, child.id));
      predecessor = (await heartbeat.getRun(child.id))!;
    }
    const exhausted = await heartbeat.scheduleBoundedRetry(predecessor.id, {
      now: new Date(nowMs),
      random: () => 0.25,
    });
    expect(exhausted).toMatchObject({
      outcome: "retry_exhausted",
      attempt: ENVIRONMENT_PROVIDER_WAIT.maxAttempts + 1,
      maxAttempts: ENVIRONMENT_PROVIDER_WAIT.maxAttempts,
    });
    expect(await childRetries(predecessor.id)).toHaveLength(0);
    expect(delays.some((delay, index) => index > 0 && delay !== delays[0])).toBe(true);
    const events = await db.select().from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, predecessor.id), eq(heartbeatRunEvents.eventType, "lifecycle")));
    expect(events.at(-1)?.payload).toMatchObject({
      retryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON,
      scheduledRetryAttempt: ENVIRONMENT_PROVIDER_WAIT.maxAttempts,
      maxAttempts: ENVIRONMENT_PROVIDER_WAIT.maxAttempts,
    });
    expect(await agentHasProviderLimitEvidence(db, { companyId, agentId, now: new Date(nowMs) })).toBe(false);
    expect(await agentProviderLimitCooldown(db, {
      companyId, agentId, credential: { kind: "host" }, now: new Date(nowMs),
    })).toBeNull();
    expect(predecessor.errorCode).toBe(ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE);
    expect(predecessor.resultJson).toMatchObject({ providerFailure: { category: "rate_limit", httpStatus: 429 } });

    // The same first refusal shows jittered delays across random samples.
    const delayFor = async (sample: number) => {
      const f = await seedFixture();
      const source = await seedFailedEnvironment429({
        companyId: f.companyId, agentId: f.agentId, environmentId: f.environmentId,
        environmentName: f.environmentName, issueId: f.issueId, now: startedAt,
      });
      const scheduled = await heartbeat.scheduleBoundedRetry(source, {
        now: startedAt, random: () => sample,
      });
      expect(scheduled).toMatchObject({ outcome: "scheduled" });
      if (scheduled.outcome !== "scheduled") throw new Error("expected jitter sample");
      return scheduled.dueAt.getTime() - startedAt.getTime();
    };
    const low = await delayFor(0);
    const high = await delayFor(1);
    for (const delay of [low, high]) {
      expect(delay).toBeGreaterThanOrEqual(RATE_LIMIT_BACKOFF.minMs);
      expect(delay).toBeLessThanOrEqual(RATE_LIMIT_BACKOFF.maxMs);
    }
    expect(low).not.toBe(high);
    expect(sourceRunId).toBeTruthy();
    expect(ENVIRONMENT_PROVIDER_WAIT_KEY).toBe("environmentProviderWait");
  });

  it("counts sandbox 429 wait retries toward the task's shared automatic-work limit", async () => {
    const { companyId, agentId, environmentId, environmentName, issueId } = await seedFixture();
    const heartbeat = heartbeatService(db);
    const now = new Date();
    const sourceRunId = await seedFailedEnvironment429({
      companyId, agentId, environmentId, environmentName, issueId, now,
    });
    const scheduled = await heartbeat.scheduleBoundedRetry(sourceRunId, {
      now, random: () => 0.5,
    });
    expect(scheduled).toMatchObject({
      outcome: "scheduled",
      run: { status: "scheduled_retry", scheduledRetryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON },
    });
    expect((await taskAutomaticAttempts(db, companyId, issueId, now)).all).toHaveLength(1);
    expect(await sharedContinuationAttempts(db, companyId, issueId, now)).toHaveLength(1);
  });

  it("blocks the task and posts the terminal notice once a sandbox 429 provider wait expires", async () => {
    const { companyId, agentId, environmentId, environmentName, issueId } = await seedFixture();
    const heartbeat = serviceFor(async () => { throw sandboxRefusal(429); });
    const runId = randomUUID();
    const now = new Date();
    try {
      await db.insert(heartbeatRuns).values({
        id: runId,
        companyId,
        agentId,
        scopeKind: "issue",
        issueId,
        invocationSource: "timer",
        triggerDetail: "system",
        status: "scheduled_retry",
        scheduledRetryAt: new Date(now.getTime() - 1_000),
        scheduledRetryAttempt: ENVIRONMENT_PROVIDER_WAIT.maxAttempts,
        scheduledRetryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON,
        createdAt: now,
        updatedAt: now,
        contextSnapshot: {
          issueId,
          wakeReason: "issue_assigned",
          [ENVIRONMENT_PROVIDER_WAIT_KEY]: {
            environmentId,
            environmentName,
            waitingSince: new Date(now.getTime() - ENVIRONMENT_PROVIDER_UNAVAILABLE_UNTIL_TOTAL_MAX_MS
              - ENVIRONMENT_PROVIDER_WAIT.ceilingMs - 1_000).toISOString(),
          },
        },
      });
      await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));

      await heartbeat.promoteDueScheduledRetries(new Date());
      await heartbeat.resumeQueuedRuns();
      const finalRun = await waitForRunToFinish(heartbeat, runId);
      expect(finalRun).toMatchObject({
        status: "failed",
        errorCode: ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE,
        resultJson: { providerFailure: { category: "rate_limit", httpStatus: 429, phase: "startup" } },
      });

      await expect.poll(async () => {
        const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
        return issue?.status;
      }, { timeout: 5_000, interval: 20 }).toBe("blocked");
      const [blocked] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(blocked).toMatchObject({ status: "blocked", executionRunId: null });
      const notices = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
      expect(notices.map(comment => (comment.presentation as { title?: string } | null)?.title))
        .toContain("Environment provider was temporarily unavailable");
    } finally {
      await drainHeartbeatRunsToQuiescence(db, heartbeat);
    }
  });

  it("keeps a non-429 environment provider outage's agent error state", async () => {
    const { companyId, agentId, environmentId, environmentName, issueId } = await seedFixture();
    const heartbeat = serviceFor(async () => { throw sandboxRefusal(502); });
    const runId = randomUUID();
    const now = new Date();
    try {
      await db.insert(heartbeatRuns).values({
        id: runId,
        companyId,
        agentId,
        scopeKind: "issue",
        issueId,
        invocationSource: "timer",
        triggerDetail: "system",
        status: "scheduled_retry",
        scheduledRetryAt: new Date(now.getTime() - 1_000),
        scheduledRetryAttempt: ENVIRONMENT_PROVIDER_WAIT.maxAttempts,
        scheduledRetryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON,
        createdAt: now,
        updatedAt: now,
        contextSnapshot: {
          issueId,
          wakeReason: "issue_assigned",
          [ENVIRONMENT_PROVIDER_WAIT_KEY]: {
            environmentId,
            environmentName,
            waitingSince: new Date(now.getTime() - 31 * 60_000).toISOString(),
          },
        },
      });
      await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));

      await heartbeat.promoteDueScheduledRetries(new Date());
      await heartbeat.resumeQueuedRuns();
      const finalRun = await waitForRunToFinish(heartbeat, runId);
      expect(finalRun).toMatchObject({
        status: "failed",
        errorCode: ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE,
        resultJson: { providerFailure: { httpStatus: 502, phase: "startup" } },
      });
      await expect.poll(async () => {
        const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
        return agent?.status;
      }, { timeout: 5_000, interval: 20 }).toBe("error");
    } finally {
      await drainHeartbeatRunsToQuiescence(db, heartbeat);
    }
  });
});
