// test-budget:allow-standalone-db: exercises real heartbeat claim, native run failure, and next-run session selection on a disposable Postgres database.
import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { agents, agentTaskSessions, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, NativeSessionBackend, PrpEvent } from "@paperclipai/paperclip-runner";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { heartbeatService } from "../heartbeat.js";
import { instanceSettingsService } from "../instance-settings.js";
import { requestTaskRetry } from "../task-retry.js";
import { NativeProviderProcessCrashedError, NativeProviderStateIncompatibleError } from "../../vendor/paperclip-runner/index.js";

const SCHEMA_VERSION = 1;

type OpenedSession = { runId: string; kind: "open" | "recover"; sessionId: string };

type BackendHooks = {
  /** The attempt's turn completes and its session closes normally. */
  succeeds?: (attempt: number) => boolean;
  /** The attempt's turn fails with a failed result, and its session still closes normally. */
  failsCleanly?: (attempt: number) => boolean;
  /** This run's provider stream dies after the turn's parts, before any terminal event, with this error. */
  diesMidTurn?: (runId: string) => Error | null;
};

function failingFirstTurnBackend(
  db: ReturnType<typeof createDb>,
  opened: OpenedSession[],
  hooks: BackendHooks = {},
): NonNullable<Parameters<typeof heartbeatService>[1]>["nativeSessionBackendFactory"] {
  let attempt = 0;
  return (execution) => {
    const attemptNumber = ++attempt;
    const succeeds = hooks.succeeds?.(attemptNumber) === true;
    let identity!: NativeRunIdentity;
    let resumed = false;
    let sourceInstanceId = "";
    const turnId = `turn-${attemptNumber}`;
    const capabilities = {
      resume: true,
      typedEvents: true,
      steering: false,
      interruption: true,
      structuredResult: true,
    };
    const failedResult = {
      result: {
        schema: `paperclip.run_result.v${SCHEMA_VERSION}` as const,
        reportedWorkDisposition: "done" as const,
        summary: "failed",
        completionClaim: {
          contractRevision: "1",
          objectiveSatisfied: true,
          criteria: [{ criterionId: "objective", status: "satisfied" as const, evidenceRefs: [] }],
          remainingWork: [],
        },
        evidence: [],
        verification: [],
        attentionRequests: [],
        artifacts: [],
      },
      terminal: {
        schema: `paperclip.prp.terminal.v${SCHEMA_VERSION}` as const,
        turnTerminalState: "failed" as const,
        runTerminalState: "failed" as const,
        reportedWorkDisposition: "blocked" as const,
      },
      turnId,
    };
    const succeededResult = {
      result: { ...failedResult.result, summary: "done" },
      terminal: {
        schema: `paperclip.prp.terminal.v${SCHEMA_VERSION}` as const,
        turnTerminalState: "completed" as const,
        runTerminalState: "succeeded" as const,
        reportedWorkDisposition: "done" as const,
      },
      turnId,
    };
    const session: NativeSession = {
      identity: () => identity,
      capabilities: async () => capabilities,
      attachRun: async (input) => { identity = input.identity; },
      startTurn: async () => ({ turnId }),
      async *events() {
        const streamDeath = hooks.diesMidTurn?.(identity.runId) ?? null;
        // A resumed session whose stream keeps dying has nothing new to send: it dies again at once.
        if (streamDeath && resumed) throw streamDeath;
        const event = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({
          schema: `paperclip.prp.event.v${SCHEMA_VERSION}` as const,
          sourceKind: "runner",
          sourceInstanceId,
          sourceEventId: `${sourceInstanceId}:${identity.runId}:${sourceSeq}`,
          sourceSeq,
          runId: identity.runId,
          normalizedSessionId: identity.sessionId,
          turnId,
          schemaVersion: 1,
          priority: 0,
          emittedAt: new Date().toISOString(),
          eventType,
          payload,
        });
        yield event(1, "turn.started", {});
        yield event(2, "item.completed", { kind: "agentMessage", channel: "final", text: "Working on the task." });
        if (streamDeath) throw streamDeath;
        yield succeeds
          ? event(3, "turn.completed", { status: "completed" })
          : event(3, "turn.failed", { status: "failed" });
      },
      result: async () => (succeeds ? succeededResult : failedResult),
      snapshot: async () => ({
        backendKind: "mock",
        sessionId: identity.sessionId,
        identity,
        providerSessionId: `provider-thread-${attemptNumber}`,
        cursor: "3",
        activeTurnId: null,
        pendingRuntimeRequests: [],
        lineage: [],
      }),
      // The provider turn and its failed result were accepted, then close
      // fails outside the recoverable-suspension classification. This makes
      // the heartbeat fail the run as adapter_failed without writing a session.
      close: (succeeds || hooks.failsCleanly?.(attemptNumber)
        ? async () => undefined
        : () => { throw new Error("Native session failed"); }) as unknown as NativeSession["close"],
    };
    const backend: NativeSessionBackend = {
      descriptor: async () => {
        const [run] = await db
          .select({ runnerInstanceId: heartbeatRuns.runnerInstanceId })
          .from(heartbeatRuns)
          .where(eq(heartbeatRuns.id, execution.binding.runId));
        sourceInstanceId = run!.runnerInstanceId!;
        return {
          kind: "runner",
          name: "pi_rpc",
          version: "1",
          capabilities,
          runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" },
        };
      },
      openSession: async (input) => {
        identity = input.identity;
        opened.push({ runId: input.identity.runId, kind: "open", sessionId: input.identity.sessionId });
        return session;
      },
      recoverSession: async (snapshot) => {
        identity = snapshot.identity;
        resumed = true;
        opened.push({ runId: snapshot.identity.runId, kind: "recover", sessionId: snapshot.identity.sessionId });
        return { recovered: true, session };
      },
    };
    return backend;
  };
}

/** A company, its owner, one native pi worker and one in-progress task assigned to it. */
async function seedTask(db: ReturnType<typeof createDb>) {
  const companyId = randomUUID();
  const agentId = randomUUID();
  const ownerId = randomUUID();
  const issueId = randomUUID();
  await db.insert(authUsers).values({
    id: ownerId,
    name: "Owner",
    email: `${ownerId}@example.test`,
    emailVerified: true,
    createdAt: new Date(),
    updatedAt: new Date(),
  });
  await db.insert(companies).values({
    id: companyId,
    name: "Failed First Session",
    issuePrefix: `FF${companyId.slice(0, 6)}`,
    defaultResponsibleUserId: ownerId,
  });
  await db.insert(companyMemberships).values({
    companyId,
    principalId: ownerId,
    principalType: "user",
    status: "active",
    membershipRole: "owner",
  });
  await db.insert(agents).values({
    id: agentId,
    companyId,
    name: "Worker",
    role: "engineer",
    status: "active",
    adapterType: "paperclip_runner",
    adapterConfig: { provider: "pi_rpc", model: "example/model", lifecycleMode: "per_turn" },
    runtimeConfig: {},
    permissions: {},
  });
  await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true });
  await db.insert(issues).values({
    id: issueId,
    companyId,
    title: "First task",
    status: "in_progress",
    priority: "medium",
    assigneeAgentId: agentId,
    responsibleUserId: ownerId,
  });
  return { companyId, agentId, issueId, ownerId };
}

function wakeFor(heartbeat: ReturnType<typeof heartbeatService>, agentId: string, issueId: string) {
  return (idempotencyKey: string) => heartbeat.wakeup(agentId, {
    source: "on_demand",
    triggerDetail: "manual",
    reason: "manual",
    idempotencyKey,
    payload: { issueId },
    contextSnapshot: { issueId, taskId: issueId },
  });
}

describe("failed first native run session continuity", () => {
  it("continues the first run's native session on the task's next run", async () => {
    const temporary = await startEmbeddedPostgresTestDatabase("failed-first-native-session-");
    const db = createDb(temporary.connectionString);
    try {
      const { companyId, agentId, issueId } = await seedTask(db);

      const opened: OpenedSession[] = [];
      const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: failingFirstTurnBackend(db, opened) });
      const wake = (idempotencyKey: string) => heartbeat.wakeup(agentId, {
        source: "on_demand",
        triggerDetail: "manual",
        reason: "manual",
        idempotencyKey,
        payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId },
      });

      await wake("first-run");
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();

      const afterFirst = await db
        .select()
        .from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
        .orderBy(asc(heartbeatRuns.createdAt));
      expect(afterFirst).toHaveLength(1);
      expect(afterFirst[0]).toMatchObject({ status: "failed", errorCode: "adapter_failed" });
      const firstRunId = afterFirst[0]!.id;
      const firstSession = opened.find((entry) => entry.runId === firstRunId);
      expect(firstSession).toMatchObject({ kind: "open" });

      await wake("second-run");
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();

      const runs = await db
        .select()
        .from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
        .orderBy(asc(heartbeatRuns.createdAt));
      expect(runs).toHaveLength(2);
      expect(runs[1]).toMatchObject({ status: "failed", errorCode: "adapter_failed" });
      const secondRunId = runs[1]!.id;
      const secondSession = opened.find((entry) => entry.runId === secondRunId);
      expect(secondSession).toBeDefined();
      expect(secondSession?.sessionId).toBe(firstSession?.sessionId);
    } finally {
      await db.$client.end();
      await temporary.cleanup();
    }
  }, 90_000);

  it("a first run that ends normally releases its task and saves its session", async () => {
    const temporary = await startEmbeddedPostgresTestDatabase("normal-first-native-session-");
    const db = createDb(temporary.connectionString);
    try {
      const { companyId, agentId, issueId } = await seedTask(db);
      const opened: OpenedSession[] = [];
      const heartbeat = heartbeatService(db, {
        nativeSessionBackendFactory: failingFirstTurnBackend(db, opened, { succeeds: () => true }),
      });

      await wakeFor(heartbeat, agentId, issueId)("first-run");
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();

      const runs = await db
        .select()
        .from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)));
      expect(runs).toHaveLength(1);
      expect(runs[0]).toMatchObject({ status: "succeeded" });
      const firstSession = opened.find((entry) => entry.runId === runs[0]!.id);
      expect(firstSession).toMatchObject({ kind: "open" });
      const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(issue?.executionRunId).toBeNull();
      const [pointer] = await db
        .select()
        .from(agentTaskSessions)
        .where(and(eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId)));
      expect(pointer).toMatchObject({ lastRunId: runs[0]!.id, sessionParamsJson: { sessionId: firstSession?.sessionId } });
    } finally {
      await db.$client.end();
      await temporary.cleanup();
    }
  }, 90_000);

  /** The task's first run dies mid-turn with `death`; every later run completes. */
  async function interruptedFirstRun(db: ReturnType<typeof createDb>, death: () => Error) {
    const seeded = await seedTask(db);
    const opened: OpenedSession[] = [];
    let firstRunId: string | null = null;
    const heartbeat = heartbeatService(db, {
      nativeSessionBackendFactory: failingFirstTurnBackend(db, opened, {
        diesMidTurn: (runId) => { firstRunId ??= runId; return runId === firstRunId ? death() : null; },
        succeeds: () => true,
      }),
    });
    await wakeFor(heartbeat, seeded.agentId, seeded.issueId)("first-run");
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const [first] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, seeded.agentId));
    const [pointer] = await db.select().from(agentTaskSessions)
      .where(and(eq(agentTaskSessions.agentId, seeded.agentId), eq(agentTaskSessions.taskKey, seeded.issueId)));
    return { ...seeded, heartbeat, opened, first: first!, pointer };
  }

  /** One pass of the recovery the server runs on its own: due resumes, settlements, stranded tasks and queued runs. */
  async function recoveryPass(db: ReturnType<typeof createDb>, heartbeat: ReturnType<typeof heartbeatService>) {
    await advanceStoredTime(db, 31_000);
    await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await heartbeat.reconcileStrandedAssignedIssues();
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
  }

  it("continues the session of a first Pi run whose provider process crashed mid-turn", async () => {
    const temporary = await startEmbeddedPostgresTestDatabase("crashed-first-native-session-");
    const db = createDb(temporary.connectionString);
    try {
      const f = await interruptedFirstRun(db, () => new NativeProviderProcessCrashedError("the provider process was killed by SIGKILL", null));
      expect(f.first).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
      const firstSession = f.opened.find((entry) => entry.runId === f.first.id);
      expect(firstSession).toMatchObject({ kind: "open" });
      const nextRun = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.agentId)))
        .find((run) => run.id !== f.first.id);
      // Recovery either continues the task itself or leaves it to a person, who then presses Retry.
      // Whichever run comes next must continue the first run's conversation.
      for (let pass = 0; pass < 3 && !(await nextRun()); pass += 1) await recoveryPass(db, f.heartbeat);
      if (!(await nextRun())) {
        const receipt = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: f.ownerId,
          actorSource: "session", idempotencyKey: randomUUID(), observedRunId: f.first.id });
        expect(receipt).toMatchObject({ accepted: true });
        await f.heartbeat.resumeTaskRetry(f.companyId, receipt.requestId!);
        await f.heartbeat.resumeQueuedRuns();
        await f.heartbeat.drainActiveRunExecutions();
      }
      const next = await nextRun();
      expect(next).toBeDefined();
      expect(f.opened.find((entry) => entry.runId === next!.id)?.sessionId).toBe(firstSession?.sessionId);
    } finally {
      await db.$client.end();
      await temporary.cleanup();
    }
  }, 120_000);

  it("continues the session of a first run whose failed result the status decision retries", async () => {
    const temporary = await startEmbeddedPostgresTestDatabase("failed-result-first-native-retry-");
    const db = createDb(temporary.connectionString);
    try {
      const { companyId, agentId, issueId } = await seedTask(db);
      const opened: OpenedSession[] = [];
      // The first run's turn fails with an accepted failed result after its parts and its session closes normally:
      // the status decision keeps the work and schedules an automatic retry of the task.
      const heartbeat = heartbeatService(db, {
        nativeSessionBackendFactory: failingFirstTurnBackend(db, opened, {
          failsCleanly: (attempt) => attempt === 1, succeeds: (attempt) => attempt > 1 }),
      });
      await wakeFor(heartbeat, agentId, issueId)("first-run");
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      const runs = await db.select().from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
        .orderBy(asc(heartbeatRuns.createdAt));
      expect(runs).toHaveLength(2);
      expect(runs[0]).toMatchObject({ status: "failed", errorCode: "adapter_failed" });
      expect(runs[1]!.contextSnapshot).toMatchObject({ wakeReason: "issue_status_changed" });
      expect(runs[1]!.contextSnapshot).toHaveProperty("nativeStatusRetry");
      const firstSession = opened.find((entry) => entry.runId === runs[0]!.id);
      expect(opened.find((entry) => entry.runId === runs[1]!.id)?.sessionId).toBe(firstSession?.sessionId);
    } finally {
      await db.$client.end();
      await temporary.cleanup();
    }
  }, 90_000);

  it("a first run whose session cannot be resumed leaves no session for the task", async () => {
    const temporary = await startEmbeddedPostgresTestDatabase("unresumable-first-native-session-");
    const db = createDb(temporary.connectionString);
    try {
      const f = await interruptedFirstRun(db, () => new NativeProviderStateIncompatibleError("saved provider state is not restorable"));
      expect(f.first).toMatchObject({ status: "failed", errorCode: "native_provider_state_incompatible" });
      expect(f.pointer?.sessionParamsJson?.sessionId ?? null).toBeNull();
    } finally {
      await db.$client.end();
      await temporary.cleanup();
    }
  }, 90_000);
});
