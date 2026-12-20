// test-budget:allow-standalone-db: exercises real heartbeat claim, native run failure, and next-run session selection on a disposable Postgres database.
import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, NativeSessionBackend, PrpEvent } from "@paperclipai/paperclip-runner";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { heartbeatService } from "../heartbeat.js";
import { instanceSettingsService } from "../instance-settings.js";

const SCHEMA_VERSION = 1;

type OpenedSession = { runId: string; kind: "open" | "recover"; sessionId: string };

function failingFirstTurnBackend(
  db: ReturnType<typeof createDb>,
  opened: OpenedSession[],
): NonNullable<Parameters<typeof heartbeatService>[1]>["nativeSessionBackendFactory"] {
  let attempt = 0;
  return (execution) => {
    const attemptNumber = ++attempt;
    let identity!: NativeRunIdentity;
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
    const session: NativeSession = {
      identity: () => identity,
      capabilities: async () => capabilities,
      attachRun: async (input) => { identity = input.identity; },
      startTurn: async () => ({ turnId }),
      async *events() {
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
        yield event(3, "turn.failed", { status: "failed" });
      },
      result: async () => failedResult,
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
      close: (() => { throw new Error("Native session failed"); }) as unknown as NativeSession["close"],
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
        opened.push({ runId: snapshot.identity.runId, kind: "recover", sessionId: snapshot.identity.sessionId });
        return { recovered: true, session };
      },
    };
    return backend;
  };
}

describe("failed first native run session continuity", () => {
  it("continues the first run's native session on the task's next run", async () => {
    const temporary = await startEmbeddedPostgresTestDatabase("failed-first-native-session-");
    const db = createDb(temporary.connectionString);
    try {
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
});
