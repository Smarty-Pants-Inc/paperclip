// smarty-dev#25238: a native run that fails retryably keeps its task until its
// own same-run retry settles it. Caught RED: a failure that reached failRun
// after the result was accepted released the task while that retry was
// pending; the release drain then treated the run as terminal (blocked the
// task, or started a second retry) and the retry's success left it stranded.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import type { NativeExecutionInput, NativeSession, NativeSessionBackend } from "@paperclipai/paperclip-runner";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { drainHeartbeatRunsToQuiescence } from "./helpers/drain-heartbeat-runs.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
const execute = vi.hoisted(() => vi.fn());
vi.mock("../adapters/index.js", async (importOriginal) => ({
  ...(await importOriginal<object>()),
  getServerAdapter: () => ({ supportsLocalAgentJwt: false, execute }),
}));
vi.mock("../telemetry.js", () => ({
  getTelemetryClient: () => ({ track: vi.fn(), trackDynamic: vi.fn(), hashPrivateRef: (value: string) => value }),
}));
import { heartbeatService } from "../services/heartbeat.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { reconcileSafeNativeReplacements } from "../services/native-runtime/native-safe-replacement.js";
import { verifyStoppedNativeSessionForAutomaticReplacement } from "../services/native-runtime/native-session-executor.js";
import { reconcileAbandonedExecutionControl } from "../services/execution-control-reconciliation.js";

describe("native same-run retry keeps its task (#25238)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let workspace: string;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-same-run-retry-");
    db = createDb(temporary.connectionString);
    workspace = await mkdtemp(join(tmpdir(), "native-same-run-retry-"));
    await db.insert(authUsers).values({ id: "fixture-owner", name: "Owner", email: "owner@example.test",
      createdAt: new Date(), updatedAt: new Date() });
  });
  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (workspace) await rm(workspace, { recursive: true, force: true });
  });

  // One task whose first attempt fails transiently, driven through the real
  // heartbeat and the server's own recovery sweeps (index.ts execution-control
  // work, then the heartbeat scheduler), with only the provider scripted.
  async function failOnceThenRetry(failure: "provider_turn" | "after_result_accepted") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Same-run retry", issuePrefix: `S${companyId.slice(0, 6)}`,
      defaultResponsibleUserId: "fixture-owner" });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "fixture-owner",
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { cwd: workspace, provider: "codex" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Implement export", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: "fixture-owner" });
    if (failure === "after_result_accepted") {
      // One transient database fault on the post-result workspace finalization
      // record. nextval is not rolled back with the failing insert, so it fires once.
      const sequence = `same_run_retry_fault_${companyId.replaceAll("-", "")}`;
      await db.execute(sql.raw(`
        create sequence ${sequence};
        create or replace function ${sequence}() returns trigger language plpgsql as $$
        begin
          if new.company_id = '${companyId}'::uuid and new.phase = 'workspace_finalize' then
            if nextval('${sequence}') = 1 then raise exception 'transient fault after the result was accepted'; end if;
          end if;
          return new;
        end $$;
        create trigger ${sequence} before insert on workspace_operations for each row execute function ${sequence}();`));
    }
    let providerTurns = 0;
    const backendFactory = (input: NativeExecutionInput): NativeSessionBackend => {
      const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
      let start!: () => void;
      const started = new Promise<void>((resolve) => { start = resolve; });
      let turnId = `turn:${input.binding.runId}:0`;
      const identity = { ...input.binding, sessionId: input.session.normalizedSessionId! };
      const result = structuredClone(CONTROL_PLANE_CONFORMANCE_RESULT);
      result.summary = "Completed requested work.";
      result.completionClaim.contractRevision = input.completionContract.contract.revision;
      result.completionClaim.criteria = input.completionContract.contract.criteria
        .map((c) => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] }));
      result.evidence = [];
      result.verification = [];
      const session: NativeSession = {
        identity: () => identity,
        capabilities: async () => capabilities,
        async startTurn() { providerTurns++; turnId = `turn:${input.binding.runId}:${providerTurns}`; start(); return { turnId }; },
        async *events() {
          await started;
          const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, input.binding.runId));
          yield { schema: "paperclip.prp.event.v1", sourceEventId: `${row.runnerInstanceId}:terminal:${providerTurns}`,
            sourceSeq: providerTurns, sourceInstanceId: row.runnerInstanceId!, sourceKind: "runner", runId: input.binding.runId,
            normalizedSessionId: identity.sessionId, turnId, eventType: "turn.completed", schemaVersion: 1, priority: 0,
            emittedAt: new Date().toISOString(), payload: {} };
        },
        result: async () => {
          if (failure === "provider_turn" && providerTurns === 1) throw new Error("transient provider failure");
          return { result, terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL,
            reportedWorkDisposition: result.reportedWorkDisposition }, turnId };
        },
        snapshot: async () => ({ backendKind: "mock", sessionId: identity.sessionId, identity, providerSessionId: "fixture",
          cursor: "1", activeTurnId: null, pendingRuntimeRequests: [], lineage: [] }),
        async close() {},
      };
      return {
        descriptor: async () => ({ kind: "mock", name: "same-run-retry", version: "1", capabilities,
          runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }),
        openSession: async () => session,
        recoverSession: async () => ({ recovered: true, session }),
      };
    };
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: backendFactory });
    const read = async () => ({
      issue: (await db.select({ status: issues.status, executionRunId: issues.executionRunId }).from(issues)
        .where(eq(issues.id, issueId)))[0]!,
      runs: await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, retryOfRunId: heartbeatRuns.retryOfRunId })
        .from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)),
      coordinators: await db.select({ runId: nativeRunFinalizations.runId, phase: nativeRunFinalizations.phase })
        .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.companyId, companyId)),
    });
    const sweep = async () => {
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
      await reconcileAbandonedExecutionControl(db, new Date(), {});
      await settleUnrecoverableExecutions(db);
      await reconcileSafeNativeReplacements(db, new Date(), {
        verifyStoppedSession: run => verifyStoppedNativeSessionForAutomaticReplacement(db, run) });
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      await heartbeat.reapOrphanedRuns();
      await heartbeat.promoteDueScheduledRetries();
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
    };
    try {
      await heartbeat.invoke(agentId, "on_demand", { issueId, skipIssueComment: true }, "manual");
      await heartbeat.drainActiveRunExecutions();
      const failed = await read();
      await sweep();
      const beforeRetryDue = await read();
      // The same-run retry is due 30 s after the failure.
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(eq(nativeRunFinalizations.companyId, companyId));
      for (let i = 0; i < 3; i++) await sweep();
      return { failed, beforeRetryDue, settled: await read(), providerTurns };
    } finally {
      await drainHeartbeatRunsToQuiescence(db, heartbeat);
    }
  }

  function expectOneRunThatOwnsItsTaskUntilDone(observed: Awaited<ReturnType<typeof failOnceThenRetry>>) {
    const state = JSON.stringify(observed);
    const [run] = observed.failed.runs;
    expect(observed.failed.runs, state).toHaveLength(1);
    expect(observed.failed.coordinators, state).toEqual([{ runId: run!.id, phase: "retryable_failure" }]);
    for (const pending of [observed.failed, observed.beforeRetryDue]) {
      expect(pending.runs, state).toEqual([{ id: run!.id, status: "failed", retryOfRunId: null }]);
      expect(pending.issue, state).toEqual({ status: "in_progress", executionRunId: run!.id });
    }
    expect(observed.settled.runs, state).toEqual([{ id: run!.id, status: "succeeded", retryOfRunId: null }]);
    expect(observed.settled.issue, state).toEqual({ status: "done", executionRunId: null });
  }

  it("keeps the task through a failure after the result was accepted", { timeout: 120_000 }, async () => {
    expectOneRunThatOwnsItsTaskUntilDone(await failOnceThenRetry("after_result_accepted"));
  });

  it("keeps the task through a failed provider turn", { timeout: 120_000 }, async () => {
    const observed = await failOnceThenRetry("provider_turn");
    expectOneRunThatOwnsItsTaskUntilDone(observed);
    expect(observed.providerTurns).toBe(2);
  });
});
