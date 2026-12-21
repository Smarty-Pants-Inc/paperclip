import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agents, authUsers, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations,
  type Db,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions } from "./execution-recovery-resolution.js";
import {
  ensureFreshContinuation, freshContinuationKeepsSession, nativeSessionUntouchedBySourceRun, resetBacklogContinuationPacingForTests,
} from "./fresh-continuation-fallback.js";
import { heartbeatService } from "./heartbeat.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// The sandbox add-on answers a refused upload-URL POST with its generic client text, 'Boat API call failed (<status>)...'.
// That text is not proof of the stage by itself: every provider API call uses it. The run's durable failed stage span
// ('runner.runtime.stage' or 'runner.artifact.stage'), with no 'runner.process.launch' span, proves the failure happened
// inside the Runner stage before any Runner started.
type SpanShape = { span: string; outcome?: "ok" | "failed" };

suite("generic Boat API refusal at the Runner stage upload", () => {
  let db!: Db;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-stage-upload-generic-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "SUG",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, tool_invocations,
      issue_approvals, approvals, issue_thread_interactions, activity_log, agent_wakeup_requests, environment_leases, execution_workspaces, heartbeat_runs, issues cascade`);
  });

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  function spanRow(shape: SpanShape) {
    const outcome = shape.outcome ?? "ok";
    return {
      eventType: "run.performance.span",
      stream: "system",
      level: outcome === "failed" ? "warn" : "info",
      message: `runner span: ${shape.span} (10.0ms)`,
      payload: {
        schema: "paperclip.run-performance-span.v1",
        traceSchemaVersion: 3,
        span: shape.span,
        parentSpan: "runner.session.startup",
        startOffsetMs: 1000,
        durationMs: 10,
        outcome,
        wallStartedAtMs: Date.now() - 55_000,
      },
    };
  }

  function turnRow(turnId: string) {
    return { eventType: "turn.accepted", stream: "system", level: "info", message: "turn accepted",
      payload: { prpEvent: { turnId } } };
  }

  /** A native run that ended with a hold, in the shape today's release leaves it. */
  async function unfinishedRun(seed: { error: string; spans?: SpanShape[]; turns?: number }) {
    const issueId = randomUUID(), runId = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Keep the conversation", status: "blocked",
      assigneeAgentId: agentId, statusVersion: 4, blockedTransitionAt: finishedAt });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "automation", issueId,
      nativeIssueId: issueId, runtimeMode: "native", status: "failed", errorCode: "native_session_interrupted",
      error: seed.error, startedAt: new Date(finishedAt.getTime() - 10 * 60_000), finishedAt,
      createdAt: new Date(finishedAt.getTime() - 11 * 60_000), responsibleUserId: userId,
      contextSnapshot: { issueId, wakeReason: "issue_assigned" }, nativePhase: "terminal_failure" });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
      recoveryState: "blocked", failureCode: "native_continuation_requires_reconciliation", leaseOwner: null });
    const [action] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "board", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${runId}`,
      nextAction: "Inspect the original failure and reconcile the previous execution before continuing. Automatic recovery cannot start another incident.",
      maxAttempts: 3, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: "native_session_interrupted", nativeFailureBlock: { runId, statusVersion: 4 } } }).returning();
    const rows = [
      ...(seed.spans ?? []).map(spanRow),
      ...Array.from({ length: seed.turns ?? 0 }, () => turnRow(randomUUID())),
    ];
    if (rows.length) await db.insert(heartbeatRunEvents).values(rows.map((row, index) => ({ companyId, runId, agentId, seq: index + 1, ...row })));
    return { issueId, runId, actionId: action!.id };
  }

  async function continued(f: { issueId: string; runId: string }) {
    const decision = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" });
    expect(decision).toMatchObject({ kind: "continued", delivery: "recorded" });
    if (decision.kind !== "continued") throw new Error("expected a recorded continuation");
    const [record] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, decision.recoveryActionId));
    return record!;
  }

  /** Deliver the recorded continuation while the agent's only slot is held, so the next run stays observable as queued. */
  async function nextRun(f: { issueId: string; runId: string }) {
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } });
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, f.issueId), eq(heartbeatRuns.retryOfRunId, f.runId)));
    expect(runs).toHaveLength(1);
    return runs[0]!;
  }

  it("keeps the task's session for the generic refusal when a durable stage span failed before launch", async () => {
    const f = await unfinishedRun({
      error: "Boat API call failed (429) (rate limited).",
      spans: [
        { span: "runner.artifact.stage", outcome: "failed" },
        { span: "runner.runtime.stage", outcome: "failed" },
      ],
    });
    expect(await nativeSessionUntouchedBySourceRun(db, { companyId, runId: f.runId })).toBe(true);
    const record = await continued(f);
    expect(freshContinuationKeepsSession(record.evidence)).toBe(true);
    const next = await nextRun(f);
    expect(next.contextSnapshot).toMatchObject({ issueId: f.issueId, previousRunId: f.runId, retryOfRunId: f.runId,
      wakeReason: "issue_recovery_action_restored", source: "execution.reconciled" });
    expect(next.contextSnapshot?.forceFreshSession).not.toBe(true);
  }, 60_000);

  it.each([
    { label: "no span at all", spans: [] as SpanShape[] },
    { label: "a successful stage and a Runner launch", spans: [
      { span: "runner.artifact.stage" }, { span: "runner.runtime.stage" }, { span: "runner.process.launch" },
    ] as SpanShape[] },
    { label: "only a failed non-stage span", spans: [{ span: "runner.ingress.acquire", outcome: "failed" }] as SpanShape[] },
    { label: "a failed stage after an earlier Runner launch", spans: [
      { span: "runner.process.launch" }, { span: "runner.runtime.stage", outcome: "failed" },
    ] as SpanShape[] },
    // A stage that failed, was retried successfully, and whose Runner was dispatched (a detached Runner may be alive)
    // before its launch was recorded.
    { label: "a stage retried successfully and a dispatch before any launch", spans: [
      { span: "runner.runtime.stage", outcome: "failed" }, { span: "runner.runtime.stage" }, { span: "runner.process.dispatch" },
    ] as SpanShape[] },
    { label: "a Runner dispatch after the failed stage", spans: [
      { span: "runner.runtime.stage", outcome: "failed" }, { span: "runner.process.dispatch" },
    ] as SpanShape[] },
    { label: "a stage retried successfully with no dispatch", spans: [
      { span: "runner.artifact.stage", outcome: "failed" }, { span: "runner.artifact.stage" },
    ] as SpanShape[] },
  ])("does not keep a generic refusal with $label", async ({ spans }) => {
    const f = await unfinishedRun({ error: "Boat API call failed (429) (rate limited).", spans });
    expect(await nativeSessionUntouchedBySourceRun(db, { companyId, runId: f.runId })).toBe(false);
    const record = await continued(f);
    expect(freshContinuationKeepsSession(record.evidence)).toBe(false);
    const next = await nextRun(f);
    expect(next.contextSnapshot).toMatchObject({ issueId: f.issueId, previousRunId: f.runId, forceFreshSession: true });
  }, 60_000);

  it("does not keep a generic refusal with a stage proof when a provider turn was accepted", async () => {
    const f = await unfinishedRun({ error: "Boat API call failed (429) (rate limited).", turns: 1,
      spans: [{ span: "runner.runtime.stage", outcome: "failed" }] });
    expect(await nativeSessionUntouchedBySourceRun(db, { companyId, runId: f.runId })).toBe(false);
    const record = await continued(f);
    expect(freshContinuationKeepsSession(record.evidence)).toBe(false);
  }, 60_000);

  it.each([
    "Boat signed upload failed",
    "Boat private staging upload failed.",
    "Boat signed upload failed: the transfer was refused",
    "Boat signed upload failed: deadline reached",
  ])("still keeps the session for the earlier stage-upload wording %s", async error => {
    const f = await unfinishedRun({ error });
    const record = await continued(f);
    expect(freshContinuationKeepsSession(record.evidence)).toBe(true);
  }, 60_000);
});
