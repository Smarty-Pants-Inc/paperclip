// Fork: a waiting run can inherit from a later-made run. Exercise the publication read and the
// controller's actual database journal, including a Stop after attach and before the first turn.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { agents, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "../../__tests__/helpers/route-test-harness.js";
import { decodeDurablePrpCheckpoint, type PersistedNativeSession } from "../../vendor/paperclip-runner/index.js";
import { createNativeControllerRecovery, resolveNativeControllerRecovery } from "./native-controller-recovery.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { taskSessionLinkReplaceable } from "./native-task-session-publication.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";
import { importStoppedFollowerRecovery } from "./stopped-follower-recovery.js";

const configDigest = `sha256:${"a".repeat(64)}`;
const at = (second: number) => new Date(Date.UTC(2026, 0, 1, 0, 0, second));

describeEmbeddedPostgres("the journal of the run that worked last", () => {
  const ctx = useEmbeddedPostgres("saved-last-journal-");
  beforeEach(() => { vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "62".repeat(32)); });
  afterEach(() => { vi.unstubAllEnvs(); });

  async function seed() {
    const { companyId } = await seedCompanyWithBoardAccess(ctx.db, "Journal");
    const agentId = randomUUID(), issueId = randomUUID(), normalizedSessionId = randomUUID(), runnerInstanceId = randomUUID();
    await ctx.db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Continue", assigneeAgentId: agentId });
    const scope = { companyId, agentId, issueId };
    const binding = { ...scope, nativeIssueId: issueId, nativeSessionId: normalizedSessionId, runnerInstanceId, runtimeMode: "native" };
    const snapshot = (runId: string) => ({ backendKind: "runner", sessionId: normalizedSessionId, providerSessionId: "provider",
      identity: { ...scope, runId, sessionId: normalizedSessionId }, activeTurnId: null, pendingRuntimeRequests: [],
      terminalTurns: [], terminal: null, semanticResult: null } as PersistedNativeSession);
    const journal = async (runId: string) => {
      const runnerVersion = "0.1.0", runnerDigest = configDigest;
      const identity = { runId, runnerInstanceId, normalizedSessionId, environmentLeaseId: "lease", turnId: "turn", itemId: "item" };
      const state = { schema: "paperclip.runner.durable.control-plane-state.v2", identity, tickets: {}, leases: {},
        connectionCount: 1, commandDeliveryCounts: {}, duplicateCommandResults: 0, freshBootstraps: 0, malformedFrames: 0,
        lastLeaseId: null, lastLeaseExpiresAt: null, checkpointEventPolicy: "control-v1" };
      const records = new Map([
        ["header", JSON.stringify({ schema: "paperclip.runner.controller-checkpoint.v2", runnerVersion, runnerDigest, state })],
        ["cursor", JSON.stringify({ ackedSourceSeq: 0, replayDeliveries: 0, commandCount: 2, eventCount: 0 })],
      ]);
      for (const [index, type] of ["run.attach", "runner.suspend"].entries()) {
        records.set(`command:${index + 1}`, JSON.stringify({ schema: "paperclip.prp.command.v1", commandId: `command_${index + 1}`,
          controllerSeq: index + 1, type, issuedAt: at(6).toISOString(), payload: {}, status: "completed", result: null }));
      }
      await ctx.db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId }, decodeDurablePrpCheckpoint(records)));
    };
    const writer = randomUUID(), currentRunId = randomUUID();
    const sessionCheckpoint = snapshot(writer);
    const nativeControllerRecovery = createNativeControllerRecovery(sessionCheckpoint, { configDigest, processConfigDigest: null },
      { runId: writer, runnerInstanceId, normalizedSessionId });
    await ctx.db.insert(heartbeatRuns).values([
      { ...binding, id: writer, status: "succeeded", createdAt: at(3), finishedAt: at(4), runnerProfileJson: { sessionCheckpoint, nativeControllerRecovery } },
      { ...binding, id: currentRunId, status: "running", createdAt: at(1), startedAt: at(7), runnerProfileJson: { nativeExecutionInput: {} } },
    ]);
    await ctx.db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: writer, phase: "committed", createdAt: at(3) });
    return { scope, binding, writer, journal, snapshot, input: { ...scope, normalizedSessionId, currentRunId } };
  }

  it("reads the previous owner's work only in the publishing company", async () => {
    const { scope, writer, input } = await seed();
    await ctx.db.insert(nativeRunFinalizations).values({ companyId: scope.companyId, issueId: scope.issueId,
      runId: input.currentRunId, phase: "observed", createdAt: at(7) });
    const other = await seedCompanyWithBoardAccess(ctx.db, "Other");
    // A refusal after fetching the row is too late. Replay just the first SELECT and inspect its result count.
    const read = async (companyId: string) => {
      const queries: { text: string; params: unknown[] }[] = [];
      const db = drizzle(ctx.db.$client, { schema: ctx.db._.fullSchema, logger: { logQuery: (text, params) => queries.push({ text, params }) } });
      const allowed = await db.transaction(tx => taskSessionLinkReplaceable(tx, writer,
        { ...scope, companyId, runId: input.currentRunId, startedAt: at(7) }));
      const first = queries.find(q => /select/i.test(q.text))!;
      const rows = await ctx.db.$client.unsafe(first.text, first.params as never[]);
      return { allowed, rows: rows.length };
    };
    expect(await read(scope.companyId)).toEqual({ allowed: true, rows: 1 });
    expect(await read(other.companyId)).toEqual({ allowed: false, rows: 0 });
  });

  it("does not restore a later-made writer past another open run of the conversation", async () => {
    const { input, binding, writer, journal } = await seed();
    await journal(writer);
    expect(await resolveNativeControllerRecovery(ctx.db, input)).toMatchObject({ kind: "recoverable", metadata: { checkpoint: { runId: writer } } });
    const peer = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ ...binding, id: peer, createdAt: at(0), status: "running" });
    expect(await resolveNativeControllerRecovery(ctx.db, input)).toEqual({ kind: "missing_evidence", reason: "newer_progress_barrier" });
    await ctx.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: at(2) }).where(eq(heartbeatRuns.id, peer));
    expect(await resolveNativeControllerRecovery(ctx.db, input)).toMatchObject({ kind: "recoverable" });
  });

  it.each(["ordered", "restored"])("keeps the archive's earlier epochs with %s claims and follows dated turns when present", async order => {
    const { scope: { companyId, issueId, agentId }, input, writer, binding, snapshot } = await seed();
    await ctx.db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, input.currentRunId));
    const earlier = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ ...binding, id: earlier, status: "succeeded", createdAt: at(0), finishedAt: at(2),
      runnerProfileJson: { sessionCheckpoint: snapshot(earlier) } });
    await ctx.db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: earlier, phase: "committed",
      createdAt: at(order === "ordered" ? 1 : 9) });
    const archive = () => findNativeSessionResumeRun(ctx.db, { companyId, issueId, agentId, normalizedSessionId: input.normalizedSessionId,
      beforeCreatedAt: at(3), includeProgressBarrier: true });
    expect((await archive())?.id).toBe(writer);
    // A waiting run with an actual delivered turn is different: the turn is evidence, even if its run was made first.
    await ctx.db.update(heartbeatRuns).set({ finishedAt: at(7) }).where(eq(heartbeatRuns.id, earlier));
    for (const [runId, second] of [[writer, 3], [earlier, 6]] as const) {
      await ctx.db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1, eventType: "turn.started", createdAt: at(second), payload: {} });
    }
    expect((await archive())?.id).toBe(earlier);
  });

  it.each([true, false])("does not let a restored claim at 9 move delivery 1 past delivery 4 (dated: %s)", async dated => {
    const { scope: { companyId, issueId, agentId }, input, writer, binding, snapshot } = await seed();
    await ctx.db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, input.currentRunId));
    const earlier = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ ...binding, id: earlier, status: "succeeded", createdAt: at(0), finishedAt: at(2),
      runnerProfileJson: { sessionCheckpoint: snapshot(earlier) } });
    await ctx.db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: earlier, phase: "committed", createdAt: at(9) });
    await ctx.db.update(heartbeatRuns).set({ finishedAt: at(5) }).where(eq(heartbeatRuns.id, writer));
    for (const [runId, second] of [[earlier, 1], [writer, 4]] as const) {
      await ctx.db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1, eventType: "turn.started", createdAt: at(second),
        payload: dated ? { prpEvent: { emittedAt: at(second).toISOString() } } : {} });
    }
    const selected = await findNativeSessionResumeRun(ctx.db, { companyId, issueId, agentId, normalizedSessionId: input.normalizedSessionId,
      beforeCreatedAt: at(5), includeProgressBarrier: true });
    expect(selected?.id).toBe(writer);
  });

  it.each(["before", "after"])("restores the stopped attachment made %s the run it inherited", async order => {
    const { scope: { companyId, issueId }, input, writer, binding, snapshot, journal } = await seed();
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ ...binding, id: runId, status: "cancelled", createdAt: at(order === "before" ? 2 : 5), finishedAt: at(6),
      resultJson: { nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId, companyId, issueId, scope: "run",
        reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: true, intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID() } },
      runnerProfileJson: { inheritedProcessIdentityRunId: writer, sessionCheckpoint: snapshot(runId) } });
    await ctx.db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure", failureCode: "native_retry_cancelled", createdAt: at(5) });
    await journal(runId);
    const restore = () => importStoppedFollowerRecovery(ctx.db, { ...input, configDigestOf: () => configDigest });
    expect(await restore()).toBe(true);
    expect(await resolveNativeControllerRecovery(ctx.db, input)).toMatchObject({ kind: "recoverable", metadata: { checkpoint: { runId } } });
  });
});
