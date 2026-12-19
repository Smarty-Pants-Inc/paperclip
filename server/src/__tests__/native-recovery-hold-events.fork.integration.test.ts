import { randomUUID } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, companies, completionContracts, createDb, heartbeatRuns, issueRecoveryActions, issues,
  nativeRunFinalizations, nativeRunResults,
} from "@paperclipai/db";
import type { PluginEvent } from "@paperclipai/plugin-sdk";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { setPluginEventBus } from "../services/activity-log.js";
import { handOffAgedNativeTerminalHolds, settleCommittedResultNativeTerminalHolds, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { recordFreshContinuationCheck } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { NATIVE_TERMINAL_HOLD_HANDOFF_MS } from "../services/native-runtime/native-terminal-hold.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../services/native-runtime/completion-contracts.js";
import { claimNativeSessionResumptions } from "../services/native-runtime/native-finalization-reconciler.js";
import { createPluginEventBus } from "../services/plugin-event-bus.js";

const support = await getEmbeddedPostgresTestSupport();
const assigned = "issue.recovery.assigned";
const created = "issue.recovery_action_created";
const handedOff = "issue.execution_recovery_handed_off";

(support.supported ? describe : describe.skip)("recovery activity seen by a task viewer and a plugin", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  const bus = createPluginEventBus();
  const events: PluginEvent[] = [];
  const received = (issueId: string, type: string) => events.filter(e => e.entityId === issueId && e.eventType === type);
  const rows = (issueId: string, ...actions: string[]) => db.select().from(activityLog)
    .where(and(eq(activityLog.entityId, issueId), inArray(activityLog.action, actions)));

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-recovery-events-");
    db = createDb(temporary.connectionString);
    const observer = bus.forPlugin("recovery-observer");
    for (const type of ["issue.updated", assigned] as const) observer.subscribe(type, async event => { events.push(event); });
    setPluginEventBus(bus);
  }, 60_000);
  afterAll(async () => {
    bus.clearPlugin("recovery-observer");
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  async function task() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Recovery", issuePrefix: `R${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "running",
      adapterType: "codex_local", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Keep the report", status: "in_progress", assigneeAgentId: agentId });
    const input = { companyId, sourceIssueId: issueId, kind: "active_run_watchdog" as const, cause: "lost_owner",
      fingerprint: issueId, nextAction: "Inspect the stopped run", evidence: { privateDiagnostic: "not for publication" } };
    return { companyId, agentId, issueId, input };
  }

  async function nativeRun(phase: "observed" | "retryable_failure") {
    const f = await task();
    const { companyId, issueId, agentId } = f;
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", triggerDetail: "system",
      status: "running", runtimeMode: "native", nativeIssueId: issueId, driverKind: "codex", startedAt: new Date(),
      contextSnapshot: { issueId, taskId: issueId } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase, failureCode: "provider_failed" });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    return { ...f, runId };
  }

  it.each(["observed", "retryable_failure"] as const)("saves and publishes the block once from %s", async phase => {
    const { companyId, runId, issueId } = await nativeRun(phase);
    const live: unknown[] = [];
    const off = subscribeCompanyLiveEvents(companyId, event => {
      if (event.type === "activity.logged" && event.payload.entityId === issueId && event.payload.action === "issue.updated") live.push(event.payload);
    });
    try {
      if (phase === "observed") {
        await heartbeatService(db).cancelRun(runId, "The controller stopped", { errorCode: "cancelled", suppressImmediateRecovery: true });
      } else {
        const claim = () => claimNativeSessionResumptions({ db, runnerInstanceId: "recovery", runIds: [runId], onError: e => { throw e; } });
        expect(await claim()).toEqual([]);
        expect(await claim()).toEqual([]);
        const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
        expect(coordinator?.failureDetail?.recoveryMode).toBe("ambiguous_state");
      }
      const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
      const ownerType = phase === "observed" ? "system" : "board";
      expect(hold).toMatchObject({ status: "active", ownerType });
      const details = { status: "blocked", previousStatus: "in_progress", reason: hold!.cause, unblockOwner: ownerType };
      expect(await rows(issueId, "issue.updated")).toMatchObject([{ companyId, runId, details }]);
      expect(live).toMatchObject([{ runId, details }]);
      expect(received(issueId, "issue.updated")).toMatchObject([{ companyId, payload: { runId, ...details } }]);
      expect(received(issueId, assigned)).toHaveLength(ownerType === "system" ? 0 : 1);
    } finally { off(); }
  });

  it.each(["timed", "refused"])("publishes the %s handoff once, not the initial system hold", async mode => {
    const { issueId, runId } = await nativeRun("observed");
    await heartbeatService(db).cancelRun(runId, "The controller stopped", { errorCode: "cancelled", suppressImmediateRecovery: true });
    expect(received(issueId, assigned)).toEqual([]);
    const [initial] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const due = new Date(initial!.createdAt.getTime() + NATIVE_TERMINAL_HOLD_HANDOFF_MS);
    const pass = () => mode === "timed" ? handOffAgedNativeTerminalHolds(db, due)
      : settleUnrecoverableExecutions(db, new Date());
    await pass();
    await pass();
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(hold).toMatchObject({ ownerType: "board", status: mode === "timed" ? "active" : "resolved" });
    expect(await rows(issueId, "issue.updated")).toHaveLength(1);
    expect(await rows(issueId, handedOff)).toHaveLength(1);
    expect(received(issueId, assigned)).toMatchObject([{ payload: { ownerType: "board", recoveryActionId: hold!.id,
      reason: mode === "timed" ? "recovery_time_bound" : "recovery_refused" } }]);
  });

  it.each(["failed", "cancelled", "committing"])("rechecks a %s result committed between the settlement scan and the timer", async state => {
    const terminal = state === "committing" ? "failed" : state;
    const { companyId, issueId, runId } = await nativeRun("observed");
    const [contract] = await db.insert(completionContracts).values({ companyId, issueId, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(), createdByActorType: "system",
      createdByActorId: "test" }).returning();
    await db.update(heartbeatRuns).set({ completionContractId: contract!.id }).where(eq(heartbeatRuns.id, runId));
    const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId, completionContractId: contract!.id,
      serverFingerprint: "timer", schemaStatus: "accepted", canonicalSha256: randomUUID(),
      resultJson: { terminal: { runTerminalState: terminal, turnTerminalState: terminal } } }).returning();
    await db.update(nativeRunFinalizations).set({ phase: "workspace_finalizing", resultId: result!.id })
      .where(eq(nativeRunFinalizations.runId, runId));
    await heartbeatService(db).cancelRun(runId, "The controller stopped", { errorCode: "cancelled", suppressImmediateRecovery: true });
    const hold = () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)).then(rows => rows[0]!);
    const initial = await hold();
    expect(initial).toMatchObject({ ownerType: "system", status: "active" });
    const due = new Date(initial.createdAt.getTime() + NATIVE_TERMINAL_HOLD_HANDOFF_MS);
    await settleCommittedResultNativeTerminalHolds(db, due);
    // The finalizer commits after the scan. The owner stays the same and neither run lock remains.
    await db.transaction(async committer => {
      const [before] = await committer.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).for("update");
      if (state === "committing") {
        // A second connection must finish its pass while the committer still owns the coordinator.
        // Bound a regression with a database lock timeout, not a sleep or a race between timers.
        await db.transaction(async timer => {
          await timer.execute(sql`set local lock_timeout = '500ms'`);
          await handOffAgedNativeTerminalHolds(timer as unknown as typeof db, due);
        });
        expect(await hold()).toMatchObject({ ownerType: "system", status: "active" });
        expect(received(issueId, assigned)).toEqual([]);
      }
      await committer.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update", { noWait: true });
      const [committed] = await committer.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null })
        .where(eq(nativeRunFinalizations.runId, runId)).returning();
      expect(committed).toMatchObject({ phase: "committed", attempt: before!.attempt, failureCode: before!.failureCode });
    });
    await handOffAgedNativeTerminalHolds(db, due);
    const runOnly = terminal === "cancelled";
    expect(received(issueId, assigned)).toHaveLength(runOnly ? 1 : 0);
    expect(await rows(issueId, handedOff)).toHaveLength(runOnly ? 1 : 0);
    expect(await hold()).toMatchObject(runOnly ? { status: "active", ownerType: "board" }
      : { status: "resolved", outcome: "false_positive", ownerType: "system" });
  });

  it("still hands off an aged hold whose run has no coordinator", async () => {
    const { runId, issueId } = await nativeRun("observed");
    await heartbeatService(db).cancelRun(runId, "The controller stopped", { errorCode: "cancelled", suppressImmediateRecovery: true });
    await db.delete(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    await handOffAgedNativeTerminalHolds(db, new Date(Date.now() + NATIVE_TERMINAL_HOLD_HANDOFF_MS));
    expect(received(issueId, assigned)).toHaveLength(1);
  });

  it.each(["cancelled", "done", "reassigned"] as const)("retires a backed-off hold when the task is %s just before handoff", async change => {
    const { companyId, issueId, runId } = await nativeRun("observed");
    await heartbeatService(db).cancelRun(runId, "The controller stopped", { errorCode: "process_lost", suppressImmediateRecovery: true });
    const [held] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(held).toMatchObject({ status: "active", ownerType: "system" });
    const due = held!.createdAt.getTime() + NATIVE_TERMINAL_HOLD_HANDOFF_MS;
    await recordFreshContinuationCheck(db, { companyId, actionId: held!.id }, { kind: "backoff", retryAt: new Date(due + 60_000) });
    await settleUnrecoverableExecutions(db, new Date(due - 1));
    expect(received(issueId, assigned)).toEqual([]);
    if (change === "cancelled") {
      const tree = issueTreeControlService(db);
      const { hold } = await tree.createHold(companyId, issueId, { mode: "cancel", actor: { actorType: "user", actorId: "board-user" } });
      expect((await tree.cancelIssueStatusesForHold(companyId, issueId, hold.id)).updatedIssueIds).toEqual([issueId]);
    } else {
      await db.update(issues).set(change === "reassigned" ? { assigneeAgentId: null, assigneeUserId: "recipient" } : { status: change })
        .where(eq(issues.id, issueId));
    }
    await settleUnrecoverableExecutions(db, new Date(due));
    expect(received(issueId, assigned)).toEqual([]);
    expect(await rows(issueId, handedOff)).toEqual([]);
    const [retired] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, held!.id));
    expect(retired).toMatchObject({ status: "resolved", outcome: "cancelled", ownerType: "system" });
    expect(await rows(issueId, "issue.execution_recovery_settled")).toMatchObject([
      { companyId, runId, details: { recoveryActionId: held!.id, outcome: "cancelled" } },
    ]);
  });

  it("does not announce a retired hold when the task no longer needs a person", async () => {
    const { issueId, runId } = await nativeRun("observed");
    await heartbeatService(db).cancelRun(runId, "The controller stopped", { errorCode: "cancelled", suppressImmediateRecovery: true });
    await db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, issueId));
    await settleUnrecoverableExecutions(db, new Date());
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "cancelled", ownerType: "system" });
    expect(await rows(issueId, handedOff)).toEqual([]);
    expect(received(issueId, assigned)).toEqual([]);
  });

  it("announces each new board recovery, not refreshes or an uncommitted write", async () => {
    const { companyId, issueId, input } = await task();
    const first = await db.transaction(async tx => {
      const action = await issueRecoveryActionService(tx).upsertSourceScoped(input);
      expect(received(issueId, assigned)).toEqual([]);
      return action;
    });
    const service = issueRecoveryActionService(db);
    await service.upsertSourceScoped(input);
    const next = await service.upsertSourceScoped({ ...input, fingerprint: "other", supersedeOnIdentityChange: true });
    expect(next.id).not.toBe(first.id);
    expect(await rows(issueId, created)).toHaveLength(2);
    expect(received(issueId, assigned)).toMatchObject([first, next].map(action => ({ companyId, entityType: "issue",
      payload: { recoveryActionId: action.id, ownerType: "board", cause: input.cause } })));
    expect(JSON.stringify(received(issueId, assigned))).not.toContain("not for publication");
  });

  it("announces a new person and a change of person, but not an unchanged or preserved owner", async () => {
    const { issueId, input } = await task();
    const service = issueRecoveryActionService(db);
    const first = await service.upsertSourceScoped({ ...input, ownerType: "user", ownerUserId: "first" });
    const second = { ...input, ownerType: "user" as const, ownerUserId: "second" };
    await service.upsertSourceScoped({ ...second, preserveExistingOwner: true });
    await service.upsertSourceScoped(second);
    await service.upsertSourceScoped(second);
    expect(await rows(issueId, created)).toHaveLength(1);
    expect(await rows(issueId, handedOff)).toHaveLength(1);
    expect(received(issueId, assigned)).toMatchObject(["first", "second"].map(ownerUserId => ({
      payload: { recoveryActionId: first.id, ownerType: "user", ownerUserId } })));
  });

  it.each(["system", "agent"] as const)("announces budget exhaustion only if %s hands off to a person", async ownerType => {
    const { agentId, issueId, input } = await task();
    const service = issueRecoveryActionService(db);
    const attempt = () => service.upsertSourceScoped({ ...input, ownerType, ownerAgentId: ownerType === "agent" ? agentId : null, maxAttempts: 2 });
    const first = await attempt();
    expect(received(issueId, assigned)).toEqual([]);
    await attempt();
    await attempt();
    const count = ownerType === "agent" ? 1 : 0;
    expect(await rows(issueId, created, handedOff)).toHaveLength(count);
    expect(received(issueId, assigned)).toHaveLength(count);
    if (count) expect(received(issueId, assigned)[0]?.payload).toMatchObject({ recoveryActionId: first.id, ownerType: "board" });
  });

  it("two independent writers handing the same action to the same person announce it once", async () => {
    const { issueId, input } = await task();
    await issueRecoveryActionService(db).upsertSourceScoped({ ...input, ownerType: "system" });
    const assign = () => issueRecoveryActionService(db).upsertSourceScoped({ ...input, ownerType: "user", ownerUserId: "recipient" });
    await Promise.all([assign(), assign()]);
    expect(await rows(issueId, handedOff)).toHaveLength(1);
    expect(received(issueId, assigned)).toMatchObject([{ payload: { ownerType: "user", ownerUserId: "recipient" } }]);
  });

  it("a rolled-back ambiguous-state hold publishes neither its block nor its assignment", async () => {
    const { issueId, runId } = await nativeRun("retryable_failure");
    await expect(db.transaction(async tx => {
      await claimNativeSessionResumptions({ db: tx as unknown as typeof db, runnerInstanceId: "recovery", runIds: [runId],
        onError: e => { throw e; } });
      const [hold] = await tx.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
      expect(hold?.ownerType).toBe("board");
      throw new Error("rollback");
    })).rejects.toThrow("rollback");
    expect(await rows(issueId, "issue.updated", created)).toEqual([]);
    expect(received(issueId, "issue.updated")).toEqual([]);
    expect(received(issueId, assigned)).toEqual([]);
  });

  it("publishes nothing if the outer transaction rolls back after an inner savepoint", async () => {
    const { issueId, input } = await task();
    await expect(db.transaction(async tx => {
      await issueRecoveryActionService(tx).upsertSourceScoped(input);
      throw new Error("rollback");
    })).rejects.toThrow("rollback");
    expect(await rows(issueId, created, handedOff)).toEqual([]);
    expect(received(issueId, assigned)).toEqual([]);
  });
});
