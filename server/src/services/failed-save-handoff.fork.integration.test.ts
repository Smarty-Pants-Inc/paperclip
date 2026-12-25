import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { activityLog, environmentLeases, heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
import { action, boardRecoveryApp, db, run, seed, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";
import { adoptSystemRecovery, loadSystemRecovery, updateSystemRecovery } from "./system-recovery.js";
import { failSystemRecovery, reserveSystemRecoveryAttempt } from "./system-recovery-state.js";
import { recoverRetainedWorkspace } from "./workspace-recovery.js";
import { recordRetainedSourceFallbackDeferral } from "./workspace-recovery-fallback.js";
import { workspaceSourceBindingFailure } from "./workspace-recovery-source.js";

describe("a failed run waiting for its files", () => {
  useWorkspaceRecoveryFixture(new Map());

  async function waiting(reusable = false) {
    const f = await seed("native", true, "keep_running");
    const { companyId, issueId, runId, actionId } = f;
    const [task] = await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, issueId)).returning();
    // The no-replay save is resolved but still blocks execution. Only the crash is an active watchdog.
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "blocked", resolvedAt: new Date(),
      evidence: { ...(await action(actionId)).evidence, automaticRecovery: { policy: "preserve_without_replay_v1", replay: "blocked", runId } },
    }).where(eq(issueRecoveryActions.id, actionId));
    const [crash] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "native_provider_process_crashed", ownerType: "system", returnOwnerAgentId: task!.assigneeAgentId,
      fingerprint: randomUUID(), nextAction: "Retry the task.", evidence: { runId, crashStatusVersion: task!.statusVersion,
        crashStatusDecisionId: task!.lastStatusDecisionId } }).returning();
    if (reusable) await db.update(environmentLeases).set({ leasePolicy: "reuse_by_environment" }).where(eq(environmentLeases.id, f.lease.id));
    // The controller still holds the run at the first check. Once it lets go, the workspace is no longer there.
    await db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: new Date(Date.now() + 60_000), errorCode: crash!.cause,
      runnerProfileJson: { ...(await run(runId)).runnerProfileJson, remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1",
        workspaceId: issueId, leaseId: f.lease.id, providerLeaseId: f.providerLeaseId, remoteCwd: f.remote,
        epoch: 1, state: "prepared", snapshotId: null } } }).where(eq(heartbeatRuns.id, runId));
    await adoptSystemRecovery(db, f);
    const previous = (await loadSystemRecovery(db, f))!;
    const failed = failSystemRecovery(reserveSystemRecoveryAttempt(previous)!, reusable
      ? workspaceSourceBindingFailure("lease_policy_not_retained", "reuse_by_environment") : workspaceSourceBindingFailure("lease_cwd_invalid"));
    expect(await updateSystemRecovery(db, f, previous, failed)).toBe(true);
    await recordRetainedSourceFallbackDeferral(db, f, "execution_not_stopped");
    const owner = async () => (await action(crash!.id)).ownerType;
    expect(await owner()).toBe("system");
    await db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: null }).where(eq(heartbeatRuns.id, runId));
    const assignments = () => db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId),
      eq(activityLog.action, "issue.execution_recovery_handed_off"), sql`${activityLog.details}->>'recoveryActionId' = ${crash!.id}`));
    return { ...f, owner, assignments, check: async () => (await action(actionId)).evidence.retainedSourceFallbackCheck };
  }

  it("rolls back the final check if the hand-over fails, then hands over once", async () => {
    const f = await waiting(), before = await f.check();
    await db.execute(sql`alter table issue_recovery_actions add constraint refuse_assignment
      check (cause <> 'native_provider_process_crashed' or owner_type <> 'board') not valid`);
    try {
      await expect(recoverRetainedWorkspace(f.input)).rejects.toThrow();
      expect(await f.owner()).toBe("system");
      expect(await f.check()).toEqual(before);
    } finally {
      await db.execute(sql`alter table issue_recovery_actions drop constraint refuse_assignment`);
    }
    await recoverRetainedWorkspace(f.input);
    await recoverRetainedWorkspace(f.input);
    expect(await f.check()).toMatchObject({ reason: "workspace_authority_changed", nextCheckAt: null });
    expect(await f.owner()).toBe("board");
    expect(await f.assignments()).toHaveLength(1);
  });

  it("does not block the board's new attempt with the old check", async () => {
    const f = await waiting(), before = await f.check();
    const old = (await loadSystemRecovery(db, f))!;
    const app = boardRecoveryApp();
    const { retry, check } = await db.transaction(async tx => {
      await tx.select().from(issues).where(eq(issues.id, f.issueId)).for("update");
      // Queue the click first. Both requests have read the old save when the task lock is released.
      const waiters = () => db.execute(sql`select pid from pg_stat_activity where datname = current_database()
        and wait_event_type = 'Lock' and cardinality(pg_blocking_pids(pid)) > 0`).then(rows => rows.length);
      const retry = request(app).post(`/api/issues/${f.issueId}/recovery-actions/recover-workspace`)
        .send({ runId: f.runId, actionId: f.actionId, idempotencyKey: randomUUID() }).then(response => response);
      await expect.poll(waiters, { timeout: 10_000 }).toBe(1);
      const check = recordRetainedSourceFallbackDeferral(db, f, "workspace_authority_changed");
      await expect.poll(waiters, { timeout: 10_000 }).toBe(2);
      return { retry, check };
    });
    expect((await retry).status).toBe(202);
    await check;
    expect((await loadSystemRecovery(db, f))!.generationId).not.toBe(old.generationId);
    expect(await f.owner()).toBe("system");
    expect(await f.check()).toEqual(before);
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).toBe("in_progress");
    await recoverRetainedWorkspace(f.input);
    expect((await loadSystemRecovery(db, f))!.attempts).toBe(1);
  });

  it("hands over the failure too when a kept sandbox has no request to save it", async () => {
    const f = await waiting(true);
    await recoverRetainedWorkspace(f.input);
    await recoverRetainedWorkspace(f.input);
    expect((await action(f.actionId)).ownerType).toBe("board");
    expect(await f.owner()).toBe("board");
    expect(await f.assignments()).toHaveLength(1);
  });
});
