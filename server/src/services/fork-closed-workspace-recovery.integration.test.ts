import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { environmentLeases, heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
import { action, db, makeRetryDue, run, seed, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";
import { heartbeatService } from "./heartbeat.js";
import { issueRecoveryActionService } from "./issue-recovery-actions.js";
import { recoveryService } from "./recovery/service.js";
import { adoptSystemRecovery, handOffExhaustedSystemRecovery, nextWorkspaceRecoveryAt, updateSystemRecovery } from "./system-recovery.js";
import { failSystemRecovery, readSystemRecovery, reserveSystemRecoveryAttempt, SystemRecoveryFailure } from "./system-recovery-state.js";
import { recoverRetainedWorkspace, requestWorkspaceRecovery, retainedWorkspaceCandidates } from "./workspace-recovery.js";
import { adoptHistoricalWorkspaceRecoveries } from "./workspace-recovery-backfill.js";
import { readWorkspaceRecovery } from "./workspace-recovery-receipt.js";
import { preserveNativeFailedWorkspace } from "./native-runtime/native-failed-workspace-recovery.js";
import { hasRequiredWorkspaceRecovery, LEGACY_WORKSPACE_RECOVERY_SCHEMA, WORKSPACE_RESTORE_RETENTION_KEY } from "./workspace-restore-recovery-state.js";

// Use the workspace fixture's temporary directories in place of a remote sandbox.
const targets = vi.hoisted(() => new Map<string, AdapterSandboxExecutionTarget>());
vi.mock("./environment-execution-target.js", async importOriginal => {
  const actual = await importOriginal<typeof import("./environment-execution-target.js")>();
  return { ...actual, resolveEnvironmentExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
    (input.leaseId ? targets.get(input.leaseId) : undefined) ?? actual.resolveEnvironmentExecutionTarget(input) };
});

describe("workspace recovery after a hold closes", () => {
  useWorkspaceRecoveryFixture(targets);

  async function startWriter(f: Awaited<ReturnType<typeof seed>>) {
    const original = await run(f.runId);
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: original.agentId, status: "running", nativeIssueId: f.issueId });
  }

  it.each(["resolved", "active", "escalated"] as const)("checks the %s hold before spending workspace attempts or asking for Retry", async status => {
    const f = await seed();
    await adoptHistoricalWorkspaceRecoveries(db);
    await startWriter(f);
    expect((await retainedWorkspaceCandidates(db)).map(row => row.action.id)).toContain(f.actionId);
    if (status === "resolved") {
      await issueRecoveryActionService(db).resolveActiveForIssue({ companyId: f.companyId, sourceIssueId: f.issueId,
        actionId: f.actionId, status, outcome: "cancelled" });
    } else if (status === "escalated") {
      await db.update(issueRecoveryActions).set({ status }).where(eq(issueRecoveryActions.id, f.actionId));
    }
    const before = await action(f.actionId);
    // The first worker already has its candidate. Only run further passes if still scheduled.
    for (let attempt = 0; attempt < 6; attempt++) {
      await recoverRetainedWorkspace(f.input);
      if (readSystemRecovery((await action(f.actionId)).evidence)?.state !== "awaiting_evidence") break;
      await makeRetryDue(f.actionId);
    }
    const after = await action(f.actionId);
    expect(after.status).toBe(status);
    if (status === "resolved") {
      expect(after).toMatchObject({ ownerType: "system", nextAction: before.nextAction, evidence: before.evidence });
      expect(await nextWorkspaceRecoveryAt(db)).toBeNull();
      expect((await retainedWorkspaceCandidates(db)).map(row => row.action.id)).not.toContain(f.actionId);
    } else {
      expect(readSystemRecovery(after.evidence)).toMatchObject({ state: "exhausted", attempts: 6, failure: { code: "workspace_writer_active" } });
      expect(after.ownerType).toBe("board");
      expect(after.nextAction).toContain("Retry");
    }
  });

  it.each(["running", "exhausted"] as const)("rejects a late %s worker's board handoff after resolution", async state => {
    const f = await seed();
    await adoptSystemRecovery(db, f);
    const adopted = await action(f.actionId);
    const running = reserveSystemRecoveryAttempt({ ...readSystemRecovery(adopted.evidence)!, attempts: 5, retriesUsed: 4 })!;
    const spent = failSystemRecovery(running, new SystemRecoveryFailure("workspace_writer_active", "recheck_evidence"));
    await db.update(issueRecoveryActions).set({ evidence: { ...adopted.evidence, systemRecovery: state === "running" ? running : spent } })
      .where(eq(issueRecoveryActions.id, f.actionId));
    await issueRecoveryActionService(db).resolveActiveForIssue({ companyId: f.companyId, sourceIssueId: f.issueId,
      actionId: f.actionId, status: "resolved", outcome: "restored" });
    const closed = await action(f.actionId);
    const written = state === "running" ? await updateSystemRecovery(db, f, running, spent)
      : await handOffExhaustedSystemRecovery(db, f, spent);
    expect(await action(f.actionId)).toEqual(closed);
    expect(written).toBe(false);
  });

  // A save recorded after the run's result was stored (the durable preservation work, Retry, a person's message)
  // keeps that result byte for byte: its facts live beside it. The recovery still saves the files it retained.
  it("saves the files a save recorded after the run's result was stored retained, and leaves that result as it was", async () => {
    const f = await seed();
    // The run as the failure path stored it, before any save: no retention facts, no hold.
    const seeded = await run(f.runId);
    const { workspaceRestoreFailure: _failure, workspaceRestoreRecovery: _recovery, ...stored } = seeded.resultJson!;
    await db.update(heartbeatRuns).set({ resultJson: stored }).where(eq(heartbeatRuns.id, f.runId));
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    // The stopped sandbox is already kept for this run (the lease release's stop-and-retain marker).
    await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({
      workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA, runId: f.runId } })}::jsonb` })
      .where(eq(environmentLeases.id, f.lease.id));
    const storedText = async () => (await db.select({ text: sql<string>`${heartbeatRuns.resultJson}::text` })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!.text;
    const before = await storedText();

    const saved = await preserveNativeFailedWorkspace(db, await run(f.runId), { keepRunResult: true });

    expect(saved).toBeTruthy();
    expect(await storedText()).toBe(before);
    const kept = await run(f.runId);
    expect(hasRequiredWorkspaceRecovery(kept.resultJson)).toBe(false);
    expect(kept.runnerProfileJson?.[WORKSPACE_RESTORE_RETENTION_KEY]).toEqual({ workspaceRestoreFailure: "restore_failed",
      workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA, leaseIds: [f.lease.id] } });
    const [hold] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, f.companyId),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${f.runId}`));
    expect(hold).toMatchObject({ ownerType: "system", evidence: { workspaceRestoreFailure: "restore_failed",
      workspaceRestoreRecovery: { leaseIds: [f.lease.id] } } });

    await recoverRetainedWorkspace({ ...f.input, actionId: hold!.id });

    expect(readSystemRecovery((await action(hold!.id)).evidence)?.state).toBe("complete");
    expect(await readFile(path.join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
    expect(await readFile(path.join(f.host, "newer.txt"), "utf8")).toBe("newer local work\n");
    // The run's detail shows the save beside its small stored result.
    expect((await heartbeatService(db).getRun(f.runId))?.resultJson).toMatchObject({ workspaceRestoreFailure: "restore_failed",
      workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA } });
    // Historical adoption finds the run through its hold, also when its sandbox lease is a stopped reusable one
    // (no retention policy on the lease), and writes its note beside the facts, never into the result.
    await db.update(environmentLeases).set({ leasePolicy: "reuse_by_environment" }).where(eq(environmentLeases.id, f.lease.id));
    await adoptHistoricalWorkspaceRecoveries(db);
    expect(await storedText()).toBe(before);
    expect((await run(f.runId)).runnerProfileJson?.[WORKSPACE_RESTORE_RETENTION_KEY])
      .toMatchObject({ systemRecoveryAdoption: { policyVersion: 1, actionId: hold!.id } });
  });

  it("preserves a historical source created after the task finished", async () => {
    const f = await seed("legacy", false);
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, f.issueId));
    await adoptHistoricalWorkspaceRecoveries(db);
    const [candidate] = await retainedWorkspaceCandidates(db);
    expect(candidate.action).toMatchObject({ sourceIssueId: f.issueId, status: "resolved", outcome: null });
    await recoverRetainedWorkspace({ ...f.input, actionId: candidate.action.id });
    expect(readSystemRecovery((await action(candidate.action.id)).evidence)?.state).toBe("complete");
  });

  it("runs an explicitly requested export on a cancelled action without handing it to the board", async () => {
    const f = await seed();
    await db.update(issueRecoveryActions).set({ cause: "native_workspace_sync_out_retry_exhausted", status: "cancelled",
      outcome: "cancelled", resolvedAt: new Date() }).where(eq(issueRecoveryActions.id, f.actionId));
    await requestWorkspaceRecovery({ ...f.input, idempotencyKey: randomUUID(), actorId: "board" });
    const before = await action(f.actionId);
    expect((await retainedWorkspaceCandidates(db)).map(row => row.action.id)).toContain(f.actionId);
    await recoverRetainedWorkspace(f.input);
    const after = await action(f.actionId);
    expect(readSystemRecovery(after.evidence)?.state).toBe("complete");
    expect(after).toMatchObject({ status: "cancelled", ownerType: "system", nextAction: before.nextAction });
  });

  it.each(["native_workspace_sync_out_retry_exhausted", "native_continuation_requires_reconciliation"])(
    "saves a historical workspace exactly once when explicitly requested after task closure: %s", async cause => {
    const f = await seed();
    await db.update(issueRecoveryActions).set({ cause })
      .where(eq(issueRecoveryActions.id, f.actionId));
    await adoptHistoricalWorkspaceRecoveries(db);
    const adopted = await action(f.actionId);
    expect(adopted.evidence.historicalWorkspaceSource).toMatchObject({ runId: f.runId });
    const initial = readSystemRecovery(adopted.evidence)!;
    const spent = failSystemRecovery({ ...initial, attempts: 6, retriesUsed: 5 },
      new SystemRecoveryFailure("export_interrupted", "retry_transient"));
    expect(await updateSystemRecovery(db, f, initial, spent)).toBe(true);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, f.issueId));
    await recoveryService(db, { enqueueWakeup: heartbeatService(db).wakeup }).reconcileActiveRecoveryActions({ companyId: f.companyId });
    const closed = await action(f.actionId);
    expect(closed).toMatchObject({ status: "resolved", outcome: "restored", resolutionNote: "source_terminal" });
    const candidates = async () => (await retainedWorkspaceCandidates(db)).map(row => row.action.id);
    expect(await candidates()).not.toContain(f.actionId);
    const request = { ...f.input, idempotencyKey: randomUUID(), actorId: "board" };
    expect(await requestWorkspaceRecovery(request)).toEqual({ actionId: f.actionId, status: "queued" });
    expect(await candidates()).toContain(f.actionId);
    await recoverRetainedWorkspace(f.input);
    expect(await requestWorkspaceRecovery(request)).toEqual({ actionId: f.actionId, status: "recovered" });
    await recoverRetainedWorkspace(f.input);
    expect(await readFile(path.join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
    expect(f.runtime.resumeRunLease).toHaveBeenCalledOnce();
    expect(await action(f.actionId)).toMatchObject({ status: "resolved", outcome: "restored", ownerType: "system",
      evidence: { systemRecovery: { state: "complete", attempts: 1 } } });
  });

  it.each(["blocked", "cancelled"] as const)("checks the %s disposition before handing off a no-replay file repair", async outcome => {
    const f = await seed();
    await adoptSystemRecovery(db, f);
    const before = await action(f.actionId);
    const running = reserveSystemRecoveryAttempt({ ...readSystemRecovery(before.evidence)!, attempts: 5, retriesUsed: 4 })!;
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome, resolvedAt: new Date(),
      evidence: { ...before.evidence, systemRecovery: running,
        automaticRecovery: { policy: "preserve_without_replay_v1", runId: f.runId, replay: "blocked" } } })
      .where(eq(issueRecoveryActions.id, f.actionId));
    await startWriter(f);
    const resolved = await action(f.actionId);
    await recoverRetainedWorkspace(f.input);
    const after = await action(f.actionId);
    if (outcome === "cancelled") {
      expect(after).toEqual(resolved);
      return;
    }
    expect(readSystemRecovery(after.evidence)).toMatchObject({ state: "exhausted", attempts: 6 });
    expect(after).toMatchObject({ status: "resolved", outcome, ownerType: "board" });
    expect(after.nextAction).toContain("Retry");
    expect(readWorkspaceRecovery(after.evidence)?.message).toBe(after.nextAction);
    // A previous release could have left the same spent repair system-owned.
    await db.update(issueRecoveryActions).set({ ownerType: "system", nextAction: before.nextAction })
      .where(eq(issueRecoveryActions.id, f.actionId));
    await recoverRetainedWorkspace(f.input);
    expect(await action(f.actionId)).toMatchObject({ ownerType: "board", nextAction: after.nextAction,
      evidence: { systemRecovery: after.evidence.systemRecovery } });
  });
});
