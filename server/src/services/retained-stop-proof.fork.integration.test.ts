import { and, eq, sql } from "drizzle-orm";
import { recordRetainedSourceFallbackDeferral } from "./workspace-recovery-fallback.js";
import { retainedSourceFallbackDueCondition } from "./workspace-recovery-fallback-discovery.js";
import { describe, expect, it } from "vitest";
import { environmentLeases, heartbeatRuns, issueRecoveryActions } from "@paperclipai/db";
import { action, db, makeRetryDue, run, seed, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";
import { attentionService } from "./attention.js";
import { recordRequiredWorkspaceRestoreFailure } from "./legacy-execution-recovery.js";
import { adoptSystemRecovery, nextWorkspaceRecoveryAt } from "./system-recovery.js";
import { readSystemRecovery, STOP_PROOF_MAX_REARMS, STOP_PROOF_RECOVERY_SCHEMA } from "./system-recovery-state.js";
import { recoverRetainedWorkspace, retainedWorkspaceCandidates } from "./workspace-recovery.js";
import { rearmExhaustedStopProof } from "./workspace-recovery-stop-proof.js";

describe("retained files waiting for the previous run to stop", () => {
  useWorkspaceRecoveryFixture(new Map());

  async function adopt(status: "resolved" | "active", mode: "native" | "legacy") {
    const f = await seed(mode, mode === "native");
    if (status === "resolved") {
      await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
      await recordRequiredWorkspaceRestoreFailure(db, await run(f.runId), { workspaceRestoreFailure: "restore_failed" }, f.lease);
      const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
      expect(hold).toMatchObject({ status, outcome: "blocked",
        cause: mode === "native" ? "native_continuation_requires_reconciliation" : "legacy_execution_requires_reconciliation",
        evidence: { automaticRecovery: { policy: "preserve_without_replay_v1", replay: "blocked", runId: f.runId } },
      });
      f.actionId = f.input.actionId = hold.id;
    }
    await adoptSystemRecovery(db, f);
    expect((await action(f.actionId)).ownerType).toBe("system");
    return f;
  }

  async function exhaust(status: "resolved" | "active", mode: "native" | "legacy", reason: "stop" | "spent" | "writer" = "stop") {
    const f = await adopt(status, mode);
    const source = await run(f.runId);
    if (reason === "spent") {
      const adopted = await action(f.actionId);
      await db.update(issueRecoveryActions).set({ evidence: { ...adopted.evidence,
        stopProofRecovery: { schema: STOP_PROOF_RECOVERY_SCHEMA, rearms: STOP_PROOF_MAX_REARMS, nextRearmAt: null },
      } }).where(eq(issueRecoveryActions.id, f.actionId));
    }
    if (reason === "writer") {
      await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: source.agentId, status: "running", nativeIssueId: f.issueId });
    } else {
      await db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: new Date(Date.now() + 3_600_000) })
        .where(eq(heartbeatRuns.id, source.id));
    }
    for (let attempts = 1; attempts <= 6; attempts++) {
      if (attempts > 1) await makeRetryDue(f.actionId);
      await recoverRetainedWorkspace(f.input);
      const state = readSystemRecovery((await action(f.actionId)).evidence);
      expect(state).toMatchObject({ attempts, state: attempts === 6 ? "exhausted" : "awaiting_evidence",
        failure: { code: reason === "writer" ? "workspace_writer_active" : "agent_stop_unconfirmed", retryClass: "recheck_evidence" } });
    }
    const hold = await action(f.actionId);
    const cards = async () => (await attentionService(db).list(f.companyId, { userId: "board", view: "company" })).items
      .filter(item => item.sourceKind === "recovery_action" && item.subject.id === f.actionId);
    const release = () => db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: null }).where(eq(heartbeatRuns.id, source.id));
    return { f, hold, state: readSystemRecovery(hold.evidence)!, cards, release };
  }

  it.each([["resolved", "native"], ["resolved", "legacy"], ["active", "native"]] as const)(
    "keeps the %s %s hold with the system and schedules one new generation after stop proof", async (status, mode) => {
    const { f, hold, state, cards, release } = await exhaust(status, mode);
    expect(hold.nextAction).toContain("tries again automatically");
    expect.soft(hold.ownerType).toBe("system");
    expect.soft(await cards()).toHaveLength(0);
    // A second pass while the lease is still live must neither re-arm nor hand off.
    await recoverRetainedWorkspace(f.input);
    expect.soft((await action(f.actionId)).ownerType).toBe("system");
    expect(readSystemRecovery((await action(f.actionId)).evidence)).toEqual(state);
    await release();
    expect.soft(await nextWorkspaceRecoveryAt(db)).toBe(0);
    const due = await retainedWorkspaceCandidates(db, undefined, false, true, [], true);
    expect.soft(due.map(row => row.action.id)).toContain(f.actionId);
    expect(await rearmExhaustedStopProof(db, f, state)).toBe(true);
    expect(await rearmExhaustedStopProof(db, f, state)).toBe(false);
    const scheduled = await action(f.actionId);
    expect(scheduled).toMatchObject({ status, outcome: hold.outcome, ownerType: "system", evidence: {
      stopProofRecovery: { rearms: 1, previousGenerationId: state.generationId },
      systemRecovery: { state: "scheduled", attempts: 0, sourceRunId: f.runId },
    } });
    expect(readSystemRecovery(scheduled.evidence)?.generationId).not.toBe(state.generationId);
    expect(await cards()).toHaveLength(0);
  });

  it("discovers the stopped attachment's files again if its interruption ends without settling them", async () => {
    const { f, release } = await exhaust("resolved", "native", "spent");
    await release();
    await db.update(heartbeatRuns).set({ errorCode: "native_session_interrupted",
      runnerProfileJson: sql`jsonb_set(coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb), '{remoteWorkspace}', '{"state":"prepared"}'::jsonb)`
    }).where(eq(heartbeatRuns.id, f.runId));
    const [sibling] = await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId,
      kind: "active_run_watchdog", status: "active", ownerType: "system", cause: "native_session_interrupted",
      fingerprint: f.runId, nextAction: "Continue the task", evidence: { runId: f.runId } }).returning();
    const due = async () => (await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
      .where(and(eq(issueRecoveryActions.id, f.actionId), retainedSourceFallbackDueCondition(Date.now())))).length;
    expect(await due()).toBe(1);
    await recordRetainedSourceFallbackDeferral(db, f, "interruption_owns_retired_attach");
    expect(await due()).toBe(0);
    await db.update(issueRecoveryActions).set({ status: "escalated" }).where(eq(issueRecoveryActions.id, sibling.id));
    expect(await due()).toBe(0);
    await db.update(issueRecoveryActions).set({ status: "cancelled" }).where(eq(issueRecoveryActions.id, sibling.id));
    expect(await due()).toBe(1);
    await recordRetainedSourceFallbackDeferral(db, f, "execution_not_stopped");
    expect(await due()).toBe(0);
  });

  it("picks up a previous release's board-owned save only once its backoff expires", async () => {
    const { f, hold, state, release } = await exhaust("resolved", "native");
    await release();
    const nextRearmAt = Date.now() + 60_000;
    await db.update(issueRecoveryActions).set({ ownerType: "board", evidence: { ...hold.evidence,
      stopProofRecovery: { schema: STOP_PROOF_RECOVERY_SCHEMA, rearms: 1, nextRearmAt },
    } }).where(eq(issueRecoveryActions.id, f.actionId));
    expect(await rearmExhaustedStopProof(db, f, state)).toBe(false);
    expect.soft(await nextWorkspaceRecoveryAt(db)).toBe(nextRearmAt);
    expect(await rearmExhaustedStopProof(db, f, state, nextRearmAt)).toBe(true);
    expect(await action(f.actionId)).toMatchObject({ ownerType: "system", evidence: {
      stopProofRecovery: { rearms: 2 }, systemRecovery: { state: "scheduled" },
    } });
  });

  it("rechecks the file obligation when a sibling settled it after discovery", async () => {
    const { f, hold, state, release } = await exhaust("resolved", "native");
    await release();
    await db.update(issueRecoveryActions).set({ evidence: { ...hold.evidence, siblingWorkspaceRecovery: { runId: f.runId } } })
      .where(eq(issueRecoveryActions.id, f.actionId));
    expect(await nextWorkspaceRecoveryAt(db)).toBeNull();
    expect(await rearmExhaustedStopProof(db, f, state)).toBe(false);
  });

  it("does not re-arm a resolved legacy save with ambiguous allocation ownership", async () => {
    const f = await adopt("resolved", "legacy");
    await db.insert(environmentLeases).values({ companyId: f.companyId, environmentId: f.lease.environmentId,
      provider: f.lease.provider, providerLeaseId: f.providerLeaseId, leasePolicy: "retain_on_failure", status: "active" });
    await recoverRetainedWorkspace(f.input);
    const held = await action(f.actionId);
    const state = readSystemRecovery(held.evidence)!;
    expect(state).toMatchObject({ state: "exhausted", failure: { code: "allocation_ownership_ambiguous", retryClass: "service_required" } });
    expect(await rearmExhaustedStopProof(db, f, state)).toBe(false);
    expect(await nextWorkspaceRecoveryAt(db)).toBeNull();
    expect(held.ownerType).toBe("board");
    expect(held.nextAction).not.toContain("tries again automatically");
  });

  it.each(["spent", "writer"] as const)("asks the board to retry when no automatic stop check remains: %s", async reason => {
    const { f, hold, state, cards, release } = await exhaust("active", "native", reason);
    await release();
    expect(await rearmExhaustedStopProof(db, f, state)).toBe(false);
    expect(hold.ownerType).toBe("board");
    expect(hold.nextAction).toContain("Press Retry");
    expect(await cards()).toMatchObject([{ subject: { title: hold.nextAction } }]);
  });
});
