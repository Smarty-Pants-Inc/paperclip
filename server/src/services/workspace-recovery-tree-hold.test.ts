import { randomUUID } from "node:crypto";
import { access, readFile } from "node:fs/promises";
import path from "node:path";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, heartbeatRuns, issueRecoveryActions } from "@paperclipai/db";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { readSystemRecovery, failSystemRecovery, SystemRecoveryFailure } from "./system-recovery-state.js";
import { adoptSystemRecovery } from "./system-recovery.js";
import { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { registerWorkspaceRecoveryWork } from "./workspace-recovery-work.js";
import { heartbeatService } from "./heartbeat.js";
import { issueTreeControlService } from "./issue-tree-control.js";
import { issueRoutes } from "../routes/issues.js";
import { errorHandler } from "../middleware/index.js";
import { useWorkspaceRecoveryFixture, action, db, seed } from "./__tests__/workspace-recovery-fixture.js";

// The sandbox provider boundary of the shared recovery fixture: each suite
// declares it, because vi.mock applies only to the file that declares it.
const targets = vi.hoisted(() => new Map<string, AdapterSandboxExecutionTarget>());
vi.mock("./environment-execution-target.js", async importOriginal => {
  const actual = await importOriginal<typeof import("./environment-execution-target.js")>();
  return { ...actual, resolveEnvironmentExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
    (input.leaseId ? targets.get(input.leaseId) : undefined) ?? actual.resolveEnvironmentExecutionTarget(input) };
});

describe("saved-work recovery under a Pause-subtree hold", () => {
  useWorkspaceRecoveryFixture(targets);

  it("saves nothing on the held sandbox after Retry, then saves once and runs the Retry once after release", async () => {
    const f = await seed();
    // A saved-work recovery whose bounded budget is spent: the passive worker
    // leaves it alone until a person's Retry renews it.
    await adoptSystemRecovery(db, f);
    const before = await action(f.actionId);
    await db.update(issueRecoveryActions).set({ cause: "native_workspace_sync_out_retry_exhausted",
      evidence: { ...before.evidence, systemRecovery: failSystemRecovery(readSystemRecovery(before.evidence)!,
        new SystemRecoveryFailure("source_binding_invalid", "service_required")) } })
      .where(eq(issueRecoveryActions.id, f.actionId));
    const tree = issueTreeControlService(db);
    const actor = { actorType: "user" as const, actorId: "board", userId: "board" };
    const hold = await tree.createHold(f.companyId, f.issueId, { mode: "pause", reason: "Hold saved work", actor });
    const heartbeat = heartbeatService(db);
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: "board" }; next(); });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    const retry = await request(app).post(`/api/issues/${f.issueId}/retry`)
      .send({ idempotencyKey: randomUUID(), observedRunId: f.runId }).expect(202);
    const requestId: string = retry.body.requestId;
    expect(readSystemRecovery((await action(f.actionId)).evidence)?.state).toBe("scheduled");
    const errors = vi.fn();
    const workers = () => {
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, canReconcile: () => true, onError: errors });
      const worker = registerWorkspaceRecoveryWork(db, coordinator, f.environmentRuntime, heartbeat.resumeRemoteStopComments);
      return { coordinator, worker, async stop() { await coordinator.stop(); await worker.stop(); } };
    };
    // One whole pass of the recovery worker while the hold is active. Its
    // first pass starts at registration; stopping it waits for every save
    // that pass started.
    const held = workers();
    try { await held.worker.ready; } finally { await held.stop(); }
    expect(f.runtime.resumeRunLease).not.toHaveBeenCalled();
    await expect(access(path.join(f.host, "saved.txt"))).rejects.toThrow();
    expect(readSystemRecovery((await action(f.actionId)).evidence)?.state).toBe("scheduled");
    expect(await db.select().from(heartbeatRuns).where(sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${requestId}`)).toHaveLength(0);

    // A worker that starts while the task is still held reaches the sandbox
    // on its own schedule once the hold is released.
    const running = workers();
    try {
      await running.worker.ready;
      await heartbeat.registerDeferredReceiptWork(running.coordinator, () => true).ready;
      expect(f.runtime.resumeRunLease).not.toHaveBeenCalled();
      await tree.releaseHold(f.companyId, f.issueId, hold.hold.id, { actor, reason: "Resume saved work", metadata: { wakeAgents: false } });
      await expect.poll(async () => readSystemRecovery((await action(f.actionId)).evidence)?.state,
        { timeout: 45_000, interval: 100 }).toBe("complete");
      expect(f.runtime.resumeRunLease.mock.calls.filter(([input]) => input.lease.id === f.lease.id)).toHaveLength(1);
      expect(await readFile(path.join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
      await expect.poll(async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, requestId)))[0]?.runId,
        { timeout: 45_000, interval: 100 }).toBeTruthy();
      const runs = await db.select().from(heartbeatRuns).where(sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${requestId}`);
      expect(runs).toHaveLength(1);
      expect(runs[0].contextSnapshot).toMatchObject({ previousRunId: f.runId });
      expect(errors).not.toHaveBeenCalled();
    } finally { await running.stop(); }
  }, 120_000);
});
