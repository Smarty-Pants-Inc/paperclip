import { eq } from "drizzle-orm";
import { afterEach, describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, createDb, databaseStatementCount, heartbeatRuns, issueRecoveryActions } from "@paperclipai/db";
import { action, connectionString, db, run, seed, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";
import { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { createSystemRecovery } from "./system-recovery-state.js";
import { nextWorkspaceRecoveryAt } from "./system-recovery.js";
import { reconcileRetainedWorkspaces, retainedWorkspacePages, type PassiveSweep } from "./workspace-recovery.js";
import { registerWorkspaceRecoveryWork } from "./workspace-recovery-work.js";

const id = (n: number) => `00000000-0000-4000-8000-${String(n).padStart(12, "0")}`;

async function source(n: number, state: "complete" | "scheduled" | "exhausted", nextAttemptAt: number | null = null) {
  const f = await seed("native", false, "keep_running");
  const { companyId, issueId, runId } = f;
  // Keep the previous writer live so an attempted save waits for proof,
  // rather than opening a sandbox in this discovery test.
  if (state === "scheduled") await db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: new Date(Date.now() + 600_000) })
    .where(eq(heartbeatRuns.id, runId));
  await db.update(issueRecoveryActions).set({ id: id(n), evidence: {
    ...(await action(f.actionId)).evidence,
    systemRecovery: { ...createSystemRecovery(runId), state, nextAttemptAt,
      failure: state === "exhausted" ? { code: "agent_stop_unconfirmed", retryClass: "recheck_evidence", evidenceFingerprint: "fixture" } : null },
    workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, attempt: 1, requestIds: [],
      status: state === "complete" ? "recovered" : "queued", stage: "saving_receipts" },
  } }).where(eq(issueRecoveryActions.id, f.actionId));
  if (state === "complete") await db.insert(agentWakeupRequests).values({
    companyId, agentId: (await run(runId)).agentId, source: "on_demand", requestedByActorType: "user",
    status: "deferred_issue_execution", payload: { issueId },
  });
  return f;
}

describe("retained workspace discovery", () => {
  useWorkspaceRecoveryFixture(new Map());
  afterEach(() => { vi.useRealTimers(); });

  it("reads independent bounded pages in one statement, wrapping at the deadline but not filling a short tail", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const due = Date.now() + 60_000;
    for (let n = 1; n <= 6; n++) await source(n, "complete");
    const held = await source(7, "scheduled");
    await source(8, "scheduled", due);
    await source(9, "exhausted");
    const read = () => retainedWorkspacePages(db, [held.runId],
      { lane: 0, unfinishedOnly: true, cursor: id(10), wrap: true },
      { lane: 1, obligationsOnly: true, cursor: id(5), wrap: true },
      { lane: 2, dueOnly: true, cursor: id(9), wrap: true });
    vi.setSystemTime(due - 1);
    expect((await read()).filter(r => r.lane === 0)).toEqual([]);
    vi.setSystemTime(due);
    const before = databaseStatementCount();
    const rows = await read();
    expect(databaseStatementCount() - before).toBe(1);
    const lane = (n: number) => rows.filter(r => r.lane === n).map(r => r.action.id);
    expect(lane(0)).toEqual([id(8)]);
    expect(lane(1)).toEqual([id(6), id(8), id(9)]);
    expect(lane(2)).toEqual([id(9)]);
    // A whole page of earlier input can't fill either dedicated lane's slot.
    const sweep: PassiveSweep = {};
    const work = await reconcileRetainedWorkspaces(db, held.environmentRuntime, async () => {}, true, undefined, sweep);
    await Promise.all(work ?? []);
    expect(work).toHaveLength(2);
    expect((await action(id(7))).evidence.systemRecovery).toMatchObject({ attempts: 1, state: "awaiting_evidence" });
    expect(sweep.dueCursor).toBe(id(9));
    expect(sweep.cursor).toBeUndefined();
    const seen: string[] = [];
    await Promise.all(await reconcileRetainedWorkspaces(db, held.environmentRuntime, async r => { seen.push(r.id); }, true, undefined, sweep) ?? []);
    expect(sweep.cursor).toBeDefined();
    expect(seen).toContain((await action(id(1))).evidence.runId);
  });

  it("keeps the future deadline after both passive slots finish, and rediscovers input on a fresh connection", async () => {
    const a = await source(1, "complete"), b = await source(2, "complete");
    const due = Date.now() + 60_000;
    await source(3, "scheduled", due);
    for (const connection of [db, createDb(connectionString)]) {
      const errors: unknown[] = [], seen: string[] = [];
      const c = createDeliveryWorkCoordinator({ owner: connection, canRun: () => true, onError: e => errors.push(e) });
      const worker = registerWorkspaceRecoveryWork(connection, c, a.environmentRuntime, async r => { seen.push(r.id); });
      try {
        await worker.ready;
        await vi.waitFor(() => expect(seen.sort()).toEqual([a.runId, b.runId].sort()));
        expect(errors).toEqual([]);
        expect(await nextWorkspaceRecoveryAt(connection)).toBe(due);
        expect(c.nextWakeAt()).toBe(due);
      } finally {
        await c.stop();
        await worker.stop();
        if (connection !== db) await connection.$client.end();
      }
    }
  });
});
