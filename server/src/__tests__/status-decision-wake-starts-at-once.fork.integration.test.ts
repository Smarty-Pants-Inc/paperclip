// Fork integration test (real PostgreSQL, the real queue, heartbeat, executor, finalizer and the server's own worker for saved
// starts; a scripted provider): what a status decision asks for starts when it is saved, also right after the worker has
// looked at the company. The worker does not read one and the same hint again for 30 seconds.
import { randomUUID } from "node:crypto";
import { asc, eq } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { agents, heartbeatRuns, issues } from "@paperclipai/db";
import { notifyDeferredExecutionEligibility } from "../services/deferred-execution-notifications.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { settingsChangeFixture, support, type Seeded } from "./helpers/settings-change-conversation.fork.js";

/** Far below the 30 seconds between two looks, far above what a start takes here. */
const AT_ONCE_MS = 10_000;

describe.skipIf(!support.supported)("a start that a status decision asks for (fork)", () => {
  const { seed, cleanups } = settingsChangeFixture();

  /** The task with the server's own worker, which has just looked at the company when a turn ends. */
  async function withWorker() {
    const t = await seed({ separateCompany: true, bindAgent: false });
    vi.stubEnv("HEARTBEAT_SCHEDULER_ENABLED", "true");
    const errors: unknown[] = [];
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { errors.push(error); } });
    cleanups.push(async () => { await work.stop(); expect(errors).toEqual([]); });
    await t.heartbeat.registerDeferredReceiptWork(work, () => true).ready;
    t.gate.duringTurn = async () => {
      await t.db.transaction(tx => notifyDeferredExecutionEligibility(tx, { companyId: t.companyId }));
      // Looked: nothing is left to do, or only the next look at the whole company, which is half a minute away.
      await expect.poll(() => (work.nextWakeAt() ?? Infinity) - Date.now(), { timeout: 15_000, interval: 50 }).toBeGreaterThan(AT_ONCE_MS);
    };
    return t;
  }
  const runsOf = (t: Seeded, issueId: string) => t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)).orderBy(asc(heartbeatRuns.createdAt));
  /** The next run of this task after the turn that ended, and how long after that end it began. */
  async function startedAfter(t: Seeded, issueId: string, endedRunId: string) {
    const next = async () => (await runsOf(t, issueId)).find(run => run.id !== endedRunId);
    await expect.poll(async () => !!await next(), { timeout: 60_000, interval: 50 }).toBe(true);
    const [ended] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, endedRunId));
    const run = (await next())!;
    return { next: run, ms: run.createdAt.getTime() - ended!.finishedAt!.getTime() };
  }

  it("the next attempt after a failed turn", async () => {
    const t = await withWorker();
    let turns = 0;
    t.gate.olderDriver = true;
    t.gate.refuses = () => turns++ === 0 ? "500 The server had an error while processing your request." : null;
    const first = await t.run();
    expect(first.row.status).toBe("failed");
    const { next, ms } = await startedAfter(t, t.issueId, first.row.id);
    expect(ms).toBeLessThan(AT_ONCE_MS);
    expect(next.contextSnapshot).toMatchObject({ source: "native_status_decision", wakeReason: "issue_status_changed" });
    await expect.poll(async () => (await runsOf(t, t.issueId)).map(run => run.status), { timeout: 30_000 }).toEqual(["failed", "succeeded"]);
  }, 150_000);

  it("the parent task, when its last child is done", async () => {
    const t = await withWorker();
    const parentId = randomUUID(), lead = randomUUID();
    const [worker] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    await t.db.insert(agents).values({ id: lead, companyId: t.companyId, name: "Lead", role: "engineer", status: "idle",
      adapterType: worker!.adapterType, adapterConfig: worker!.adapterConfig, runtimeConfig: {}, permissions: {} });
    await t.db.insert(issues).values({ id: parentId, companyId: t.companyId, title: "Ship the release", status: "in_progress",
      assigneeAgentId: lead, responsibleUserId: t.owner, createdByUserId: t.owner });
    await t.db.update(issues).set({ parentId }).where(eq(issues.id, t.issueId));
    const child = await t.run();
    expect(child.row.status).toBe("succeeded");
    expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.status).toBe("done");
    const { next, ms } = await startedAfter(t, parentId, child.row.id);
    expect(ms).toBeLessThan(AT_ONCE_MS);
    expect(next).toMatchObject({ agentId: lead, contextSnapshot: { source: "native_status_decision", wakeReason: "issue_children_completed" } });
    await expect.poll(async () => (await runsOf(t, parentId)).map(run => run.status), { timeout: 30_000 }).toEqual(["succeeded"]);
  }, 150_000);
});
