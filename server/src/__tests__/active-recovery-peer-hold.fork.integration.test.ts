// test-budget:allow-standalone-db: fork-only caught RED for the active-execution-recovery lane's peer-hold read with cross-process work on; the owning live-recovery suite is an upstream file that fork cases may not extend
// Fork: with cross-process work on, the active-execution-recovery lane reads when another live controller's hold on a
// running run ends (recovery-run-ownership.ts activeRunHeldByLivePeerUntil). That read names native_run_finalizations,
// but the lane selects only heartbeat_runs, so PostgreSQL refused every pass ("missing FROM-clause entry for table
// native_run_finalizations", 42P01) and no running run was ever checked by that lane. Real PostgreSQL and the real
// lane registration; the delivery coordinator is a recording stand-in, as the upstream live-recovery suite uses.
import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, controllerInstances, createDb, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import type { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES, type DeliveryQueue } from "../services/delivery-work-notifications.js";
import { registerLiveRecoveryWork } from "../services/heartbeat/live-recovery-work.js";

describe("the active-execution-recovery lane with cross-process work (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("active-recovery-peer-hold-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Two controllers", issuePrefix: "TWO" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", status: "running", adapterType: "paperclip_runner" });
  }, 180_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });
  afterEach(() => { vi.unstubAllEnvs(); });

  /** One pass of the active lane, as the delivery coordinator runs it; returns the runs handed to the active check. */
  async function activePass() {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const tasks = new Map<DeliveryQueue, { run: (signal: AbortSignal) => Promise<void> }>();
    const coordinator = {
      register(queue: DeliveryQueue, task: { run: (signal: AbortSignal) => Promise<void> }) {
        tasks.set(queue, task);
        return { invalidate() {}, async stop() {}, wake() {} };
      },
    } as unknown as ReturnType<typeof createDeliveryWorkCoordinator>;
    const checked: string[] = [];
    const handle = registerLiveRecoveryWork(db, coordinator, {
      native: async () => null, question: async () => null, settled: async () => null, orphanLease: async () => null,
      shutdown: async () => null, agent: async () => null, enabled: async () => true,
      active: async scope => { if (scope.runId) checked.push(scope.runId); return null; },
    }, () => true);
    try {
      await tasks.get(DELIVERY_QUEUES.activeExecutionRecovery)!.run(new AbortController().signal);
    } finally { await handle.stop(); }
    return checked;
  }

  async function runningNativeRun(hold?: "peer-lease" | "peer-preparing") {
    const runId = randomUUID(), issueId = randomUUID(), peerBoot = `peer-${randomUUID()}`;
    await db.insert(issues).values({ id: issueId, companyId, title: "Review", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, contextSnapshot: { issueId }, startedAt: new Date(),
      ...(hold === "peer-preparing" ? { controllerProcess: { bootId: peerBoot } } : {}) });
    const future = new Date(Date.now() + 10 * 60_000);
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed",
      ...(hold === "peer-lease" ? { controllerBootId: peerBoot, leaseOwner: `lease-${randomUUID()}`, leaseExpiresAt: future } : {}) });
    // A live peer controller preparing the run: its own lease is current, and the run's claim grace has not passed.
    if (hold === "peer-preparing") await db.insert(controllerInstances).values({ bootId: peerBoot, processSpace: "peer-host", pid: 4242,
      leaseExpiresAt: future });
    return runId;
  }

  it("checks a running native run that no live peer holds", async () => {
    const runId = await runningNativeRun();
    expect(await activePass()).toContain(runId);
  }, 60_000);

  it.each(["peer-lease", "peer-preparing"] as const)("leaves a running native run to the live peer that holds it (%s)", async hold => {
    const runId = await runningNativeRun(hold);
    expect(await activePass()).not.toContain(runId);
  }, 60_000);
});
