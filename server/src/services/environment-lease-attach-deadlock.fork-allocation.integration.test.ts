// test-budget:allow-standalone-db: fork-only companion to the upstream lease-attach deadlock suite.
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, environments, heartbeatRuns, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { lockLeaseAllocation } from "./environment-lease-handoff.js";
import { environmentService } from "./environments.js";

describe("environment row and allocation lock order", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), environmentId = randomUUID(), agentId = randomUUID();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("lease-allocation-order-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Allocation order", issuePrefix: "ALO" });
    await db.insert(environments).values({ id: environmentId, name: "Sandbox", driver: "sandbox" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
  }, 90_000);
  afterAll(async () => { await db?.$client.end({ timeout: 5 }); await temporary?.cleanup(); });

  it.each([
    ["plain", "cleanup"], ["plain", "bound"], ["replacement", "cleanup"], ["replacement", "bound"], ["reacquisition", "cleanup"],
  ] as const)("takes the environment before allocation for %s against %s", async (kind, peer) => {
    const service = environmentService(db);
    const input = { companyId, environmentId, provider: "fixture", providerLeaseId: randomUUID() };
    const issueId = randomUUID(), heartbeatRunId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Attach" });
    const owner = kind === "replacement" ? randomUUID() : heartbeatRunId;
    await db.insert(heartbeatRuns).values([...new Set([heartbeatRunId, owner])].map(id => ({ id, companyId, agentId, status: "running" })));
    const reusable = { ...input, issueId, heartbeatRunId, metadata: { agentId }, leasePolicy: "reuse_by_environment" as const };
    const previous = kind === "plain" ? null : await service.acquireLease({ ...reusable, heartbeatRunId: owner });
    if (previous) await service.releaseLease(previous.id, "retained");
    const acquire = () => service.acquireLease(!previous ? input : kind === "replacement"
      ? { ...reusable, replacesReusableLeaseId: previous.id } : { ...reusable, reusesReusableLeaseId: previous.id });

    // Dispatch holds only the allocation. Queue the insert first, then a writer that locks the environment.
    // With reversed locks, releasing dispatch leaves the insert waiting for the second writer at the FK
    // check and that writer waiting for the insert on allocation (40P01).
    const waits = (pid: number, writer = pid) => db.execute<{ pid: number; event: string }>(sql`
      select pid, wait_event as event from pg_stat_activity where datname = current_database()
      and (${pid} = any(pg_blocking_pids(pid)) or ${writer} = any(pg_blocking_pids(pid)))`);
    const { first, second, event } = await db.transaction(async tx => {
      await lockLeaseAllocation(tx, input);
      const pid = (await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`))[0]!.pid;
      const first = acquire();
      await expect.poll(async () => (await waits(pid)).length).toBe(1);
      const [writer] = await waits(pid);
      const second = peer === "cleanup" ? service.insertPendingCleanupLease({ ...input, failureReason: "cleanup" })
        : service.acquireLease({ ...input, assertCompanyBinding: true });
      await expect.poll(async () => (await waits(pid, writer!.pid)).length).toBe(2);
      const other = (await waits(pid, writer!.pid)).find(row => row.pid !== writer!.pid);
      return { first, second, event: other?.event };
    });
    const results = await Promise.allSettled([first, second]);
    for (const result of results) if (result.status === "rejected") throw result.reason;
    expect(event).toBe("transactionid"); // Even a same-run update must take the environment row first.
    expect(await first).toMatchObject({ environmentId, status: "active" });
    expect(await second).toMatchObject({ environmentId, status: peer === "cleanup" ? "pending_cleanup" : "active" });
  }, 20_000);
});
