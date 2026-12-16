// test-budget:allow-standalone-db: fork-only caught RED; the upstream company-deletion suite must stay unchanged
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, authUsers, chatEndpoints, companies, createDb, heartbeatRuns, toolApplications, toolConnections, type Db,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { deleteCompany, fenceCompanyAgainstFirstRuns } from "../services/company-deletion.js";
import { heartbeatService } from "../services/heartbeat.js";
import { emergencyStopCompany } from "../services/company-emergency-stop.js";
import { registerPhotonRemovalOwner } from "../services/chat-channels/imessage-photon/company-retirement.js";

// Deleting a company retires its Photon endpoints, which clears their credentials and does not roll back, and only then
// terminates its agents and checks again for run history. A first run admitted between the first check and the last one
// left a company that kept its run and had lost its credentials. The deletion now fences the company first: it checks that
// the company has no run and sets the status `deleting` in one transaction on the company row, and run admission reads that
// status under the same row. The fence stays through a failure and a retry.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("deleting a company: first runs against the deletion", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  const heartbeat = () => heartbeatService(db, { runtimeEnv: {} });
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("company-delete-first-run-fence-");
    db = createDb(database.connectionString);
    await db.insert(authUsers).values({ id: "fence-owner", name: "Owner", email: "fence-owner@example.test", createdAt: new Date(), updatedAt: new Date() });
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /** A company with an agent that can be woken, and a Photon endpoint whose connection holds a credential. */
  async function photonCompany(withRun = false) {
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Fenced company", issuePrefix: `F${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "process", status: "idle" });
    const [app] = await db.insert(toolApplications).values({ companyId, name: "Photon", type: "chat" }).returning();
    const [connection] = await db.insert(toolConnections).values({
      companyId, applicationId: app!.id, uid: randomUUID(), name: "Photon", transport: "chat_sdk", connectionPurpose: "channel",
      credentialSecretRefs: [{ secretId: randomUUID(), configPath: "photon.credential" }],
    }).returning();
    const [endpoint] = await db.insert(chatEndpoints).values({
      companyId, connectionId: connection!.id, provider: "imessage-photon", publicId: randomUUID(), assignedAgentId: agentId,
    }).returning();
    if (withRun) await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded" });
    return { companyId, agentId, connectionId: connection!.id, endpointId: endpoint!.id };
  }

  /** The provider boundary: retiring an endpoint archives it and its connection and clears the credential, for good. */
  function registerOwner(options: { gate?: Promise<void>; entered?: () => void } = {}) {
    const calls: string[] = [];
    const unregister = registerPhotonRemovalOwner(db, {
      async remove(endpointId, after) {
        calls.push(endpointId);
        options.entered?.();
        await options.gate;
        await db.transaction(async tx => {
          const [endpoint] = await tx.update(chatEndpoints).set({ status: "archived" }).where(eq(chatEndpoints.id, endpointId)).returning();
          await tx.update(toolConnections).set({ enabled: false, status: "archived", credentialSecretRefs: [] })
            .where(eq(toolConnections.id, endpoint!.connectionId));
        });
        return after();
      },
    });
    return { calls, unregister };
  }

  const waitForLockWaiter = async () => {
    for (;;) {
      const [waiting] = await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
        where wait_event_type = 'Lock' and datname = current_database()`);
      if (waiting && waiting.n > 0) return;
      await new Promise(resolve => setImmediate(resolve));
    }
  };
  const credentialRefs = async (connectionId: string) =>
    (await db.select({ refs: toolConnections.credentialSecretRefs }).from(toolConnections).where(eq(toolConnections.id, connectionId)))[0]!.refs;
  const runCount = async (companyId: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId))).length;

  it("keeps the credential, the endpoint and the agent when the company has a run, even with a retirement owner registered", async () => {
    const f = await photonCompany(true);
    const owner = registerOwner();
    try {
      await expect(deleteCompany(db, f.companyId)).rejects.toMatchObject({ status: 409, details: { code: "company_run_history_retained" } });
    } finally { owner.unregister(); }
    expect(owner.calls).toEqual([]);
    expect(await credentialRefs(f.connectionId)).toHaveLength(1);
    expect((await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.endpointId)))[0]!.status).not.toBe("archived");
    expect((await db.select().from(companies).where(eq(companies.id, f.companyId)))[0]!.status).toBe("active");
    expect((await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]!.status).toBe("idle");
  });

  // The race, with the real run admission: the wake has read the company as active and is inside its own transaction, at the
  // company row, while the fence holds that row. When the fence commits the wake reads the status and admits no run.
  it("admits no first run for a company whose fence is being set, and the wake waits for the fence rather than racing it", async () => {
    const f = await photonCompany();
    let release!: () => void;
    const hold = new Promise<void>(resolve => { release = resolve; });
    const fence = db.transaction(async tx => {
      expect(await fenceCompanyAgainstFirstRuns(tx as unknown as Db, f.companyId)).toBe(true);
      await hold;
    });
    const hb = heartbeat();
    const wake = hb.wakeup(f.agentId, { source: "on_demand", reason: "manual", triggerDetail: "manual", contextSnapshot: { wakeReason: "manual", responsibleUserId: "fence-owner" } });
    await waitForLockWaiter();
    release();
    await fence;
    // A wake that is refused for any other reason would pass for the wrong reason: it must resolve, with no run.
    const outcome = await wake.finally(() => hb.drainActiveRunExecutions());
    expect(outcome).toBeNull();
    expect(await runCount(f.companyId)).toBe(0);
    expect((await db.select().from(companies).where(eq(companies.id, f.companyId)))[0]!.status).toBe("deleting");
  });

  // The reviewer's sequence: the company has no run when the deletion starts, the Photon retirement is in progress (it clears
  // credentials for good) and a first wake arrives. It is refused, so the company does not end up with a run and no credential.
  it("with the Photon retirement in progress, refuses a first wake; a failed deletion keeps the fence; its retry deletes the company", async () => {
    const f = await photonCompany();
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    let entered!: () => void;
    const retirementStarted = new Promise<void>(resolve => { entered = resolve; });
    const owner = registerOwner({ gate, entered });
    const hb = heartbeat();
    try {
      const first = deleteCompany(db, f.companyId).then(() => null, (error: unknown) => error);
      await retirementStarted;
      const during = await hb.wakeup(f.agentId, { source: "on_demand", reason: "manual", triggerDetail: "manual", contextSnapshot: { wakeReason: "manual", responsibleUserId: "fence-owner" } });
      expect(during).toBeNull();
      expect(await runCount(f.companyId)).toBe(0);
      release();
      // An idle agent cannot finish termination in this setup: the deletion stops after the retirement, which does not roll back.
      const failure = await first;
      expect(failure).toBeInstanceOf(Error);
      expect((failure as { details?: { code?: string } }).details?.code).not.toBe("company_run_history_retained");
      expect(await credentialRefs(f.connectionId)).toEqual([]);
      const [company] = await db.select().from(companies).where(eq(companies.id, f.companyId));
      expect(company?.status).toBe("deleting");
      // The gap between the failure and the retry: still no run.
      expect(await hb.wakeup(f.agentId, { source: "on_demand", reason: "manual", triggerDetail: "manual", contextSnapshot: { wakeReason: "manual", responsibleUserId: "fence-owner" } })).toBeNull();
      expect(await runCount(f.companyId)).toBe(0);
      // Nothing lifts the fence: not Stop, not a status change.
      await db.update(agents).set({ status: "terminated", lifecycleState: "terminated" }).where(eq(agents.id, f.agentId));
      await expect(deleteCompany(db, f.companyId)).resolves.toMatchObject({ id: f.companyId });
      expect(await db.select().from(companies).where(eq(companies.id, f.companyId))).toEqual([]);
    } finally {
      release();
      owner.unregister();
      await hb.drainActiveRunExecutions();
    }
  });

  it("does not let a stop, an archive or a status change lift the fence", async () => {
    const f = await photonCompany();
    expect(await fenceCompanyAgainstFirstRuns(db, f.companyId)).toBe(true);
    const { companyService } = await import("../services/companies.js");
    await expect(companyService(db).update(f.companyId, { status: "active" })).rejects.toMatchObject({ status: 409, details: { code: "company_deleting" } });
    await expect(companyService(db).archive(f.companyId)).rejects.toMatchObject({ status: 409, details: { code: "company_deleting" } });
    await expect(emergencyStopCompany(db, f.companyId, { reason: "stop", actor: { actorType: "user", actorId: "fence-owner" } }))
      .rejects.toMatchObject({ status: 409, details: { code: "company_deleting" } });
    expect((await db.select({ status: companies.status }).from(companies).where(and(eq(companies.id, f.companyId))))[0]!.status).toBe("deleting");
  });
});
