// test-budget:allow-standalone-db: fork-only caught RED; the upstream company-deletion suite must stay unchanged
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, chatEndpoints, companies, companySecrets, createDb, heartbeatRunEvents, heartbeatRuns, issues, toolApplications, toolConnections, type Db,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { claimCompanyForDeletion, deleteCompany } from "../services/company-deletion.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createPostgresIssueWakeAdmission } from "../modules/wake-queue/adapters/postgres.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../services/agent-lifecycle.js";
import { companyService } from "../services/companies.js";
import { secretService } from "../services/secrets.js";
import { conflict } from "../errors.js";
import { registerPhotonRemovalOwner } from "../services/chat-channels/imessage-photon/company-retirement.js";

// Deleting a company retires its Photon endpoints, which clears their credentials and does not roll back, then terminates its
// agents, and only then runs one atomic transaction. The deletion claims the company first: in one transaction on the company
// row it checks that the company has no run and no run event and archives it, the state upstream already has, which admits no
// run; run admission re-reads the status under the same row. A failed deletion leaves the company archived, and a person can
// Unarchive it or delete again.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("deleting a company: first runs and failures", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let terminationCompletes = true;
  const heartbeat = () => heartbeatService(db, { runtimeEnv: {} });
  const wake = (hb: ReturnType<typeof heartbeat>, agentId: string) =>
    hb.wakeup(agentId, { source: "on_demand", reason: "manual", triggerDetail: "manual", contextSnapshot: { wakeReason: "manual", responsibleUserId: "fence-owner" } });
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("company-delete-first-run-fence-");
    db = createDb(database.connectionString);
    await db.insert(authUsers).values({ id: "fence-owner", name: "Owner", email: "fence-owner@example.test", createdAt: new Date(), updatedAt: new Date() });
    // The real lifecycle path: termination completes unless the case says the host cannot finish it.
    configureAgentLifecycle(db, {
      requiredPluginIds: async () => [], runPlugin: async () => "complete",
      runHost: async () => (terminationCompletes ? "complete" : "pending"),
    });
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /** A company with an agent that can be woken, and a Photon endpoint whose connection holds a REAL secret as its credential. */
  async function photonCompany(options: { withRun?: boolean; status?: string } = {}) {
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Fenced company", issuePrefix: `F${companyId.slice(0, 7)}`, status: options.status ?? "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "process", status: "idle" });
    const secret = await secretService(db).create(companyId, { name: "Photon credential", provider: "local_encrypted", value: "photon-token" });
    const [app] = await db.insert(toolApplications).values({ companyId, name: "Photon", type: "chat" }).returning();
    const [connection] = await db.insert(toolConnections).values({
      companyId, applicationId: app!.id, uid: randomUUID(), name: "Photon", transport: "chat_sdk", connectionPurpose: "channel",
      credentialSecretRefs: [{ secretId: secret.id, configPath: "photon.credential" }],
    }).returning();
    const [endpoint] = await db.insert(chatEndpoints).values({
      companyId, connectionId: connection!.id, provider: "imessage-photon", publicId: randomUUID(), assignedAgentId: agentId,
    }).returning();
    if (options.withRun) await db.insert(heartbeatRuns).values({ companyId, agentId, status: "succeeded" });
    return { companyId, agentId, secretId: secret.id, connectionId: connection!.id, endpointId: endpoint!.id };
  }

  /**
   * The provider boundary: retiring an endpoint archives it and its connection and removes its secret, for good. `busy` is a
   * credential lease that does not free in time: the owner answers 409 before it has changed anything.
   */
  function registerOwner(options: { gate?: Promise<void>; entered?: () => void; busy?: boolean } = {}) {
    const calls: string[] = [];
    const unregister = registerPhotonRemovalOwner(db, {
      async remove(endpointId, after) {
        calls.push(endpointId);
        options.entered?.();
        await options.gate;
        if (options.busy) throw conflict("The credential is in use. Try again.", { code: "credential_lease_busy" });
        const [endpoint] = await db.update(chatEndpoints).set({ status: "archived" }).where(eq(chatEndpoints.id, endpointId)).returning();
        const [before] = await db.select({ refs: toolConnections.credentialSecretRefs }).from(toolConnections)
          .where(eq(toolConnections.id, endpoint!.connectionId));
        await db.update(toolConnections).set({ enabled: false, status: "archived", credentialSecretRefs: [] })
          .where(eq(toolConnections.id, endpoint!.connectionId));
        for (const ref of before!.refs) await secretService(db).remove(ref.secretId);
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
  const statusOf = async (companyId: string) => (await db.select({ status: companies.status }).from(companies).where(eq(companies.id, companyId)))[0]?.status;
  const secretExists = async (secretId: string) => (await db.select().from(companySecrets).where(eq(companySecrets.id, secretId))).length === 1;
  const runCount = async (companyId: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId))).length;

  it("keeps the secret, the endpoint and the agent when the company has a run, even with a retirement owner registered", async () => {
    const f = await photonCompany({ withRun: true });
    const owner = registerOwner();
    try {
      await expect(deleteCompany(db, f.companyId)).rejects.toMatchObject({ status: 409, details: { code: "company_run_history_retained" } });
    } finally { owner.unregister(); }
    expect(owner.calls).toEqual([]);
    expect(await secretExists(f.secretId)).toBe(true);
    expect((await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.endpointId)))[0]!.status).not.toBe("archived");
    expect(await statusOf(f.companyId)).toBe("active");
    expect((await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]!.status).toBe("idle");
  });

  // A run event can name a run of another company; the final transaction would refuse it, after the Photon retirement.
  it("refuses at the claim, before the retirement, a company whose run event names a run of another company", async () => {
    const f = await photonCompany();
    const other = await photonCompany({ withRun: true });
    const [otherRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, other.companyId));
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: otherRun!.id, seq: 1, eventType: "lifecycle" });
    const owner = registerOwner();
    try {
      await expect(deleteCompany(db, f.companyId)).rejects.toMatchObject({ status: 409, details: { code: "company_run_history_retained" } });
    } finally { owner.unregister(); }
    expect(owner.calls).toEqual([]);
    expect(await secretExists(f.secretId)).toBe(true);
    expect(await statusOf(f.companyId)).toBe("active");
  });

  // The race, with the real run admission: the wake has read the company as active and is inside its own transaction, at the
  // company row, while the claim holds that row. When the claim commits the wake reads the status and admits no run.
  it("admits no first run for a company whose claim is being made, and the wake waits for the claim rather than racing it", async () => {
    const f = await photonCompany();
    let release!: () => void;
    const hold = new Promise<void>(resolve => { release = resolve; });
    const claim = db.transaction(async tx => {
      expect(await claimCompanyForDeletion(tx, f.companyId)).toBe(true);
      await hold;
    });
    const hb = heartbeat();
    const pending = wake(hb, f.agentId);
    await waitForLockWaiter();
    release();
    await claim;
    // A wake that is refused for any other reason would pass for the wrong reason: it must resolve, with no run.
    const outcome = await pending.finally(() => hb.drainActiveRunExecutions());
    expect(outcome).toBeNull();
    expect(await runCount(f.companyId)).toBe(0);
    expect(await statusOf(f.companyId)).toBe("archived");
  });

  // The archive cancels an existing deferred receipt. A fresh issue wake
  // must not lock that receipt and then wait for the archive's company row.
  it("serializes a promoted deferred wake behind the company claim without deadlocking", async () => {
    const { companyId, agentId } = await photonCompany();
    const issueId = randomUUID(), wakeId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Deferred work", assigneeAgentId: agentId });
    await db.insert(agentWakeupRequests).values({ id:wakeId, companyId, agentId, source:"automation", status:"deferred_issue_execution", payload:{issueId} });
    const promote = (wakeId: string) => createPostgresIssueWakeAdmission(db)({ companyId, issueId }, async (_, { fresh }) => {
      const wake = await fresh.saveReceipt({ kind:"promote", wakeId, agentId, payload:{issueId} });
      if (!wake) return { kind:"skipped", reason:"receipt_not_promoted" };
      const run = await fresh.insertQueuedRun({ agentId, scopeKind:"issue", issueId, invocationSource:"automation",
        triggerDetail:null, responsibleUserId:"fence-owner", wakeupRequestId:wake.id, retryOfRunId:null,
        contextSnapshot:{issueId}, sessionIdBefore:null, continuationAttempt:0 });
      return { kind:"queued",run };
    });
    let wake!: ReturnType<typeof promote>;
    const claim = db.transaction(async tx => {
      await tx.select({id:companies.id}).from(companies).where(eq(companies.id,companyId)).for("update");
      wake = promote(wakeId);
      void wake.catch(() => undefined); // joined below, including the deadlock victim
      await waitForLockWaiter();
      return claimCompanyForDeletion(tx,companyId);
    });
    try { expect(await claim).toBe(true); }
    finally { if (wake) await wake; }
    expect(await wake).toMatchObject({kind:"skipped", reason:"company.inactive"});
    expect(await runCount(companyId)).toBe(0);
    const [saved] = await db.select({status:agentWakeupRequests.status}).from(agentWakeupRequests).where(eq(agentWakeupRequests.id,wakeId));
    expect(saved?.status).toBe("cancelled");

    // No blanket refusal: a new deferred receipt can still be promoted
    // under the same locks after the owner reactivates this company.
    await companyService(db).update(companyId, { status: "active" });
    const next = randomUUID();
    await db.insert(agentWakeupRequests).values({ id:next, companyId, agentId, source:"automation", status:"deferred_issue_execution", payload:{issueId} });
    expect(await promote(next)).toMatchObject({ kind:"queued", run:{wakeupRequestId:next} });
    expect(await runCount(companyId)).toBe(1);
  });

  // A credential lease that does not free: the first endpoint answers 409 before anything was retired. The company is archived,
  // which upstream has a way out of: Unarchive, and the work is admitted again.
  it("a delete that fails before anything irreversible leaves the company archived, and Unarchive makes it work again", async () => {
    const f = await photonCompany();
    const owner = registerOwner({ busy: true });
    const hb = heartbeat();
    try {
      await expect(deleteCompany(db, f.companyId)).rejects.toMatchObject({ status: 409, details: { code: "credential_lease_busy" } });
      expect(await statusOf(f.companyId)).toBe("archived");
      expect(await secretExists(f.secretId)).toBe(true);
      expect(await wake(hb, f.agentId)).toBeNull();
      await expect(companyService(db).update(f.companyId, { status: "active" })).resolves.toMatchObject({ status: "active" });
      expect(await wake(hb, f.agentId)).not.toBeNull();
    } finally {
      owner.unregister();
      await hb.drainActiveRunExecutions();
    }
  });

  // A paused company is archived by the claim: the pause reason is not kept.
  it("archives a paused company on the claim", async () => {
    const f = await photonCompany({ status: "paused" });
    expect(await claimCompanyForDeletion(db, f.companyId)).toBe(true);
    expect(await statusOf(f.companyId)).toBe("archived");
  });

  // The reviewer's sequence: the company has no run when the deletion starts, the retirement is in progress (it removes the
  // secret for good) and a first wake arrives. It is refused, and when the termination then cannot finish the company stays
  // archived: the retry finishes it.
  it("with the retirement in progress refuses a wake; a failure after it leaves the company archived until the retry", async () => {
    const f = await photonCompany();
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    let entered!: () => void;
    const retirementStarted = new Promise<void>(resolve => { entered = resolve; });
    const owner = registerOwner({ gate, entered });
    const hb = heartbeat();
    terminationCompletes = false;
    try {
      const first = deleteCompany(db, f.companyId).then(() => null, (error: unknown) => error);
      await retirementStarted;
      expect(await wake(hb, f.agentId)).toBeNull();
      expect(await runCount(f.companyId)).toBe(0);
      release();
      // The termination cannot finish: the retirement and the agent's termination happened and do not roll back.
      const failure = await first;
      expect(failure).toBeInstanceOf(Error);
      expect((failure as { details?: { code?: string } }).details?.code).not.toBe("company_run_history_retained");
      expect(await secretExists(f.secretId)).toBe(false);
      expect(await statusOf(f.companyId)).toBe("archived");
      expect(await wake(hb, f.agentId)).toBeNull();
      expect(await runCount(f.companyId)).toBe(0);
      // The retry, with the termination able to finish, resumes and deletes the company.
      terminationCompletes = true;
      await createAgentLifecycle(db).retry(f.agentId);
      await expect(deleteCompany(db, f.companyId)).resolves.toMatchObject({ id: f.companyId });
      expect(await db.select().from(companies).where(eq(companies.id, f.companyId))).toEqual([]);
    } finally {
      terminationCompletes = true;
      release();
      owner.unregister();
      await hb.drainActiveRunExecutions();
    }
  });
});
