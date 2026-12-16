// test-budget:allow-standalone-db: fork-only caught RED; the upstream company-deletion suite must stay unchanged
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, authUsers, chatEndpoints, companies, companySecrets, createDb, documentAnnotationCommentReactions, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  toolApplications, toolConnections, type Db,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { claimCompanyForDeletion, deleteCompany } from "../services/company-deletion.js";
import { heartbeatService } from "../services/heartbeat.js";
import { emergencyStopCompany } from "../services/company-emergency-stop.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../services/agent-lifecycle.js";
import { companyService } from "../services/companies.js";
import { issueService } from "../services/issues.js";
import { secretService } from "../services/secrets.js";
import { documentService } from "../services/documents.js";
import { documentAnnotationService } from "../services/document-annotations.js";
import { conflict } from "../errors.js";
import { registerPhotonRemovalOwner } from "../services/chat-channels/imessage-photon/company-retirement.js";

// Deleting a company retires its Photon endpoints, which clears their credentials and does not roll back, then terminates its
// agents, and only then runs one atomic transaction. The deletion claims the company first: it checks that it has no run and
// no run event, and sets the status `deleting`, in one transaction on the company row; run admission and the transactions that
// accept a person's message read that status under the same row. A failed deletion reopens the company when nothing
// irreversible happened (derived from the database, not remembered), and otherwise keeps it `deleting` until the retry.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("deleting a company: first runs, messages and failures", () => {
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
  const issueFor = async (companyId: string) => (await db.insert(issues).values({ companyId, title: "Question", status: "todo" }).returning())[0]!;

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
  it("admits no first run for a company whose claim is being set, and the wake waits for the claim rather than racing it", async () => {
    const f = await photonCompany();
    let release!: () => void;
    const hold = new Promise<void>(resolve => { release = resolve; });
    const claim = db.transaction(async tx => {
      expect(await claimCompanyForDeletion(tx as unknown as Db, f.companyId)).toMatchObject({ previousStatus: "active" });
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
    expect(await statusOf(f.companyId)).toBe("deleting");
  });

  // A credential lease that does not free: the first endpoint answers 409 before anything was retired. The company is as it
  // was, with the status it had, and works again.
  it.each(["active", "paused"])("a delete that fails before anything irreversible gives a %s company back, and it works again", async (status) => {
    const f = await photonCompany({ status });
    const owner = registerOwner({ busy: true });
    const hb = heartbeat();
    try {
      await expect(deleteCompany(db, f.companyId)).rejects.toMatchObject({ status: 409, details: { code: "credential_lease_busy" } });
      expect(await statusOf(f.companyId)).toBe(status);
      expect(await secretExists(f.secretId)).toBe(true);
      if (status === "active") {
        const run = await wake(hb, f.agentId);
        expect(run).not.toBeNull();
      }
    } finally {
      owner.unregister();
      await hb.drainActiveRunExecutions();
    }
  });

  // The reviewer's sequence: the company has no run when the deletion starts, the retirement is in progress (it removes the
  // secret for good) and a first wake arrives. It is refused, a person's message is refused, and when the termination then
  // cannot finish the company is not given back: the retry finishes it.
  it("with the retirement in progress refuses a wake and a message; a failure after it keeps the company deleting until the retry", async () => {
    const f = await photonCompany();
    const issue = await issueFor(f.companyId);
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
      await expect(issueService(db).addComment(issue.id, "Is anyone there?", { userId: "fence-owner" }))
        .rejects.toMatchObject({ status: 409, details: { code: "company_deleting" } });
      expect(await db.select().from(issueComments).where(eq(issueComments.issueId, issue.id))).toEqual([]);
      expect(await runCount(f.companyId)).toBe(0);
      release();
      // The termination cannot finish: the retirement and the agent's termination happened and do not roll back.
      const failure = await first;
      expect(failure).toMatchObject({ status: 409, details: { code: "company_deletion_incomplete" } });
      expect(await secretExists(f.secretId)).toBe(false);
      expect(await statusOf(f.companyId)).toBe("deleting");
      // The gap before the retry: still no run, no message, and no way back by a status change.
      expect(await wake(hb, f.agentId)).toBeNull();
      await expect(companyService(db).update(f.companyId, { status: "active" }))
        .rejects.toMatchObject({ status: 409, details: { code: "company_deletion_incomplete" } });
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

  it("refuses a second delete while one runs, and the first one finishes", async () => {
    const f = await photonCompany();
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    let entered!: () => void;
    const retirementStarted = new Promise<void>(resolve => { entered = resolve; });
    const owner = registerOwner({ gate, entered });
    try {
      const first = deleteCompany(db, f.companyId);
      await retirementStarted;
      await expect(deleteCompany(db, f.companyId)).rejects.toMatchObject({ status: 409, details: { code: "company_deletion_in_progress" } });
      release();
      await expect(first).resolves.toMatchObject({ id: f.companyId });
    } finally {
      release();
      owner.unregister();
    }
  });

  // A crash leaves the company deleting with nobody deleting it. A person may give it a status back only while nothing a deletion
  // cannot take back has happened to it.
  it("lets a status change reopen a company left deleting by a crash, until something irreversible has happened", async () => {
    const f = await photonCompany();
    expect(await claimCompanyForDeletion(db, f.companyId)).toMatchObject({ previousStatus: "active" });
    await db.update(chatEndpoints).set({ status: "archived" }).where(eq(chatEndpoints.id, f.endpointId));
    await expect(companyService(db).update(f.companyId, { status: "active" }))
      .rejects.toMatchObject({ status: 409, details: { code: "company_deletion_incomplete" } });
    await db.update(chatEndpoints).set({ status: "active" }).where(eq(chatEndpoints.id, f.endpointId));
    await expect(companyService(db).update(f.companyId, { status: "active" })).resolves.toMatchObject({ status: "active" });
    expect(await statusOf(f.companyId)).toBe("active");
  });

  it("does not let a stop or an archive lift the claim", async () => {
    const f = await photonCompany();
    await claimCompanyForDeletion(db, f.companyId);
    await expect(companyService(db).archive(f.companyId)).rejects.toMatchObject({ status: 409, details: { code: "company_deleting" } });
    await expect(emergencyStopCompany(db, f.companyId, { reason: "stop", actor: { actorType: "user", actorId: "fence-owner" } }))
      .rejects.toMatchObject({ status: 409, details: { code: "company_deleting" } });
    expect(await statusOf(f.companyId)).toBe("deleting");
  });

  // A question reaction asks for a wake of the issue's agent; the route logs a failed wake and still answers success, so the
  // reaction itself is refused in its own transaction.
  it("refuses a question reaction while the company is being deleted, and records nothing", async () => {
    const f = await photonCompany();
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId: f.companyId, identifier: `Q-${f.companyId.slice(0, 6)}`, title: "Plan",
      status: "in_progress", assigneeAgentId: f.agentId });
    const created = await documentService(db).upsertIssueDocument({ issueId, key: "plan", title: "Plan", format: "markdown", body: "Alpha selected text omega" });
    const user = { actorType: "user" as const, actorId: "fence-owner", userId: "fence-owner" };
    const annotations = documentAnnotationService(db);
    const thread = await annotations.createThread(issueId, "plan", {
      baseRevisionId: created.document.latestRevisionId!, baseRevisionNumber: created.document.latestRevisionNumber,
      selector: { quote: { exact: "selected text", prefix: "Alpha ", suffix: " omega" },
        position: { normalizedStart: 6, normalizedEnd: 19, markdownStart: 6, markdownEnd: 19 } },
      body: "Is this step ready?",
    }, user);
    await claimCompanyForDeletion(db, f.companyId);
    await expect(annotations.setCommentReaction({
      target: { kind: "issue", issueId, key: "plan" }, threadId: thread.id, commentId: thread.comments[0]!.id, reaction: "question", present: true, actor: user,
    })).rejects.toMatchObject({ status: 409, details: { code: "company_deleting" } });
    expect(await db.select().from(documentAnnotationCommentReactions)).toEqual([]);
  });
});
