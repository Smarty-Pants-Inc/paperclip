import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  authUsers,
  chatEndpointResources,
  chatEndpoints,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueWorkProducts,
  issues,
  toolApplications,
  toolConnections,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../helpers/embedded-postgres.js";
import { workProductService } from "../../services/work-products.js";

// The two row triggers of migration 0537 stay in the database after the
// review return code was removed, until a later migration drops them. These
// cases, kept from the removed registered-writer suite, check the triggers
// alone against real Postgres with the real migrations.

const support = await getEmbeddedPostgresTestSupport();
type Db = ReturnType<typeof createDb>;

(support.supported ? describe : describe.skip)("GitHub review return triggers", { concurrent: false }, () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-review-writer-registration-");
    db = createDb(database.connectionString);
  }, 120_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  }, 60_000);

  let pull = 0;
  const nextPullUrl = () => `https://github.com/example-org/review-return/pull/${++pull}`;

  async function seed() {
    const companyId = randomUUID(), ownerId = `owner-${randomUUID()}`;
    const writerId = randomUUID(), otherAgentId = randomUUID();
    const taskId = randomUUID(), otherTaskId = randomUUID();
    const issueRunId = randomUUID(), companyRunId = randomUUID(), otherTaskRunId = randomUUID(), otherAgentRunId = randomUUID();
    const now = new Date();
    await db.insert(companies).values({ id: companyId, name: "Review return", issuePrefix: `R${companyId.slice(0, 5).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false });
    await db.insert(authUsers).values({ id: ownerId, name: "Owner", email: `${ownerId}@example.test`, emailVerified: true,
      createdAt: now, updatedAt: now });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: ownerId, status: "active",
      membershipRole: "owner" });
    await db.insert(agents).values([
      { id: writerId, companyId, name: "Writer", role: "engineer", adapterType: "codex_local", status: "running" },
      { id: otherAgentId, companyId, name: "Other", role: "engineer", adapterType: "codex_local", status: "running" },
    ]);
    await db.insert(issues).values([
      { id: taskId, companyId, title: "Writer task", status: "in_progress", assigneeAgentId: writerId, responsibleUserId: ownerId },
      { id: otherTaskId, companyId, title: "Other task", status: "in_progress", assigneeAgentId: otherAgentId, responsibleUserId: ownerId },
    ]);
    await db.insert(heartbeatRuns).values([
      { id: issueRunId, companyId, agentId: writerId, status: "running", scopeKind: "issue", issueId: taskId,
        contextSnapshot: { issueId: taskId }, responsibleUserId: ownerId },
      { id: companyRunId, companyId, agentId: writerId, status: "running", contextSnapshot: {}, responsibleUserId: ownerId },
      { id: otherTaskRunId, companyId, agentId: writerId, status: "running", scopeKind: "issue", issueId: otherTaskId,
        contextSnapshot: { issueId: otherTaskId }, responsibleUserId: ownerId },
      { id: otherAgentRunId, companyId, agentId: otherAgentId, status: "running", scopeKind: "issue", issueId: otherTaskId,
        contextSnapshot: { issueId: otherTaskId }, responsibleUserId: ownerId },
    ]);
    return { companyId, ownerId, writerId, otherAgentId, taskId, otherTaskId, issueRunId, companyRunId, otherTaskRunId,
      otherAgentRunId };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function provenanceOf(id: string) {
    const [row] = await db.select({ p: issueWorkProducts.registrationProvenance }).from(issueWorkProducts)
      .where(eq(issueWorkProducts.id, id));
    return row?.p ?? null;
  }

  // A direct insert of a registration that the trigger accepts as signed.
  async function signedInsert(f: Fixture, url: string) {
    const [row] = await db.insert(issueWorkProducts).values({ companyId: f.companyId, issueId: f.taskId, type: "pull_request",
      provider: "github", title: "Writer PR", url, status: "active", createdByRunId: f.issueRunId,
      registrationProvenance: { source: "agent_jwt", runId: f.issueRunId, agentId: f.writerId, issueId: f.taskId,
        canonicalUrl: url } }).returning();
    return row!.id;
  }

  it("keeps provenance on a direct insert only when the row and an issue run of the same agent match", async () => {
    const f = await seed();
    // Direct inserts: the trigger re-checks the run in the same statement.
    const cases: Array<{ name: string; runId: string; agentId: string; issueId: string; mutate?: (p: Record<string, string>) => void }> = [
      { name: "run of another task", runId: f.otherTaskRunId, agentId: f.writerId, issueId: f.taskId },
      { name: "agent that is not the run's", runId: f.issueRunId, agentId: f.otherAgentId, issueId: f.taskId },
      { name: "company-scope run", runId: f.companyRunId, agentId: f.writerId, issueId: f.taskId },
      { name: "url mismatch", runId: f.issueRunId, agentId: f.writerId, issueId: f.taskId, mutate: p => { p.canonicalUrl += "0"; } },
      { name: "source mismatch", runId: f.issueRunId, agentId: f.writerId, issueId: f.taskId, mutate: p => { p.source = "agent_key"; } },
    ];
    for (const c of cases) {
      const url = nextPullUrl();
      const p: Record<string, string> = { source: "agent_jwt", runId: c.runId, agentId: c.agentId, issueId: c.issueId, canonicalUrl: url };
      c.mutate?.(p);
      const [row] = await db.insert(issueWorkProducts).values({ companyId: f.companyId, issueId: c.issueId, type: "pull_request",
        provider: "github", title: c.name, url, status: "active", createdByRunId: c.runId,
        registrationProvenance: p as never }).returning();
      expect(row!.registrationProvenance, c.name).toBeNull();
    }
    // A valid direct insert keeps only the five fields.
    const url = nextPullUrl();
    const [kept] = await db.insert(issueWorkProducts).values({ companyId: f.companyId, issueId: f.taskId, type: "pull_request",
      provider: "github", title: "valid", url, status: "active", createdByRunId: f.issueRunId,
      registrationProvenance: { source: "agent_jwt", runId: f.issueRunId, agentId: f.writerId, issueId: f.taskId,
        canonicalUrl: url, extra: "dropped" } as never }).returning();
    expect(kept!.registrationProvenance).toEqual({ source: "agent_jwt", runId: f.issueRunId, agentId: f.writerId,
      issueId: f.taskId, canonicalUrl: url });
  });

  it("clears provenance on any identity change and never lets an update set it", async () => {
    const f = await seed();
    const id = await signedInsert(f, nextPullUrl());
    const signed = await provenanceOf(id);
    expect(signed).not.toBeNull();
    const svc = workProductService(db);

    await svc.update(id, { title: "Renamed", status: "ready_for_review", summary: "unrelated" }, null);
    expect(await provenanceOf(id)).toEqual(signed);
    await db.update(issueWorkProducts).set({ registrationProvenance: null }).where(eq(issueWorkProducts.id, id));
    expect(await provenanceOf(id), "a direct null write is pinned").toEqual(signed);

    const identityChanges: Array<[string, Partial<typeof issueWorkProducts.$inferInsert>]> = [
      ["url", { url: nextPullUrl() }],
      ["issue", { issueId: f.otherTaskId }],
      ["run", { createdByRunId: f.otherTaskRunId }],
      ["type", { type: "branch" }],
      ["provider", { provider: "gitlab" }],
    ];
    for (const [name, change] of identityChanges) {
      const fresh = await signedInsert(f, nextPullUrl());
      expect(await provenanceOf(fresh), name).not.toBeNull();
      await db.update(issueWorkProducts).set(change).where(eq(issueWorkProducts.id, fresh));
      expect(await provenanceOf(fresh), name).toBeNull();
      // Restoring the field does not restore the signature, and no update can set it.
      const [row] = await db.select().from(issueWorkProducts).where(eq(issueWorkProducts.id, fresh));
      await db.update(issueWorkProducts).set({ registrationProvenance: { source: "agent_jwt", runId: f.issueRunId,
        agentId: f.writerId, issueId: row!.issueId, canonicalUrl: row!.url! } }).where(eq(issueWorkProducts.id, fresh));
      expect(await provenanceOf(fresh), name).toBeNull();
    }

    // ON DELETE SET NULL of the registering run is an update of created_by_run_id: cleared.
    const runGone = await signedInsert(f, nextPullUrl());
    expect(await provenanceOf(runGone)).not.toBeNull();
    await db.update(issueWorkProducts).set({ createdByRunId: null }).where(eq(issueWorkProducts.id, runGone));
    expect(await provenanceOf(runGone)).toBeNull();
  });

  it("bumps a resource's authority revision only on an authority change, and pins direct writes", async () => {
    const f = await seed();
    const endpointId = randomUUID();
    const appId = randomUUID(), connectionId = randomUUID();
    await db.insert(toolApplications).values({ id: appId, companyId: f.companyId, applicationKey: `chat:github:${endpointId}`,
      name: "GitHub", type: "chat", status: "active" });
    await db.insert(toolConnections).values({ id: connectionId, companyId: f.companyId, applicationId: appId, name: "GitHub",
      uid: `chat-github-${endpointId}`, connectionPurpose: "channel", transport: "chat_sdk", status: "active", enabled: true });
    await db.insert(chatEndpoints).values({ id: endpointId, companyId: f.companyId, connectionId, provider: "github",
      publicId: `gh-${endpointId}`, assignedAgentId: f.writerId, status: "active" });
    const [resource] = await db.insert(chatEndpointResources).values({ companyId: f.companyId, endpointId, type: "repository",
      providerResourceId: "123", label: "example-org/review-return", enabled: true,
      metadata: { providerRepositoryId: "123" } }).returning();
    const revision = async () => (await db.select({ r: chatEndpointResources.authorityRevision }).from(chatEndpointResources)
      .where(eq(chatEndpointResources.id, resource!.id)))[0]!.r;
    const set = (values: Partial<typeof chatEndpointResources.$inferInsert>) =>
      db.update(chatEndpointResources).set(values).where(eq(chatEndpointResources.id, resource!.id));
    expect(await revision()).toBe(0);
    await set({ enabled: true });
    expect(await revision(), "no-op toggle").toBe(0);
    await set({ enabled: false });
    await set({ enabled: true });
    expect(await revision(), "disable then re-enable").toBe(2);
    await set({ label: "renamed", detail: "x", metadata: { providerRepositoryId: "123", note: "unrelated" } });
    expect(await revision(), "unrelated edits").toBe(2);
    await set({ metadata: { providerRepositoryId: "456" } });
    expect(await revision(), "repository id").toBe(3);
    await set({ availability: "unavailable" });
    expect(await revision()).toBe(4);
    await set({ authorityRevision: 0 });
    expect(await revision(), "direct write pinned").toBe(4);
    await set({ authorityRevision: 99, enabled: false });
    expect(await revision(), "supplied value ignored on a bump").toBe(5);
    const [fresh] = await db.insert(chatEndpointResources).values({ companyId: f.companyId, endpointId, type: "repository",
      providerResourceId: "789", label: "example-org/other", enabled: true, authorityRevision: 7,
      metadata: { providerRepositoryId: "789" } }).returning();
    expect(fresh!.authorityRevision, "an insert starts at 0").toBe(0);
  });
});
