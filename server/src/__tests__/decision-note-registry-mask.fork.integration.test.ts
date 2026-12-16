import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { decisionService } from "../services/decisions.js";
import { OUTBOUND_TEXT_WITHHELD, createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";

const externalUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_DECISIONS_TEST_DATABASE_URL");
const support = externalUrl ? { supported: true } : await getEmbeddedPostgresTestSupport();
const describePg = support.supported ? describe : describe.skip;

// A decision an agent proposes runs its effects for the person who decides it. An effect's comment is the agent's
// template with the person's inputs placed in it: the agent's text is masked with its run's registered values, and the
// person's text is kept as typed. Fixture: the decision service suite's company, origin run and target task.
describePg("a decision's comment: the agent's template masked, the person's note kept", () => {
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db: ReturnType<typeof createDb>;
  let companyId: string, agentId: string, originIssueId: string, targetIssueId: string, runId: string;
  let originResponsibleUserId: string, decidedByUserId: string;

  beforeAll(async () => {
    if (!externalUrl) tempDb = await startEmbeddedPostgresTestDatabase("paperclip-decision-note-mask-");
    db = createDb(externalUrl ?? tempDb!.connectionString, { maxConnections: 6, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
  }, 20_000);
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await tempDb?.cleanup(); });

  beforeEach(async () => {
    process.env.PAPERCLIP_DECISION_SIGNING_SECRET = "0123456789abcdef0123456789abcdef";
    companyId = randomUUID(); agentId = randomUUID(); originIssueId = randomUUID(); targetIssueId = randomUUID(); runId = randomUUID();
    originResponsibleUserId = `origin-${randomUUID()}`; decidedByUserId = `decider-${randomUUID()}`;
    const now = new Date();
    await db.insert(companies).values({ id: companyId, name: "Decisions", issuePrefix: `D${companyId.slice(0, 6)}`, requireBoardApprovalForNewAgents: false });
    await db.insert(authUsers).values([
      { id: originResponsibleUserId, name: "Origin", email: `${originResponsibleUserId}@example.test`, createdAt: now, updatedAt: now },
      { id: decidedByUserId, name: "Decider", email: `${decidedByUserId}@example.test`, createdAt: now, updatedAt: now },
    ]);
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: originResponsibleUserId, status: "active", membershipRole: "member" },
      { companyId, principalType: "user", principalId: decidedByUserId, status: "active", membershipRole: "member" },
    ]);
    await db.insert(agents).values({ id: agentId, companyId, name: "Proposer", role: "engineer", status: "active", adapterType: "codex_local",
      adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values([
      { id: originIssueId, companyId, title: "Origin", status: "in_progress", priority: "medium", assigneeAgentId: agentId, responsibleUserId: originResponsibleUserId },
      { id: targetIssueId, companyId, title: "Target", status: "todo", priority: "medium", responsibleUserId: decidedByUserId },
    ]);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", responsibleUserId: originResponsibleUserId,
      contextSnapshot: { issueId: originIssueId } });
  });

  const agentActor = () => ({ type: "agent" as const, companyId, agentId, runId, source: "agent_jwt" as const,
    onBehalfOfUserId: originResponsibleUserId, onBehalfOfMemberships: [{ companyId, membershipRole: "member", status: "active" }] });
  const boardActor = () => ({ type: "board" as const, userId: decidedByUserId, companyIds: [companyId], source: "session" as const,
    memberships: [{ companyId, membershipRole: "member", status: "active" }] });
  const service = () => decisionService(db, { wakeOriginAgent: async () => {} });

  /** The agent proposes a comment with the person's note in it; the person decides with `note`. */
  async function decideWithNote(template: string, note: string) {
    const created = await service().create({
      companyId, actor: agentActor(), agentId, runId, title: "Ship?", body: "Body", continuationPolicy: "wake_origin_agent",
      inputs: [{ id: "note", label: "Note" }],
      options: [{ id: "yes", label: "Yes", effects: [{ type: "comment_on_issue", targetIssueId, staleness: "lenient", bodyMarkdown: template }] }],
    });
    const result = await service().decide({ id: created.id, optionId: "yes", inputValues: { note }, decidedByUserId, userActor: boardActor() });
    const comments = await db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.issueId, targetIssueId));
    return { result, comments: comments.map(comment => comment.body) };
  }

  it("masks a registered value in the agent's template and keeps the person's note as typed", async () => {
    await createRunSecretRedactionRegistry(db).register(companyId, runId, "SYNTHgrant7Qw2");
    const { result, comments } = await decideWithNote("Deploy with SYNTHgrant7Qw2. Note: {{input.note}}", "ship it on Friday");
    expect(result.executionStatus).toBe("succeeded");
    expect(comments).toEqual(["Deploy with ***REDACTED***. Note: ship it on Friday"]);
  });

  // The person may type a value the agent's run registered (their own copy of it): it is their text, kept.
  it("keeps the person's note as typed when it holds a value the run registered", async () => {
    await createRunSecretRedactionRegistry(db).register(companyId, runId, "SYNTHgrant7Qw2");
    const { comments } = await decideWithNote("Note: {{input.note}}", "rotate SYNTHgrant7Qw2 after the release");
    expect(comments).toEqual(["Note: rotate SYNTHgrant7Qw2 after the release"]);
  });

  // When the run's values cannot be read, the agent's text is withheld, never the person's note.
  it("withholds the agent's template text, not the person's note, when the run's values cannot be read", async () => {
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: originIssueId, paperclipSecretRedactions: [
      { fingerprintSha256: "0".repeat(64), material: { scheme: "unreadable" } },
    ] } }).where(eq(heartbeatRuns.id, runId));
    const { result, comments } = await decideWithNote("Approved. Note: {{input.note}}", "ship it on Friday");
    expect(result.executionStatus).toBe("succeeded");
    expect(comments).toEqual([`${OUTBOUND_TEXT_WITHHELD}ship it on Friday`]);
  });
});
