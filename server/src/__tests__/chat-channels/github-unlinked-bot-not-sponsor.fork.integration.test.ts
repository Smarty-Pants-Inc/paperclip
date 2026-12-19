// test-budget:allow-standalone-db: fork-only GitHub bot attribution integration test; no upstream test is edited
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { beforeAll, describe, expect, it, vi } from "vitest";
import {
  authUsers,
  chatDeliveries,
  chatExternalPrincipals,
  chatIdentityLinks,
  companyMemberships,
  issueComments,
  issues,
} from "@paperclipai/db";
import { githubChatManagementService } from "../../services/chat-github-management.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";

const tag = randomUUID().slice(0, 8);
const baseId = 400_000 + Math.floor(Math.random() * 100_000);
const ids = {
  listedBot: { id: baseId, login: `sample-bot-${tag}[bot]`, type: "Bot" },
  unlistedBot: { id: baseId + 1, login: `other-bot-${tag}[bot]`, type: "Bot" },
  listedHuman: { id: baseId + 2, login: `sample-guest-${tag}`, type: "User" },
  linkedHuman: { id: baseId + 3, login: `sample-member-${tag}`, type: "User" },
} as const;

describeEmbeddedPostgres("chat channels: GitHub bot attribution", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const { seedCompany } = h;

  async function setup(people: Array<Record<string, unknown>>, memberAccess: "all_linked" | "listed_members" = "all_linked") {
    const fixture = await seedCompany();
    const context = await gh.configuredGitHubEndpoint(fixture, {}, true);
    const management = githubChatManagementService(db, context.providerFetch);
    const initial = await management.configuration(context.endpoint.id, "owner-user");
    await management.saveConfiguration(context.endpoint.id, {
      expectedRevision: initial.revision,
      configuration: {
        ...initial.configuration,
        toolsEnabled: true,
        responsibleUserId: "owner-user",
        memberAccess,
        people,
        defaults: {
          ...initial.configuration.defaults,
          invocation: "allowed_authors",
          events: ["opened", "synchronize"],
          reviewBotAuthors: true,
        },
      },
    }, "owner-user");
    context.setSupplementalProviderFetch(async (input) => {
      const url = String(input);
      if (url.includes("/pulls/")) return Response.json({
        number: 1, state: "open", draft: false,
        head: { sha: "b".repeat(40), repo: { full_name: "paperclipai/paperclip" } },
        base: { sha: "a".repeat(40), ref: "main", repo: { id: 97531, full_name: "paperclipai/paperclip" } },
        user: ids.listedHuman, labels: [],
      });
      if (url.includes("/check-runs")) return Response.json({ check_runs: [] });
      return undefined;
    });
    const endpoint = await context.service.get(context.endpoint.id);
    return { ...context, fixture, management, endpoint };
  }

  const payload = (overrides: Record<string, unknown>) => ({
    action: "opened",
    installation: { id: 2468 },
    repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "sample-org" } },
    ...overrides,
  });

  const pullRequest = (number: number, user: Record<string, unknown>, action = "opened", sender = user) => payload({
    action,
    sender,
    pull_request: {
      number, title: `Sample PR ${number}`, body: "", draft: false,
      base: { sha: "a".repeat(40), ref: "main" },
      head: { sha: "b".repeat(40), repo: { full_name: "paperclipai/paperclip" } },
      user, labels: [],
    },
  });

  const comment = (number: number, commentId: number, user: Record<string, unknown>, body: string, action = "created") => payload({
    action,
    issue: { number, body: "", title: `Sample issue ${number}` },
    comment: {
      id: commentId, body,
      created_at: new Date().toISOString(), updated_at: new Date().toISOString(),
      user,
    },
    sender: user,
  });

  const webhook = (f: Awaited<ReturnType<typeof setup>>, event: string, body: unknown) =>
    f.service.handleWebhook(f.endpoint.publicId, "github", gh.signedGitHubWebhookRequest({
      event, delivery: randomUUID(), webhookSecret: f.webhookSecret, payload: body,
    }));

  const deliveriesFor = (f: Awaited<ReturnType<typeof setup>>) =>
    db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id));

  async function waitForTerminal(f: Awaited<ReturnType<typeof setup>>, expectedCount: number) {
    await vi.waitFor(async () => {
      const rows = await deliveriesFor(f);
      expect(rows).toHaveLength(expectedCount);
      expect(rows.every((row) => ["processed", "filtered", "failed"].includes(row.state))).toBe(true);
    }, { timeout: 15_000 });
    const rows = await deliveriesFor(f);
    expect(rows.filter((row) => row.state === "failed")).toHaveLength(0);
    return rows;
  }

  const filteringReason = (row: typeof chatDeliveries.$inferSelect) =>
    (row.normalizedEvent as { filtering?: { reason?: string } } | null)?.filtering?.reason;

  const authorityLabel = (row: typeof issueComments.$inferSelect) => {
    const metadata = row.metadata as { sections?: Array<{ rows?: Array<{ label?: string; value?: string }> }> } | null;
    return metadata?.sections?.flatMap((section) => section.rows ?? [])
      .find((entry) => entry.label === "Authority")?.value;
  };

  it("(a) stores a listed bot guest's automatic PR principal as a bot and does not label its request comment as a linked user", async () => {
    const f = await setup([
      { kind: "guest", githubUserId: String(ids.listedBot.id), login: ids.listedBot.login, sponsorUserId: "owner-user", permissionProfile: "restricted" },
    ]);
    const response = await webhook(f, "pull_request", pullRequest(801, ids.listedBot));
    expect(response.status).toBe(202);
    const deliveries = await waitForTerminal(f, 1);
    expect(deliveries[0]).toMatchObject({ state: "processed", redactedError: null });

    const [principal] = await db.select().from(chatExternalPrincipals).where(and(
      eq(chatExternalPrincipals.companyId, f.fixture.companyId),
      eq(chatExternalPrincipals.externalId, String(ids.listedBot.id)),
    ));
    expect(principal).toMatchObject({ kind: "bot", isBot: true });

    const comments = await db.select().from(issueComments).where(eq(issueComments.companyId, f.fixture.companyId));
    const requestComments = comments.filter((row) => row.body.includes("GitHub review request"));
    expect(requestComments).toHaveLength(1);
    expect(authorityLabel(requestComments[0]!)).not.toBe("Linked Paperclip user");
  });

  it("(b) filters an unlisted bot's automatic PR with person_not_authorized and creates no issue, comment or principal", async () => {
    const f = await setup([
      { kind: "guest", githubUserId: String(ids.listedBot.id), login: ids.listedBot.login, sponsorUserId: "owner-user", permissionProfile: "restricted" },
    ]);
    const response = await webhook(f, "pull_request", pullRequest(802, ids.unlistedBot));
    expect(response.status).toBe(200);
    const deliveries = await waitForTerminal(f, 1);
    expect(deliveries[0]).toMatchObject({
      state: "filtered",
      redactedError: "GitHub pull request event ignored. The GitHub author is not authorized to start automatic work.",
    });
    expect(filteringReason(deliveries[0]!)).toBe("person_not_authorized");
    expect(await db.select().from(issues).where(eq(issues.companyId, f.fixture.companyId))).toHaveLength(0);
    expect(await db.select().from(issueComments).where(eq(issueComments.companyId, f.fixture.companyId))).toHaveLength(0);
    expect(await db.select().from(chatExternalPrincipals).where(eq(chatExternalPrincipals.companyId, f.fixture.companyId))).toHaveLength(0);
  });

  it("(c) admits a listed human guest's automatic PR as a guest", async () => {
    const f = await setup([
      { kind: "guest", githubUserId: String(ids.listedHuman.id), login: ids.listedHuman.login, sponsorUserId: "owner-user", permissionProfile: "restricted" },
    ]);
    const response = await webhook(f, "pull_request", pullRequest(803, ids.listedHuman));
    expect(response.status).toBe(202);
    const deliveries = await waitForTerminal(f, 1);
    expect(deliveries[0]).toMatchObject({ state: "processed", redactedError: null });
    const [principal] = await db.select().from(chatExternalPrincipals).where(and(
      eq(chatExternalPrincipals.companyId, f.fixture.companyId),
      eq(chatExternalPrincipals.externalId, String(ids.listedHuman.id)),
    ));
    expect(principal).toMatchObject({ handle: ids.listedHuman.login, kind: "user", isBot: false });
  });

  it("(d) keeps a linked member's automatic PR with the responsible member", async () => {
    const memberId = randomUUID();
    const f = await setup([], "all_linked");
    const now = new Date();
    await db.insert(authUsers).values({
      id: memberId, name: `Sample Member ${tag}`, email: `${memberId}@example.com`,
      emailVerified: true, createdAt: now, updatedAt: now,
    });
    await db.insert(companyMemberships).values({
      companyId: f.fixture.companyId, principalType: "user", principalId: memberId,
      status: "active", membershipRole: "operator",
    });
    const [principal] = await db.insert(chatExternalPrincipals).values({
      companyId: f.fixture.companyId,
      provider: "github",
      providerAccountId: f.endpoint.providerAccountId!,
      externalId: String(ids.linkedHuman.id),
      kind: "user",
      displayName: ids.linkedHuman.login,
      handle: ids.linkedHuman.login,
      isBot: false,
    }).returning();
    await db.insert(chatIdentityLinks).values({
      companyId: f.fixture.companyId, endpointId: f.endpoint.id,
      principalId: principal!.id, paperclipUserId: memberId,
      status: "linked", confirmedAt: now,
    });
    const response = await webhook(f, "pull_request", pullRequest(804, ids.linkedHuman));
    expect(response.status).toBe(202);
    const deliveries = await waitForTerminal(f, 1);
    expect(deliveries[0]).toMatchObject({ state: "processed", redactedError: null });
    const [issue] = await db.select().from(issues).where(eq(issues.companyId, f.fixture.companyId));
    expect(issue).toMatchObject({ createdByUserId: "owner-user", responsibleUserId: "owner-user" });
  });

  it("(e) drops a bot comment on a subscribed thread before delivery admission", async () => {
    const f = await setup([
      { kind: "guest", githubUserId: String(ids.listedHuman.id), login: ids.listedHuman.login, sponsorUserId: "owner-user", permissionProfile: "restricted" },
    ]);
    const root = await webhook(f, "issue_comment", comment(805, 9901, ids.listedHuman, `@${f.endpoint.botUsername} start`));
    expect(root.status).toBe(202);
    await waitForTerminal(f, 1);

    const botComment = await webhook(f, "issue_comment", comment(805, 9902, ids.unlistedBot, "Bot follow-up without a mention"));
    expect([200, 202]).toContain(botComment.status);
    const rows = await waitForTerminal(f, 1);
    expect(rows[0]).toMatchObject({ state: "processed", redactedError: null });
    expect(rows.some((row) => row.providerEventId.endsWith(":805:9902"))).toBe(false);
    const [principal] = await db.select().from(chatExternalPrincipals).where(and(
      eq(chatExternalPrincipals.companyId, f.fixture.companyId),
      eq(chatExternalPrincipals.externalId, String(ids.unlistedBot.id)),
    ));
    expect(principal).toBeUndefined();
    expect(await db.select().from(issueComments).where(eq(issueComments.companyId, f.fixture.companyId))).toHaveLength(1);
  });

  it("(f) processes a listed author's synchronize when an unlisted bot is the sender", async () => {
    const f = await setup([
      { kind: "guest", githubUserId: String(ids.listedHuman.id), login: ids.listedHuman.login, sponsorUserId: "owner-user", permissionProfile: "restricted" },
    ]);
    const response = await webhook(f, "pull_request", pullRequest(806, ids.listedHuman, "synchronize", ids.unlistedBot));
    expect(response.status).toBe(202);
    const deliveries = await waitForTerminal(f, 1);
    expect(deliveries[0]).toMatchObject({ state: "processed", redactedError: null });
    const [principal] = await db.select().from(chatExternalPrincipals).where(and(
      eq(chatExternalPrincipals.companyId, f.fixture.companyId),
      eq(chatExternalPrincipals.externalId, String(ids.listedHuman.id)),
    ));
    expect(principal).toMatchObject({ handle: ids.listedHuman.login, kind: "user", isBot: false });
    const [issue] = await db.select().from(issues).where(eq(issues.companyId, f.fixture.companyId));
    expect(issue).toMatchObject({ createdByUserId: "owner-user", responsibleUserId: "owner-user" });
  });
});
