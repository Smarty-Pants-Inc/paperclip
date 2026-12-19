// test-budget:allow-standalone-db: fork-only unlinked GitHub bot must not be recorded as the endpoint sponsor
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { beforeAll, describe, expect, it, vi } from "vitest";
import {
  authUsers,
  chatDeliveries,
  chatEndpoints,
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

const BOT_ID = 7777;
const BOT_LOGIN = "ci-helper[bot]";
const GUEST_ID = 4242;
const GUEST_LOGIN = "external-human";
const LINKED_ID = 5151;
const LINKED_LOGIN = "linked-human";

describeEmbeddedPostgres("chat channels: unlinked GitHub bot is not sponsored", () => {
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
        user: { id: BOT_ID, login: BOT_LOGIN, type: "Bot" }, labels: [],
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
    repository: { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } },
    ...overrides,
  });

  const webhook = (f: Awaited<ReturnType<typeof setup>>, event: string, body: unknown) =>
    f.service.handleWebhook(f.endpoint.publicId, "github", gh.signedGitHubWebhookRequest({
      event, delivery: randomUUID(), webhookSecret: f.webhookSecret, payload: body,
    }));

  const settled = async (f: Awaited<ReturnType<typeof setup>>) => {
    const rows = await db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id));
    return rows.length === 0 || rows.every((row) => ["processed", "filtered", "failed"].includes(row.state));
  };

  it("does not record an unlinked bot author as the sponsor or as a company person, and does not admit it through the sponsor", async () => {
    const f = await setup([
      { kind: "guest", githubUserId: String(BOT_ID), login: BOT_LOGIN, sponsorUserId: "owner-user", permissionProfile: "restricted" },
    ]);
    const response = await webhook(f, "pull_request", payload({
      sender: { id: BOT_ID, login: BOT_LOGIN, type: "Bot" },
      pull_request: {
        number: 701, title: "Bot pull request", body: "", draft: false,
        base: { sha: "a".repeat(40), ref: "main" },
        head: { sha: "b".repeat(40), repo: { full_name: "paperclipai/paperclip" } },
        user: { id: BOT_ID, login: BOT_LOGIN, type: "Bot" }, labels: [],
      },
    }));
    expect([200, 202]).toContain(response.status);
    await vi.waitFor(async () => expect(await settled(f)).toBe(true), { timeout: 15_000 });

    const deliveries = await db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id));
    expect(deliveries.filter((d) => d.state === "processed")).toHaveLength(0);
    const issueRows = await db.select().from(issues).where(eq(issues.companyId, f.fixture.companyId));
    expect(issueRows).toHaveLength(0);
    const commentRows = await db.select().from(issueComments).where(eq(issueComments.companyId, f.fixture.companyId));
    expect(commentRows).toHaveLength(0);
    const personRows = await db.select().from(chatExternalPrincipals).where(and(
      eq(chatExternalPrincipals.companyId, f.fixture.companyId),
      eq(chatExternalPrincipals.externalId, String(BOT_ID)),
    ));
    expect(personRows.filter((p) => p.kind === "user" && !p.isBot)).toHaveLength(0);
    const endpointRows = await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.endpoint.id));
    expect(endpointRows[0]?.sponsorUserId).toBe("owner-user");
  });

  it("still admits an unlinked human guest through the sponsor", async () => {
    const f = await setup([
      { kind: "guest", githubUserId: String(GUEST_ID), login: GUEST_LOGIN, sponsorUserId: "owner-user", permissionProfile: "restricted" },
    ]);
    const response = await webhook(f, "issue_comment", payload({
      action: "created",
      issue: { number: 702, body: "", title: "Human guest request" },
      comment: {
        id: 9102, body: `@${f.endpoint.botUsername} please review`,
        created_at: new Date().toISOString(), updated_at: new Date().toISOString(),
        user: { id: GUEST_ID, login: GUEST_LOGIN, type: "User" },
      },
      sender: { id: GUEST_ID, login: GUEST_LOGIN, type: "User" },
    }));
    expect(response.status).toBe(202);
    await vi.waitFor(async () => {
      const [issue] = await db.select().from(issues).where(eq(issues.companyId, f.fixture.companyId));
      expect(issue).toBeTruthy();
      const deliveries = await db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id));
      expect(deliveries.map((d) => d.state)).toContain("processed");
    }, { timeout: 15_000 });
    const [principal] = await db.select().from(chatExternalPrincipals).where(and(
      eq(chatExternalPrincipals.companyId, f.fixture.companyId),
      eq(chatExternalPrincipals.externalId, String(GUEST_ID)),
    ));
    expect(principal).toMatchObject({ handle: GUEST_LOGIN, kind: "user", isBot: false });
    const [issue] = await db.select().from(issues).where(eq(issues.companyId, f.fixture.companyId));
    expect(issue).toMatchObject({ createdByUserId: "owner-user", responsibleUserId: "owner-user" });
  });

  it("still admits a linked human member as themselves", async () => {
    const memberId = randomUUID();
    const f = await setup([], "all_linked");
    const now = new Date();
    await db.insert(authUsers).values({
      id: memberId, name: "Linked Member", email: `${memberId}@example.com`,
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
      externalId: String(LINKED_ID),
      kind: "user",
      displayName: LINKED_LOGIN,
      handle: LINKED_LOGIN,
      isBot: false,
    }).returning();
    await db.insert(chatIdentityLinks).values({
      companyId: f.fixture.companyId, endpointId: f.endpoint.id,
      principalId: principal!.id, paperclipUserId: memberId,
      status: "linked", confirmedAt: now,
    });
    const response = await webhook(f, "issue_comment", payload({
      action: "created",
      issue: { number: 703, body: "", title: "Linked member request" },
      comment: {
        id: 9103, body: `@${f.endpoint.botUsername} please review`,
        created_at: now.toISOString(), updated_at: now.toISOString(),
        user: { id: LINKED_ID, login: LINKED_LOGIN, type: "User" },
      },
      sender: { id: LINKED_ID, login: LINKED_LOGIN, type: "User" },
    }));
    expect(response.status).toBe(202);
    await vi.waitFor(async () => {
      const [issue] = await db.select().from(issues).where(eq(issues.companyId, f.fixture.companyId));
      expect(issue).toBeTruthy();
      const deliveries = await db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id));
      expect(deliveries.map((d) => d.state)).toContain("processed");
    }, { timeout: 15_000 });
    const [issue] = await db.select().from(issues).where(eq(issues.companyId, f.fixture.companyId));
    expect(issue).toMatchObject({ createdByUserId: memberId, responsibleUserId: memberId });
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, issue!.id));
    expect(comments.some((c) => c.authorType === "user" && c.authorUserId === memberId)).toBe(true);
  });
});
