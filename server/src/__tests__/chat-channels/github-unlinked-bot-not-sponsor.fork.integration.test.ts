// test-budget:allow-standalone-db: fork-only GitHub bot attribution integration test; no upstream test is edited
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import type { Message, Thread } from "chat";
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
import { type TestDb, describeEmbeddedPostgres, makeMessage } from "./providers.js";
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
    issue: {
      number, body: "", title: `Sample issue ${number}`,
      pull_request: { url: `https://api.github.com/repos/paperclipai/paperclip/pulls/${number}` },
    },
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

  // The fake runtime does not run the GitHub adapter's thread subscription
  // state machine, so model the adapter's subscribed-message route for
  // issue_comment webhooks: a subscribed thread dispatches every comment to
  // onSubscribedMessage with the adapter's isBot author flag, and a comment
  // is parsed by the same adapter contract the product uses.
  function attachSubscribedIssueCommentWebhook(f: Awaited<ReturnType<typeof setup>>) {
    const providerRuntime = f.runtime.endpoints.get(f.endpoint.id);
    if (!providerRuntime) throw new Error("Expected GitHub runtime");
    const subscribedThreads = new Set<string>();
    const baseThread = providerRuntime.thread.bind(providerRuntime);
    providerRuntime.thread = (threadId: string) => {
      const thread = baseThread(threadId);
      const subscribe = thread.subscribe.bind(thread);
      thread.subscribe = async () => {
        subscribedThreads.add(threadId);
        await subscribe();
      };
      return thread;
    };
    providerRuntime.webhookResponse = new Response("ok", { status: 200 });
    providerRuntime.webhookHook = async (request: Request) => {
      if (request.headers.get("x-github-event") !== "issue_comment") return;
      const event = await request.clone().json() as {
        action?: unknown;
        issue?: { number?: unknown; pull_request?: unknown };
        repository?: { full_name?: unknown };
        comment?: { id?: unknown; body?: unknown; user?: { id?: unknown; login?: unknown; type?: unknown } };
      };
      if (event.action !== "created" || typeof event.repository?.full_name !== "string" ||
          typeof event.issue?.number !== "number" || typeof event.comment?.body !== "string" ||
          (typeof event.comment?.id !== "number" && typeof event.comment?.id !== "string") ||
          event.comment?.user === undefined || event.comment.user.id === undefined ||
          typeof event.comment.user.login !== "string") return;
      const fullName = event.repository.full_name;
      const threadId = `github:${fullName}${event.issue.pull_request ? "" : ":issue"}:${event.issue.number}`;
      const thread = providerRuntime.thread(threadId);
      const botName = f.endpoint.botUsername?.replace(/\[bot\]$/i, "");
      const mentioned = !!botName && new RegExp(`(?<![\\w-])@${botName.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}(?:\\[bot\\])?(?![\\w-])`, "i").test(event.comment.body);
      const trigger = subscribedThreads.has(threadId)
        ? "subscribed_message"
        : mentioned ? "mention" : "unaddressed_message";
      const baseMessage = makeMessage({
        id: String(event.comment.id),
        raw: event,
        text: event.comment.body,
        mentioned,
        userId: String(event.comment.user.id),
        userName: event.comment.user.login,
      });
      const message = {
        ...baseMessage,
        author: {
          ...baseMessage.author,
          userName: event.comment.user.login,
          fullName: event.comment.user.login,
          isBot: event.comment.user.type === "Bot",
          isMe: false,
          isSystem: false,
        },
      } as unknown as Message;
      await f.callbacks.onMessage({
        endpointId: f.endpoint.id,
        provider: "github",
        thread: thread as unknown as Thread,
        message,
        trigger,
      });
    };
    return subscribedThreads;
  }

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

  it("(e) processes a listed human guest's unmentioned follow-up on a subscribed PR thread and drops listed and unlisted bot follow-ups before admission", async () => {
    const f = await setup([
      { kind: "guest", githubUserId: String(ids.listedHuman.id), login: ids.listedHuman.login, sponsorUserId: "owner-user", permissionProfile: "restricted" },
      { kind: "guest", githubUserId: String(ids.listedBot.id), login: ids.listedBot.login, sponsorUserId: "owner-user", permissionProfile: "restricted" },
    ]);
    const subscribedThreads = attachSubscribedIssueCommentWebhook(f);
    const root = await webhook(f, "issue_comment", comment(805, 9901, ids.listedHuman, `@${f.endpoint.botUsername} start`));
    expect(root.status).toBe(202);
    const rootRows = await waitForTerminal(f, 1);
    expect(rootRows[0]).toMatchObject({ state: "processed", redactedError: null });
    expect(subscribedThreads.has("github:paperclipai/paperclip:805")).toBe(true);

    const humanBody = `Guest follow-up without a mention ${tag}`;
    const human = await webhook(f, "issue_comment", comment(805, 9902, ids.listedHuman, humanBody));
    expect(human.status).toBe(200);
    const rowsAfterControl = await waitForTerminal(f, 2);
    const humanDelivery = rowsAfterControl.find((row) => row.providerEventId.endsWith(":805:9902"));
    expect(humanDelivery).toMatchObject({ state: "processed", redactedError: null });
    const [guestPrincipal] = await db.select().from(chatExternalPrincipals).where(and(
      eq(chatExternalPrincipals.companyId, f.fixture.companyId),
      eq(chatExternalPrincipals.externalId, String(ids.listedHuman.id)),
    ));
    expect(guestPrincipal).toMatchObject({ handle: ids.listedHuman.login, kind: "user", isBot: false });
    expect(humanDelivery!.principalId).toBe(guestPrincipal!.id);
    const commentsAfterControl = await db.select().from(issueComments).where(eq(issueComments.companyId, f.fixture.companyId));
    expect(commentsAfterControl).toHaveLength(2);
    const humanComment = commentsAfterControl.find((row) => row.body.includes(humanBody));
    expect(humanComment).toMatchObject({ authorUserId: null, authorType: "system" });
    expect(authorityLabel(humanComment!)).toBe("Sponsored external guest (restricted)");
    expect(JSON.stringify(humanComment!.metadata)).toContain(ids.listedHuman.login);
    expect(JSON.stringify(humanComment!.metadata)).toContain(String(ids.listedHuman.id));
    expect(f.wakeup).toHaveBeenCalledTimes(2);

    const listedBotBody = `Listed bot follow-up without a mention ${tag}`;
    const listedBotResponse = await webhook(f, "issue_comment", comment(805, 9903, ids.listedBot, listedBotBody));
    expect(listedBotResponse.status).toBe(200);
    const rowsAfterListedBot = await waitForTerminal(f, 2);
    expect(rowsAfterListedBot.some((row) => row.providerEventId.endsWith(":805:9903"))).toBe(false);
    const commentsAfterListedBot = await db.select().from(issueComments).where(eq(issueComments.companyId, f.fixture.companyId));
    expect(commentsAfterListedBot).toHaveLength(2);
    expect(commentsAfterListedBot.some((row) => row.body.includes(listedBotBody))).toBe(false);
    expect(await db.select().from(chatExternalPrincipals).where(and(
      eq(chatExternalPrincipals.companyId, f.fixture.companyId),
      eq(chatExternalPrincipals.externalId, String(ids.listedBot.id)),
      eq(chatExternalPrincipals.kind, "user"),
    ))).toHaveLength(0);
    expect(f.wakeup).toHaveBeenCalledTimes(2);

    const unlistedBotBody = `Unlisted bot follow-up without a mention ${tag}`;
    const unlistedBotResponse = await webhook(f, "issue_comment", comment(805, 9904, ids.unlistedBot, unlistedBotBody));
    expect(unlistedBotResponse.status).toBe(200);
    const rowsAfterUnlistedBot = await waitForTerminal(f, 2);
    expect(rowsAfterUnlistedBot.some((row) => row.providerEventId.endsWith(":805:9904"))).toBe(false);
    const commentsAfterUnlistedBot = await db.select().from(issueComments).where(eq(issueComments.companyId, f.fixture.companyId));
    expect(commentsAfterUnlistedBot).toHaveLength(2);
    expect(commentsAfterUnlistedBot.some((row) => row.body.includes(unlistedBotBody))).toBe(false);
    expect(await db.select().from(chatExternalPrincipals).where(and(
      eq(chatExternalPrincipals.companyId, f.fixture.companyId),
      eq(chatExternalPrincipals.externalId, String(ids.unlistedBot.id)),
      eq(chatExternalPrincipals.kind, "user"),
    ))).toHaveLength(0);
    expect(f.wakeup).toHaveBeenCalledTimes(2);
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
