import { randomUUID } from "node:crypto";
import { channel } from "node:diagnostics_channel";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { chatConversations, chatEndpoints, chatGitHubConfigurations, chatMessageLinks, chatPublications, createDb, heartbeatRunEvents, heartbeatRuns, subscribeDatabaseWork } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createChatMilestoneFixtures } from "./helpers/chat-milestone-fixtures.js";
import { loadNativeChatProgressScopes, nativeProgressPageQuery } from "../services/chat-native-progress.js";
import { nativeChatProgressWork } from "../services/chat-native-progress-work.js";
import { chatChannelService } from "../services/chat-channels.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";

// Fork: every step of every run asks whether an outside chat is owed some progress. A company without a chat service that
// publishes by itself has nobody to tell, so that question must not go out for it.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("progress for outside chats", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let fixtures: ReturnType<typeof createChatMilestoneFixtures>;
  type Chat = Record<"companyId" | "agentId" | "issueId" | "endpointId" | "conversationId" | "userId", string>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-progress-service-");
    db = createDb(temporary.connectionString);
    fixtures = createChatMilestoneFixtures(db);
  }, 90_000);
  afterEach(async () => { vi.useRealTimers(); await fixtures.cleanup(); });
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  /** A native run at work on the chat's task, with progress that the chat may be told. */
  async function runAtWork(chat: Chat, status = "running") {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: chat.companyId, agentId: chat.agentId, nativeIssueId: chat.issueId,
      runtimeMode: "native", status, contextSnapshot: { issueId: chat.issueId } });
    await db.insert(chatPublications).values({ companyId: chat.companyId, endpointId: chat.endpointId, conversationId: chat.conversationId,
      issueId: chat.issueId, idempotencyKey: `run:${runId}:working:${chat.endpointId}`,
      payload: { text: "Maya is working…", progressState: "working" }, state: "published", createdAt: new Date(Date.now() - 600_000) });
    await db.insert(heartbeatRunEvents).values({ companyId: chat.companyId, agentId: chat.agentId, runId, seq: 1,
      eventType: "item.completed", createdAt: new Date(Date.now() - 60_000) });
  }
  it("shows the planner the fixed publication states on a global progress read", async () => {
    const chat = await fixtures.create();
    await runAtWork(chat);
    const page = nativeProgressPageQuery(db, { since: new Date(0), cursor: null, pageSize: 200 });
    for (const state of ["pending", "retry", "streaming", "published", "failed"] as const) {
      await db.update(chatPublications).set({ state }).where(eq(chatPublications.companyId, chat.companyId));
      const matches = (await page).filter(row => row.issueId === chat.issueId);
      expect(matches).toHaveLength(state === "failed" ? 0 : 1);
      expect(page.toSQL().params).not.toContain(state);
    }
  });

  async function withoutService(chat: Chat) {
    await db.delete(chatMessageLinks).where(eq(chatMessageLinks.companyId, chat.companyId));
    await db.delete(chatPublications).where(eq(chatPublications.companyId, chat.companyId));
    await db.delete(chatConversations).where(eq(chatConversations.companyId, chat.companyId));
    await db.delete(chatEndpoints).where(eq(chatEndpoints.companyId, chat.companyId));
  }
  const entry = (chat: Chat) => ({ id: `${chat.companyId}:${chat.issueId}`, companyId: chat.companyId, issueId: chat.issueId, dueAt: 0 });
  /** How many statements the work sends, and how many of them are the search for progress. */
  async function sent(work: () => Promise<unknown>) {
    let all = 0, searches = 0;
    const texts: string[] = [];
    const lifecycle = channel("paperclip.postgres.query.v1");
    const listen = (message: unknown) => {
      const { query, state } = message as { query: { strings: string[] }; state: string };
      if (state !== "executing") return;
      all += 1;
      texts.push(query.strings.join(""));
      if (query.strings.join("").includes("safe_native_progress_latest_event")) searches += 1;
    };
    lifecycle.subscribe(listen);
    try { await work(); } finally { lifecycle.unsubscribe(listen); }
    return { all, searches, texts };
  }

  it("asks once, not two hundred times, for a company without a chat service", async () => {
    const chat = await fixtures.create();
    await runAtWork(chat);
    await withoutService(chat);
    const work = nativeChatProgressWork(db);
    const { all, searches, texts } = await sent(async () => { for (let hint = 0; hint < 200; hint++) expect(await work.check(entry(chat))).toBeNull(); });
    console.info(`[two hundred hints] ${all} statements, ${searches} searches`);
    expect({ all, searches }).toEqual({ all: 1, searches: 0 });
    // An index on open conversations serves a kept plan only when their states are part of the text.
    expect(texts[0]).toContain("in ('active', 'waiting')");
    expect(texts[0]).toContain("<> 'archived'");
  });

  /** A GitHub entry with a configuration tells its chats itself. */
  const configured = (chat: Chat) => db.insert(chatGitHubConfigurations).values({ companyId: chat.companyId, endpointId: chat.endpointId,
    revision: 1, configuration: {} as never, updatedByUserId: chat.userId });

  it("asks once for a company whose GitHub entries tell their chats themselves or were removed", async () => {
    const chats = [await fixtures.create()];
    chats.push(await fixtures.create(chats[0]!.companyId), await fixtures.create(chats[0]!.companyId));
    for (const chat of chats) await runAtWork(chat);
    await db.update(chatEndpoints).set({ provider: "github", status: "verifying" }).where(eq(chatEndpoints.companyId, chats[0]!.companyId));
    await configured(chats[0]!); await configured(chats[1]!);
    await db.update(chatEndpoints).set({ status: "archived" }).where(eq(chatEndpoints.id, chats[2]!.endpointId));
    await db.update(chatConversations).set({ state: "endpoint_removed" }).where(eq(chatConversations.id, chats[2]!.conversationId));
    const work = nativeChatProgressWork(db);
    const { all, searches } = await sent(async () => { for (let hint = 0; hint < 200; hint++) await work.check(entry(chats[hint % 3]!)); });
    expect({ all, searches }).toEqual({ all: 1, searches: 0 });
  });

  it("never leaves out a search that would find something, in any combination", async () => {
    let found = 0, left = 0;
    const chat = await fixtures.create();
    await runAtWork(chat);
    await fixtures.create(); // another company with a service of its own
    const scope = { companyId: chat.companyId, issueId: chat.issueId };
    for (const configuration of [false, true]) {
      if (configuration) await configured(chat);
      for (const provider of ["slack", "telegram", "github"] as const) for (const publicationMode of ["automatic", "explicit"] as const)
        for (const status of ["active", "verifying", "paused", "archived"] as const) for (const conversation of ["active", "waiting", "completed"] as const)
          for (const run of ["running", "succeeded"]) {
            await db.update(chatEndpoints).set({ provider, publicationMode, status }).where(eq(chatEndpoints.id, chat.endpointId));
            await db.update(chatConversations).set({ state: conversation }).where(eq(chatConversations.id, chat.conversationId));
            await db.update(heartbeatRuns).set({ status: run }).where(eq(heartbeatRuns.companyId, chat.companyId));
            const finds = (await loadNativeChatProgressScopes(db, scope)).length > 0;
            const company = await nativeChatProgressWork(db).load({ companyId: chat.companyId });
            const task = await sent(() => nativeChatProgressWork(db).check(entry(chat)));
            const name = [provider, publicationMode, status, conversation, run, configuration && "configured"].join(" ");
            const takes = publicationMode === "automatic" && !(provider === "github" && configuration) && !(status === "archived" && conversation === "completed");
            if (finds) found += 1;
            if (!takes) left += 1;
            expect({ name, searched: task.searches > 0, company: company.length > 0 }).toEqual({ name, searched: takes, company: finds });
            if (finds) expect({ name, takes }).toEqual({ name, takes: true });
          }
    }
    expect({ found, left }).toEqual({ found: 40, left: 178 });
  }, 120_000);

  it("looks again on every server as soon as a company sets up its first chat service", async () => {
    const chat = await fixtures.create();
    await withoutService(chat);
    const servers = [nativeChatProgressWork(db), nativeChatProgressWork(db)];
    for (const server of servers) await server.check(entry(chat));
    const hints: string[] = [];
    const unsubscribe = subscribeDatabaseWork(db, DELIVERY_QUEUES.chatNativeProgress, (_event, sentHints) => { hints.push(...sentHints ?? []); });
    let endpointId: string;
    try {
      const service = chatChannelService(db, {} as Parameters<typeof chatChannelService>[1]);
      endpointId = (await service.create(chat.companyId, { provider: "telegram", assignedAgentId: chat.agentId, name: "Made up" }, chat.userId)).id;
      await expect.poll(() => hints).toContain(JSON.stringify({ companyId: chat.companyId }));
    } finally { unsubscribe(); }
    await db.insert(chatConversations).values({ id: chat.conversationId, companyId: chat.companyId, endpointId, issueId: chat.issueId,
      externalConversationId: chat.conversationId, externalThreadId: chat.conversationId, externalLabel: "Made up", state: "active" });
    await runAtWork({ ...chat, endpointId });
    for (const server of servers) {
      expect(await server.load({ companyId: chat.companyId })).toMatchObject([{ issueId: chat.issueId }]);
      expect((await sent(() => server.check(entry(chat)))).searches).toBe(1);
    }
  });

  it("revisits a skipped hint once at expiry even if the company hint was lost", async () => {
    const chat = await fixtures.create();
    await db.update(chatEndpoints).set({ publicationMode: "explicit" }).where(eq(chatEndpoints.id, chat.endpointId));
    await runAtWork(chat);
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: chat.issueId, source: "chat:slack",
      wakeCommentId: chat.commentId, wakeCommentIds: [chat.commentId] } }).where(eq(heartbeatRuns.companyId, chat.companyId));
    vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    const worker = nativeChatProgressWork(db).register(coordinator, () => true);
    const idle = () => vi.waitFor(() => {
      expect(worker.reconciliationSnapshot().reconciled).toBe(true);
      expect(errors).toEqual([]);
    }, { timeout: 10_000 });
    try {
      await worker.ready;
      worker.invalidate(JSON.stringify({ companyId: chat.companyId }));
      await idle();
      // Change the row without publishing the company-wide notification.
      await db.update(chatEndpoints).set({ publicationMode: "automatic" }).where(eq(chatEndpoints.id, chat.endpointId));
      const hint = JSON.stringify({ companyId: chat.companyId, issueId: chat.issueId });
      const skipped = await sent(async () => {
        worker.invalidate(hint);
        await idle();
        worker.invalidate(hint);
        await idle();
      });
      expect(skipped.searches).toBe(0);
      const due = coordinator.nextWakeAt();
      expect(due).not.toBeNull();
      expect(due! - Date.now()).toBeGreaterThan(0);
      expect(due! - Date.now()).toBeLessThanOrEqual(60_000);
      const retried = await sent(async () => {
        await vi.advanceTimersByTimeAsync(due! - Date.now());
        await idle();
      });
      expect(retried.searches).toBe(1);
      expect(coordinator.nextWakeAt()).toBeNull();
      const rows = await db.select({ key: chatPublications.idempotencyKey }).from(chatPublications)
        .where(eq(chatPublications.companyId, chat.companyId));
      expect(rows.filter(row => row.key.includes(":native:"))).toHaveLength(1);
    } finally {
      await coordinator.stop();
    }
  });

  it("asks again after 60 seconds, should a wake ever get lost", async () => {
    const chat = await fixtures.create();
    await db.update(chatEndpoints).set({ publicationMode: "explicit" }).where(eq(chatEndpoints.id, chat.endpointId));
    await runAtWork(chat);
    const work = nativeChatProgressWork(db);
    await work.check(entry(chat));
    await db.update(chatEndpoints).set({ publicationMode: "automatic" }).where(eq(chatEndpoints.id, chat.endpointId));
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(Date.now() + 59_000);
    expect((await sent(() => work.check(entry(chat)))).searches).toBe(0);
    vi.setSystemTime(Date.now() + 2_000);
    expect((await sent(() => work.check(entry(chat)))).searches).toBe(1);
  });
});
