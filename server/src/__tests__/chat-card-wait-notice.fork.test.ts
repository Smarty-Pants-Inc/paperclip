// Ours (fork-only): a chat turn that ends waiting on a card it made (a question or confirmation for the person), with no
// reply text after the person's message, leaves the chat silent: the card is the turn's only answer and the person may
// not see it. The product then posts one fixed line in the chat, written by code, that names the card(s) and links the
// person's inbox. Once per run; nothing when the run wrote a reply. The run-end callers ask for it ({ cardWaitNotice });
// the settlement itself stays a bounded read that writes no comment (upstream conversation-settlement-transfer.test.ts).
// The line is the system's, not the agent's: it never counts as the run's reply to a person's message.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { settleConversationTurnForRun } from "../services/agent-conversations.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a chat turn that ends waiting on its own card", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-card-wait-notice-");
    db = createDb(temporary.connectionString);
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true });
  }, 90_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  /** A chat whose run, woken by the person's message, succeeded after making `cards` and writing `reply` (or nothing). */
  async function turn(input: { cards: Array<{ title: string | null; kind: string }>; reply?: string }) {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    const prefix = `C${companyId.slice(0, 5).toUpperCase()}`;
    await db.insert(companies).values({ id: companyId, name: "Cards", issuePrefix: prefix });
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant", status: "idle", adapterType: "process" });
    const [chat] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: "local-board", conversationState: "active" }).returning();
    const [message] = await db.insert(issueComments).values({ companyId, issueId: chat!.id, authorUserId: "local-board",
      authorType: "user", body: "Set up the deploy for Friday", clientRequestId: randomUUID() }).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "succeeded", startedAt: new Date(),
      finishedAt: new Date(), contextSnapshot: { issueId: chat!.id, conversationSessionGeneration: chat!.conversationSessionGeneration,
        wakeCommentId: message!.id, commentId: message!.id } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, chat!.id));
    for (const card of input.cards) {
      await db.insert(issueThreadInteractions).values({ companyId, issueId: chat!.id, sourceRunId: runId, createdByAgentId: agentId,
        kind: card.kind, status: "pending", title: card.title, addresseeUserId: "local-board",
        payload: card.kind === "request_confirmation" ? { version: 1, prompt: "Proceed?" }
          : { version: 1, questions: [{ id: "q", prompt: "Which window?", options: [], selectionMode: "single", required: true, allowOther: true }] } });
    }
    if (input.reply) await db.insert(issueComments).values({ companyId, issueId: chat!.id, authorAgentId: agentId, authorType: "agent",
      createdByRunId: runId, body: input.reply });
    const notices = async () => (await db.select({ body: issueComments.body, authorType: issueComments.authorType })
      .from(issueComments).where(and(eq(issueComments.issueId, chat!.id), eq(issueComments.authorType, "system")))).map(row => row.body);
    const runComments = () => db.select({ body: issueComments.body, authorType: issueComments.authorType,
      authorAgentId: issueComments.authorAgentId }).from(issueComments).where(eq(issueComments.createdByRunId, runId));
    return { companyId, runId, agentId, prefix, chatId: chat!.id, notices, runComments };
  }

  it("posts one fixed line naming the cards and linking the person's inbox, once", async () => {
    const f = await turn({ cards: [{ title: "Pick a deploy window", kind: "ask_user_questions" }, { title: "Approve the rollout", kind: "request_confirmation" }] });
    expect(await settleConversationTurnForRun(db, f.companyId, f.runId, { cardWaitNotice: true })).toBe(true);
    expect(await settleConversationTurnForRun(db, f.companyId, f.runId, { cardWaitNotice: true })).toBe(true);
    const notices = await f.notices();
    expect(notices).toHaveLength(1);
    expect(notices[0]).toContain("“Pick a deploy window”");
    expect(notices[0]).toContain("“Approve the rollout”");
    expect(notices[0]).toContain(`(/${f.prefix}/inbox/mine)`);
    const [chat] = await db.select({ state: issues.conversationState }).from(issues).where(eq(issues.id, f.chatId));
    expect(chat?.state).toBe("waiting");
  });

  it("is the system's line, never the agent's reply: a later settle still finds no reply from the run", async () => {
    const f = await turn({ cards: [{ title: "Pick a deploy window", kind: "ask_user_questions" }] });
    await settleConversationTurnForRun(db, f.companyId, f.runId, { cardWaitNotice: true });
    expect(await f.runComments()).toEqual([expect.objectContaining({ authorType: "system", authorAgentId: null })]);
    // The settlement counts a reply only from the chat's agent: with the card answered, the run has no reply to settle on.
    await db.update(issueThreadInteractions).set({ status: "answered" }).where(eq(issueThreadInteractions.sourceRunId, f.runId));
    await db.update(issues).set({ conversationState: "active", status: "in_progress" }).where(eq(issues.id, f.chatId));
    expect(await settleConversationTurnForRun(db, f.companyId, f.runId, { cardWaitNotice: true })).toBe(false);
  });

  it("posts nothing unless a run-end caller asks for it (the settlement alone writes no comment)", async () => {
    const f = await turn({ cards: [{ title: "Pick a deploy window", kind: "ask_user_questions" }] });
    expect(await settleConversationTurnForRun(db, f.companyId, f.runId)).toBe(true);
    expect(await f.notices()).toEqual([]);
  });

  it("names an untitled card by what it asks", async () => {
    const f = await turn({ cards: [{ title: null, kind: "request_confirmation" }] });
    await settleConversationTurnForRun(db, f.companyId, f.runId, { cardWaitNotice: true });
    const notices = await f.notices();
    expect(notices).toHaveLength(1);
    expect(notices[0]).toContain("a confirmation");
  });

  it("posts nothing when the run wrote a reply", async () => {
    const f = await turn({ cards: [{ title: "Pick a deploy window", kind: "ask_user_questions" }], reply: "Two options are in the card." });
    expect(await settleConversationTurnForRun(db, f.companyId, f.runId, { cardWaitNotice: true })).toBe(true);
    expect(await f.notices()).toEqual([]);
  });
});
