// Ours (fork-only): a chat turn that ends waiting on a card it made for the chat's owner (a question or a confirmation),
// with no reply text after the person's message, leaves the chat silent: the card is the turn's only answer and the
// person may not see it. The product then posts one FIXED line, written by code, that says what kind of card waits and
// links the person's inbox. It never copies a card's text. Once per run; nothing when the run wrote a reply, when the
// turn did not succeed, or for a card that is not an actionable one for the owner. The run-end callers ask for it
// ({ cardWaitNotice }); the settlement itself stays a bounded read that writes no comment (upstream
// conversation-settlement-transfer.test.ts). The line is a system notice that is NOT one of the run's comments (no
// created_by_run_id): it never counts as the run's reply to a person's message, and run-comment readers do not see it.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { settleConversationTurnForRun } from "../services/agent-conversations.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const OWNER = "local-board";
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

  type Card = { title: string | null; kind: string; addresseeUserId?: string | null };
  /** A chat whose run, woken by the owner's message, ended (`status`) after making `cards` and writing `reply` (or nothing). */
  async function turn(input: { cards: Card[]; reply?: string; status?: "succeeded" | "failed"; errorCode?: string }) {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    const prefix = `C${companyId.slice(0, 5).toUpperCase()}`;
    await db.insert(companies).values({ id: companyId, name: "Cards", issuePrefix: prefix });
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant", status: "idle", adapterType: "process" });
    const [chat] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: OWNER, conversationState: "active" }).returning();
    const [message] = await db.insert(issueComments).values({ companyId, issueId: chat!.id, authorUserId: OWNER,
      authorType: "user", body: "Set up the deploy for Friday", clientRequestId: randomUUID() }).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: input.status ?? "succeeded",
      errorCode: input.errorCode ?? null, startedAt: new Date(), finishedAt: new Date(),
      contextSnapshot: { issueId: chat!.id, conversationSessionGeneration: chat!.conversationSessionGeneration,
        wakeCommentId: message!.id, commentId: message!.id } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, chat!.id));
    for (const card of input.cards) {
      await db.insert(issueThreadInteractions).values({ companyId, issueId: chat!.id, sourceRunId: runId, createdByAgentId: agentId,
        kind: card.kind, status: "pending", title: card.title,
        addresseeUserId: card.addresseeUserId === undefined ? OWNER : card.addresseeUserId,
        payload: card.kind === "request_confirmation" ? { version: 1, prompt: "Proceed?" }
          : { version: 1, questions: [{ id: "q", prompt: "Which window?", options: [], selectionMode: "single", required: true, allowOther: true }] } });
    }
    if (input.reply) await db.insert(issueComments).values({ companyId, issueId: chat!.id, authorAgentId: agentId, authorType: "agent",
      createdByRunId: runId, body: input.reply });
    const notices = async () => (await db.select({ body: issueComments.body })
      .from(issueComments).where(and(eq(issueComments.issueId, chat!.id), eq(issueComments.authorType, "system")))).map(row => row.body);
    const runComments = () => db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.createdByRunId, runId));
    return { companyId, runId, agentId, prefix, chatId: chat!.id, notices, runComments };
  }
  const settle = (f: { companyId: string; runId: string }, cardWaitNotice = true) =>
    settleConversationTurnForRun(db, f.companyId, f.runId, cardWaitNotice ? { cardWaitNotice } : {});

  it("posts one fixed line that names the kinds of card waiting and links the inbox, once, with no card text", async () => {
    const f = await turn({ cards: [{ title: "Pick a deploy window", kind: "ask_user_questions" }, { title: "Approve the rollout", kind: "request_confirmation" }] });
    expect(await settle(f)).toBe(true);
    expect(await settle(f)).toBe(true);
    expect(await f.notices()).toEqual([
      `Waiting for you: a question and a confirmation in this chat. Answer in your inbox: [Mine](/${f.prefix}/inbox/mine).`]);
    const [chat] = await db.select({ state: issues.conversationState }).from(issues).where(eq(issues.id, f.chatId));
    expect(chat?.state).toBe("waiting");
  });

  it("counts several cards of a kind, and leaves out cards that are not the owner's to answer", async () => {
    const f = await turn({ cards: [
      { title: "a", kind: "ask_user_questions" }, { title: "b", kind: "ask_user_questions" },
      { title: "for someone else", kind: "request_confirmation", addresseeUserId: "another-user" },
      { title: "not a question", kind: "suggest_tasks" },
    ] });
    await settle(f);
    expect(await f.notices()).toEqual([
      `Waiting for you: 2 questions in this chat. Answer in your inbox: [Mine](/${f.prefix}/inbox/mine).`]);
  });

  it("is not one of the run's comments: run-comment readers and the reply checks never see it", async () => {
    const f = await turn({ cards: [{ title: "Pick a deploy window", kind: "ask_user_questions" }] });
    await settle(f);
    expect(await f.notices()).toHaveLength(1);
    expect(await f.runComments()).toEqual([]);
  });

  it("posts nothing when the run wrote a reply", async () => {
    const f = await turn({ cards: [{ title: "Pick a deploy window", kind: "ask_user_questions" }], reply: "Two options are in the card." });
    expect(await settle(f)).toBe(true);
    expect(await f.notices()).toEqual([]);
  });

  it("posts nothing unless a run-end caller asks for it (the settlement alone writes no comment)", async () => {
    const f = await turn({ cards: [{ title: "Pick a deploy window", kind: "ask_user_questions" }] });
    expect(await settle(f, false)).toBe(true);
    expect(await f.notices()).toEqual([]);
  });

  it("posts nothing for a turn that did not succeed (a model-selection failure that parks the chat)", async () => {
    const f = await turn({ cards: [{ title: "Pick a deploy window", kind: "ask_user_questions" }], status: "failed",
      errorCode: "pi_model_provider_required" });
    await settle(f);
    expect(await f.notices()).toEqual([]);
  });
});
