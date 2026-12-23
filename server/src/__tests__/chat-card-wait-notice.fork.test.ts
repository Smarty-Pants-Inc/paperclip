// Ours (fork-only): a chat turn that ends waiting on a card it made for the chat's owner (a question or a confirmation),
// with no reply text after the person's message, leaves the chat silent: the card is the turn's only answer and the
// person may not see it. The product then posts one FIXED line, written by code, that says what kind of card waits and
// links the first such card in the chat. It never copies a card's text. Once per run; nothing when the run wrote a reply,
// when the turn did not succeed, or for a card that is not an actionable one for the owner (another person's or an
// agent's card, or one the person dismissed). A confirmation names no person, so the owner's chat is its addressee. The
// line is published like any new comment, and it is not history: a fresh session's handoff leaves it out. The run-end callers ask for it
// ({ cardWaitNotice }); the settlement itself stays a bounded read that writes no comment (upstream
// conversation-settlement-transfer.test.ts). The line is a system notice that is NOT one of the run's comments (no
// created_by_run_id): it never counts as the run's reply to a person's message, and run-comment readers do not see it.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, companies, createDb, heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { buildNativeSessionHandoff } from "../services/native-runtime/native-session-handoff.js";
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

  type Card = { title: string | null; kind: string; addresseeUserId?: string | null; dismissed?: boolean };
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
    const cardIds: string[] = [];
    for (const card of input.cards) {
      const [row] = await db.insert(issueThreadInteractions).values({ companyId, issueId: chat!.id, sourceRunId: runId, createdByAgentId: agentId,
        kind: card.kind, status: "pending", title: card.title, dismissedAt: card.dismissed ? new Date() : null,
        // A question addresses the chat's owner; a confirmation names no person (native request_human_input).
        addresseeUserId: card.addresseeUserId !== undefined ? card.addresseeUserId : card.kind === "ask_user_questions" ? OWNER : null,
        payload: card.kind === "request_confirmation" ? { version: 1, prompt: "Proceed?" }
          : { version: 1, questions: [{ id: "q", prompt: "Which window?", options: [], selectionMode: "single", required: true, allowOther: true }] } }).returning();
      cardIds.push(row!.id);
    }
    if (input.reply) await db.insert(issueComments).values({ companyId, issueId: chat!.id, authorAgentId: agentId, authorType: "agent",
      createdByRunId: runId, body: input.reply });
    const noticeRows = () => db.select({ id: issueComments.id, body: issueComments.body, presentation: issueComments.presentation })
      .from(issueComments).where(and(eq(issueComments.issueId, chat!.id), eq(issueComments.authorType, "system")));
    const notices = async () => (await noticeRows()).map(row => row.body);
    const runComments = () => db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.createdByRunId, runId));
    return { companyId, runId, agentId, prefix, chatId: chat!.id, cardIds, notices, noticeRows, runComments };
  }
  const settle = (f: { companyId: string; runId: string }, cardWaitNotice = true) =>
    settleConversationTurnForRun(db, f.companyId, f.runId, cardWaitNotice ? { cardWaitNotice } : {});

  it("posts one fixed line that names the kinds of card waiting and links the first card, once, with no card text", async () => {
    const f = await turn({ cards: [{ title: "Pick a deploy window", kind: "ask_user_questions" }, { title: "Approve the rollout", kind: "request_confirmation" }] });
    expect(await settle(f)).toBe(true);
    expect(await settle(f)).toBe(true);
    expect(await f.notices()).toEqual([
      `Waiting for you: a question and a confirmation in this chat. [Answer here](#interaction-${f.cardIds[0]}).`]);
    const [chat] = await db.select({ state: issues.conversationState }).from(issues).where(eq(issues.id, f.chatId));
    expect(chat?.state).toBe("waiting");
  });

  it("counts several cards of a kind, and leaves out cards that are not the owner's to answer", async () => {
    const f = await turn({ cards: [
      { title: "dismissed", kind: "ask_user_questions", dismissed: true },
      { title: "a", kind: "ask_user_questions" }, { title: "b", kind: "ask_user_questions" },
      { title: "for someone else", kind: "request_confirmation", addresseeUserId: "another-user" },
      { title: "not a question", kind: "suggest_tasks" },
    ] });
    await settle(f);
    expect(await f.notices()).toEqual([
      `Waiting for you: 2 questions in this chat. [Answer here](#interaction-${f.cardIds[1]}).`]);
  });

  it("counts a confirmation that names no person (a native confirmation): the chat's owner answers it", async () => {
    const f = await turn({ cards: [{ title: "Approve the rollout", kind: "request_confirmation" }] });
    await settle(f);
    expect(await f.notices()).toEqual([
      `Waiting for you: a confirmation in this chat. [Answer here](#interaction-${f.cardIds[0]}).`]);
  });

  it("posts nothing when the only card was dismissed", async () => {
    const f = await turn({ cards: [{ title: "Pick a deploy window", kind: "ask_user_questions", dismissed: true }] });
    await settle(f);
    expect(await f.notices()).toEqual([]);
  });

  it("is published like any new comment, under its own heading", async () => {
    const f = await turn({ cards: [{ title: "Pick a deploy window", kind: "ask_user_questions" }] });
    await settle(f);
    const [notice] = await f.noticeRows();
    const activity = await db.select({ action: activityLog.action, details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.entityId, f.chatId), eq(activityLog.action, "issue.comment_added")));
    expect({ heading: (notice?.presentation as { title?: string } | null)?.title,
      published: activity.some(row => (row.details as { commentId?: string } | null)?.commentId === notice?.id) })
      .toEqual({ heading: "Waiting for you", published: true });
  });

  it("is not history: a fresh session's handoff leaves it out", async () => {
    const f = await turn({ cards: [{ title: "Pick a deploy window", kind: "ask_user_questions" }] });
    await settle(f);
    expect(await f.notices()).toHaveLength(1);
    const handoff = await buildNativeSessionHandoff({ db, companyId: f.companyId, issueId: f.chatId, agentId: f.agentId,
      before: new Date(Date.now() + 60_000) });
    expect(handoff ?? "").toContain("Set up the deploy for Friday");
    expect(handoff ?? "").not.toContain("Waiting for you");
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
