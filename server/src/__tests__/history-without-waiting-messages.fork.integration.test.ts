// Fork: a new conversation gets the task's history. Another person's message that still waits for a run of its own isn't history yet:
// the run that opens could act on it for the wrong person, and its author's run would do it again. Real PostgreSQL and the history as
// it is built for the model.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { buildNativeSessionHandoff } from "../services/native-runtime/native-session-handoff.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("the history of a new conversation, while another person's message waits", () => {
  const h = createAttentionServiceHarness();
  const her = "her", colleague = "colleague";

  async function open(where: "task" | "chat", said: Array<[author: string, body: string]>) {
    const { db } = h, { companyId, workerId: agentId } = await h.seedCompany();
    const [row] = await db.insert(issues).values({ companyId, title: "Books", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: her,
      ...(where === "chat" ? { conversationAgentId: agentId, conversationUserId: her, conversationState: "active" as const } : {}) }).returning();
    const issueId = row!.id, start = Date.now() - 60_000;
    const ids: Record<string, string> = {};
    for (const [n, [author, body]] of said.entries()) {
      ids[body] = randomUUID();
      await db.insert(issueComments).values({ id: ids[body], companyId, issueId, authorType: "user", authorUserId: author, body, createdAt: new Date(start + n * 1_000) });
    }
    const run = { companyId, agentId, responsibleUserId: her, contextSnapshot: { issueId } };
    const [cut] = await db.insert(heartbeatRuns).values({ ...run, status: "failed", createdAt: new Date(start) }).returning();
    const [retry] = await db.insert(heartbeatRuns).values({ ...run, status: "running", retryOfRunId: cut!.id, createdAt: new Date(start + 30_000) }).returning();
    const wait = async (body: string) => (await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: colleague,
      payload: { issueId, commentId: ids[body] } }).returning())[0]!.id;
    /** The person's messages in the history, first word first. */
    const history = async (runId = retry!.id, takenIn: string[] = []) => {
      const text = await buildNativeSessionHandoff({ db, companyId, issueId, agentId, before: new Date(), openingRun: { id: runId, takenIn: () => takenIn } });
      const entries: Array<{ kind: string; body: string }> = text ? JSON.parse(text.split("\n").at(-1)!).entries : [];
      return { first: entries.find(entry => entry.kind === "original_request")?.body,
        all: entries.filter(entry => ["original_request", "message"].includes(entry.kind)).map(entry => entry.body).sort() };
    };
    return { db, ids, run, start, wait, history };
  }

  it.each(["task", "chat"] as const)("leaves it out until its author's run has it, then has it once: %s", async where => {
    const f = await open(where, [[her, "Check March."], [colleague, "Pay the invoice."]]);
    const wake = await f.wait("Pay the invoice.");
    expect(await f.history()).toEqual({ first: "Check March.", all: ["Check March."] });
    await f.db.update(agentWakeupRequests).set({ status: "completed" }).where(eq(agentWakeupRequests.id, wake));
    const [later] = await f.db.insert(heartbeatRuns).values({ ...f.run, status: "running" }).returning();
    expect(await f.history(later!.id)).toEqual({ first: "Check March.", all: ["Check March.", "Pay the invoice."] });
  });

  it("starts with her own word when the waiting message is the first of the task", async () => {
    const f = await open("task", [[colleague, "Pay the invoice."], [her, "Check March."], [her, "And April."]]);
    await f.wait("Pay the invoice.");
    expect(await f.history()).toEqual({ first: "Check March.", all: ["And April.", "Check March."] });
  });

  it("keeps a message that this run was started with", async () => {
    const f = await open("task", [[her, "Check March."], [colleague, "Pay the invoice."]]);
    await f.wait("Pay the invoice.");
    expect((await f.history(undefined, [f.ids["Pay the invoice."]!])).all).toEqual(["Check March.", "Pay the invoice."]);
  });

  it("keeps a colleague's message that nothing waits for, and her own that waits", async () => {
    const f = await open("task", [[her, "Check March."], [colleague, "The invoice is paid."], [her, "And April."]]);
    await f.wait("And April.");
    expect((await f.history()).all).toEqual(["And April.", "Check March.", "The invoice is paid."]);
  });
});
