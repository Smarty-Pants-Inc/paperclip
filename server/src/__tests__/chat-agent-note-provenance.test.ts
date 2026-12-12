// An agent's comment delivered as steering into a running
// GitHub review run must not end the run's GitHub request provenance.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, applyPendingMigrations, closeRegisteredClients, createDb, heartbeatRuns, issueComments, runIdentityContexts } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { seedGitHubReviewWait } from "./helpers/github-review-wait.js";
import { acceptSteeredIdentity, initializeRunIdentity, reserveSteeredIdentity } from "../services/run-identity.js";
import { chatRunSourceMessageId, chatRunSourceMessageIds } from "../services/chat-channels/run-origin.js";
import { HttpError } from "../errors.js";

const externalDatabaseUrl = process.env.PAPERCLIP_TEST_DATABASE_URL;
const support = externalDatabaseUrl ? { supported: true } : await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("an agent's comment during a GitHub bot run", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    if (externalDatabaseUrl) { await applyPendingMigrations(externalDatabaseUrl); db = createDb(externalDatabaseUrl); }
    else {
      database = await startEmbeddedPostgresTestDatabase("paperclip-agent-note-provenance-");
      db = createDb(database.connectionString);
    }
  }, 60_000);
  afterAll(async () => { if (externalDatabaseUrl) await closeRegisteredClients(externalDatabaseUrl); await database?.cleanup(); }, 60_000);

  const origin = async (run: Parameters<typeof chatRunSourceMessageId>[1]) => {
    try { return { messageId: await chatRunSourceMessageId(db, run, { provider: "github" }) }; }
    catch (error) { if (error instanceof HttpError && error.status === 403) return { forbidden: error.message }; throw error; }
  };
  const batchOrigin = async (run: Parameters<typeof chatRunSourceMessageId>[1]) => {
    const [result] = await chatRunSourceMessageIds(db, [run], { provider: "github" });
    return result && "forbidden" in result ? { forbidden: result.forbidden.message } : result;
  };

  it("keeps the GitHub request as the origin after another agent comments on the task mid-turn, and on the next run", async () => {
    const f = await seedGitHubReviewWait(db);
    await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, f.runId));
    const read = async (id: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;

    // Before the note: the run's origin is the GitHub request.
    expect(await origin(await read(f.runId))).toEqual({ messageId: f.commentId });

    // Another agent comments on the review task during the turn,
    // and the comment is delivered into the running run as steering.
    const noteAgentId = randomUUID(), noteId = randomUUID();
    await db.insert(agents).values({ id: noteAgentId, companyId: f.companyId, name: "Note agent", adapterType: "process" });
    await db.insert(issueComments).values({ id: noteId, companyId: f.companyId, issueId: f.issueId,
      authorType: "agent", authorAgentId: noteAgentId, body: "note" });
    const steered = await reserveSteeredIdentity(db, { companyId: f.companyId, runId: f.runId, issueId: f.issueId, messageId: noteId });
    expect(steered).not.toBeNull();
    await db.transaction(async (tx) => { await acceptSteeredIdentity(tx, steered!); });

    const afterNote = await read(f.runId);
    expect(afterNote.responsibleUserId).toBe("operator"); // the agent's note does not transfer authority
    expect(afterNote.activeIdentityContextId).toBe(steered!.id);
    const single = await origin(afterNote);
    const batch = await batchOrigin(afterNote);
    console.log("same run after the agent's note:", JSON.stringify({ single, batch }));

    // The next run on the task continues from the task's continuation context.
    const nextRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: nextRunId, companyId: f.companyId, agentId: f.agentId,
      nativeIssueId: f.issueId, status: "running" });
    await initializeRunIdentity(db, { companyId: f.companyId, runId: nextRunId, issueId: f.issueId,
      parentRunId: f.runId, responsibleUserId: "operator", cause: "retry" });
    const next = await origin(await read(nextRunId));
    console.log("next run on the task:", JSON.stringify(next));

    expect(single).toEqual({ messageId: f.commentId });
    expect(batch).toEqual({ messageId: f.commentId });
    expect(next).toEqual({ messageId: f.commentId });
  });

  // What the requester check refuses, after the change: a person other than the run's responsible
  // user cannot carry the GitHub request's rights, an agent's comment from another task is not passed
  // over, and an agent's comment never becomes a GitHub request by itself.
  it("still refuses a non-requester's message, another task's agent comment, and an agent comment with no request beneath it", async () => {
    const f = await seedGitHubReviewWait(db);
    const noteAgentId = randomUUID();
    await db.insert(agents).values({ id: noteAgentId, companyId: f.companyId, name: "Other agent", adapterType: "process" });
    const otherTask = await seedGitHubReviewWait(db, { companyId: f.companyId, agentId: f.agentId });
    const intruderMessage = randomUUID(), otherTaskNote = randomUUID(), rootNote = randomUUID();
    await db.insert(issueComments).values([
      { id: intruderMessage, companyId: f.companyId, issueId: f.issueId, authorUserId: "intruder", body: "Do it as me" },
      { id: otherTaskNote, companyId: f.companyId, issueId: otherTask.issueId, authorType: "agent", authorAgentId: noteAgentId, body: "note" },
      { id: rootNote, companyId: f.companyId, issueId: f.issueId, authorType: "agent", authorAgentId: noteAgentId, body: "note" },
    ]);
    const contextFor = async (messageId: string, parentContextId: string | null) => {
      const runId = randomUUID(), contextId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId,
        nativeIssueId: f.issueId, responsibleUserId: "operator", status: "running" });
      await db.insert(runIdentityContexts).values({ id: contextId, companyId: f.companyId, runId, revision: 1,
        responsibleUserId: "operator", messageId, parentContextId, cause: "test", correlationId: `test:${messageId}`, status: "accepted" });
      await db.update(heartbeatRuns).set({ activeIdentityContextId: contextId }).where(eq(heartbeatRuns.id, runId));
      return (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
    };
    const cases = {
      intruder: await contextFor(intruderMessage, f.activeIdentityContextId),
      otherTaskNote: await contextFor(otherTaskNote, f.activeIdentityContextId),
      rootNote: await contextFor(rootNote, null),
    };
    const results: Record<string, unknown> = {};
    for (const [name, run] of Object.entries(cases)) results[name] = { single: await origin(run), batch: await batchOrigin(run) };
    console.log("requester check:", JSON.stringify(results));
    const refused = { forbidden: "Chat requester provenance changed" };
    expect(results).toEqual({
      intruder: { single: refused, batch: refused },
      otherTaskNote: { single: refused, batch: refused },
      rootNote: { single: refused, batch: refused },
    });
  });
});
