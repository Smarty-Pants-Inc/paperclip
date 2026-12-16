// Ours (fork-only): a reply does not settle a person's chat message that a Pi run only
// had acknowledged. Pi may lose a steer before it enters the conversation, so the
// message stays owed until the run's Pi userMessage entry for it exists.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { conversationOwedInputs } from "../services/conversation-owed-input.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("chat input a Pi run only had acknowledged", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("owed-input-pi-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  async function steeredAndAnswered(provider: "pi_rpc" | "codex") {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Owed input", issuePrefix: `P${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat", adapterType: "paperclip_runner", status: "idle" });
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: "person", conversationState: "active", conversationSessionGeneration: 1 }).returning();
    const [first, steered] = await db.insert(issueComments).values([
      { companyId, issueId: issue!.id, authorUserId: "person", authorType: "user", body: "First message",
        createdAt: new Date("2026-08-22T15:00:00Z") },
      { companyId, issueId: issue!.id, authorUserId: "person", authorType: "user", body: "Also do this",
        createdAt: new Date("2026-08-22T15:02:00Z") },
    ]).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issue!.id, runtimeMode: "native",
      scopeKind: "issue", status: "succeeded", startedAt: new Date("2026-08-22T15:01:00Z"), finishedAt: new Date("2026-08-22T15:05:00Z"),
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: provider } } },
      contextSnapshot: { issueId: issue!.id, conversationSessionGeneration: 1, wakeCommentId: first!.id, wakeCommentIds: [first!.id] },
      resultJson: { queuedSteeringAcknowledgements: { [steered!.id]: { status: "acknowledged", queueId: randomUUID(), turnId: "turn-1",
        acknowledgedAt: "2026-08-22T15:02:30.000Z", afterEventSeq: 3 } } } });
    await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorAgentId: agentId, authorType: "agent",
      createdByRunId: runId, body: "Here is the answer", createdAt: new Date("2026-08-22T15:04:00Z") });
    return { companyId, agentId, runId, issueId: issue!.id, steeredId: steered!.id };
  }
  const owed = async (f: { companyId: string; issueId: string }) =>
    (await conversationOwedInputs(db, f.companyId, [f.issueId])).get(f.issueId)?.commentId;

  it("keeps the message owed after a reply when Pi never entered it", async () => {
    const f = await steeredAndAnswered("pi_rpc");
    expect(await owed(f)).toBe(f.steeredId);
  });

  it("settles it once the run has Pi's userMessage entry for it", async () => {
    const f = await steeredAndAnswered("pi_rpc");
    const sourceEventId = randomUUID();
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 1,
      eventType: "item.started", stream: "system", level: "info", sourceEventId,
      payload: { prpEvent: { eventType: "item.started", turnId: "turn-1", itemId: `turn-1:input:${f.steeredId}`, sourceEventId,
        payload: { kind: "userMessage", content: [] } } } } as any);
    expect(await owed(f)).toBeUndefined();
  });

  it("is unchanged for another provider: its acknowledged steer is settled by the reply", async () => {
    const f = await steeredAndAnswered("codex");
    expect(await owed(f)).toBeUndefined();
  });
});
