// test-budget:allow-standalone-db: fork-only caught RED (paperclip#2037); the owning suites (task-cold-open.test.ts, heartbeat/run-state.test.ts) are upstream files that fork cases may not extend
// Fork-only: Task Chat reopens older native runs through view=conversation. The server holds back the end of a streamed
// message that could still grow into a secret, and settles it on the next terminal event as an output tail. When a
// transport fails, the session's end can be that event (session.failed before turn.failed): it must survive the
// projection, or the message reads "Checked " where it said "Checked check_status.".
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("conversation view keeps a message's settled end", () => {
  let fixture: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), issueId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
  beforeAll(async () => {
    fixture = await startEmbeddedPostgresTestDatabase("conversation-held-tail-");
    db = createDb(fixture.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Held tail", issuePrefix: `H${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", role: "engineer", adapterType: "codex_local" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", identifier: `H${companyId.slice(0, 6)}-1`, issueNumber: 1 });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, runtimeMode: "native", status: "failed" });
  }, 30_000);
  afterAll(async () => { await fixture?.cleanup(); });

  it("returns a session's end that settles a message's held end, and leaves a bare one out", async () => {
    const event = (seq: number, eventType: string, payload: Record<string, unknown>, itemId?: string) => ({
      companyId, runId, agentId, seq, eventType,
      payload: { prpEvent: { schema: "paperclip.prp.event.v1", eventType, turnId: "turn-1", ...(itemId ? { itemId } : {}), payload } },
    });
    await db.insert(heartbeatRunEvents).values([
      event(1, "item.delta", { itemId: "message-1", kind: "agentMessage", channel: "progress", text: "Checked " }, "message-1"),
      event(2, "session.failed", { error: { message: "transport closed" }, outputTails: [
        { itemId: "message-1", payload: { itemId: "message-1", kind: "agentMessage", channel: "progress", text: "check_status." } },
      ] }),
      event(3, "turn.failed", { error: { message: "transport closed" } }),
      event(4, "session.failed", { error: { message: "again" } }),
    ]);
    const conversation = await createHeartbeatRunState(db).listEvents(runId, 0, 1000, true);
    expect(conversation.map(row => row.seq)).toEqual([1, 2, 3]);
    expect(JSON.stringify(conversation[1]!.payload)).toContain("check_status.");
  });
});
