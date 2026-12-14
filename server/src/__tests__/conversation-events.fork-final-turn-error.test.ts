// test-budget:allow-standalone-db: fork-only caught RED (paperclip#1584); the owning suites (task-cold-open.test.ts, heartbeat/run-state.test.ts) are upstream files that fork cases may not extend
// Fork-only: Task Chat reopens older native runs through view=conversation. A final turn error
// (the runner's codex_error_notice: category and severity "error", turn scope, not recoverable) must survive that
// projection, so a run that stopped still says why after a reload. Retries, recoverable errors and session-scoped
// errors stay out, as ui task-chat isStatusNoticePayload treats them.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("conversation view keeps final turn errors", () => {
  let fixture: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), issueId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
  beforeAll(async () => {
    fixture = await startEmbeddedPostgresTestDatabase("conversation-final-turn-error-");
    db = createDb(fixture.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Final turn error", issuePrefix: `F${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", role: "engineer", adapterType: "codex_local" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Long task", identifier: `F${companyId.slice(0, 6)}-1`, issueNumber: 1 });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, runtimeMode: "native", status: "cancelled" });
  }, 30_000);
  afterAll(async () => { await fixture?.cleanup(); });

  it("returns the final turn error with the cancelled turn and leaves retries and non-final errors out", async () => {
    const notice = (seq: number, payload: Record<string, unknown>) => ({
      companyId, runId, agentId, seq, eventType: "provider.notice.recorded",
      payload: { prpEvent: { schema: "paperclip.prp.event.v1", eventType: "provider.notice.recorded", turnId: "turn-1",
        payload: { schema: "paperclip.provider.notice.v1", ...payload } } },
    });
    await db.insert(heartbeatRunEvents).values([
      notice(1, { category: "provider_retry", severity: "warning", scope: "turn", recoverable: true, summary: "Reconnecting" }),
      notice(2, { category: "error", severity: "error", scope: "turn", recoverable: true, summary: "recoverable" }),
      notice(3, { category: "error", severity: "error", scope: "session", recoverable: false, summary: "session scope" }),
      notice(4, { category: "warning", severity: "warning", scope: "turn", recoverable: true, summary: "generic warning" }),
      notice(5, { category: "error", severity: "error", scope: "turn", recoverable: false, userActionable: false,
        summary: "Pi stopped this turn because an extension blocked its request. Request blocked: cannot replay compacted history." }),
      { companyId, runId, agentId, seq: 6, eventType: "turn.cancelled",
        payload: { prpEvent: { schema: "paperclip.prp.event.v1", eventType: "turn.cancelled", turnId: "turn-1", payload: {} } } },
    ]);
    const service = createHeartbeatRunState(db);
    const conversation = await service.listEvents(runId, 0, 1000, true);
    expect(conversation.map(event => event.seq)).toEqual([5, 6]);
    expect(JSON.stringify(conversation[0].payload)).toContain("Pi stopped this turn because an extension blocked its request.");
    expect(await service.listEvents(runId)).toHaveLength(6);
  });
});
