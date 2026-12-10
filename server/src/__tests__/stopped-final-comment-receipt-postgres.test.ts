import { randomUUID } from "node:crypto";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import type { RunPresentationDecision } from "@paperclipai/shared";
import { asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { nativeFinalReplyKey } from "../services/heartbeat-run-summary.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { issueService } from "../services/issues.js";
import { nativeSha256 } from "../services/native-runtime/canonical.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("stopped final comment receipt (PostgreSQL)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    // This helper allocates a fresh database even under the shared CI Postgres server.
    database = await startEmbeddedPostgresTestDatabase("stopped-final-comment-receipt-");
    db = createDb(database.connectionString);
    await instanceSettingsService(db).getGeneral();
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });

  it("projects only the selected native stop marker, not a same-text saved reply from the same run", async () => {
    const [company] = await db.insert(companies).values({ name: "Stop receipt test", issuePrefix: "STOP" }).returning();
    const companyId = company.id;
    const [agent] = await db.insert(agents).values({
      companyId, name: "Pi", adapterType: "paperclip_runner", adapterConfig: { provider: "acpx", acpxAgent: "pi" },
    }).returning();
    const agentId = agent.id;
    const [issue] = await db.insert(issues).values({ companyId, title: "Pi conversation", assigneeAgentId: agentId }).returning();
    const issueId = issue.id;
    const runId = randomUUID();
    const normalizedSessionId = randomUUID();
    const sourceInstanceId = randomUUID();
    const ownerCommentId = randomUUID();
    const markerCommentId = randomUUID();
    const userId = randomUUID();
    const body = "Stopped.";
    const priorAt = new Date("2026-01-01T00:00:01Z");
    const stopAt = new Date("2026-01-01T00:00:02Z");
    const finalAt = new Date("2026-01-01T00:00:03Z");
    const finishedAt = new Date("2026-01-01T00:00:04Z");
    const canary = randomUUID();

    function completedItem(sourceSeq: number, turnId: string, itemId: string, at: Date) {
      const prpEvent = {
        schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner",
        sourceInstanceId, sourceSeq, sourceEventId: randomUUID(), runId, normalizedSessionId,
        turnId, itemId, eventType: "item.completed", priority: 1, emittedAt: at.toISOString(),
        payload: { kind: "agentMessage", channel: "final", text: body },
      } as const;
      return {
        companyId, runId, agentId, seq: sourceSeq, eventType: prpEvent.eventType, createdAt: at,
        sourceInstanceId, sourceSeq, sourceEventId: prpEvent.sourceEventId,
        protocolSchemaVersion: prpEvent.schemaVersion, sourcePayloadSha256: nativeSha256(prpEvent),
        payload: { prpEvent },
      };
    }

    const prior = completedItem(1, "prior-turn", "authored-reply", priorAt);
    const marker = completedItem(2, "stopped-turn", "stopped-turn:stopped", finalAt);
    const resultFor = (commentId: string, sourceEventId: string) => ({
      personStop: { requestedAt: stopAt.toISOString(), userId },
      presentationDecision: {
        schema: "paperclip.run_presentation_decision.v1", resolverVersion: "2",
        chosenSource: "final_agent_message", commentAction: "create", commentId, sourceEventId,
        activityDisposition: "collapse", reasonCodes: ["latest_non_empty_completed_final_agent_message"],
      } satisfies RunPresentationDecision,
      unrelatedRecoveryData: `${canary}:${"x".repeat(128 * 1024)}`,
    });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, scopeKind: "issue", issueId, nativeIssueId: issueId,
      nativeSessionId: normalizedSessionId, runnerInstanceId: sourceInstanceId, driverKind: "acpx_runtime",
      runtimeMode: "native", status: "succeeded", finishedAt,
      resultJson: resultFor(markerCommentId, marker.sourceEventId),
    });
    const authoredByRun = { companyId, issueId, authorType: "agent", authorAgentId: agentId, createdByRunId: runId, body } as const;
    await db.insert(issueComments).values([
      { ...authoredByRun, id: ownerCommentId, createdAt: priorAt, clientRequestId: nativeFinalReplyKey(runId, prior.payload.prpEvent.itemId) },
      { ...authoredByRun, id: markerCommentId, createdAt: finalAt },
    ]);
    await db.insert(heartbeatRunEvents).values(prior);

    const service = issueService(db);
    const storedRows = () => Promise.all([
      // Include result_json in the fingerprint without transferring the blob.
      db.select({ fingerprint: sql<string>`md5(to_jsonb(${heartbeatRuns})::text)` })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)),
      db.select().from(issueComments).where(eq(issueComments.issueId, issueId)).orderBy(asc(issueComments.id)),
      db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq)),
      db.select().from(issues).where(eq(issues.id, issueId)),
    ]);

    async function readWithoutRunBlob<T>(read: () => Promise<T>): Promise<T> {
      // Observe values actually decoded from PostgreSQL, before Drizzle or the service maps them.
      const transform = db.$client.options.transform.value;
      const original = transform.from;
      let sawCommentBody = false;
      let sawResultBlob = false;
      transform.from = (value: unknown, column) => {
        sawCommentBody ||= value === body;
        sawResultBlob ||= JSON.stringify(value)?.includes(canary) === true;
        return original ? original(value, column) : value;
      };
      try {
        const result = await read();
        expect(sawCommentBody).toBe(true);
        expect(sawResultBlob).toBe(false);
        return result;
      } finally {
        transform.from = original;
      }
    }

    async function expectReceipts(expected?: { runId: string; commentId: string; sourceEventId: string }) {
      const before = await storedRows();
      const ownerComment = await readWithoutRunBlob(() => service.getComment(ownerCommentId));
      const markerComment = await readWithoutRunBlob(() => service.getComment(markerCommentId));
      const listed = await readWithoutRunBlob(() => service.listComments(issueId, { companyId, order: "asc" }));
      expect(await storedRows()).toEqual(before);
      const savedIdentity = { companyId, issueId, createdByRunId: runId, body };
      expect(ownerComment).toMatchObject({ ...savedIdentity, id: ownerCommentId });
      expect(markerComment).toMatchObject({ ...savedIdentity, id: markerCommentId });
      expect(listed.map(comment => comment.id)).toEqual([ownerCommentId, markerCommentId]);
      for (const comment of [ownerComment, listed[0]]) expect(comment).not.toHaveProperty("stoppedFinalReceipt");
      for (const comment of [markerComment, listed[1]]) {
        if (expected) expect(comment).toHaveProperty("stoppedFinalReceipt", expected);
        else expect(comment).not.toHaveProperty("stoppedFinalReceipt");
      }
    }

    await expectReceipts(); // The selected event has not reached storage yet.
    await db.insert(heartbeatRunEvents).values(marker);
    await expectReceipts({ runId, commentId: markerCommentId, sourceEventId: marker.sourceEventId });

    // Selecting the earlier authored final must not relabel its saved reply, even with the stop item present.
    await db.update(heartbeatRuns).set({ resultJson: resultFor(ownerCommentId, prior.sourceEventId) }).where(eq(heartbeatRuns.id, runId));
    await expectReceipts();
  });
});
