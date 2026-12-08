import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb,
  heartbeatRuns, issueComments, issues,
} from "@paperclipai/db";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { settleProviderReturnedStopInput } from "../services/person-stop-before-turn.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const postgres = await getEmbeddedPostgresTestSupport();

describe.skipIf(!postgres.supported)("Smarty person Stop hand-back order", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-person-stop-order-");
    db = createDb(database.connectionString);
  }, 120_000);

  afterAll(async () => {
    try { await db?.$client.end({ timeout: 1 }); }
    finally { await database?.cleanup(); }
  });

  it.each([
    { scenario: "late provider receipt for the earlier message", providerFirst: true, prefix: "RPS" },
    { scenario: "late provider receipt for a newer manually steered message", providerFirst: false, prefix: "RPQ" },
  ])("keeps send order with a $scenario", async ({ providerFirst, prefix }) => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const ownerId = `owner-${randomUUID()}`, otherId = `other-${randomUUID()}`;
    await db.insert(companies).values({ id: companyId, name: "Stop Order", issuePrefix: prefix });
    await db.insert(authUsers).values([ownerId, otherId].map(id => ({
      id, name: id, email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date(),
    })));
    await db.insert(companyMemberships).values([ownerId, otherId].map(principalId => ({
      companyId, principalType: "user", principalId, status: "active", membershipRole: "operator",
    })));
    await db.insert(agents).values({ id: agentId, companyId, name: "Owner", role: "engineer", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, identifier: `${prefix}-1`, title: "Stop order",
      status: "in_progress", responsibleUserId: ownerId, assigneeAgentId: agentId });

    const idPrefix = randomUUID().split("-").slice(0, 4).join("-");
    const commentId = (suffix: number) => `${idPrefix}-${String(suffix).padStart(12, "0")}`;
    const heardId = commentId(1), queuedId = commentId(2), providerReturnedId = commentId(3), afterStopId = commentId(4);
    const sentAt = Date.now() - 180_000;
    await db.insert(issueComments).values([
      { id: heardId, companyId, issueId, authorType: "user", authorUserId: ownerId,
        body: "Already heard", createdAt: new Date(sentAt) },
      { id: providerReturnedId, companyId, issueId, authorType: "user", authorUserId: ownerId,
        body: "Provider-queued message", createdAt: new Date(sentAt + (providerFirst ? 60_000 : 120_000)) },
      { id: queuedId, companyId, issueId, authorType: "user", authorUserId: ownerId,
        body: "Paperclip-queued message", createdAt: new Date(sentAt + (providerFirst ? 120_000 : 60_000)) },
    ]);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, scopeKind: "issue", issueId,
      invocationSource: "assignment", status: "queued",
      contextSnapshot: { issueId, wakeCommentIds: [heardId, queuedId, providerReturnedId] },
      resultJson: { queuedSteeringAcknowledgements: {
        [heardId]: { status: "acknowledged", turnId: "heard-before-stop" },
        [providerReturnedId]: { status: "acknowledged", turnId: "provider-queued-before-stop" },
      } },
    });
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));

    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: ownerId, companyIds: [companyId], source: "session", isInstanceAdmin: false };
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use(errorHandler);
    const stopped = await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).expect(200);
    expect(stopped.body.resultJson.personStop.returned).toEqual([queuedId]);
    expect(stopped.body.resultJson.personStop.requestedAt).toEqual(expect.any(String));

    const afterStopAt = new Date(Date.parse(stopped.body.resultJson.personStop.requestedAt) + 60_000);
    await db.insert(issueComments).values({ id: afterStopId, companyId, issueId,
      authorType: "user", authorUserId: otherId, body: "New message after Stop", createdAt: afterStopAt });
    const [stoppedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const receipt = [providerReturnedId, afterStopId];
    await settleProviderReturnedStopInput(db, stoppedRun!, receipt);
    await settleProviderReturnedStopInput(db, stoppedRun!, receipt);

    const wakes = (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, agentId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)))
      .filter(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(afterStopId));
    expect(wakes).toHaveLength(1);
    expect(wakes[0]).toMatchObject({ status: "deferred_issue_execution", requestedByActorId: otherId });
    const [settledRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(settledRun?.resultJson?.personStopReadmitted).toEqual({ [afterStopId]: wakes[0]!.id });
    expect(settledRun?.resultJson?.personStop).toMatchObject({
      userId: ownerId,
      returned: providerFirst ? [providerReturnedId, queuedId] : [queuedId, providerReturnedId],
    });
    const comments = await db.select({ id: issueComments.id, authorUserId: issueComments.authorUserId })
      .from(issueComments).where(eq(issueComments.issueId, issueId));
    expect(comments).toHaveLength(4);
    expect(comments).toEqual(expect.arrayContaining([
      ...[heardId, providerReturnedId, queuedId].map(id => ({ id, authorUserId: ownerId })),
      { id: afterStopId, authorUserId: otherId },
    ]));
  });
});
