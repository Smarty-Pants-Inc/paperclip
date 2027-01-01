import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, agentWakeupRequests, heartbeatRuns, principalPermissionGrants } from "@paperclipai/db";
import { reconcileTaskChatRetryReceipts, requestTaskRetry } from "../../services/task-retry.js";
import { describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createRetryFixtures } from "./retry-fixtures.js";

describeEmbeddedPostgres("an agent's Retry on a task from a connected chat", () => {
  const h = createChatChannelHarness();
  const fixtures = createRetryFixtures(h, createGitHubHarness(h));

  /** Another agent of the company, with a Retry grant that the person saved, and its press for that person. */
  async function pressedByGrant(companyId: string, forUserId: string) {
    const [agent] = await h.db.insert(agents).values({ companyId, name: "Helper", role: "engineer", status: "active",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    const [grant] = await h.db.insert(principalPermissionGrants).values({ companyId, principalType: "agent", principalId: agent!.id,
      permissionKey: "tasks:retry", grantedByUserId: forUserId }).returning();
    const [run] = await h.db.insert(heartbeatRuns).values({ companyId, agentId: agent!.id, status: "running", responsibleUserId: forUserId,
      startedAt: new Date(), contextSnapshot: {} }).returning();
    return { kind: "agent" as const, agentId: agent!.id, runId: run!.id, forUserId, basis: "grant" as const, grantId: grant!.id };
  }
  const takeBack = (grantId: string) => h.db.delete(principalPermissionGrants).where(eq(principalPermissionGrants.id, grantId));
  const startedBy = (companyId: string, requestId: string) => h.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${requestId}`));

  it.each([["stands", true], ["was taken back before the chat admitted it", false]] as const)(
    "a failed review starts again when the grant %s", async (_what, stands) => {
      const f = await fixtures.currentGitHubTaskRetryFixture();
      try {
        const companyId = f.fixture.companyId, pressedBy = await pressedByGrant(companyId, "owner-user");
        const request = await requestTaskRetry({ db: h.db, companyId, issueId: f.issue.id, actorId: "owner-user", actorSource: "board_key",
          observedRunId: f.runId, idempotencyKey: randomUUID(), pressedBy, prepareChatRetry: f.service.prepareFailedChatRunRetry });
        expect(request).toMatchObject({ accepted: true, chatActionId: expect.any(String) });
        if (!stands) await takeBack(pressedBy.grantId);
        expect(await f.service.processFailedChatRunRetry(request.chatActionId!)).toMatchObject({ status: stands ? "queued" : "failed" });
        await reconcileTaskChatRetryReceipts(h.db, { companyId });
        const runs = await startedBy(companyId, request.requestId!);
        expect(runs).toHaveLength(stands ? 1 : 0);
        if (stands) expect(runs[0]!.contextSnapshot).toMatchObject({ taskRetryPressedBy: { kind: "agent", agentId: pressedBy.agentId } });
      } finally { await f.service.shutdown(); }
    });

  it.each([["stands", true], ["was taken back before it was admitted", false]] as const)(
    "a message that was saved behind an ended review goes on when the grant %s", async (_what, stands) => {
      const f = await fixtures.successfulGitHubQueuedInputFixture();
      try {
        const companyId = f.fixture.companyId, pressedBy = await pressedByGrant(companyId, f.input.actorId);
        const request = await requestTaskRetry({ ...f.input, pressedBy });
        expect(request.accepted).toBe(true);
        if (!stands) await takeBack(pressedBy.grantId);
        await reconcileTaskChatRetryReceipts(h.db, { companyId });
        const [saved] = await h.readAgentWakeupRequestsById(f.pending!.id);
        expect(Boolean(saved!.runId)).toBe(stands);
        if (!stands) {
          const [receipt] = await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, request.requestId!));
          expect(receipt!.status).toBe("failed");
          expect(saved!.status, "the message itself goes on waiting").toBe("deferred_issue_execution");
        }
      } finally { await f.service.shutdown(); }
    });
});
