// A company that never ran an agent can still hold tool reviews: a person tries a connected tool in the Test tab.
// Deleting such a company must disarm its review timers. A company with a run is refused, and its timers must go on.
// Upstream's two cases in tool-gateway-service.test.ts delete a company with a run, which the fork refuses.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import {
  agents, companies, companyMemberships, heartbeatRuns, toolActionRequests, toolCallEvents, toolCatalogEntries, toolInvocations, toolPolicies,
} from "@paperclipai/db";
import { companyRoutes } from "../routes/companies.js";
import { configureAgentLifecycle } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { idleWorkSnapshot } from "../services/task-admission.js";
import { commitToolActionReview } from "../services/tool-action-review.js";
import { registerToolReviewExpiryWork } from "../services/tool-review-expiry-work.js";
import { registerToolReviewRecoveryWork } from "../services/tool-review-recovery-work.js";
import { writeToolReviewChange } from "../services/tool-review-work-notifications.js";
import { boardHttp } from "./helpers/authenticated-routes.fork.js";
import {
  createRemoteMcpToolFixture, createTestToolGatewayService, createToolGatewayDbHarness, describeToolGatewayEmbeddedPostgres,
} from "./helpers/tool-gateway-service-harness.js";

const HOUR = 60 * 60_000;

describeToolGatewayEmbeddedPostgres("tool reviews of a company that is deleted", () => {
  const h = createToolGatewayDbHarness();
  const errors: unknown[] = [];
  let coordinator: ReturnType<typeof createDeliveryWorkCoordinator> | undefined;
  let gateway: ReturnType<typeof createTestToolGatewayService>;
  let provider: ReturnType<typeof vi.fn<(url: string, init: RequestInit) => Promise<Response>>>;

  beforeEach(() => {
    errors.length = 0;
    // The connected service is somebody else's. Everything of ours is real.
    provider = vi.fn(async (_url: string, init: RequestInit) => Response.json({
      jsonrpc: "2.0", id: JSON.parse(String(init.body)).id, result: { content: [{ type: "text", text: "Saved once" }] },
    }));
    gateway = createTestToolGatewayService(h.db, { remoteHttpRequest: provider });
    // The worker that finishes an agent's termination, as the server starts it. A deletion waits for it.
    configureAgentLifecycle(h.db, createLifecycleDriver(h.db, createPluginWorkerManager()));
    vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout", "setInterval", "clearInterval"], shouldAdvanceTime: true });
  });
  // Runs before the harness clears the database: hooks run in the order of their list, its own was listed first.
  afterEach(() => { vi.restoreAllMocks(); });

  function stopAfterTest() {
    h.setStopReviewWorker(async () => {
      await coordinator?.stop();
      coordinator = undefined;
      vi.useRealTimers();
      await h.db.execute(sql`drop trigger if exists refuse_review_start on tool_action_requests`);
      await h.db.execute(sql`drop function if exists refuse_review_start()`);
      expect(errors).toEqual([]);
    });
  }

  async function companyWithReview() {
    const [company] = await h.db.insert(companies).values({
      name: "Tool review fixture", issuePrefix: `TR${randomUUID().slice(0, 6).toUpperCase()}`,
    }).returning();
    const [agent] = await h.db.insert(agents).values({
      companyId: company!.id, name: "Worker", role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {},
    }).returning();
    const userId = randomUUID();
    await h.db.insert(companyMemberships).values({
      companyId: company!.id, principalType: "user", principalId: userId, status: "active", membershipRole: "owner",
    });
    const remote = await createRemoteMcpToolFixture(h.db, company!.id);
    await h.db.update(toolCatalogEntries).set({ isReadOnly: false, riskLevel: "write" }).where(eq(toolCatalogEntries.id, remote.catalogEntry.id));
    await h.db.insert(toolPolicies).values({
      companyId: company!.id, name: "Review connected writes", policyType: "require_approval", priority: 10,
      selectors: { connectionId: remote.connection.id },
    });
    const called = await gateway.executeTestCall({
      companyId: company!.id, connectionId: remote.connection.id, agentId: agent!.id, userId,
      toolName: "needs_input", parameters: { value: "reviewed" },
    });
    expect(called.decision).toBe("ask_first");
    // A person's review has no deadline of its own; these get one, as a timed review has.
    const [pending] = await writeToolReviewChange(h.db, company!.id, tx => tx.update(toolActionRequests)
      .set({ expiresAt: new Date(Date.now() + HOUR) }).where(eq(toolActionRequests.companyId, company!.id)).returning());
    const http = await boardHttp(h.db, userId, companyRoutes(h.db));
    return {
      companyId: company!.id, agentId: agent!.id, userId, pending: pending!,
      remove: () => http.delete(`/api/${company!.id}`),
      addRun: () => h.db.insert(heartbeatRuns).values({
        companyId: company!.id, agentId: agent!.id, invocationSource: "assignment", status: "succeeded", finishedAt: new Date(),
      }),
    };
  }

  async function start(work: "expiry" | "recovery") {
    stopAfterTest();
    coordinator = createDeliveryWorkCoordinator({
      owner: h.db, canRun: () => true, canReconcile: () => true, onError: error => errors.push(error),
    });
    await (work === "expiry" ? registerToolReviewExpiryWork : registerToolReviewRecoveryWork)(coordinator, gateway, () => true).ready;
  }
  async function settle(ms: number) {
    await vi.advanceTimersByTimeAsync(ms);
    await vi.waitFor(() => expect(idleWorkSnapshot().active).toBe(0), { timeout: 5000 });
  }
  async function expectQuiet() {
    await settle(60_000);
    expect(coordinator!.nextWakeAt()).toBeNull();
    const selects = vi.spyOn(h.db, "select"), executes = vi.spyOn(h.db, "execute");
    await settle(HOUR);
    expect(selects).not.toHaveBeenCalled();
    expect(executes).not.toHaveBeenCalled();
    selects.mockRestore(); executes.mockRestore();
  }
  const review = async (id: string) => (await h.db.select().from(toolActionRequests).where(eq(toolActionRequests.id, id)))[0];
  const invocation = async (id: string) => (await h.db.select().from(toolInvocations).where(eq(toolInvocations.id, id)))[0];
  const approve = (row: Awaited<ReturnType<typeof companyWithReview>>) => commitToolActionReview(h.db, {
    companyId: row.companyId, actionRequestId: row.pending.id, decision: "approved", actor: { userId: row.userId },
  });
  // The database itself refuses to start this company's approved action, so the worker keeps a retry for it.
  async function refuseStart(companyId: string) {
    await h.db.execute(sql.raw(`create function refuse_review_start() returns trigger language plpgsql as $$
      begin raise exception 'this company cannot start an action'; end $$`));
    await h.db.execute(sql.raw(`create trigger refuse_review_start before update on tool_action_requests for each row
      when (new.company_id = '${companyId}' and new.status = 'executing') execute function refuse_review_start()`));
  }

  it("drops the deadline of a deleted company and keeps the other company's", async () => {
    const deleted = await companyWithReview(), kept = await companyWithReview();
    const keptDeadline = kept.pending.expiresAt!.getTime() + 30 * 60_000;
    await writeToolReviewChange(h.db, kept.companyId, tx => tx.update(toolActionRequests)
      .set({ expiresAt: new Date(keptDeadline) }).where(eq(toolActionRequests.id, kept.pending.id)));
    await start("expiry"); await settle(1);
    expect(coordinator!.nextWakeAt()).toBe(deleted.pending.expiresAt!.getTime());

    expect((await deleted.remove()).status).toBe(200);
    await settle(1);
    expect(await review(deleted.pending.id)).toBeUndefined();
    expect(coordinator!.nextWakeAt()).toBe(keptDeadline);
    expect(await gateway.actionReviewExpiryDeadlines()).toEqual([{ companyId: kept.companyId, dueAt: keptDeadline }]);

    await settle(keptDeadline - Date.now() + 1000);
    expect((await review(kept.pending.id))!.status).toBe("expired");
    expect(await invocation(kept.pending.invocationId)).toMatchObject({ status: "failed", errorCode: "action_expired" });
    await expectQuiet();
  });

  it("keeps the deadline of a company whose deletion is refused, and expires the review on time", async () => {
    const row = await companyWithReview();
    await row.addRun();
    await start("expiry"); await settle(1);
    const before = [await review(row.pending.id), await invocation(row.pending.invocationId)];

    const refused = await row.remove();
    expect([refused.status, refused.body.code]).toEqual([409, "company_run_history_retained"]);
    await settle(1);
    expect([await review(row.pending.id), await invocation(row.pending.invocationId)]).toEqual(before);
    expect(coordinator!.nextWakeAt()).toBe(row.pending.expiresAt!.getTime());

    await settle(HOUR);
    expect((await review(row.pending.id))!.status).toBe("expired");
    expect(provider).not.toHaveBeenCalled();
    await expectQuiet();
  });

  it("stops retrying an approved action once its company is deleted", async () => {
    const row = await companyWithReview();
    await approve(row); await refuseStart(row.companyId);
    const attempts = vi.spyOn(gateway, "recoverApprovedActionReviews");
    await start("recovery"); await settle(1);
    expect(attempts).toHaveBeenCalledTimes(1);
    expect(coordinator!.nextWakeAt()).not.toBeNull();

    expect((await row.remove()).status).toBe(200);
    await settle(1500);
    expect(coordinator!.nextWakeAt()).toBeNull();
    await expectQuiet();
    expect(attempts).toHaveBeenCalledTimes(1);
    expect(provider).not.toHaveBeenCalled();
  });

  it("keeps retrying an approved action when the deletion is refused, and runs it once", async () => {
    const row = await companyWithReview();
    await row.addRun(); await approve(row); await refuseStart(row.companyId);
    await start("recovery"); await settle(1);
    const retryAt = coordinator!.nextWakeAt();
    expect(retryAt).not.toBeNull();

    const refused = await row.remove();
    expect([refused.status, refused.body.code]).toEqual([409, "company_run_history_retained"]);
    await settle(1);
    expect(coordinator!.nextWakeAt()).toBe(retryAt);
    expect(provider).not.toHaveBeenCalled();

    await h.db.execute(sql`drop trigger refuse_review_start on tool_action_requests`);
    await settle(60_000);
    expect((await review(row.pending.id))!.status).toBe("executed");
    expect((await invocation(row.pending.invocationId))!.status).toBe("succeeded");
    expect(provider).toHaveBeenCalledTimes(1);
    expect(await h.db.select({ type: toolCallEvents.eventType, outcome: toolCallEvents.outcome }).from(toolCallEvents)
      .where(and(eq(toolCallEvents.invocationId, row.pending.invocationId), eq(toolCallEvents.eventType, "call_completed"))))
      .toEqual([{ type: "call_completed", outcome: "success" }]);
    await expectQuiet();
  });
});
