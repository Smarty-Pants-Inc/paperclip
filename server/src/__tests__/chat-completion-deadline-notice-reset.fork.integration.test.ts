// Round 3 faults on the chat completion delivery outbox:
// 1. The coordinator's nextRunAt must be a synchronous number or null.
// 2. An expired report's notice must commit with its expiry and survive a failed notice write.
// 3. An expired report in a conversation reset by /new must not warn in the new conversation.
// Real embedded Postgres, the real delivery coordinator and the real conversation reset path.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { agents, authUsers, chatCompletionDeliveries, chatTaskHandoffs, companies, createDb,
  heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { prepareConversationTurn } from "../services/agent-conversations.js";
import { chatCompletionDeliveryService } from "../services/chat-completion-delivery.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";

const PARKED_AFTER_CANCEL = "chat_completion_parked_after_cancel";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("chat completion delivery deadline, notice durability and reset", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-completion-round3-");
    db = createDb(temporary.connectionString);
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true });
    await db.execute(sql`create sequence notice_failure_seq start 1000`);
    await db.execute(sql.raw(`create or replace function fail_chat_completion_exhausted_notice_once()
      returns trigger language plpgsql as $$
      begin
        if coalesce(new.client_request_id, '') like 'chat-completion-exhausted:%'
          and nextval('notice_failure_seq') = 1 then
          raise exception 'simulated exhausted notice write failure';
        end if;
        return new;
      end $$`));
    await db.execute(sql.raw(`create trigger fail_chat_completion_exhausted_notice_once
      before insert on issue_comments for each row execute function fail_chat_completion_exhausted_notice_once()`));
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });
  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
    await db.execute(sql`select setval('notice_failure_seq', 1000, false)`);
  });

  async function fixture(parkedAt = new Date(0)) {
    const companyId = randomUUID(), agentId = randomUUID(), personId = randomUUID();
    const prefix = `C${companyId.slice(0, 5).toUpperCase()}`;
    await db.insert(authUsers).values({ id: personId, name: "Person", email: `${personId}@example.com`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Round 3 chat", issuePrefix: prefix });
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant", status: "idle",
      adapterType: "process" });
    const [chat] = await db.insert(issues).values({ companyId, title: "Chat with the assistant",
      identifier: `${prefix}-1`, status: "in_progress", conversationAgentId: agentId,
      conversationUserId: personId, conversationState: "waiting", assigneeAgentId: agentId,
      responsibleUserId: personId }).returning();
    const [task] = await db.insert(issues).values({ companyId, title: "Finished child task",
      identifier: `${prefix}-2`, status: "done", statusVersion: 2, completedAt: new Date() }).returning();
    await db.insert(chatTaskHandoffs).values({ companyId, taskId: task.id,
      conversationId: chat.id, agentId, sessionGeneration: 0 });
    const deliveryId = randomUUID();
    await db.insert(chatCompletionDeliveries).values({ id: deliveryId, companyId, taskId: task.id,
      statusVersion: task.statusVersion, status: "pending", attempts: 0, cancelRequeues: 5,
      error: PARKED_AFTER_CANCEL, nextAttemptAt: parkedAt });
    const outbox = chatCompletionDeliveryService(db, heartbeatService(db));
    const delivery = async () => (await db.select().from(chatCompletionDeliveries)
      .where(eq(chatCompletionDeliveries.id, deliveryId)))[0]!;
    const notices = async () => db.select().from(issueComments).where(and(
      eq(issueComments.companyId, companyId), eq(issueComments.issueId, chat.id),
      eq(issueComments.authorType, "system"), sql`${issueComments.deletedAt} is null`,
    ));
    return { companyId, agentId, personId, chat, task, deliveryId, outbox, delivery, notices };
  }

  function deliveryWorker(outbox: ReturnType<typeof chatCompletionDeliveryService>) {
    return {
      retryMs: 30_000,
      run: () => outbox.sweepPending(),
      hasPending: () => outbox.hasPending(),
      nextRunAt: () => outbox.nextRunAt(),
    };
  }

  it("starts the real delivery worker on an empty queue without a non-finite deadline", async () => {
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({
      owner: db, canRun: () => true, onError: error => errors.push(error),
    });
    try {
      const outbox = chatCompletionDeliveryService(db, heartbeatService(db));
      const worker = coordinator.register(DELIVERY_QUEUES.chatCompletion, deliveryWorker(outbox));
      await worker.ready;
      expect(errors.map(error => String(error))).toEqual([]);
      expect(coordinator.nextWakeAt()).toBeNull();
    } finally {
      await coordinator.stop();
    }
  });

  it("starts the real delivery worker with one parked report and wakes at its deadline", async () => {
    const parkedAt = new Date(Date.now() + 10 * 60_000);
    const f = await fixture(parkedAt);
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({
      owner: db, canRun: () => true, onError: error => errors.push(error),
    });
    try {
      const worker = coordinator.register(DELIVERY_QUEUES.chatCompletion, deliveryWorker(f.outbox));
      await worker.ready;
      expect(errors.map(error => String(error))).toEqual([]);
      expect(await f.delivery()).toMatchObject({ status: "pending", error: PARKED_AFTER_CANCEL });
      expect(coordinator.nextWakeAt()).toBe(parkedAt.getTime());
    } finally {
      await coordinator.stop();
    }
  });

  it("posts an expired report's notice after a failed notice write, exactly once", async () => {
    const f = await fixture(new Date(0));
    await db.execute(sql`select setval('notice_failure_seq', 1, false)`);
    await f.outbox.sweepPending();
    // The expiry and its notice are one commit: the failed notice leaves the report parked and due.
    expect(await f.delivery()).toMatchObject({ status: "pending", attempts: 0, error: PARKED_AFTER_CANCEL });
    expect(await f.notices()).toHaveLength(0);

    await f.outbox.sweepPending();
    const exhausted = await f.delivery();
    expect(exhausted).toMatchObject({ status: "exhausted", attempts: 0, targetRunId: null });
    const notices = await f.notices();
    expect(notices).toHaveLength(1);
    expect(notices[0]!.body).toContain(f.task.identifier!);
    expect(notices[0]!.body.toLowerCase()).toContain("not delivered");
    expect(notices[0]!.createdByRunId).toBeNull();

    await f.outbox.sweepPending();
    expect(await f.notices()).toHaveLength(1);
  });

  it.each(["sweep", "deliver"] as const)(
    "does not post an expired report's warning into a new conversation after /new (%s)", async (via) => {
      const f = await fixture(new Date(0));
      const [command] = await db.insert(issueComments).values({ companyId: f.companyId,
        issueId: f.chat.id, authorType: "user", authorUserId: f.personId, body: "/new" }).returning();
      const [resetRun] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
        status: "running", contextSnapshot: { issueId: f.chat.id, taskId: f.chat.id,
          wakeCommentId: command.id, commentId: command.id, wakeReason: "issue_commented",
          conversationSessionGeneration: 0 } }).returning();
      const prepared = await prepareConversationTurn(db, resetRun);
      expect(prepared).toMatchObject({ reset: true, context: { conversationSessionGeneration: 1 } });

      if (via === "sweep") await f.outbox.sweepPending();
      else await f.outbox.deliver(f.deliveryId);

      expect(await f.notices()).toHaveLength(0);
      expect(await f.delivery()).toMatchObject({ status: "superseded", attempts: 0 });
    },
  );
});
