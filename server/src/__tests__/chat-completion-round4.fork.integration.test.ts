// Round 4 faults on the chat completion delivery outbox:
// 1. The exhaustion notice must not appear as user-authored handoff history.
// 2. A pending /new reset must fence an old report's expiry notice.
// 3. Expiry and reply publication must take conversation and handoff-task locks in one order.
// 4. A failed notice write must back off instead of spinning the delivery worker.
// 5. An earlier reply that already reported the task must reconcile before an exhaustion warning.
// 6. A failed catch transaction must keep a non-exhausting fallback.
// Real embedded Postgres and the real delivery, handoff, comment and coordinator paths.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { agents, authUsers, chatCompletionDeliveries, chatTaskHandoffs, companies, createDb,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { chatCompletionDeliveryService } from "../services/chat-completion-delivery.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { issueService } from "../services/issues.js";
import { buildNativeSessionHandoff } from "../services/native-runtime/native-session-handoff.js";

const PARKED_AFTER_CANCEL = "chat_completion_parked_after_cancel";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("chat completion delivery round 4", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-completion-round4-");
    db = createDb(temporary.connectionString);
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true });
    await db.execute(sql`create sequence round4_notice_fail_seq start 1000`);
    await db.execute(sql.raw(`create or replace function fail_round4_exhausted_notice_once()
      returns trigger language plpgsql as $$
      begin
        if coalesce(new.client_request_id, '') like 'chat-completion-exhausted:%'
          and nextval('round4_notice_fail_seq') = 1 then
          raise exception 'simulated round4 exhausted notice write failure';
        end if;
        return new;
      end $$`));
    await db.execute(sql.raw(`create trigger fail_round4_exhausted_notice_once
      before insert on issue_comments for each row execute function fail_round4_exhausted_notice_once()`));
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });
  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
    await db.execute(sql`select setval('round4_notice_fail_seq', 1000, false)`);
  });

  async function fixture() {
    const companyId = randomUUID(), agentId = randomUUID(), personId = randomUUID();
    const prefix = `C${companyId.slice(0, 5).toUpperCase()}`;
    await db.insert(authUsers).values({ id: personId, name: "Person", email: `${personId}@example.com`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Round 4 chat", issuePrefix: prefix });
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant", status: "idle",
      adapterType: "process" });
    const [chat] = await db.insert(issues).values({ companyId, title: "Chat with the assistant",
      identifier: `${prefix}-1`, status: "in_progress", conversationAgentId: agentId,
      conversationUserId: personId, conversationState: "waiting", assigneeAgentId: agentId,
      responsibleUserId: personId, conversationSessionGeneration: 0 }).returning();
    const [task] = await db.insert(issues).values({ companyId, title: "Finished child task",
      identifier: `${prefix}-2`, status: "done", statusVersion: 2,
      completedAt: new Date(Date.now() - 60_000) }).returning();
    await db.insert(chatTaskHandoffs).values({ companyId, taskId: task.id,
      conversationId: chat.id, agentId, sessionGeneration: 0 });
    const notices = async () => db.select().from(issueComments).where(and(
      eq(issueComments.companyId, companyId), eq(issueComments.issueId, chat.id),
      eq(issueComments.authorType, "system"), sql`${issueComments.deletedAt} is null`,
    ));
    return { companyId, agentId, personId, chat, task, notices };
  }

  async function parkedDelivery(f: Awaited<ReturnType<typeof fixture>>, parkedAt = new Date(0)) {
    const deliveryId = randomUUID();
    await db.insert(chatCompletionDeliveries).values({ id: deliveryId, companyId: f.companyId,
      taskId: f.task.id, statusVersion: f.task.statusVersion, status: "pending", attempts: 0,
      cancelRequeues: 5, error: PARKED_AFTER_CANCEL, nextAttemptAt: parkedAt });
    const outbox = chatCompletionDeliveryService(db, heartbeatService(db));
    const delivery = async () => (await db.select().from(chatCompletionDeliveries)
      .where(eq(chatCompletionDeliveries.id, deliveryId)))[0]!;
    return { deliveryId, outbox, delivery };
  }

  async function completionRun(f: Awaited<ReturnType<typeof fixture>>, deliveryId: string, status = "succeeded") {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId,
      nativeIssueId: f.chat.id, status, finishedAt: new Date(0), responsibleUserId: f.personId,
      contextSnapshot: { issueId: f.chat.id, taskId: f.chat.id, conversationMode: true,
        conversationSessionGeneration: 0, wakeReason: "chat_task_completed",
        chatCompletionDeliveryIds: [deliveryId], chatCompletionUpdates: [{ taskId: f.task.id }] } });
    await db.insert(chatCompletionDeliveries).values({ id: deliveryId, companyId: f.companyId,
      taskId: f.task.id, statusVersion: f.task.statusVersion, status: "queued", targetRunId: runId,
      attempts: 0, nextAttemptAt: new Date(0) });
    const delivery = async () => (await db.select().from(chatCompletionDeliveries)
      .where(eq(chatCompletionDeliveries.id, deliveryId)))[0]!;
    return { runId, delivery };
  }

  async function earlierReply(f: Awaited<ReturnType<typeof fixture>>) {
    const answerRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: answerRunId, companyId: f.companyId, agentId: f.agentId,
      nativeIssueId: f.chat.id, status: "succeeded", finishedAt: new Date(Date.now() - 60_000),
      responsibleUserId: f.personId,
      contextSnapshot: { issueId: f.chat.id, taskId: f.chat.id, conversationSessionGeneration: 0 } });
    const eventAt = new Date(Date.now() - 30_000);
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: answerRunId,
      agentId: f.agentId, seq: 1, eventType: "chat_handoff.completed_read", stream: "system",
      level: "info", createdAt: eventAt,
      payload: { taskId: f.task.id, statusVersion: f.task.statusVersion } });
    const [reply] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.chat.id,
      authorType: "agent", authorAgentId: f.agentId, createdByRunId: answerRunId,
      body: `Finished ${f.task.identifier}: the child task is done.`, createdAt: new Date(Date.now() - 20_000) }).returning();
    return reply!;
  }

  it("keeps the exhaustion notice out of fresh-session handoff history", async () => {
    const f = await fixture();
    const { outbox } = await parkedDelivery(f);
    await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.chat.id,
      authorType: "user", authorUserId: f.personId, body: "Hello assistant." });
    await outbox.sweepPending();
    expect(await f.notices()).toHaveLength(1);
    const handoff = await buildNativeSessionHandoff({ db, companyId: f.companyId, issueId: f.chat.id,
      agentId: f.agentId, before: new Date(Date.now() + 60_000) });
    expect(handoff).toContain("Hello assistant.");
    expect(handoff ?? "").not.toContain("not delivered");
    const packet = JSON.parse((handoff ?? "").split("\n").at(-1)!);
    expect(packet.entries.some((entry: { body: string }) => /not delivered/i.test(entry.body))).toBe(false);
  });

  it.each(["sweep", "deliver"] as const)(
    "fences a pending /new reset before an expired report can warn (%s)", async via => {
      const f = await fixture();
      const { deliveryId, outbox, delivery } = await parkedDelivery(f);
      await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.chat.id,
        authorType: "user", authorUserId: f.personId, body: "/new" });
      if (via === "sweep") await outbox.sweepPending();
      else await outbox.deliver(deliveryId);
      expect(await f.notices()).toHaveLength(0);
      expect(await delivery()).toMatchObject({ status: "superseded", attempts: 0 });
    },
  );

  it("does not deadlock a concurrent expiry against a completion reply publication", async () => {
    const f = await fixture();
    const deliveryId = randomUUID();
    const { runId } = await completionRun(f, deliveryId);
    const outbox = chatCompletionDeliveryService(db, heartbeatService(db));
    let release!: () => void, locked!: () => void;
    const hold = new Promise<void>(resolve => { release = resolve; });
    const acquired = new Promise<void>(resolve => { locked = resolve; });
    const blocker = db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, f.chat.id)).for("update");
      locked(); await hold;
    });
    const waiting = async (count: number) => {
      for (let attempt = 0; attempt < 100; attempt += 1) {
        const [row] = await db.execute(sql`select count(*)::int as waiting from pg_stat_activity
          where datname = current_database() and pid <> pg_backend_pid() and wait_event_type = 'Lock'
            and query like '%from "issues"%' and query like '%for update%'`);
        if (Number(row.waiting) >= count) return;
        await new Promise(resolve => setTimeout(resolve, 25));
      }
      throw new Error(`timed out waiting for ${count} issue lock waiter(s)`);
    };
    const deadlocks = async () => {
      await db.execute(sql`select pg_stat_force_next_flush()`);
      const [row] = await db.execute(sql`select deadlocks::int as deadlocks from pg_stat_database where datname = current_database()`);
      return Number(row.deadlocks);
    };
    const deadlocksBefore = await deadlocks();
    let reply: Promise<unknown> | undefined, expiry: Promise<unknown> | undefined;
    try {
      await Promise.race([acquired, blocker]);
      reply = issueService(db).addComment(f.chat.id, `Finished ${f.task.identifier}: done.`,
        { agentId: f.agentId, runId }, { completionReply: true });
      void reply.catch(() => undefined);
      await waiting(1);
      expiry = outbox.deliver(deliveryId);
      void expiry.catch(() => undefined);
      await waiting(2);
      release(); await blocker;
      const outcome = await Promise.race([
        Promise.allSettled([reply, expiry]),
        new Promise<never>((_, reject) => setTimeout(() => reject(new Error("bounded wait exceeded")), 15_000)),
      ]);
      expect(outcome.map(result => result.status === "fulfilled" ? "fulfilled" : String((result as PromiseRejectedResult).reason))).toEqual(["fulfilled", "fulfilled"]);
      expect(await deadlocks()).toBe(deadlocksBefore);
    } finally {
      release?.();
      await Promise.allSettled([blocker, reply, expiry].filter((value): value is Promise<unknown> => Boolean(value)));
    }
  });

  it("backs off after a notice failure instead of spinning the delivery worker", async () => {
    const f = await fixture();
    const { outbox } = await parkedDelivery(f);
    await db.execute(sql`select setval('round4_notice_fail_seq', 1, false)`);
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true,
      onError: error => errors.push(error) });
    try {
      const worker = coordinator.register(DELIVERY_QUEUES.chatCompletion, {
        retryMs: 1_000,
        run: () => outbox.sweepPending(),
        hasPending: () => outbox.hasPending(),
        nextRunAt: () => outbox.nextRunAt(),
      });
      await worker.ready;
      expect(errors).toEqual([]);
      expect(await f.notices()).toHaveLength(0);
      const next = coordinator.nextWakeAt();
      expect(next).not.toBeNull();
      expect(next!).toBeGreaterThan(Date.now() + 1_000);
    } finally {
      await coordinator.stop();
    }
  });

  it.each(["expire", "outcome"] as const)(
    "reconciles an earlier reply under lock before warning on exhaustion (%s)", async via => {
      const f = await fixture();
      const reply = await earlierReply(f);
      let deliveryId: string, outbox: ReturnType<typeof chatCompletionDeliveryService>;
      if (via === "expire") {
        const parked = await parkedDelivery(f);
        deliveryId = parked.deliveryId; outbox = parked.outbox;
        await outbox.sweepPending();
      } else {
        deliveryId = randomUUID();
        await completionRun(f, deliveryId);
        await db.update(chatCompletionDeliveries).set({ attempts: 4 })
          .where(eq(chatCompletionDeliveries.id, deliveryId));
        outbox = chatCompletionDeliveryService(db, heartbeatService(db));
        await outbox.deliver(deliveryId);
      }
      expect(await f.notices()).toHaveLength(0);
      expect((await db.select().from(chatCompletionDeliveries)
        .where(eq(chatCompletionDeliveries.id, deliveryId)))[0]).toMatchObject({
        status: "delivered", responseCommentId: reply.id,
      });
    },
  );

  it("keeps a non-exhausting fallback when the catch transaction fails", async () => {
    const f = await fixture();
    const deliveryId = randomUUID();
    await db.insert(chatCompletionDeliveries).values({ id: deliveryId, companyId: f.companyId,
      taskId: f.task.id, statusVersion: f.task.statusVersion, status: "pending", attempts: 4,
      nextAttemptAt: new Date(0) });
    const outbox = chatCompletionDeliveryService(db, { wakeup: async () => { throw new Error("wake failed"); } });
    await db.execute(sql`select setval('round4_notice_fail_seq', 1, false)`);
    await expect(outbox.deliver(deliveryId)).resolves.toBeUndefined();
    expect(await f.notices()).toHaveLength(0);
    expect((await db.select().from(chatCompletionDeliveries)
      .where(eq(chatCompletionDeliveries.id, deliveryId)))[0]).toMatchObject({
      status: "pending", attempts: 5, targetRunId: null, error: "wake failed",
    });
  });
});
