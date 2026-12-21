// A finished child task's completion report must not lose one of its five delivery attempts
// when its completion run is cancelled by someone other than the agent (person Stop, board
// cancel, a guard pause, or a newer person turn). The report is delivered once the chat is
// free, and a genuinely exhausted report is shown to the person instead of disappearing.
// Real embedded Postgres, the real run-control cancel path, and the real delivery outbox.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, chatCompletionDeliveries, chatTaskHandoffs, companies, createDb, heartbeatRuns,
  issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { chatCompletionDeliveryService } from "../services/chat-completion-delivery.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";

type CancelMode = "person_stop" | "board_cancel" | "guard_pause" | "superseded_by_newer_person_turn";

function cancelOptions(mode: CancelMode, personId: string) {
  if (mode === "person_stop") {
    return {
      errorCode: "operator_interrupted",
      resultJson: {
        operatorInterrupted: true,
        interruptionSource: "issue_comment_interrupt",
        cancelledByActorType: "user",
        cancelledByUserId: personId,
      },
    };
  }
  if (mode === "board_cancel") {
    return {
      errorCode: "operator_interrupted",
      resultJson: { operatorInterrupted: true, cancelledByActorType: "board", cancelledByUserId: "board-user" },
    };
  }
  if (mode === "guard_pause") {
    return { errorCode: "agent_paused", resultJson: {} };
  }
  return {
    errorCode: "operator_interrupted",
    resultJson: {
      operatorInterrupted: true,
      interruptionSource: "issue_comment_interrupt",
      interruptedByActorType: "user",
      interruptedByActorId: personId,
      cancelledByActorType: "user",
      cancelledByUserId: personId,
      queuedCommentInterruptQueueId: randomUUID(),
    },
  };
}

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("chat completion reports survive non-agent cancellations", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    closeProcessRunAdmission();
    temporary = await startEmbeddedPostgresTestDatabase("chat-cancel-attempts-");
    db = createDb(temporary.connectionString);
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    resetProcessRunAdmissionForTests();
  });

  async function fixture() {
    const companyId = randomUUID(), agentId = randomUUID(), personId = randomUUID();
    const prefix = `C${companyId.slice(0, 5).toUpperCase()}`;
    await db.insert(authUsers).values({ id: personId, name: "Person", email: `${personId}@example.com`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Chat cancel attempts",
      issuePrefix: prefix });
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
      statusVersion: task.statusVersion, status: "pending", nextAttemptAt: new Date(0) });
    const heartbeat = heartbeatService(db);
    const outbox = chatCompletionDeliveryService(db, heartbeat);
    const delivery = async () => (await db.select().from(chatCompletionDeliveries)
      .where(eq(chatCompletionDeliveries.id, deliveryId)))[0]!;
    const makeDue = async () => db.update(chatCompletionDeliveries)
      .set({ nextAttemptAt: new Date(0) }).where(eq(chatCompletionDeliveries.id, deliveryId));
    return { companyId, agentId, personId, chat, task, deliveryId, heartbeat, outbox, delivery, makeDue };
  }

  async function parkByGuard(f: Awaited<ReturnType<typeof fixture>>) {
    for (let cancelNumber = 1; cancelNumber <= 5; cancelNumber += 1) {
      if (cancelNumber > 1) await f.makeDue();
      await f.outbox.sweepPending();
      const queued = await f.delivery();
      expect(queued.status, `cancel ${cancelNumber}: report is queued for a completion run`).toBe("queued");
      expect(queued.targetRunId, `cancel ${cancelNumber}: completion run exists`).toBeTruthy();
      const cancelled = await f.heartbeat.cancelRun(
        queued.targetRunId!, `guard cancel ${cancelNumber}`, cancelOptions("guard_pause", f.personId),
      );
      expect(cancelled?.status).toBe("cancelled");
    }
    await f.makeDue();
    await f.outbox.sweepPending();
    const parked = await f.delivery();
    expect(parked).toMatchObject({ status: "pending", attempts: 0, targetRunId: null });
    expect(parked.error).toBeTruthy();
    expect(parked.nextAttemptAt.getTime()).toBeGreaterThan(Date.now());
    return parked;
  }

  it.each(["person_stop", "board_cancel", "guard_pause", "superseded_by_newer_person_turn"] as const)(
    "%s cancelling the completion run five times never exhausts the report and it is delivered once when the chat is free",
    async (mode) => {
      const f = await fixture();
      for (let cancelNumber = 1; cancelNumber <= 5; cancelNumber += 1) {
        if (cancelNumber > 1) await f.makeDue();
        await f.outbox.sweepPending();
        const queued = await f.delivery();
        expect(queued.status, `cancel ${cancelNumber}: report is queued for a completion run`).toBe("queued");
        expect(queued.targetRunId, `cancel ${cancelNumber}: completion run exists`).toBeTruthy();
        const cancelled = await f.heartbeat.cancelRun(
          queued.targetRunId!, `cancel ${cancelNumber}`, cancelOptions(mode, f.personId),
        );
        expect(cancelled?.status).toBe("cancelled");
      }

      // The outbox sees the fifth cancelled run. A non-agent cancel must leave the
      // report pending without touching its five agent delivery attempts; the loop
      // parks until the conversation's next settled turn instead of spinning.
      await f.makeDue();
      await f.outbox.sweepPending();
      const parked = await f.delivery();
      expect(parked.attempts).toBe(0);
      expect(parked.status).not.toBe("exhausted");
      expect(parked.status).toBe("pending");
      expect(parked.targetRunId).toBeNull();
      const completionRunsBeforeSettled = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.agentId),
        sql`${heartbeatRuns.contextSnapshot}->>'wakeReason' = 'chat_task_completed'`,
      ));
      expect(completionRunsBeforeSettled).toHaveLength(5);
      // A looping guard cannot spin the parked report into another completion run.
      await f.outbox.sweepPending();
      expect(await f.delivery()).toMatchObject({ status: "pending", attempts: 0, targetRunId: null });

      // The chat is next free when a person's turn settles. Simulate that real run end
      // through the run-control cancel path for a person turn, which releases the park.
      const personRun = await f.heartbeat.wakeup(f.agentId, {
        source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: f.personId,
        payload: { issueId: f.chat.id },
        contextSnapshot: { issueId: f.chat.id, taskId: f.chat.id, wakeReason: "issue_commented",
          conversationSessionGeneration: 0 },
      });
      expect(personRun?.id).toBeTruthy();
      const stoppedPersonTurn = await f.heartbeat.cancelRun(personRun!.id, "Person turn ended", {
        errorCode: "operator_interrupted",
        resultJson: { cancelledByActorType: "user", cancelledByUserId: f.personId },
      });
      expect(stoppedPersonTurn?.status).toBe("cancelled");
      await f.outbox.sweepPending();

      const released = await f.delivery();
      expect(released.attempts).toBe(0);
      expect(released.status).toBe("queued");
      expect(released.targetRunId).toBeTruthy();
      const reportRunId = released.targetRunId!;

      // The released completion turn reports once; the outbox records that single delivery.
      const reply = await issueService(db).addComment(
        f.chat.id,
        `Finished ${f.task.identifier}: the child task is done.`,
        { agentId: f.agentId, runId: reportRunId },
        { completionReply: true },
      );
      const delivered = await f.delivery();
      expect(delivered).toMatchObject({ status: "delivered", attempts: 0, responseCommentId: reply.id });
      const reportComments = await db.select({ id: issueComments.id }).from(issueComments).where(and(
        eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, f.chat.id),
        eq(issueComments.authorAgentId, f.agentId), eq(issueComments.createdByRunId, reportRunId),
        sql`${issueComments.deletedAt} is null`,
      ));
      expect(reportComments).toHaveLength(1);
      await f.outbox.sweepPending();
      const completionRuns = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.agentId),
        sql`${heartbeatRuns.contextSnapshot}->>'wakeReason' = 'chat_task_completed'`,
      ));
      expect(completionRuns).toHaveLength(6);
    },
  );

  it("counts a completion turn that ends without a reply and shows the exhausted report in the chat", async () => {
    const f = await fixture();
    for (let attempt = 1; attempt <= 5; attempt += 1) {
      if (attempt > 1) await f.makeDue();
      await f.outbox.sweepPending();
      const queued = await f.delivery();
      expect(queued.status, `attempt ${attempt}: report is queued`).toBe("queued");
      expect(queued.targetRunId).toBeTruthy();
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(),
        startedAt: new Date(Date.now() - 1000) }).where(eq(heartbeatRuns.id, queued.targetRunId!));
    }
    await f.makeDue();
    await f.outbox.sweepPending();
    const exhausted = await f.delivery();
    expect(exhausted).toMatchObject({ status: "exhausted", attempts: 5, targetRunId: null });

    const notices = await db.select().from(issueComments).where(and(
      eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, f.chat.id),
      eq(issueComments.authorType, "system"), sql`${issueComments.deletedAt} is null`,
    ));
    expect(notices).toHaveLength(1);
    const notice = notices[0]!;
    expect(notice.createdByRunId).toBeNull();
    expect(notice.presentation).toMatchObject({ kind: "system_notice", tone: "warning" });
    expect(notice.body).toContain(f.task.identifier!);
    expect(notice.body.toLowerCase()).toContain("not delivered");
  });

  it("still drops a report for a superseded conversation even when its run was cancelled by a person", async () => {
    const f = await fixture();
    await f.outbox.sweepPending();
    const queued = await f.delivery();
    expect(queued.status).toBe("queued");
    expect(queued.targetRunId).toBeTruthy();
    await db.update(issues).set({ conversationSessionGeneration: 1 }).where(eq(issues.id, f.chat.id));
    await f.heartbeat.cancelRun(queued.targetRunId!, "Person stopped a superseded turn", cancelOptions("person_stop", f.personId));
    await f.makeDue();
    await f.outbox.sweepPending();
    const dropped = await f.delivery();
    expect(dropped).toMatchObject({ status: "superseded", attempts: 0 });
    const completionRuns = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.agentId),
      sql`${heartbeatRuns.contextSnapshot}->>'wakeReason' = 'chat_task_completed'`,
    ));
    expect(completionRuns).toHaveLength(1);
  });

  it("a guard that cancels every completion run stops at five runs, and an expired park is exhausted with the notice", async () => {
    const f = await fixture();
    let guardCancels = 0;
    for (let step = 0; step < 12; step += 1) {
      await f.makeDue();
      await f.outbox.sweepPending();
      const current = await f.delivery();
      if (current.status === "exhausted") break;
      if (current.status === "queued") {
        expect(current.targetRunId).toBeTruthy();
        const cancelled = await f.heartbeat.cancelRun(
          current.targetRunId!, `guard cancel ${guardCancels + 1}`, cancelOptions("guard_pause", f.personId),
        );
        expect(cancelled?.status).toBe("cancelled");
        guardCancels += 1;
      }
    }
    const exhausted = await f.delivery();
    expect(exhausted).toMatchObject({ status: "exhausted", attempts: 0, targetRunId: null });
    expect(guardCancels).toBe(5);
    const completionRuns = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.agentId),
      sql`${heartbeatRuns.contextSnapshot}->>'wakeReason' = 'chat_task_completed'`,
    ));
    expect(completionRuns).toHaveLength(5);
    const notices = await db.select().from(issueComments).where(and(
      eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, f.chat.id),
      eq(issueComments.authorType, "system"), sql`${issueComments.deletedAt} is null`,
    ));
    expect(notices).toHaveLength(1);
    expect(notices[0]!.body).toContain(f.task.identifier!);
    expect(notices[0]!.body.toLowerCase()).toContain("not delivered");

    // A later sweep of the exhausted row neither starts a run nor duplicates the notice.
    await f.makeDue();
    await f.outbox.sweepPending();
    expect(await f.delivery()).toMatchObject({ status: "exhausted", attempts: 0, targetRunId: null });
    expect(await db.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, f.chat.id),
      eq(issueComments.authorType, "system"), sql`${issueComments.deletedAt} is null`,
    ))).toHaveLength(1);
  });

  it("does not release a parked report when another task's completion run is guard-cancelled", async () => {
    const f = await fixture();
    const parked = await parkByGuard(f);
    const otherDeliveryId = randomUUID();
    const otherRun = await f.heartbeat.wakeup(f.agentId, {
      source: "automation", triggerDetail: "system", reason: "chat_task_completed",
      idempotencyKey: `other-completion-${randomUUID()}`, allowRunCoalescing: false,
      requestedByActorType: "system", requestedByActorId: "chat_completion_delivery",
      payload: { issueId: f.chat.id, chatCompletionDeliveryIds: [otherDeliveryId] },
      contextSnapshot: { issueId: f.chat.id, taskId: f.chat.id, wakeReason: "chat_task_completed",
        chatCompletionDeliveryIds: [otherDeliveryId], conversationSessionGeneration: 0 },
    });
    expect(otherRun?.id).toBeTruthy();
    await f.heartbeat.cancelRun(otherRun!.id, "guard cancel", cancelOptions("guard_pause", f.personId));
    const after = await f.delivery();
    expect(after).toMatchObject({ status: "pending", attempts: 0, targetRunId: null, error: parked.error });
    expect(after.nextAttemptAt.getTime()).toBeGreaterThan(Date.now());
  });

  it("releases a parked report once when the agent's guard pause is cleared", async () => {
    const f = await fixture();
    await parkByGuard(f);
    const lifecycle = createLifecycleDriver(db, {} as never);
    await lifecycle.onReady?.({ id: f.agentId, companyId: f.companyId } as never);
    await lifecycle.onReady?.({ id: f.agentId, companyId: f.companyId } as never);
    const released = await f.delivery();
    expect(released).toMatchObject({ status: "pending", attempts: 0, targetRunId: null, error: null });
    await f.outbox.sweepPending();
    const queued = await f.delivery();
    expect(queued.status).toBe("queued");
    expect(queued.targetRunId).toBeTruthy();
    // The release happens once: a second clearance leaves the same single completion run.
    const runId = queued.targetRunId!;
    await lifecycle.onReady?.({ id: f.agentId, companyId: f.companyId } as never);
    expect((await f.delivery()).targetRunId).toBe(runId);
    const completionRuns = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.agentId),
      sql`${heartbeatRuns.contextSnapshot}->>'wakeReason' = 'chat_task_completed'`,
    ));
    expect(completionRuns).toHaveLength(6);
  });

  it("does not hold a second task's report behind a parked head", async () => {
    const f = await fixture();
    await parkByGuard(f);
    const secondTaskId = randomUUID();
    const prefix = f.task.identifier!.split("-")[0]!;
    const [secondTask] = await db.insert(issues).values({
      companyId: f.companyId, title: "Second finished child task", identifier: `${prefix}-3`,
      status: "done", statusVersion: 2, completedAt: new Date(),
    }).returning();
    await db.insert(chatTaskHandoffs).values({
      companyId: f.companyId, taskId: secondTask.id, conversationId: f.chat.id,
      agentId: f.agentId, sessionGeneration: 0,
    });
    const secondDeliveryId = randomUUID();
    await db.insert(chatCompletionDeliveries).values({
      id: secondDeliveryId, companyId: f.companyId, taskId: secondTask.id,
      statusVersion: secondTask.statusVersion, status: "pending", nextAttemptAt: new Date(0),
    });
    await f.outbox.sweepPending();
    const second = (await db.select().from(chatCompletionDeliveries)
      .where(eq(chatCompletionDeliveries.id, secondDeliveryId)))[0]!;
    expect(second.status).toBe("queued");
    expect(second.targetRunId).toBeTruthy();
    const first = await f.delivery();
    expect(first).toMatchObject({ status: "pending", attempts: 0, targetRunId: null });
  });
});
