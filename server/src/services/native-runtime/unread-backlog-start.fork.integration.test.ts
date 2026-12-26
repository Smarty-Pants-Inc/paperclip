// A turn is not started while the end of the one before it is unread: the start ends with native_turn_start_backlog_unread when nobody reads.
// The provider was asked nothing, so the server tries the same run again by itself. Real heartbeat, Runner and database; the refusal is put in.
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { issueComments, issues, nativeRunFinalizations, provisionProcessWorkClaims, type Db } from "@paperclipai/db";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { attentionService } from "../attention.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "../controller-instance-lease.js";
import { crossProcessWorkEnabled, registerCrossProcessWorkTopic, startCrossProcessWork } from "../cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { createRunStartHandover, registerRunStartHandover } from "../run-start-handover.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";

let leave: (() => Promise<void>) | undefined;
afterEach(async () => { await leave?.(); leave = undefined; });
/** With PAPERCLIP_CROSS_PROCESS_WORK a server starts runs only when it has its own lease and hears the others, as in index.ts. */
async function joinServers(db: Db, directDatabaseUrl: string): Promise<void> {
  if (!crossProcessWorkEnabled()) return;
  const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true, canRun: () => true, onError: error => console.error(boundedErrorFields(error)) });
  await provisionProcessWorkClaims(db);
  registerControllerInstanceDb(db);
  registerControllerInstanceLeaseWork(db, coordinator, { onLost: () => undefined });
  const forget = registerCrossProcessWorkTopic(db, DELIVERY_QUEUES.queuedRunDispatch, { roles: ["controller"] });
  const stopWork = await startCrossProcessWork(db, directDatabaseUrl);
  const handover = createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true, onResume: () => undefined });
  registerRunStartHandover(handover);
  await handover.begin();
  leave = async () => {
    registerRunStartHandover(null);
    await stopWork();
    forget();
    await coordinator.stop();
    resetControllerInstanceLeaseForTests();
  };
}

describeEmbeddedPostgres("a person's message whose turn was not started because the one before it was unread", () => {
  const open = piConversationFixture(undefined, joinServers);

  realProcessIt("starts once more by itself, in the same conversation, and is heard once", async () => {
    const t = await open();
    const { db, heartbeat, companyId, agentId, issueId, owner } = t;
    const refused: string[] = [];
    t.edits.afterResume = async () => {
      delete t.edits.afterResume;
      const { transport } = t.transports.at(-1)!, request = transport.request.bind(transport);
      transport.request = async (method, params) => {
        if (method !== "turn/start") return request(method, params);
        refused.push(method);
        throw new Error("native_turn_start_backlog_unread: the driver has not read the Runner's backlog of the turn before this one");
      };
    };
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner, body: "Check the violet ledger" }).returning();
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
      requestedByActorId: owner, payload: { issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    const [, waiting] = await t.drain();
    expect(refused).toEqual(["turn/start"]);
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    /** What asks for a person: a card, a blocked task, or a Retry that only they can press. */
    const asksForSomebody = async () => {
      const { canRetry, userAction } = (await taskInterruptionPresentation(db, await task()))!;
      const { items } = await attentionService(db).list(companyId, { userId: owner, view: "all" });
      return { canRetry, userAction, blocked: (await task()).status === "blocked", cards: items.filter(item => item.subject.id === issueId || item.subject.metadata?.sourceIssueId === issueId).length };
    };
    const nobody = { canRetry: false, userAction: null, blocked: false, cards: 0 };
    expect(await asksForSomebody()).toEqual(nobody);
    expect(await taskInterruptionPresentation(db, await task())).toMatchObject({ state: "retry_scheduled" });

    // Every pass that can start work by itself, for five minutes.
    for (let minute = 0; minute < 5; minute += 1) {
      await advanceStoredTime(db, 60_000);
      await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await settleUnrecoverableExecutions(db);
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      await heartbeat.reconcileStrandedAssignedIssues();
      await heartbeat.promoteDueScheduledRetries();
      await t.drain();
    }
    const runs = await t.runs();
    expect(runs.map(run => [run.id, run.status, run.errorCode])).toEqual([[t.first.id, "succeeded", null], [waiting!.id, "succeeded", null]]);
    const [owned] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, waiting!.id));
    expect(owned).toMatchObject({ phase: "committed", attempt: 2 });
    // The provider was asked for one turn more, with the message in it once, in the conversation it had.
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
    expect(await readFile(join(t.root, "deliveries"), "utf8")).toBe("0\n1\n");
    expect(new Set(await t.opens())).toEqual(new Set(["thread/start:-", t.resume]));
    expect(runs[1]!.nativeSessionId).toBe(t.first.nativeSessionId);
    expect(await asksForSomebody()).toEqual(nobody);
  }, 180_000);
});
