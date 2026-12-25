import { and, eq, ne, sql } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agentWakeupRequests, chatEndpoints, heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { type TestDb, describeEmbeddedPostgres, makeMessage, makeThread } from "./chat-channels/providers.js";
import { createChatChannelHarness } from "./chat-channels/harness.js";
import { createGitHubHarness } from "./chat-channels/github-harness.js";
import { createGitHubReviewHarness } from "./chat-channels/github-review-harness.js";

// A person's chat message waits, and its task is done in the meantime. In its first hour the message reopens the task and
// starts work; after that it is closed with the task. A short-lived problem refuses the first tries: another transaction
// holds the chat endpoint's row, and the reopening does not wait for it. The delivery, the saved message, the sweep and the
// reopening are the real ones. The hold that saved the message is written here, and time is moved in the message's own row.
describeEmbeddedPostgres("a chat message that waits on a done task, in its first hour", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const reviews = createGitHubReviewHarness(h, createGitHubHarness(h));

  it.each([
    { name: "is almost an hour old, and one early notice names it", age: 49.5 * 60, notices: [5] },
    { name: "is new, and four early notices name it within seconds", age: 0, notices: [5, 10, 15, 20] },
  ])("starts once the problem is gone, when it $name", async ({ age, notices }) => {
    const f = await reviews.reviewBotFixture();
    const { companyId, assignedAgentId: agentId } = f;
    const heartbeat = heartbeatService(db);
    const thread = makeThread({ channelId: "paperclipai/paperclip", id: "github:paperclipai/paperclip:issue:427" }).thread;
    const say = (id: string, text: string) => h.deliverMessage({ callbacks: f.callbacks, endpointId: f.endpoint.id, provider: "github", thread,
      trigger: "mention", message: makeMessage({ id, text: `@${f.endpoint.botUsername} ${text}`, userId: "42", userName: "octocat", mentioned: true }) });
    await say("42701", "start this thread");
    const issueId = (await h.readChatConversationsByEndpointId(f.endpoint.id))[0]!.issueId!;
    // The task's last run holds the next one, so the person's next message is saved behind it.
    const ended = new Date(Date.now() - 60_000);
    const [last] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "failed", invocationSource: "assignment", runtimeMode: "native",
      issueId, nativeIssueId: issueId, startedAt: ended, finishedAt: ended, errorCode: "adapter_failed", contextSnapshot: { issueId, taskId: issueId } }).returning();
    await db.update(issues).set({ status: "blocked" }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active",
      ownerType: "system", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-continuation:${last!.id}`, nextAction: "Recovering saved work…", maxAttempts: 3, evidence: { runId: last!.id } }).returning();
    f.wakeup.mockImplementation((id, options) => heartbeat.wakeup(id, { ...options, allowRunCoalescing: false }));
    closeProcessRunAdmission();
    try {
      await say("42702", "please also check the migration");
      const waiting = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await expect.poll(waiting, { timeout: 10_000 }).toHaveLength(1);
      const requestId = (await waiting())[0]!.id;
      const request = and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, requestId));
      // The run was good after all, the hold is over, and the task is done.
      await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date() })
        .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, hold!.id)));
      await db.update(heartbeatRuns).set({ status: "succeeded", errorCode: null }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, last!.id)));
      await db.update(issues).set({ status: "done", completedAt: new Date() }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      await db.update(agentWakeupRequests).set({ createdAt: new Date(Date.now() - age * 1000) }).where(request);

      const read = async () => (await db.select().from(agentWakeupRequests).where(request))[0]!;
      const savedTime = async () => Date.parse(((await read()).payload!.chatResume as { nextAttemptAt: string }).nextAttemptAt);
      let clock = 0;
      /** Moves time on to this many seconds after the first try: the message gets older, and its saved time comes closer. */
      const moveTo = async (seconds: number) => {
        const next = await savedTime(), by = (seconds - clock) * 1000;
        clock = seconds;
        await db.update(agentWakeupRequests).set({ createdAt: new Date((await read()).createdAt.getTime() - by),
          payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{chatResume,nextAttemptAt}', to_jsonb(${new Date(next - by).toISOString()}::text))` }).where(request);
      };
      /** The sweep tries the message. The problem lasts for the first 2 min. */
      const sweep = async (scope: { requestId?: string }) => {
        const run = () => heartbeat.resumeDeferredExecutionReceipts({ companyId, ...scope });
        if (clock >= 120) return run();
        await db.transaction(async tx => {
          await tx.select().from(chatEndpoints).where(and(eq(chatEndpoints.companyId, companyId), eq(chatEndpoints.id, f.endpoint.id))).for("update");
          await run();
        });
      };
      await sweep({ requestId });
      expect(await read()).toMatchObject({ status: "deferred_issue_execution", error: "resume_failed" });
      for (const at of notices) { await moveTo(at); await sweep({ requestId }); }
      // From here on the message is tried at its saved times only, until it starts or is closed.
      for (let tries = 0; tries < 6 && (await read()).status === "deferred_issue_execution"; tries += 1) {
        await moveTo(Math.ceil(clock + (await savedTime() - Date.now()) / 1000) + 1);
        await sweep({});
      }
      expect(await read()).toMatchObject({ status: "queued", error: null });
      const [task] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      expect(task!.status).toBe("todo");
      expect(await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, last!.id),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`))).toEqual([{ status: "queued" }]);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);
});
