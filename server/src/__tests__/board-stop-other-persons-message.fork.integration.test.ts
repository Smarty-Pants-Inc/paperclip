import { randomUUID } from "node:crypto";
import { and, asc, eq, ne } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments,
  issues, nativeRunFinalizations } from "@paperclipai/db";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { runningProcesses } from "../adapters/index.js";

// A board user's Stop (POST /api/heartbeat-runs/:id/cancel) of a run that ANOTHER person's message woke, while the run
// waits in line or has started but sent no first turn. The route replays here as it runs: stopQueuedRun (queued) or
// settleStartupStop (started, no turn), then heartbeat.cancelRun with the board user's attribution (routes/agents.ts).
// The message must stay owed to the agent: shown as waiting, and taken by the agent's next run. Only its author's
// own Stop hands it back to their composer instead. Real embedded Postgres; synthetic data only.
describe("a board Stop of a run another person's message woke", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("board-stop-other-persons-message-");
    db = createDb(temporary.connectionString);
    for (const id of ["author", "operator"]) await db.insert(authUsers).values({ id, name: id, email: `${id}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); home?.cleanup(); vi.unstubAllEnvs(); });

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), busyRunId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "TEST board Stop", issuePrefix: randomUUID().slice(0, 6).toUpperCase() });
    for (const principalId of ["author", "operator"]) await db.insert(companyMemberships).values({ companyId, principalType: "user",
      principalId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi agent", status: "running", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "test-model", cwd: home.home },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "TEST task", responsibleUserId: "author", status: "in_progress",
      assigneeAgentId: agentId });
    // The agent's one slot is busy on other work, so the message's run waits in line and is never dispatched here.
    await db.insert(heartbeatRuns).values({ id: busyRunId, companyId, agentId, status: "running", contextSnapshot: { issueId: randomUUID() } });
    runningProcesses.set(busyRunId, { child: {} as never, graceSec: 0, processGroupId: null });
    return { companyId, agentId, issueId, busyRunId };
  }

  for (const [stage, stopper] of [["queued", "operator"], ["started before its first turn", "operator"], ["queued", "author"],
    ["started before its first turn", "author"]] as const) {
    const title = stopper === "author"
      ? `hands the message back to its author's composer on the author's own Stop, and keeps no second copy (${stage})`
      : `keeps the message owed to the agent when another user stops its run (${stage})`;
    it(title, async () => {
      const { heartbeatService, extractWakeCommentIds } = await import("../services/heartbeat.js");
      const { stopQueuedRun, settleStartupStop } = await import("../services/person-stop-before-turn.js");
      const { readBoardQueuedComments } = await import("../modules/wake-queue/adapters/queued-comment-board-postgres.js");
      const { PersistedExecutionWaitRefusal } = await import("../services/deferred-execution-wait.js");
      const s = await seed();
      const heartbeat = heartbeatService(db);
      const send = async (body: string) => {
        const [row] = await db.insert(issueComments).values({ companyId: s.companyId, issueId: s.issueId, body,
          authorType: "user", authorUserId: "author" }).returning();
        await heartbeat.wakeup(s.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: "author", payload: { issueId: s.issueId, commentId: row!.id },
          contextSnapshot: { issueId: s.issueId, taskId: s.issueId, commentId: row!.id, wakeCommentId: row!.id, wakeReason: "issue_commented" } })
          .catch((error: unknown) => { if (!(error instanceof PersistedExecutionWaitRefusal)) throw error; });
        return row!;
      };
      const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, s.companyId),
        ne(heartbeatRuns.id, s.busyRunId))).orderBy(asc(heartbeatRuns.createdAt));
      const boardQueue = async () => {
        const [issue] = await db.select().from(issues).where(eq(issues.id, s.issueId));
        const queue = await readBoardQueuedComments({ executor: db as never, issue: issue as never, activeRun: null,
          actor: { actorType: "user", actorId: "author" } as never });
        return queue.entries.map(entry => entry.comment.id);
      };
      const savedFor = async (commentId: string) => (await db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, s.companyId)))).filter(wake => ["queued", "deferred_issue_execution"].includes(wake.status)
        && JSON.stringify(wake.payload ?? {}).includes(commentId));

      const message = await send("TEST: please write the summary");
      const [run] = await runs();
      expect(run).toMatchObject({ status: "queued" });
      expect(extractWakeCommentIds(run!.contextSnapshot)).toEqual([message.id]);
      expect(await boardQueue()).toEqual([message.id]);

      const pressedAt = new Date().toISOString();
      if (stage === "queued") {
        await stopQueuedRun(db, run!, { pressedAt, userId: stopper });
      } else {
        // As the executor's claim leaves a native Pi run: started, its coordinator written, no turn and no first-turn receipt.
        await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), runtimeMode: "native", nativeIssueId: s.issueId,
          runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } }).where(eq(heartbeatRuns.id, run!.id));
        await db.insert(nativeRunFinalizations).values({ runId: run!.id, companyId: s.companyId, issueId: s.issueId, phase: "observed" });
        if (run!.wakeupRequestId) await db.update(agentWakeupRequests).set({ status: "claimed", runId: run!.id })
          .where(eq(agentWakeupRequests.id, run!.wakeupRequestId));
        const [started] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
        await settleStartupStop(db, started!, { pressedAt, userId: stopper });
      }
      const stopped = await heartbeat.cancelRun(run!.id, "Cancelled by a user",
        { resultJson: { cancelledByActorType: "user", cancelledByUserId: stopper } });
      expect(stopped?.status).toBe("cancelled");
      const [kept] = await db.select().from(issueComments).where(eq(issueComments.id, message.id));
      expect(kept, "the message itself").toMatchObject({ id: message.id, deletedAt: null });

      if (stopper === "author") {
        // What must still work: the author's own Stop hands the message back to their composer, and nothing else
        // keeps it, so it is never sent twice.
        expect((stopped!.resultJson as Record<string, any>)?.personStop?.returned).toEqual([message.id]);
        expect(await savedFor(message.id)).toEqual([]);
        if (stage !== "queued") {
          // The handed-back message is the author's to send again: no reader of unread messages offers it to the agent.
          const { undeliveredPersonCommentIds } = await import("../services/queued-comment-delivery.js");
          expect(await undeliveredPersonCommentIds(db, s.companyId, s.issueId, s.agentId, [message.id])).toEqual([]);
        }
        return;
      }

      // Another user's Stop does not hand it back, so it stays owed: still shown as waiting, and saved.
      expect((stopped!.resultJson as Record<string, any>)?.personStop?.returned ?? []).toEqual([]);
      expect(await boardQueue(), "the message is still shown as waiting after the Stop").toContain(message.id);
      expect((await savedFor(message.id)).length, "a saved receipt still carries the message").toBeGreaterThan(0);
      // A run a person's Stop ended before its first turn did not take the message: any path that re-reads which saved
      // messages are still unread finds it.
      const { undeliveredPersonCommentIds } = await import("../services/queued-comment-delivery.js");
      expect(await undeliveredPersonCommentIds(db, s.companyId, s.issueId, s.agentId, [message.id]), "the message is still unread")
        .toEqual([message.id]);

      // The agent's slot frees and the author writes again: the agent's next turn takes both messages.
      runningProcesses.delete(s.busyRunId);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, s.busyRunId));
      const second = await send("TEST: and the totals");
      const next = (await runs()).filter(row => row.id !== run!.id);
      const taking = next.filter(row => extractWakeCommentIds(row.contextSnapshot).includes(second.id));
      if (taking.length) {
        // A run took the second message: it takes the first too, never leaving it behind.
        expect(extractWakeCommentIds(taking[0]!.contextSnapshot), "the next run carries the stopped message too").toContain(message.id);
      } else {
        // The second message waits (a saved receipt): the first waits with it.
        expect((await savedFor(second.id)).length, "the second message is saved").toBeGreaterThan(0);
        expect((await savedFor(message.id)).length, "the stopped message waits with it").toBeGreaterThan(0);
      }
      await heartbeat.drainActiveRunExecutions?.();
    }, 90_000);
  }
});
