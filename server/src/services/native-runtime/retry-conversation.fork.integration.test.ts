// Real page and press through the routes, queue, Runner and store. Only the model is scripted.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { meterDatabaseStatements } from "../../__tests__/helpers/database-statement-meter.js";
import { agentTaskSessions, authUsers, companyMemberships, createDb, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { boxIt, useBrokenOffTask } from "../../__tests__/helpers/broken-off-task.fork.js";
import { describeEmbeddedPostgres } from "../../__tests__/helpers/native-restart.js";

describeEmbeddedPostgres("What Retry does to the conversation, before and after the press", () => {
  const { fixture, brokenOff, warning, compare } = useBrokenOffTask();

  boxIt.each([
    ["chat", "broken", "refused", "the AI provider refused the last message, and it still stands in the old conversation"],
    ["chat", "refused", "refused", "the AI provider refused the last message, and it still stands in the old conversation"],
    ["task", "rejected", "rejected", "the AI provider rejected the last request itself"],
    ["task", "rejected", "nothing", "the AI provider rejected the last request itself"],
    ["task", "nothing", "nothing", "the agent got nothing done in its last two tries there"],
    ["task", "broken", "broken", null],
  ] as const)("%s, %s then %s: the page, the line and the first turn agree", async (where, one, two, reason) => {
    const s = await brokenOff(where, one, two);
    const { db, companyId, issueId } = s.talk;
    if (where === "chat" && one === "broken") {
      // The check endpoint cannot start a run or give another person the chat owner's Retry.
      const other = randomUUID(), failedRunId = (await s.runs()).at(-1)!.id;
      await db.insert(authUsers).values({ id: other, name: "Colleague", email: `${other}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalId: other, principalType: "user", status: "active", membershipRole: "owner" });
      const check = (by: string, endpoint: string) => fetch(`${s.address}/agents/${s.talk.agentId}/${endpoint}`, {
        method: "POST", headers: { "x-test-user": by, "content-type": "application/json" },
        body: JSON.stringify({ reason: "retry_failed_run", failedRunId, payload: { issueId } }),
      });
      expect((await check(other, "wakeup")).status).toBe(403);
      expect.soft((await check(other, "check-run-retry")).status).toBe(403);
      expect.soft(await (await check(s.talk.owner, "check-run-retry")).text()).toContain('"throughTask":true');
      expect(await s.runs()).toHaveLength(3);
    }
    if (where === "task" && one !== "rejected") {
      const [task] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      const url = fixture.current.temporary.connectionString, client = createDb(url);
      const meter = meterDatabaseStatements(client, url);
      try {
        const cold = meter.read();
        await taskInterruptionPresentation(client, task!);
        const start = meter.read();
        console.info("cold cost", one, start.statements - cold.statements, "queries", start.bytesReceived - cold.bytesReceived, "bytes");
        meter.startLog();
        await taskInterruptionPresentation(client, task!);
        const log = meter.stopLog(), end = meter.read();
        console.info("page cost", one, end.statements - start.statements, "queries", end.bytesReceived - start.bytesReceived, "bytes");
        expect(log.filter(entry => /\bfor (share|update|no key|key share)\b|^\s*(insert|update|delete)/i.test(entry.sql))).toEqual([]);
      } finally {
        meter.uninstall();
        await client.$client.end();
      }
    }
    await compare(s, reason);
  }, 300_000);

  boxIt("two empty tries, no final save: may start is not a promise when the previous save can be reopened", async () => {
    const s = await brokenOff("unsaved", "nothing", "nothing");
    expect.soft((await s.page())?.retryConversation).toEqual(warning("the agent got nothing done in its last two tries there"));
    await s.retry();
    await s.quiet(4);
    const turn = (await s.talk.heard()).at(-1)!;
    expect(turn.thread, await s.report()).toBe(s.first);
    expect(await s.lines()).toEqual([]);
  }, 300_000);

  boxIt.each([["broken", "refused"], ["refused"]] as const)("a policy refusal on a task warns without enabling the hidden button: %s %s", async (...ends) => {
    const s = await brokenOff("task", ...ends), starts = ends.length + 1;
    const shown = await s.page();
    console.info("policy refusal", shown?.state, shown?.canRetry, shown?.providerFailure?.providerCode);
    const reason = "the AI provider refused the last message, and it still stands in the old conversation";
    expect(shown).toMatchObject({ state: "failed", canRetry: false });
    expect.soft(shown.retryConversation).toEqual(warning(reason));
    if (ends.length === 2) await s.retry();
    else await s.call("POST", `/agents/${s.talk.agentId}/wakeup`, {
      reason: "retry_failed_run", failedRunId: shown.observedRunId,
    });
    await s.quiet(starts + 1);
    expect((await s.talk.heard()).at(-1)!.thread).not.toBe(s.first);
    expect(await s.lines()).toEqual([reason]);
    expect((await s.talk.heard()).at(-1)!.text).toContain(`Why this conversation is new: ${reason}`);
  }, 300_000);

  boxIt("a refused saved session has the same specific reason before and after", async () => {
    const s = await brokenOff("task", "broken", "broken");
    const { db, companyId } = s.talk;
    await db.update(heartbeatRuns).set({ errorCode: "native_provider_state_incompatible" })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, (await s.runs()).at(-1)!.id)));
    await compare(s, "the saved conversation can't be opened again");
  }, 300_000);

  boxIt("a successful last run was neither stopped nor timed out", async () => {
    const s = await brokenOff("blocked");
    expect((await s.page())?.retryConversation).toEqual(warning(null));
    await s.retry();
    await s.quiet(3);
    expect((await s.lines()).join()).not.toMatch(/stopped|timed out|ran out of time/);
  }, 300_000);

  boxIt("a refused pre-turn opening does not lock the session even inside a read-only transaction", async () => {
    const s = await brokenOff("task", "broken", "broken");
    await s.server.pause();
    const { db, companyId, issueId } = s.talk;
    const [last] = (await s.runs()).slice(-1), [pointer] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.taskKey, issueId)));
    const { id: _id, nativeSessionId, createdAt: _c, wakeupRequestId: _w, activeIdentityContextId: _a, ...copy } = last!, id = randomUUID();
    await db.insert(heartbeatRuns).values({ ...copy, id, nativeSessionId, status: "failed", errorCode: "native_checkpoint_resume_refused", error: "The saved conversation could not be resumed after the failed start.",
      resultJson: {}, sessionIdAfter: null, startedAt: new Date(), finishedAt: new Date(), createdAt: new Date(), runnerProfileJson: { driverKind: "pi_rpc" }, runnerInstanceId: randomUUID(),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "task_retry", previousRunId: randomUUID(), taskRetryRequestId: randomUUID(),
        preTurnRetrySession: { id: pointer!.id, lastRunId: randomUUID(), sessionId: nativeSessionId, driverKind: "pi_rpc", receivingRunId: id, failedStartId: randomUUID(), personRetry: true } } } as never);
    await db.insert(nativeRunFinalizations).values({ companyId, runId: id, issueId, phase: "terminal_failure",
      failureDetail: { beforeFirstTurn: true, providerEventsExist: false, originalFailureCode: "native_checkpoint_resume_refused" } } as never);
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    const [task] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    const shown = await db.transaction(tx => taskInterruptionPresentation(tx as unknown as Db, task!), { accessMode: "read only" });
    expect(shown?.observedRunId).toBe(id);
    expect(shown?.retryConversation?.message).toMatch(/^Retry may start/);
    // Fail the preview query (not the underlying task read) with an actual database error.
    await db.transaction(async writer => {
      await writer.execute(sql`lock table agent_task_sessions in access exclusive mode`);
      // The route uses an autocommit reader. A transaction would itself be
      // aborted by the error and its COMMIT would fail after the catch.
      const reader = createDb(fixture.current.temporary.connectionString, { statementTimeoutMs: 1000 });
      try {
        const fallback = await taskInterruptionPresentation(reader, task!);
        expect(fallback).toMatchObject({ observedRunId: id, canRetry: true, retryConversation: warning(null) });
      } finally {
        await reader.$client.end();
      }
    });
  }, 300_000);
});
