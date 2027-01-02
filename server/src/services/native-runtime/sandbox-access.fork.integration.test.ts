// test-budget:allow-standalone-db: A real saved session crosses a stopped sandbox, failed starts and a person's Retry.
import { environmentResumeErrorData, JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { expect } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { sandboxBoard } from "../../__tests__/helpers/sandbox-board.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

describeEmbeddedPostgres("a waiting message in a saved sandbox", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const words = "Check April too.";

  boxIt.each([403, 404])("answers once in the same conversation after HTTP %i", async status => {
    const t = await refusingSandboxTask(fixture);
    const board = sandboxBoard(t.db, t.pluginWorkerManager, t);
    try {
      t.provider.reopenRecordedFolder = true;
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
      const [box] = t.boxes.keys();
      let repaired = false, refusals = 0, creates = 0;
      t.provider.before = async (method, id) => {
        if (method === "environmentAcquireLease") creates++;
        if (method !== "environmentResumeLease" || repaired || id !== box) return;
        refusals++;
        const error = Object.assign(new Error(status === 403 ? "Boat: 403 Forbidden" : "Boat: 404 Not Found"), { status });
        throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR,
          message: error.message, data: environmentResumeErrorData(error) });
      };
      async function settle(after: string) {
        await expect.poll(async () => {
          await t.drain();
          await t.heartbeat.promoteDueScheduledRetries();
          await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
          await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
          const runs = await t.drain();
          return runs.at(-1)?.id !== after && !runs.some(run => ["queued", "running", "scheduled_retry"].includes(run.status));
        }, { timeout: 90_000, interval: 500 }).toBe(true);
        const issue = (await board.issue()).body;
        console.log({ status, repaired, refusals, creates, task: issue.status, detail: issue.interruption?.failure?.detail });
        return issue;
      }
      await board.comment(words, true);
      const issue = await settle(first!.id);
      expect(refusals).toBeGreaterThan(0);
      if (status === 403) {
        expect(issue.status).toBe("blocked");
        expect(issue.interruption.canRetry).toBe(true);
        const before = refusals;
        expect.soft(issue.interruption.failure?.detail).toContain("administrator");
        await board.retry(issue.interruption.observedRunId);
        const again = await settle(issue.interruption.observedRunId);
        expect(refusals).toBeGreaterThan(before);
        expect(again.status).toBe("blocked");
        expect(creates).toBe(0);
        expect(await t.heard(words)).toBe(0);
        const notices = (await board.comments()).body.filter((c: { authorType: string }) => c.authorType === "system");
        expect.soft(notices.length).toBeGreaterThan(0);
        for (const { body } of notices) {
          expect.soft(body).toMatch(/sandbox.*denied access.*administrator.*restore access.*then retry/i);
          expect.soft(body).not.toMatch(/press retry|in time/i);
        }
        expect.soft(again.interruption.failure?.detail).toMatch(/sandbox.*denied access.*administrator.*restore access.*then retry/i);
        repaired = true;
        await board.retry(again.interruption.observedRunId);
        await settle(again.interruption.observedRunId);
      }
      expect(creates).toBe(status === 403 ? 0 : 1);
      expect((await t.runs()).at(-1)?.status).toBe("succeeded");
      expect(await t.heard(words)).toBe(1);
      expect(await t.answerCount()).toBe(2);
      const replies = (await board.comments()).body.filter((c: { authorAgentId: string }) => c.authorAgentId === t.agentId);
      expect(replies.map((c: { body: string }) => c.body)).toEqual(["Checked.", "Checked."]);
      const turns = await t.turns();
      console.log({ answers: replies.length, previousTurns: turns.map(turn => turn.before), sameThread: turns[1]?.thread === turns[0]?.thread });
      expect(turns.map(turn => turn.before)).toEqual([0, 1]);
      expect(turns[1]!.thread).toBe(turns[0]!.thread);
    } finally { await t.close(); }
  }, 300_000);
});
