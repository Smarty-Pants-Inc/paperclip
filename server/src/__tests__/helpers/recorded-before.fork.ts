// Fork: what the server had recorded about a task before something broke must still be there afterwards, word for word.
import { asc, eq } from "drizzle-orm";
import { expect } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, issueComments } from "@paperclipai/db";
import { getRunLogStore, type RunLogHandle } from "../../services/run-log-store.js";
import type { refusingSandboxTask } from "./refusing-sandbox-provider.fork.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

async function wholeLog(run: typeof heartbeatRuns.$inferSelect) {
  if (!run.logRef) return null;
  let text = "", offset: number | undefined = 0;
  while (offset !== undefined) {
    const part = await getRunLogStore().read({ store: run.logStore, logRef: run.logRef } as RunLogHandle, { offset, limitBytes: 1_000_000 });
    text += part.content;
    offset = part.nextOffset;
  }
  return text;
}

async function records(t: Task) {
  const runs = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.nativeIssueId, t.issueId)).orderBy(asc(heartbeatRuns.createdAt));
  // Between two tries a run has an end that its next try takes back.
  const ended = runs.filter(run => run.finishedAt && run.nativePhase !== "retryable_failure");
  return {
    messages: new Map((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)))
      .map(({ id, body, authorUserId, authorAgentId, createdAt, deletedAt }) => [id, { body, authorUserId, authorAgentId, createdAt, deletedAt }])),
    steps: new Map((await Promise.all(runs.map(run => t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.id))))).flat()
      .map(event => [event.id, event])),
    endedRuns: new Map(ended.map(({ id, status, startedAt, finishedAt, error, usageJson, resultJson, sessionIdAfter, logSha256 }) =>
      [id, { status, startedAt, finishedAt, error, usageJson, resultJson, sessionIdAfter, logSha256 }])),
    logs: new Map(await Promise.all(ended.map(async run => [run.id, await wholeLog(run)] as const))),
  };
}

/** Takes down the task's messages, each run's steps, and the outcome and the log of each ended run. The answer checks that all of
 * it is still there and the same. What came later may stand beside it. */
export async function recordedBefore(t: Task) {
  const before = await records(t), histories = await t.allHistories();
  for (const [what, kept] of Object.entries(before)) expect(kept.size, `${what} were recorded`).toBeGreaterThan(0);
  expect([...before.logs.values()].some(Boolean), "a run's log has been read").toBe(true);
  expect(histories.flat().filter(Boolean).length, "the conversation has its file").toBeGreaterThan(0);
  return async function stillThere() {
    const after = await records(t), now = await t.allHistories();
    for (const what of Object.keys(before) as (keyof typeof before)[]) {
      const kept = new Map([...before[what].keys()].map(id => [id, (after[what] as Map<unknown, unknown>).get(id)]));
      expect(kept, `${what} from before are all there, unchanged`).toEqual(before[what]);
    }
    histories.forEach((files, box) => { for (const file of files) expect(now[box]?.filter(later => later.startsWith(file)).length,
      `the conversation's file is there and only grew, among ${now[box]?.length} in this box`).toBe(1); });
  };
}
