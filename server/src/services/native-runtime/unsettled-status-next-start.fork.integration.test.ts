// Fork: a good turn after which the task's status can't be settled, the second time in a row: here a person has to review the task, and the
// agent's "done" has no checked proof. The run ends well, with its answer, files and save, but its record says `retryable_failure` and not
// `committed`. Another server that takes the next start knows nothing of the last Runner's end and asks that record. Real queue, workers, PostgreSQL, object store, executor and Runner on two
// servers; the sandbox provider and the model are stand-ins.
import { eq, ne, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, issues, nativeHarnessBackups, nativeRunFinalizations, statusDecisions } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("the start after a turn whose task could not be settled", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // The cases share a company. Work that an earlier one left waiting must not start in this one.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
  });
  afterEach(async () => { await t?.close(); });

  const records = () => t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.issueId, t.issueId));

  /** The first turn doesn't settle the task, and neither does the one follow-up that the server allows for it. */
  async function answeredTwiceUnsettled() {
    // A person has to review this task: the agent's own "done" without checked proof doesn't settle it.
    await t.db.update(issues).set({ reviewPolicy: "human_only" }).where(eq(issues.id, t.issueId));
    await t.wake();
    for (const end = Date.now() + 60_000; Date.now() < end && (await t.runs()).filter(run => run.status === "succeeded").length < 2;) {
      await t.drain();
      // The server's own worker starts the follow-up; this play runs without it.
      await t.heartbeat.dispatchPendingNativeStatusWakeups({ companyId: t.companyId });
      await new Promise(resolve => setTimeout(resolve, 250));
    }
    const runs = await t.runs(), last = runs.at(-1)!;
    expect(runs.map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    expect((await records()).find(row => row.runId === last.id)).toMatchObject({ phase: "retryable_failure",
      failureCode: "completion_evidence_incomplete", leaseOwner: null, recoveryState: null, resultId: expect.any(String) });
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .find(row => row.status === "current")?.runId, { timeout: 15_000 }).toBe(last.id);
    // The conversation rests, and its server puts it to sleep.
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    return last;
  }

  async function startOnAnotherServer(start: string, last: { id: string }) {
    const other = await t.otherServer();
    if (start === "the person's next message") await t.say(WORDS, {}, other.wakeup);
    else await other.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
      requestedByActorType: "system", requestedByActorId: null, payload: { issueId: t.issueId, mutation: "assigned_work_invariant" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_continuation_needed", previousRunId: last.id } });
    const runs = await t.runs();
    return { next: runs[2]!, seen: runs.map(run => `${run.status} ${run.errorCode ?? "-"} ${run.nativeSessionId?.slice(0, 6)} ${run.error ?? ""}`).join("\n") };
  }

  boxIt.each(["the person's next message", "the server's own follow-up"])("goes on in the same conversation when another server takes %s", async start => {
    const last = await answeredTwiceUnsettled(), { next, seen } = await startOnAnotherServer(start, last);
    expect(next.status, seen).toBe("succeeded");
    expect(next.nativeSessionId, seen).toBe(last.nativeSessionId);
    const [opened, ...later] = await t.opens();
    expect(opened!.event).toBe("start");
    expect(later.filter(open => open.event !== "resume" || open.thread !== opened!.thread), "one conversation").toEqual([]);
    const turns = (await t.turns()).slice(0, 3);
    expect(turns.map(turn => turn.before), "turns the model already knew").toEqual([0, 1, 2]);
    expect([...t.boxes.keys()]).toHaveLength(1);
    if (start === "the person's next message") expect(turns.map(turn => turn.text!.includes(WORDS))).toEqual([false, false, true]);
  }, 240_000);

  boxIt.each([["another failure wrote the record", false], ["the files were not finished", true]] as const)("still asks for a settled end when %s", async (_why, files) => {
    const last = await answeredTwiceUnsettled(), failureCode = files ? "workspace_finalization_failed" : "status_cas_exhausted";
    const [record] = await t.db.update(nativeRunFinalizations).set({ failureCode }).where(eq(nativeRunFinalizations.runId, last.id)).returning();
    if (files) await t.db.update(statusDecisions).set({ decisionJson: sql`jsonb_set(${statusDecisions.decisionJson}, '{effects,0,cause}', ${JSON.stringify(failureCode)}::jsonb)` })
      .where(eq(statusDecisions.id, record!.decisionId!));
    const { next, seen } = await startOnAnotherServer("the server's own follow-up", last);
    expect(next, seen).toMatchObject({ status: "failed", errorCode: "native_continuation_requires_reconciliation" });
    expect(await t.turns(), "nothing reached the model").toHaveLength(2);
  }, 240_000);
});
