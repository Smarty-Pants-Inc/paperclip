// Fork: the server's own continuation after the limit of tool calls falls while Pi opens the saved conversation. That is a
// crash like any other opening's: the server starts again in the same conversation. Real heartbeat, PostgreSQL, Runner and
// run completion; Pi's command is a stand-in.
import { writeFile } from "node:fs/promises";
import { eq } from "drizzle-orm";
import { expect } from "vitest";
import { issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { nativeStartsFixture } from "../../__tests__/helpers/native-starts.fork.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { NATIVE_TOOL_CALL_LIMIT_EXHAUSTED_ACTION } from "./native-tool-call-limit.js";

describeEmbeddedPostgres("a crash at the opening of the continuation after the limit of tool calls", () => {
  const open = piConversationFixture(undefined, undefined, nativeStartsFixture());

  async function fallen() {
    const t = await open();
    await writeFile(t.mode, "cap");
    const capped = (await t.wake())[1]!;
    expect(capped, capped.error ?? "capped run").toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    await writeFile(t.mode, "exit");
    await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60_000));
    const run = (await t.drain())[2]!;
    expect(run, run.error ?? "fallen start").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed",
      scheduledRetryReason: "pi_tool_call_limit_reached", nativeSessionId: t.first.nativeSessionId });
    await writeFile(t.mode, "ok");
    const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
    const pass = async () => { await settleUnrecoverableExecutions(t.db, new Date()); await deliverReconciledExecutions(t.db, t.heartbeat.wakeup); return t.drain(); };
    return { ...t, fallen: run, task, pass };
  }

  realProcessIt("the server starts again in the same conversation", async () => {
    const t = await fallen();
    const next = (await t.pass())[3];
    expect(next, next?.error ?? "the next start").toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume, t.resume]);
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
  }, 120_000);

  realProcessIt("a recovered turn that reaches the limit continues without reusing the crash receipt", async () => {
    const t = await fallen();
    await writeFile(t.mode, "cap");
    const recovered = (await t.pass())[3]!;
    expect(recovered).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId,
      contextSnapshot: { requireSameSession: true, crashStatusVersion: expect.any(Number) } });
    await writeFile(t.mode, "ok");
    await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60_000));
    const next = (await t.drain())[4]!;
    expect(next, next?.error ?? "the next limit continuation").toMatchObject({ status: "succeeded",
      retryOfRunId: recovered.id, scheduledRetryReason: "pi_tool_call_limit_reached", nativeSessionId: t.first.nativeSessionId });
    for (const key of ["requireSameSession", "crashStatusVersion", "crashStatusDecisionId"]) {
      expect(next.contextSnapshot).not.toHaveProperty(key);
    }
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume, t.resume, t.resume]);
    expect((await t.task()).status).toBe("done");
  }, 120_000);

  realProcessIt("a crash of the last permitted start grants no further ones: at the next limit the task asks a person", async () => {
    const t = await open();
    await writeFile(t.mode, "cap");
    await t.wake();
    const due = async () => { await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60_000)); return t.drain(); };
    await due();
    expect((await due()).slice(0, 4).map(run => [run.status, run.scheduledRetryAttempt])).toEqual(
      [["succeeded", 0], ["succeeded", 0], ["succeeded", 1], ["succeeded", 2]]);
    await writeFile(t.mode, "exit");
    const last = (await due())[4]!;
    expect(last, last.error ?? "last permitted start").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed",
      scheduledRetryReason: "pi_tool_call_limit_reached", scheduledRetryAttempt: 3 });
    await writeFile(t.mode, "cap");
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    const recovered = (await t.drain())[5]!;
    expect(recovered, recovered?.error ?? "recovered start").toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    expect(await due()).toHaveLength(6);
    const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect(task).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: NATIVE_TOOL_CALL_LIMIT_EXHAUSTED_ACTION } });
  }, 180_000);

  realProcessIt("a person who has parked the task since keeps the last word", async () => {
    const t = await fallen();
    await issueService(t.db).update(t.issueId, { companyGuard: t.companyId, actorUserId: t.owner, status: "blocked" });
    expect(await t.pass()).toHaveLength(3);
    expect((await t.task()).status).toBe("blocked");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 120_000);
});
