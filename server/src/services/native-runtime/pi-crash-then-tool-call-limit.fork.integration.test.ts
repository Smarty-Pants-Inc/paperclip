// Fork: a start fell while Pi opened the saved conversation. The server's own next start went well and ended at the limit of
// tool calls: the run that goes on from there must not ask for the crash again. Or it had to wait before it began: then its
// retry goes on after the crash in its place. Real heartbeat, PostgreSQL, Runner and run completion; Pi's command is a stand-in.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect } from "vitest";
import { heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";

describeEmbeddedPostgres("what comes after the start that goes on from a crash", () => {
  const task = piCrashFixture();

  realProcessIt("goes on in the same conversation once the restored run has reached the limit", async () => {
    const t = await task();
    const restored = (await t.recover("cap"))[2]!;
    expect(restored, restored.error ?? "restored run").toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId,
      contextSnapshot: { requireSameSession: true } });
    expect((await t.runs())[3]).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "pi_tool_call_limit_reached", retryOfRunId: restored.id });
    await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60_000));
    const next = (await t.recover("ok"))[3]!;
    expect(next, next.error ?? "the run that goes on").toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume, t.resume]);
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
  }, 120_000);

  realProcessIt.each([["goes on in the same conversation after one wait", 1, false], ["goes on in the same conversation after two waits", 2, false],
    ["asks for the crash as before when the run between them had begun", 1, true]] as const)("%s for the agent's account before that start", async (_what, waits, begun) => {
    const t = await task(), limited = randomUUID();
    // Another run of this agent has just reported the account's limit.
    await t.db.insert(heartbeatRuns).values({ id: limited, companyId: t.companyId, agentId: t.agentId, status: "failed", errorCode: "native_provider_usage_limit",
      error: "The account has reached its limit", runtimeMode: "native", driverKind: "pi_rpc", responsibleUserId: t.owner, invocationSource: "automation",
      startedAt: new Date(), finishedAt: new Date(), resultJson: { providerFailure: { schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn",
        category: "rate_limit", retryability: "transient", retryAt: new Date(Date.now() + 10 * 60_000).toISOString(), message: "The account has reached its limit" } } });
    const starts = async () => (await t.runs()).filter(run => ![limited, t.first.id, t.crashed.id].includes(run.id));
    await t.recover("ok");
    const due = () => t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60 * 60_000));
    if (waits === 2) { await due(); await t.recover("ok"); }
    expect((await starts()).map(run => [run.status, run.errorCode])).toEqual([...Array.from({ length: waits }, () => ["cancelled", "provider_limit_wait"]), ["scheduled_retry", null]]);
    await t.db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, limited));
    if (begun) await t.db.update(heartbeatRuns).set({ resultJson: { ...(await starts())[0]!.resultJson, executionRecovery: { kind: "ai_connection_wait", providerWorkStarted: true } } })
      .where(eq(heartbeatRuns.id, (await starts())[0]!.id));
    await due();
    await t.recover("ok");
    const answer = (await starts()).at(-1)!;
    if (begun) {
      expect(answer).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
      return expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    }
    expect(answer, answer.error ?? "the start after the wait").toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
  }, 120_000);
});
