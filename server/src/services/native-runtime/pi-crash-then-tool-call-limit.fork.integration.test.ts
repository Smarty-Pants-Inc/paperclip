// Fork: a start fell while Pi opened the saved conversation, the server's own next start went well and ended at the limit of
// tool calls. The run that goes on from there must not ask for the crash again. Real heartbeat, PostgreSQL, Runner and run
// completion; Pi's command is a stand-in.
import { expect } from "vitest";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";

describeEmbeddedPostgres("the limit of tool calls after a crash", () => {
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
});
