import { and, eq } from "drizzle-orm";
import { expect } from "vitest";
import { activityLog, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { heldTaskFixture, expectResumedOnce, minutes, timer, type Held } from "../../__tests__/helpers/pi-crash-held-task.fork.js";

// The task's timer is part of its policy, and only says when to look again: a change of the timer alone decides nothing.
describeEmbeddedPostgres("the timer on a task held after a crashed resume", () => {
  const heldTask = heldTaskFixture();
  const stored = async (t: Held) => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  /** The task had this policy before its provider ended. */
  const had = (t: Held, policy: { monitor: { nextCheckAt: string } } & Record<string, unknown>) => t.db.update(issues).set({
    executionPolicy: { mode: "normal", commentRequired: true, stages: [], ...policy }, monitorNextCheckAt: new Date(policy.monitor.nextCheckAt),
  }).where(eq(issues.id, t.issueId));

  realProcessIt.each([
    { write: "an agent's new timer", delay: 30, limit: null },
    { write: "an agent's later timer beside an unchanged review limit", delay: 60, limit: 3 },
  ])("resumes the same conversation once after $write", async ({ delay, limit }) => {
    const t = await heldTask();
    const review = limit === null ? {} : { maxReviewRounds: limit };
    if (limit !== null) await had(t, { ...timer(minutes(30)), ...review });
    const next = minutes(delay);
    await t.written(await t.api("agent").patch(`/api/issues/${t.issueId}`)
      .send({ executionPolicy: { ...timer(next), ...review } }), false);
    expect(await stored(t)).toMatchObject({
      executionPolicy: { monitor: { nextCheckAt: next.toISOString() }, ...review },
      monitorNextCheckAt: next,
    });
    await expectResumedOnce(t, false);
  }, 180_000);

  realProcessIt("resumes the same conversation once after a person takes the timer away", async () => {
    const t = await heldTask();
    await had(t, timer(minutes(30)));
    await t.written(await t.api("person").patch(`/api/issues/${t.issueId}`).send({ executionPolicy: null }), false);
    expect(await stored(t)).toMatchObject({ executionPolicy: null, monitorNextCheckAt: null });
    await expectResumedOnce(t, false);
  }, 180_000);

  realProcessIt("starts nothing when a person changes only the mode of a timer-only policy", async () => {
    const t = await heldTask();
    const monitor = { ...timer(minutes(30)).monitor, scheduledBy: "board" as const };
    await had(t, { monitor });
    await t.written(await t.api("person").patch(`/api/issues/${t.issueId}`)
      .send({ executionPolicy: { mode: "auto", monitor } }), false);
    expect(await stored(t)).toMatchObject({ executionPolicy: { mode: "auto", monitor } });
    expect.soft(await t.cancelledHolds()).toBe(1);
    expect((await t.recovered()).map(run => run.status)).toEqual(["succeeded", "failed"]);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
  }, 180_000);

  realProcessIt("starts one run when the new timer is due while the hold still stands", async () => {
    const t = await heldTask("timeout", "workspace");
    await t.written(await t.api("agent").patch(`/api/issues/${t.issueId}`).send({ executionPolicy: timer(minutes(30)) }), false);
    expect((await stored(t)).monitorNextCheckAt).not.toBeNull();
    // The server's own timer pass, at a time when the timer is due. The system has not resumed the conversation yet.
    await t.heartbeat.tickIssueMonitors(minutes(31));
    // The timer waits for the hold; it is not used up.
    expect.soft(await t.db.select().from(activityLog).where(and(eq(activityLog.entityId, t.issueId), eq(activityLog.action, "issue.monitor_deferred")))).toHaveLength(1);
    expect.soft(await stored(t)).toMatchObject({ monitorLastTriggeredAt: null, monitorNextCheckAt: expect.any(Date) });
    expect.soft(await t.cancelledHolds()).toBe(0);
    await t.recovered();
    // Later passes, also of the timer, start nothing more.
    await t.heartbeat.tickIssueMonitors(minutes(120));
    expect.soft((await t.recovered()).slice(2).filter(run => run.startedAt).map(run => run.status)).toEqual(["succeeded"]);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 180_000);
});
