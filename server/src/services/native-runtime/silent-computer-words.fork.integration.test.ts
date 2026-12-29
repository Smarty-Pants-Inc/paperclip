// Fork: the last turn's files are only in a sandbox that doesn't answer. The run's history says first that the messages are
// saved, then how long Paperclip waits and that the agent goes on by itself. Real queue, worker, PostgreSQL, object store,
// executor and Runner; only the provider (at its plug-in's RPC edge) and the model are stand-ins.
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { heartbeatRunEvents, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";

const WORDS = "Check May.";
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a message that waits for a sandbox that doesn't answer", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task;
  const usual = { ...onlyCopyWait };
  beforeEach(async () => {
    if (!boxSupported) return;
    Object.assign(onlyCopyWait, { ms: 120_000, everyMs: 2_000 });
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    await t.worksInFolder();
  });
  afterEach(async () => { Object.assign(onlyCopyWait, usual); await t?.close(); });

  boxIt("says first that the messages are saved, and answers once the sandbox answers again", async () => {
    let refused = false;
    t.provider.refuse = ({ direction, to }) => direction === "out" && to.includes("/failover-backups/") && (refused = true);
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(() => refused, { timeout: 30_000 }).toBe(true);
    t.provider.resume = () => "expired";
    t.provider.inspect = () => "active";
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const asked = t.say(WORDS).then(() => t.drain());
    const waits = () => t.db.select({ message: heartbeatRunEvents.message }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, t.companyId),
      eq(heartbeatRunEvents.eventType, "native.runner_connection"), sql`${heartbeatRunEvents.payload}->>'state' = 'not_responding'`));
    await expect.poll(async () => (await waits()).length, { timeout: 120_000 }).toBeGreaterThan(0);
    expect((await waits())[0]!.message)
      .toBe("Your messages are saved. Waiting up to 2 minutes for the agent’s computer, then your agent continues by itself on a new one.");
    t.provider.resume = undefined;
    t.provider.inspect = undefined;
    await asked;
    expect(await t.heard(WORDS)).toBe(1);
  }, 600_000);
});
