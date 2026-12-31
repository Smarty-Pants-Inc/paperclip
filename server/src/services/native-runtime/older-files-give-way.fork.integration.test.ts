// Fork: a server's own files can still name an earlier turn when a later one ran on another server. They give way to the later
// one by the order in which the two began. When the earlier run was made, and when its last event arrived, say nothing about
// that. Real queue, PostgreSQL, executor, Runner and a second server process; the provider and the model are stand-ins.
import { and, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, environments, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, PROVIDER, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";

describeEmbeddedPostgres("a server whose files name an earlier turn", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    await t.db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig as object, lifecycleMode: "per_turn" } }).where(eq(agents.id, t.agentId));
    // Every turn gets a sandbox of its own, filled from the save.
    await t.db.update(environments).set({ config: { provider: PROVIDER, reuseLease: false } }).where(eq(environments.id, t.environmentId));
  });
  afterEach(async () => { await t?.close(); });

  const saved = (run: { id: string }) => expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, run.id)))
    .some(b => b.status === "current"), { timeout: 30_000 }).toBe(true);

  boxIt.each(["nothing else happened", "its last event arrived after the later one had begun", "it was made after the later one"] as const)(
    "goes on from the later turn when %s", async what => {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await saved(first!);
    const other = await t.otherServer();
    await t.say("Check March again.", {}, other.wakeup);
    const second = (await t.runs()).find(run => run.id !== first!.id)!;
    expect(second.status, second.error ?? "second turn").toBe("succeeded");
    await saved(second);
    if (what.startsWith("its last event")) {
      const late = await t.db.update(heartbeatRunEvents).set({ createdAt: new Date(second.finishedAt!.getTime() + 1) })
        .where(and(eq(heartbeatRunEvents.runId, first!.id), eq(heartbeatRunEvents.eventType, "turn.completed"))).returning({ id: heartbeatRunEvents.id });
      expect(late.length).toBeGreaterThan(0);
    }
    if (what.startsWith("it was made")) await t.db.update(heartbeatRuns).set({ createdAt: new Date(second.createdAt.getTime() + 1) }).where(eq(heartbeatRuns.id, first!.id));
    await t.say("Check April too.");
    await t.drain();
    const last = (await t.runs()).find(run => run.id !== first!.id && run.id !== second.id)!;
    expect(last, last.error ?? "third turn").toMatchObject({ status: "succeeded", nativeSessionId: first!.nativeSessionId });
    const turns = await t.turns();
    expect(turns.map(turn => turn.before)).toEqual([0, 1, 2]);
    expect(new Set(turns.map(turn => turn.thread)).size).toBe(1);
  }, 400_000);
});
