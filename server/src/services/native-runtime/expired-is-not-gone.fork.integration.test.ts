// Fork: a provider answers a wake with "expired" also for a sandbox that is there and only fails a check. The newest turn can be
// in that sandbox alone. It must not be destroyed on that answer. Real queue, worker, PostgreSQL, object store, executor and
// Runner; only the provider and the model are stand-ins.
import { eq } from "drizzle-orm";
import { afterAll, expect } from "vitest";
import { environmentLeases, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";
import { warmRetirementSaveWait } from "./native-session-executor.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a sandbox whose wake answers expired", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  // The next message waits for the refused save before it starts. Here one repeat is enough.
  const { delaysMs } = warmRetirementSaveWait, wait = { ...onlyCopyWait };
  warmRetirementSaveWait.delaysMs = [100];
  // While the newest turn is only in that sandbox, a start waits for it for minutes. Here for seconds.
  Object.assign(onlyCopyWait, { ms: 3_000, everyMs: 1_000 });
  afterAll(() => { warmRetirementSaveWait.delaysMs = delaysMs; Object.assign(onlyCopyWait, wait); });

  /** The first turn is saved. Every save of the second one is refused, or none is. Then a wake of the box answers "expired". */
  async function wakeExpired(seen: ReturnType<NonNullable<Task["provider"]["inspect"]>>, newestSaved: boolean) {
    const t = await refusingSandboxTask(fixture);
    const saved = async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).filter(row => row.status === "current").map(row => row.runId);
    try {
      await t.say("Check March.");
      const first = (await t.drain())[0]!;
      expect(first.status, first.error ?? "first turn").toBe("succeeded");
      await expect.poll(saved, { timeout: 15_000 }).toEqual([first.id]);
      const [box] = [...t.boxes.keys()];
      let refused = 0;
      // Only out of this box, and to the end: its Runner lives on, and the server tries again when the next message takes over.
      if (!newestSaved) t.provider.refuse = ({ providerLeaseId, direction, to }) =>
        providerLeaseId === box && direction === "out" && to.includes("/failover-backups/") && ++refused > 0;
      await t.say("Check April too.");
      const second = (await t.drain())[1]!;
      expect(second.status).toBe("succeeded");
      if (newestSaved) await expect.poll(saved, { timeout: 15_000 }).toEqual([second.id]);
      else await expect.poll(() => refused, { timeout: 15_000 }).toBeGreaterThan(0);
      t.provider.resume = () => "expired";
      t.provider.inspect = () => seen;
      await t.say("Please go on.");
      const last = (await t.drain()).at(-1)!;
      expect(last.status, last.error ?? "the message is answered").toBe("succeeded");
      expect((await t.turns()).filter(turn => turn.text!.includes("Please go on.")), "once").toHaveLength(1);
      const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, box!))).find(row => row.heartbeatRunId === second.id)!;
      const stamp = (await lease()).metadata?.nativeHarnessBackup as { completedAt: string } | undefined;
      if (!newestSaved) expect(stamp && Date.parse(stamp.completedAt) >= second.finishedAt!.getTime(), "saved after all").toBeFalsy();
      return { t, lease, there: () => t.boxes.has(box!), others: () => t.boxes.size - Number(t.boxes.has(box!)) };
    } catch (error) { await t.close(); throw error; }
  }

  boxIt.each([["is there", "active"], ["is stopped", "stopped"], ["may be there", "unknown"], ["is not proven to be gone", "unproven"]] as const)(
    "keeps its disk with the only copy of a turn when it %s", async (_how, seen) => {
      const { t, lease, there, others } = await wakeExpired(seen, false);
      try {
        expect(there()).toBe(true);
        expect(others(), "the message went on in a box of its own").toBe(1);
        // The cleanup looks at it as often as it likes: it stops the box and leaves its disk alone.
        for (let pass = 0; pass < 3; pass++) await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        expect(there()).toBe(true);
        expect(await lease()).toMatchObject({ metadata: { remoteExecutionTermination: { state: "stopped" } } });
      } finally { await t.close(); }
    }, 240_000);

  boxIt("is removed by the cleanup once every turn in it is saved", async () => {
    const { t, there } = await wakeExpired("active", true);
    try {
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      expect(there()).toBe(false);
    } finally { await t.close(); }
  }, 240_000);

  boxIt("is replaced at once when its provider sees it destroyed", async () => {
    const { t, lease } = await wakeExpired("destroyed", false);
    try { expect(await lease()).toMatchObject({ status: "expired", metadata: { remoteExecutionTermination: { state: "destroyed" } } }); } finally { await t.close(); }
  }, 240_000);
});
