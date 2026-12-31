// Fork: a sandbox was replaced while it held the only copy of an answered turn. Nothing of ours ever removes it: not its age, and
// not a provider's add-on that can't pause it. Real queue, PostgreSQL, object store, executor, Runner and cleanup; only the
// provider and the model are stand-ins.
// test-budget:allow-standalone-db: a whole task whose sandbox is replaced, and the cleanup's own claims on its lease.
import { and, eq, sql } from "drizzle-orm";
import { afterAll, expect, vi } from "vitest";
import { environmentLeases, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";
import { warmRetirementSaveWait } from "./native-session-executor.js";

const DAY = 24 * 60 * 60_000;

describeEmbeddedPostgres("a replaced sandbox with the only copy of a turn", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  // A start waits minutes for such a sandbox, and for the refused save. Here it doesn't.
  const { ms } = onlyCopyWait, { delaysMs } = warmRetirementSaveWait;
  onlyCopyWait.ms = 0;
  warmRetirementSaveWait.delaysMs = [100];
  afterAll(() => { onlyCopyWait.ms = ms; warmRetirementSaveWait.delaysMs = delaysMs; });

  /** The last answered turn is in the first sandbox alone, with an earlier save or with none. The task goes on in a second one. */
  async function replaced(options: { cannotStop: boolean; earlierSave: boolean }) {
    const t = await refusingSandboxTask(fixture);
    try {
      const answered = async (words: string) => {
        await t.say(words);
        const run = (await t.drain()).at(-1)!;
        expect(run.status, run.error ?? words).toBe("succeeded");
        return run;
      };
      let refusing = !options.earlierSave, refused = false, box = "";
      t.provider.cannotStop = options.cannotStop;
      t.provider.reopenRecordedFolder = true;
      t.provider.refuse = ({ providerLeaseId, direction, to }) => refusing && (!box || providerLeaseId === box)
        && direction === "out" && to.includes("/failover-backups/") && (refused = true);
      let last = await answered("Check March.");
      box = [...t.boxes.keys()][0]!;
      if (options.earlierSave) {
        await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId),
          eq(nativeHarnessBackups.status, "current")))).map(save => save.runId), { timeout: 30_000 }).toEqual([last.id]);
        refusing = true;
        last = await answered("Check April too.");
      }
      await expect.poll(() => refused, { timeout: 30_000 }).toBe(true);
      t.provider.resume = () => "expired";
      await answered("And May?");
      expect(t.boxes.size, "the task goes on in a second sandbox").toBe(2);

      const lease = async () => (await t.db.select().from(environmentLeases).where(and(
        eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.heartbeatRunId, last.id))))[0]!;
      const write = async (metadata: Record<string, unknown>) => {
        await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify(metadata)}::jsonb` })
          .where(eq(environmentLeases.id, (await lease()).id));
      };
      return { t, box, lease,
        /** The cleanup looks as often as it likes, and an earlier failure doesn't hold it back. */
        cleanUp: async () => {
          for (let pass = 0; pass < 3; pass++) {
            await write({ pendingCleanupRetryAfterMs: 0 });
            await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
          }
        },
        /** Everything that this lease says of its time is that much longer ago. */
        daysPass: async (days: number) => {
          const { metadata } = await lease(), earlier = (at: string) => new Date(Date.parse(at) - days * DAY).toISOString();
          const mark = metadata!.reusableSandboxKeptAfterReplacement as { recordedAt: string };
          const putAway = metadata!.sandboxPutAway as { at: string; until: string } | undefined;
          await write({ reusableSandboxKeptAfterReplacement: { ...mark, recordedAt: earlier(mark.recordedAt) },
            ...(putAway ? { sandboxPutAway: { at: earlier(putAway.at), until: earlier(putAway.until) } } : {}) });
        },
        stands: async (when: string) => {
          expect(t.boxes.has(box), `the only copy is there ${when}`).toBe(true);
          expect(t.cleanup.filter(call => call.providerLeaseId === box && call.method === "environmentDestroyLease"), `nobody asks for its end ${when}`).toEqual([]);
        } };
    } catch (error) { await t.close(); throw error; }
  }

  boxIt.each([["has a stop call", false], ["only takes a sandbox back", true]] as const)(
    "stands, stopped, also after 31 and after 61 days: its provider %s", async (_provider, cannotStop) => {
      const { t, box, cleanUp, daysPass, stands } = await replaced({ cannotStop, earlierSave: true });
      try {
        await cleanUp();
        await stands("at first");
        expect(t.running.has(box), "stopped").toBe(false);
        for (const [days, when] of [[31, "after 31 days"], [30, "after 61 days"]] as const) {
          await daysPass(days);
          await cleanUp();
          await stands(when);
          expect(t.running.has(box), `stopped ${when}`).toBe(false);
        }
      } finally { await t.close(); }
    }, 240_000);

  // The add-ons for E2B, Daytona and boxd: they pause a sandbox at its release. When that fails, they delete it, unless the lease
  // they are given names a save. Their own tests hold them to that with the same empty mark.
  boxIt.each([["there is no save yet", false], ["there is an earlier save", true]] as const)(
    "stands when its add-on can't pause it, and is put away when it can: %s", async (_save, earlierSave) => {
      const { t, box, lease, cleanUp, daysPass, stands } = await replaced({ cannotStop: true, earlierSave });
      const { call } = t.pluginWorkerManager;
      let canPause = false, asked = 0;
      const addOn = vi.spyOn(t.pluginWorkerManager, "call").mockImplementation((async (...args: Parameters<typeof call>) => {
        const [plugin, method, params] = args as unknown as [string, string, { providerLeaseId?: string; leaseMetadata?: Record<string, unknown> }];
        if (method !== "environmentReleaseLease" || params.providerLeaseId !== box) return call(...args);
        asked++;
        if (canPause) return call(...args);
        if (params.leaseMetadata?.nativeHarnessBackup) throw new Error("the sandbox can't be paused");
        await call(plugin, "environmentDestroyLease", params as never);
        return undefined;
      }) as typeof call);
      try {
        const savedByLease = async () => Boolean((await lease()).metadata?.nativeHarnessBackup);
        expect(await savedByLease()).toBe(earlierSave);
        await cleanUp();
        expect(asked).toBeGreaterThan(0);
        await stands("when the pause fails");
        expect(await savedByLease(), "its lease names no save that isn't there").toBe(earlierSave);
        // The cleanup still owes it a stop.
        expect(await lease()).toMatchObject({ status: "pending_cleanup" });
        canPause = true;
        await cleanUp();
        await stands("when the pause works");
        expect(t.running.has(box), "put away").toBe(false);
        // The next look comes after 30 days, and then the pause can fail again.
        canPause = false;
        const before = asked;
        await daysPass(31);
        await cleanUp();
        expect(asked).toBeGreaterThan(before);
        await stands("when the pause fails after 31 days");
      } finally { addOn.mockRestore(); await t.close(); }
    }, 240_000);
});
