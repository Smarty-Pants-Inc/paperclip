// Fork: a sandbox that was given up still holds the conversation while it waits to be removed. Its save may be opened in another
// one then, and a sandbox with the only copy of a turn is tried once more. Each asks the other's mark first, so the conversation is
// never open in two places. Real queue, worker, PostgreSQL, object store, executor and Runner; only the provider and the model are
// stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import { environmentLeases, heartbeatRuns, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentService } from "../environments.js";
import { reusableSandboxRetired } from "../reusable-sandbox-kept-marker.js";
import { tryRetiredSandboxOnceMore } from "../reusable-sandbox-resume-replacement.js";
import { readNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { retiredSourceAuthorizesNativeBackupRestore, SUPERSEDED_REUSABLE_SANDBOX_KEY } from "./native-retired-backup-source.js";

describeEmbeddedPostgres("a conversation whose sandbox was given up and waits to be removed", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  /** Two answered turns, both saved. Then a wake of their sandbox answers "expired". */
  async function givenUp() {
    const t = await refusingSandboxTask(fixture);
    const saved = async () => (await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId),
      eq(nativeHarnessBackups.status, "current")))).map(row => row.runId);
    try {
      for (const words of ["Check March.", "Check April too."]) {
        await t.say(words);
        const run = (await t.drain()).at(-1)!;
        expect(run.status, run.error ?? words).toBe("succeeded");
        await expect.poll(saved, { timeout: 15_000 }).toEqual([run.id]);
      }
      const box = [...t.boxes.keys()][0]!, second = (await t.runs())[1]!;
      const lease = async () => (await environmentService(t.db).getLeaseById((await t.db.select({ id: environmentLeases.id }).from(environmentLeases)
        .where(and(eq(environmentLeases.providerLeaseId, box), eq(environmentLeases.heartbeatRunId, second.id))))[0]!.id))!;
      t.provider.resume = () => "expired";
      /** What a start asks before it opens the save in another sandbox. */
      const opensElsewhere = async (runId: string) => {
        const stamp = readNativeHarnessBackupStamp((await lease()).metadata?.nativeHarnessBackup, box)!;
        return retiredSourceAuthorizesNativeBackupRestore(t.db, { companyId: t.companyId, currentRunId: runId, normalizedSessionId: stamp.normalizedSessionId,
          manifest: stamp, manifestSha256: stamp.manifestSha256, targetProviderLeaseId: "another-sandbox" });
      };
      return { t, box, second, lease, opensElsewhere };
    } catch (error) { await t.close(); throw error; }
  }

  /** As `givenUp`, and no new sandbox came. The save is as old as the end of its run, so that sandbox counts as the only copy. */
  async function onlyCopy() {
    const all = await givenUp(), { t, second, lease } = all;
    try {
      const stamp = readNativeHarnessBackupStamp((await lease()).metadata?.nativeHarnessBackup, all.box)!;
      await t.db.update(heartbeatRuns).set({ finishedAt: new Date(Date.parse(stamp.completedAt) + 1_000) }).where(eq(heartbeatRuns.id, second.id));
      t.provider.create = () => true;
      await t.say("Please go on.");
      expect((await t.drain()).at(-1)!.status, "no sandbox").toBe("failed");
      expect(await lease()).toMatchObject({ status: "pending_cleanup" });
      expect(reusableSandboxRetired(await lease())).toBe(true);
      t.provider.create = undefined;
      return all;
    } catch (error) { await t.close(); throw error; }
  }

  boxIt("goes on when the first start in the new sandbox failed before its turn", async () => {
    const { t, box, lease } = await givenUp();
    try {
      let refused = 0;
      t.provider.refuse = ({ providerLeaseId, direction, to }) => providerLeaseId !== box && direction === "in" && to.includes("/paperclip-runner/bin/") && ++refused === 1;
      await t.say("Please go on.");
      const failed = (await t.drain()).at(-1)!;
      expect(refused).toBe(1);
      expect(failed.status).toBe("failed");
      expect(await t.turns(), "no turn began").toHaveLength(2);
      expect(await lease(), "it still waits to be removed").toMatchObject({ status: "pending_cleanup" });
      await t.say("And May?");
      const last = (await t.drain()).at(-1)!;
      expect(last.status, last.error ?? "the message is answered").toBe("succeeded");
      expect((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
      expect((await t.turns()).at(-1)!.before, "it knows both turns before").toBe(2);
    } finally { await t.close(); }
  }, 240_000);

  // The provider took it down and says nothing more, or its answer was lost. The save is in the store, and that is enough.
  boxIt.each([["its provider sees it gone", "destroyed", "nothing"], ["its provider sees it gone", "destroyed", "an error"], ["its provider has no stop", "active", "nothing"],
    ["its provider has no stop", "active", "an error"]] as const)("goes on in a new one when it was destroyed without a receipt: %s (%s), and it answers the destroy with %s", async (_how, seen, answer) => {
    const { t, box, second } = await givenUp();
    try {
      // The save can be made just before its run is written down as ended. Here it is the later of the two, so the sandbox holds nothing more.
      await t.db.update(heartbeatRuns).set({ finishedAt: new Date(second.finishedAt!.getTime() - 5_000) }).where(eq(heartbeatRuns.id, second.id));
      const { call } = t.pluginWorkerManager;
      const gone = vi.spyOn(t.pluginWorkerManager, "call").mockImplementation((async (...args: Parameters<typeof call>) => {
        const result = await call(...args);
        if (args[1] !== "environmentDestroyLease") return result;
        if (answer === "an error") throw new Error("the answer was lost");
        return undefined;
      }) as typeof call);
      try {
        t.provider.cannotStop = seen === "active";
        t.provider.inspect = () => t.boxes.has(box) ? seen : "destroyed";
        t.provider.create = () => true;
        await t.say("Please go on.");
        expect((await t.drain()).at(-1)!.status, "no sandbox").toBe("failed");
        expect(t.boxes.has(box), "it is gone").toBe(false);
        t.provider.create = undefined;
        await t.say("And May?");
        const last = (await t.drain()).at(-1)!, leases = await t.db.select({ status: environmentLeases.status, reason: environmentLeases.failureReason, metadata: environmentLeases.metadata })
          .from(environmentLeases).where(eq(environmentLeases.providerLeaseId, box));
        const saw = JSON.stringify([last.error, leases.map(({ status, reason, metadata }) => [status, reason, metadata?.remoteExecutionTermination, metadata?.reusableSandboxKeptAfterReplacement])]);
        expect(last.status, saw).toBe("succeeded");
        expect((await t.opens()).filter(open => open.event === "start"), `one conversation ${saw}`).toHaveLength(1);
        expect((await t.turns()).at(-1)!.before, "it knows both turns before").toBe(2);
        // Nothing stays owed once the provider says so.
        gone.mockRestore();
        for (let pass = 0; pass < 2; pass++) {
          await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || '{"pendingCleanupRetryAfterMs":0}'::jsonb` }).where(eq(environmentLeases.providerLeaseId, box));
          await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        }
        expect((await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, box))).at(-1)).toMatchObject({ status: "expired" });
      } finally { gone.mockRestore(); }
    } finally { await t.close(); }
  }, 240_000);

  boxIt("opens nowhere else while a run tries that sandbox once more", async () => {
    const { t, box, lease, opensElsewhere } = await onlyCopy();
    try {
      t.provider.resume = undefined;
      // The run has taken the mark, and the provider has not answered its wake yet.
      let asked = false, answer: () => void = () => undefined;
      const answered = new Promise<void>(resolve => { answer = resolve; }), { call } = t.pluginWorkerManager;
      const wake = vi.spyOn(t.pluginWorkerManager, "call").mockImplementation((async (...args: Parameters<typeof call>) => {
        if (args[1] === "environmentResumeLease") { asked = true; await answered; }
        return call(...args);
      }) as typeof call);
      try {
        await t.say("And May?");
        const start = t.drain();
        await expect.poll(() => asked, { timeout: 30_000 }).toBe(true);
        expect((await lease()).metadata?.reusableSandboxKeptAfterReplacement).toMatchObject({ triedBy: (await t.runs()).at(-1)!.id });
        const elsewhere = await opensElsewhere(randomUUID());
        answer();
        await start;
        expect(elsewhere, "the other start waits for that try").toBe(false);
      } finally { answer(); wake.mockRestore(); }
      const last = (await t.runs()).at(-1)!;
      expect(last.status, last.error ?? "the message is answered").toBe("succeeded");
      expect([...t.boxes.keys()], "in the same sandbox").toEqual([box]);
      expect((await t.turns()).at(-1)!.before, "it knows both turns before").toBe(2);
      expect((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
    } finally { await t.close(); }
  }, 240_000);

  boxIt("is not tried once more when its save was opened elsewhere", async () => {
    const { t, box, lease, opensElsewhere } = await onlyCopy();
    try {
      // A start that read the record before the other one wrote its claim.
      const before = await lease();
      expect(await opensElsewhere((await t.runs()).at(-1)!.id)).toBe(true);
      t.running.delete(box);
      expect(await tryRetiredSandboxOnceMore(t.db, before, randomUUID())).toBeNull();
      expect(await lease()).toMatchObject({ status: "pending_cleanup", metadata: { [SUPERSEDED_REUSABLE_SANDBOX_KEY]: { reason: "harness_backup_restored_elsewhere" } } });
      expect(reusableSandboxRetired(await lease()), "it still waits to be removed").toBe(true);
    } finally { await t.close(); }
  }, 240_000);
});
