// Fork: the sandbox's disk is exchanged while the new pack is unpacked, and what is left of the half pack can't be deleted at
// once. The run ends, but the next one has to start by itself and go on in the same conversation. Real queue, PostgreSQL,
// executor, Runner, tar and rm; the provider is a stand-in at its plug-in's RPC edge.
import { spawnSync } from "node:child_process";
import { mkdirSync } from "node:fs";
import { sql, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { FRESH_CONTINUATION_SAVED_WORK_BOUND_MS } from "../fresh-continuation-fallback.js";

const WORDS = "Check April too.";
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a half unpacked pack that can't be deleted at once", () => {
  let t: Task;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });

  boxIt("ends the run, and the next one starts by itself in the same conversation", async () => {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    await t.upgradePack();
    let locked: string | undefined, unpackings = 0;
    const inBox = (...command: string[]) => {
      const done = spawnSync("nsenter", ["--preserve-credentials", "--user", "--mount", "--target", String([...t.boxes.values()][0]!.pid), "--", ...command], { encoding: "utf8" });
      expect(done.status, done.stderr).toBe(0);
    };
    t.provider.refusePack = (phase, args, outside) => {
      if (phase !== "extract") return false;
      if (++unpackings > 1) return false;
      const target = /test ! -L '([^']+provider-pack[^']*)'/.exec(args[1]!)?.[1] ?? /-C '([^']+)'/.exec(args[1]!)![1]!;
      process.stdout.write(`TARGET ${target}\nCMD ${args[1]!.slice(0, 900)}\n`);
      // The exchange holds a folder of the half pack: rm says "Device or resource busy" and ends with 1.
      locked = `${target}/of-the-exchanged-disk`; mkdirSync(outside(locked), { recursive: true }); inBox("mount", "-t", "tmpfs", "none", locked);
      return true; // tar's own failure, code 2
    };
    await t.say(WORDS, {});
    const failed = (await t.drain()).at(-1)!;
    const [f] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, failed.id));
    process.stdout.write(`FIRST ${failed.status} ${failed.errorCode} ${failed.error} phase=${f?.phase} code=${f?.failureCode} unpackings=${unpackings}\n`);
    expect(failed.status).toBe("failed");
    expect(await t.heard(WORDS)).toBe(0);
    inBox("umount", locked!); // The exchange is over.
    let last = failed;
    for (let n = 0; n < 6 && last.status !== "succeeded"; n++) {
      const checks = (await t.holds()).map(h => { const c = h.evidence.freshContinuationCheck as { nextCheckAt?: number; firstPendingAt?: number } | undefined;
        return Math.max(c?.nextCheckAt ?? 0, (c?.firstPendingAt ?? 0) + FRESH_CONTINUATION_SAVED_WORK_BOUND_MS); });
      const later = new Date(Math.max(Date.now() + 60 * 60_000, ...checks) + 1);
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.runId} = ${last.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(later);
      last = (await t.drain()).at(-1)!;
    }
    const runs = await t.runs();
    process.stdout.write(`RUNS ${runs.map(r => `${r.status}/${r.errorCode ?? "-"}/${r.nativeSessionId === first!.nativeSessionId ? "same" : "other"}`).join(" | ")} heard=${await t.heard(WORDS)}\n`);
    expect(last.status, "a run that nobody had to start").toBe("succeeded");
    expect(last.id).not.toBe(failed.id);
    expect(last.nativeSessionId).toBe(first!.nativeSessionId);
    expect(await t.heard(WORDS)).toBe(1);
  }, 240_000);
});
