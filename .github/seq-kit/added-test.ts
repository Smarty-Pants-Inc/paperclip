// Looks on and writes down, judges nothing. The last answer is in no save, its sandbox does not wake, and for a
// while there is no new one. Then there are sandboxes again and the person writes. Runs on build 17b's tree and on build 18's.
import { eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { environmentLeases, issueComments, nativeHarnessBackups } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { warmRetirementSaveWait } from "./native-session-executor.js";

describeEmbeddedPostgres("no sandbox for a while", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  boxIt("looks on", async () => {
    (warmRetirementSaveWait as any).delaysMs = [100];
    const wait = (await import("../reusable-sandbox-resume-replacement.js").catch(() => ({})) as any).onlyCopyWait;
    if (wait) Object.assign(wait, { ms: 3_000, everyMs: 1_000 });
    const t = await refusingSandboxTask(fixture) as any;
    const say = async (words: string) => { await t.say(words); await t.drain(); };
    const look = async (when: string) => {
      const runs = await t.runs(), opens = await t.opens();
      const told = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map((row: any) => `${row.authorType}: ${String(row.body).slice(0, 110)}`);
      const heard: Record<string, number> = {};
      for (const words of ["Check March.", "Check April too.", "Please go on.", "And May?", "And June?"]) { const n = await t.heard(words); heard[words] = Array.isArray(n) ? n.length : n; }
      console.log("LOOK " + JSON.stringify({ when, holds: (await t.holds()).map((row: any) => `${row.kind ?? ''} ${row.cause} ${row.status} ${row.outcome ?? ''}`), runs: runs.map((run: any) => `${run.status} ${run.errorCode ?? "-"} ${String(run.error ?? "").slice(0, 120)}`), heard, opens: opens.map((open: any) => `${open.event} ${open.thread.slice(-6)}`), told: told.slice(-4) }));
    };
    const later = async () => {
      for (let pass = 0; pass < 3; pass++) {
        await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{reusableSandboxKeptAfterReplacement,recordedAt}', to_jsonb(${new Date(Date.now() - 6 * 60_000).toISOString()}::text))` })
          .where(sql`${environmentLeases.metadata} ? 'reusableSandboxKeptAfterReplacement'`);
        await t.heartbeat.sweepPendingCleanupLeases?.({ backoffMs: 0 });
        await t.heartbeat.promoteDueScheduledRetries?.(new Date(Date.now() + 30 * 60_000));
        await t.drain();
      }
    };
    try {
      await say("Check March.");
      const first = (await t.runs())[0];
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).filter((row: any) => row.status === "current").map((row: any) => row.runId), { timeout: 15_000 }).toEqual([first.id]);
      const [box] = [...t.boxes.keys()];
      let refused = 0, noNew = false;
      t.provider.refuse = ({ providerLeaseId, direction, to }: any) => providerLeaseId === box && direction === "out" && String(to).includes("/failover-backups/") && ++refused > 0;
      await say("Check April too.");
      await expect.poll(() => refused, { timeout: 15_000 }).toBeGreaterThan(0);
      t.provider.resume = () => "expired"; t.provider.stopsAtRelease = true;
      const real = t.pluginWorkerManager.call;
      t.pluginWorkerManager.call = async (...args: any[]) => {
        if (args[1] === "environmentAcquireLease" && noNew) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "create refused" });
        return real(...args);
      };
      noNew = true;
      await say("Please go on."); await look("no sandbox to be had");
      await later(); noNew = false;
      await look("before she writes again");
      await say("And May?"); await look("she has written: And May?");
      await later(); await look("half an hour later, nobody wrote");
      await say("And June?"); await look("she has written: And June?");
      await later(); await look("half an hour later again");
    } finally { await t.close(); }
  }, 600_000);
});
