// A play: her computer is gone and the provider has no other one for a while; then it has some again. Runs on build 17's tree and on build 18's. Real queue, worker, PostgreSQL, object store, executor and Runner.
import { eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { environments, nativeHarnessBackups } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";

describeEmbeddedPostgres("no free computer", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  boxIt.each([["saved", "writes again"], ["saved", "only waits"], ["not saved", "writes again"], ["not saved", "only waits"]] as const)(
    "last turn %s, the person %s", async (last, person) => {
      const t = await refusingSandboxTask(fixture), sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));
      const line = (text: string) => process.stdout.write(`NOCOMPUTER last turn ${last}, she ${person}: ${text}\n`);
      try {
        // The environment names a history store.
        await t.db.update(environments).set({ config: sql`${environments.config} || '{"piHistoryConfig":"00000000-0000-4000-8000-000000000001"}'::jsonb` }).where(eq(environments.id, t.environmentId));
        const saves = async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).filter(row => row.status === "current").map(row => row.runId);
        await t.say("Check March."); const first = (await t.drain())[0]!; expect(first.status, first.error ?? "first turn").toBe("succeeded");
        await expect.poll(saves, { timeout: 60_000 }).toEqual([first.id]);
        const [box] = [...t.boxes.keys()]; let refused = 0;
        if (last === "not saved") t.provider.refuse = ({ providerLeaseId, direction, to }) => providerLeaseId === box && direction === "out" && to.includes("/failover-backups/") && ++refused > 0;
        await t.say("Check April too."); const second = (await t.drain())[1]!; expect(second.status, second.error ?? "second turn").toBe("succeeded");
        if (last === "saved") await expect.poll(saves, { timeout: 60_000 }).toEqual([second.id]); else await expect.poll(() => refused, { timeout: 60_000 }).toBeGreaterThan(0);
        // The computer is gone, and there is no other one.
        let none = true, asked = 0; type Call = (plugin: string, method: string, ...args: unknown[]) => Promise<unknown>;
        const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
        manager.call = async (plugin, method, ...args) => { if (none && method === "environmentAcquireLease") { asked++; throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "No replacement box available" }); } return call.call(manager, plugin, method, ...args); };
        t.provider.resume = () => "expired";
        let busy = false; const failures = new Set<string>();
        const work = () => { if (busy) return; busy = true; void (async () => {
          try { await t.heartbeat.promoteDueScheduledRetries(new Date()); await (t.heartbeat as unknown as { reapOrphanedRuns?: (options: { staleThresholdMs: number }) => Promise<unknown> }).reapOrphanedRuns?.({ staleThresholdMs: 5 * 60_000 }); await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId }); await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); await t.drain(); }
          catch (error) { failures.add(String((error as Error)?.message ?? error).slice(0, 160)); } finally { busy = false; } })(); };
        const until = async (words: string, ms: number) => { const from = Date.now(); while (Date.now() - from < ms) { if (await t.heard(words)) return (Date.now() - from) / 1000; work(); await sleep(1000); } return null; };
        const open = async () => { const holds = await t.holds() as unknown as Array<{ status?: string; kind?: string; cause?: string; reason?: string }>, later = (await t.runs()).filter(run => run.scheduledRetryAt && run.status === "scheduled_retry").map(run => `next try in ${((run.scheduledRetryAt!.getTime() - Date.now()) / 1000).toFixed(0)} s`); return `held: ${holds.map(hold => `${hold.status}/${hold.kind ?? hold.cause ?? hold.reason ?? "?"}`).join(", ") || "nothing"}${later.length ? `; ${later.join(", ")}` : ""}`; };
        const runs = async () => (await t.runs()).map(run => `${run.status}${run.errorCode ? `(${run.errorCode})` : ""}`).join(", ");
        await t.say("Please go on.");
        const early = await until("Please go on.", 90_000);
        line(`90 s without a computer: ${early === null ? "her message isn't heard" : `HEARD after ${early.toFixed(0)} s`}; a new one was asked for ${asked} times; runs: ${await runs()}; ${await open()}`);
        none = false; const back = Date.now();
        if (person === "writes again") await t.say("And May?");
        const words = person === "writes again" ? "And May?" : "Please go on.", got = await until(words, 25 * 60_000);
        await sleep(3000); const took = await t.turns(), talk = took.findLast(turn => turn.text!.includes(words));
        line(`computers are back: ${got === null ? "*** NOT ANSWERED IN 25 MINUTES ***" : `answered after ${got.toFixed(0)} s, in ${talk?.thread === took[0]!.thread ? "the SAME conversation" : "a NEW conversation"}, which knows ${talk?.before ?? "?"} earlier turns`}; the first message ${(await t.heard("Please go on.")) ? "is heard" : "is NOT heard"}; ${((Date.now() - back) / 1000).toFixed(0)} s in all; runs: ${await runs()}; ${await open()}${failures.size ? `; the server's own work said: ${[...failures].join(" / ")}` : ""}`);
        expect(got).not.toBeNull();
      } finally { await t.close(); }
    }, 2_400_000);
});
