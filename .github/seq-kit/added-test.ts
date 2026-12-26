// A play: a start falls while the saved conversation is opened, the server's own repeat answers, then the sandbox is gone. Is her next message heard, after how long, in which conversation? Real queue, worker, PostgreSQL, object store, executor and Runner.
import { eq } from "drizzle-orm";
import { expect, vi } from "vitest";
import { nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

describeEmbeddedPostgres("after a fallen start", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  boxIt.each([["on", "is lost before that turn is saved"], ["on", "stays"], ["off", "is lost before that turn is saved"]] as const)(
    "save after each turn %s, the sandbox %s", async (each, box) => {
      vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", each === "on" ? "true" : "false");
      const t = await refusingSandboxTask(fixture), sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));
      const line = (text: string) => process.stdout.write(`FALLEN save after each turn ${each}, sandbox ${box}: ${text}\n`);
      try {
        t.provider.reopenRecordedFolder = true;
        const [first] = await t.wake(); expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
        const saves = async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).filter(row => row.status === "current").map(row => row.runId);
        await expect.poll(saves, { timeout: 30_000 }).toEqual([first!.id]);
        await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
        for (const one of t.boxes.values()) one.halt();
        let busy = false; const failures = new Set<string>();
        const work = () => { if (busy) return; busy = true; void (async () => {
          try { const now = new Date(); await t.heartbeat.promoteDueScheduledRetries(now); await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }); await settleUnrecoverableExecutions(t.db, now); await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
            await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId }); await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); await t.drain(); }
          catch (error) { failures.add(String((error as Error)?.message ?? error).slice(0, 160)); } finally { busy = false; } })(); };
        const until = async (so: () => Promise<boolean>, ms: number) => { const from = Date.now(); while (Date.now() - from < ms) { if (await so()) return ((Date.now() - from) / 1000).toFixed(0); work(); await sleep(1000); } return null; };
        const seen = async () => { const turns = await t.turns(), opens = await t.opens(); return `runs ${(await t.runs()).map(run => `${run.status}${run.errorCode ? `(${run.errorCode})` : ""}`).join(", ")}; turns ${turns.map(turn => `${turn.thread === opens[0]?.thread ? "FIRST" : "OTHER"} knew ${turn.before}`).join(", ")}${failures.size ? `; passes said: ${[...failures].slice(0, 3).join(" / ")}` : ""}`; };
        await t.holdNextResume();
        const from = Date.now(); void t.say("Check April too.").catch(() => undefined);
        const fell = await until(async () => (await t.runs())[1]?.status === "failed", 5 * 60_000);
        const answered = await until(async () => await t.heard("Check April too.") > 0 && !(await t.runs()).some(run => ["queued", "running"].includes(run.status)), 8 * 60_000);
        line(`the start fell after ${fell} s, her message was answered ${answered === null ? "NOT IN 8 MINUTES" : `after ${((Date.now() - from) / 1000).toFixed(0)} s in all`}; ${await seen()}`);
        if (box !== "stays") {
          // The sandbox is gone at once: whatever that turn's own save was at.
          t.provider.refuse = ({ direction, from: path }) => direction === "out" && path.includes("/sessions/");
          const [old] = t.boxes.keys(); for (const one of t.boxes.values()) one.halt();
          t.provider.resume = one => one === old ? "expired" : undefined;
          await sleep(500); t.provider.refuse = () => false;
        }
        const names = await saves(); await t.say("Check May as well.").catch(error => failures.add(String(error).slice(0, 120)));
        const heard = await until(async () => await t.heard("Check May as well.") > 0, 13 * 60_000);
        const last = (await t.turns()).at(-1);
        line(`the save then was of run ${names.map(id => 0 + (id === first!.id ? 1 : 2)).join(",") || "none"}; her next message ${heard === null ? "*** NOT HEARD IN 13 MINUTES ***" : `heard after ${heard} s, the words before it come along: ${last?.text?.includes("Check April too.") ? "yes" : "no"}`}; ${await seen()}`);
        expect(heard).not.toBeNull();
      } finally { await t.close(); vi.unstubAllEnvs(); }
    }, 2_000_000);
});
