// Fork: a server without an object store keeps the last save of a session on its own disk, and no row in the database names it. A turn that the
// model's provider refused is saved there like any other. The server is replaced, on the same disk, and the sandbox is gone or no longer fits:
// the next message goes on from that copy. It used to count as a failed turn that nobody saved, and a new conversation answered. Two server
// processes on one database and one disk; real queue, PostgreSQL, executor and Runner. The sandbox provider and the model are stand-ins.
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, vi } from "vitest";
import { agents, environments, issueComments, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { startSharedServerWork } from "../../__tests__/helpers/shared-server-work.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";

const FAILS = "Check May.", WORDS = "Can you look at June as well?";

describeEmbeddedPostgres("a failed turn that is saved on the server's own disk", () => {
  const fixture = nativeRestartFixture();
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(() => {
    for (const [name, value] of Object.entries({ DATABASE_URL: fixture.current.temporary.connectionString, PAPERCLIP_STORAGE_PROVIDER: "local_disk", PAPERCLIP_SECRETS_MASTER_KEY: "ab".repeat(32) })) vi.stubEnv(name, value);
  });
  describe.each([["servers that share the work", "true"], ["servers that each do their own", ""]])("%s", (_servers, shared) => {
    let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopWork: (() => Promise<unknown>) | undefined;
    afterEach(async () => {
      await stopWork?.();
      stopWork = undefined;
      if (t) await t.db.update(agents).set({ status: "paused" }).where(eq(agents.companyId, t.companyId));
      await t?.close();
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", undefined);
    }, 120_000);

    /** The runs whose state lies in a copy on this disk. */
    const copies = async () => (await Promise.all((await readdir(t.controller, { recursive: true }).catch(() => [] as string[])).filter(file => /failover-backups\/(warm\/)?current\/runner\/runner-state\.json$/.test(file))
      .map(async file => { try { return JSON.parse(await readFile(join(t.controller, file), "utf8")).runId as string; } catch { return null; } })));

    boxIt.each([["is destroyed", true], ["no longer fits its settings", false]] as const)("goes on in the same conversation when its server was replaced and its sandbox %s", async (_how, destroyed) => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
      t = await refusingSandboxTask(fixture, { ownProcesses: true });
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
      const other = await t.otherServer({ sameDisk: true, ...(shared ? { sharesWork: true } : {}) });
      const seen = async () => JSON.stringify({ runs: (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.nativeSessionId?.slice(0, 6)} ${run.error?.slice(0, 160) ?? ""}`), opens: await t.opens(),
        before: (await t.turns()).map(turn => turn.before), told: (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map(comment => comment.body) }, null, 1);
      await t.say("Check March.", {}, other.wakeup);
      expect((await t.runs())[0]!.status, await seen()).toBe("succeeded");
      await t.refuseNextTurn("after work");
      void t.say(FAILS, {}, other.wakeup).catch(() => undefined);
      await expect.poll(() => t.heard(FAILS), { timeout: 90_000, interval: 20 }).toBeGreaterThan(0);
      // The server's own retry of the failed turn is not what this is about.
      await t.db.update(agents).set({ status: "paused" }).where(eq(agents.companyId, t.companyId));
      await expect.poll(async () => (await t.runs())[1]?.status, { timeout: 90_000 }).toBe("failed");
      // Its save is made once the run is over, and nothing names it but the file itself.
      const failed = (await t.runs())[1]!.id;
      await expect.poll(async () => (await copies()).includes(failed), { timeout: 90_000, interval: 250 }).toBe(true);
      expect(await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)), "no row names a save").toEqual([]);
      const ended = new Promise(resolve => other.child.once("exit", resolve));
      other.child.kill("SIGKILL");
      await ended;
      if (destroyed) await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }).destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
      else await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
      stopWork = await startSharedServerWork(t.db, t.heartbeat, t.pluginWorkerManager, fixture.current.temporary.connectionString, shared === "true");
      await t.db.update(agents).set({ status: "idle" }).where(eq(agents.companyId, t.companyId));
      await t.say(WORDS);
      for (const from = Date.now(); Date.now() - from < 150_000 && await t.heard(WORDS) === 0;) {
        await settleUnrecoverableExecutions(t.db, new Date());
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await t.heartbeat.promoteDueScheduledRetries(new Date());
        await t.heartbeat.resumeQueuedRuns();
        await new Promise(resolve => setTimeout(resolve, 500));
      }
      process.stdout.write(`SEEN ${await seen()}\n`);
      expect(await t.heard(WORDS), await seen()).toBe(1);
      expect.soft((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
      expect.soft((await t.turns()).at(-1)!.before, "it knows the turn that failed as well").toBe(2);
    }, 420_000);
  });
});
