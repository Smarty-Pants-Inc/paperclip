// Fork: a conversation is saved in the store, and this server keeps a copy of it on its disk. That copy can be broken while its
// manifest is whole. The sandbox is gone. The next message goes on in the same conversation, from the store. Real queue, worker,
// PostgreSQL, object store, executor and Runner; only the provider and the model are stand-ins.
import { readdirSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { expect } from "vitest";
import { issueComments, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { STORAGE_OUTAGE_WAIT } from "../../storage/storage-unavailable.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.", MORE = "And May, please.";

describeEmbeddedPostgres("a saved conversation whose copy on the server's disk is broken", () => {
  const fixture = nativeRestartFixture();
  const storage = objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt.each(["overwritten", "missing"] as const)("goes on from the store when a file of it is %s", async how => {
    const t = await refusingSandboxTask(fixture);
    try {
      const saves = async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status);
      await t.say("Check March.");
      const first = (await t.drain()).at(-1)!;
      expect(first.status, first.error ?? "first turn").toBe("succeeded");
      await expect.poll(saves, { timeout: 60_000 }).toContain("current");
      expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
      const copies = () => readdirSync(t.controller, { recursive: true }).map(String).filter(name => name.includes("failover-backups/current/") && name.endsWith("runner-state.json"));
      const [copy] = copies().map(name => join(t.controller, name));
      if (how === "missing") rmSync(copy!); else writeFileSync(copy!, "{}");
      for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }

      await t.say(WORDS);
      const second = (await t.drain()).at(-1)!;
      expect(second, second.error ?? "").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
      expect(await t.opens()).toMatchObject([{ event: "start" }, { event: "resume" }]);
      expect((await t.turns()).map(turn => turn.before), "the model knows the turn before").toEqual([0, 1]);
      await t.say(MORE);
      await t.drain();
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
      expect((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map(row => row.body).filter(body => body.startsWith("New session"))).toEqual([]);
    } finally { await t.close(); }
  }, 240_000);

  // The server is replaced, and the sandbox with the conversation's Runner runs on. What that Runner holds is asked for first: nothing has to be fetched.
  boxIt("asks the Runner that still runs after a restart, when the copy is broken and the store doesn't answer", async () => {
    const t = await refusingSandboxTask(fixture), wait = STORAGE_OUTAGE_WAIT as { budgetMs: number }, budgetMs = wait.budgetMs;
    t.provider.reopenRecordedFolder = true;
    wait.budgetMs = 3_000;
    try {
      const old = await t.otherServer({ sameDisk: true });
      await t.say("Check March.", {}, old.wakeup);
      const first = (await t.runs()).at(-1)!;
      expect(first.status, first.error ?? "first turn").toBe("succeeded");
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 60_000 }).toContain("current");
      const gone = new Promise(resolve => old.child.once("exit", resolve));
      old.child.kill("SIGKILL");
      await gone;
      const [copy] = readdirSync(t.controller, { recursive: true }).map(String).filter(name => name.includes("failover-backups/current/") && name.endsWith("runner-state.json"));
      writeFileSync(join(t.controller, copy!), "{}");
      // Only what is stored now can't be read. A save that is made later is another object, and the storage takes it.
      const stored = (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => String((row.reference as { objectKey?: unknown }).objectKey).split("/").at(-1)!);
      expect(stored.length).toBeGreaterThan(0);
      storage.refuse = (method, path) => method === "GET" && stored.some(name => path.includes(name));
      await t.say(WORDS);
      const over = async () => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(WORDS) > 0;
      for (const since = Date.now(); Date.now() - since < 150_000 && !await over();) {
        const later = new Date(Date.now() + 60 * 60_000);
        await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(and(eq(nativeRunFinalizations.issueId, t.issueId), eq(nativeRunFinalizations.phase, "retryable_failure")));
        await t.heartbeat.recoverNativeRunsAfterRestart(new Date());
        await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        await t.heartbeat.promoteDueScheduledRetries(later);
        await t.drain();
        await new Promise(resolve => setTimeout(resolve, 1_000));
      }
      const seen = JSON.stringify((await t.runs()).map(run => [run.status, run.errorCode, run.error]));
      expect(await over(), seen).toBe(true);
      expect((await t.runs()).at(-1)!.nativeSessionId).toBe(first.nativeSessionId);
      expect((await t.turns()).map(turn => turn.before), "the model knows the turn before").toEqual([0, 1]);
      expect(await t.heard(WORDS)).toBe(1);
    } finally { wait.budgetMs = budgetMs; delete storage.refuse; await t.close(); }
  }, 300_000);
});
