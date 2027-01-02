// Fork: a server keeps a conversation warm, and the Runner of that conversation has ended without suspending: it crashed, or was
// killed. Nobody answers its close, so it fails, and every later close gave that failure back: the server kept the conversation,
// and the run of the next message failed on it. Once no process of a Runner of this conversation is left in the sandbox there is
// nothing to wait for. The sandbox is a whole system with services of its own, which belong to no Runner.
// Real queue, worker, PostgreSQL, executor and Runner. The sandbox provider and the model are stand-ins.
import { readdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, vi } from "vitest";
import { nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { joinServers } from "../../__tests__/helpers/one-of-several-servers.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask, SERVICE } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { closeWarmNativeSessionsForEnvironment, idleWarmNativeSessionOwners } from "./native-session-executor.js";

const WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a warm conversation whose Runner ended without suspending", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  // Several servers can share the work of a deployment, or one does all of it: the same holds for both.
  describe.each([["one server", ""], ["servers that share the work", "true"]])("%s", (_servers, shared) => {
    let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSignals: undefined | (() => Promise<void>);
    beforeEach(async () => {
      if (!boxSupported) return;
      // The stand-in joins the servers by itself where the setting is on. Here joinServers does it, in both forms.
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
      t = await refusingSandboxTask(fixture, { ownProcesses: true, ownServices: true });
      t.provider.reopenRecordedFolder = true;
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
      stopSignals = await joinServers(t.db, fixture.current.temporary.connectionString);
    });
    afterEach(async () => { await stopSignals?.(); stopSignals = undefined; await t?.close(); });

    const box = () => [...t.boxes.values()].at(-1)!;
    const runnerFolder = async () => {
      const files = box().outside("/box"), marker = (await readdir(files, { recursive: true })).find(name => name.endsWith("/runner/runner-process.identity"))!;
      return join(files, marker, "..");
    };
    async function firstTurn(wakeup?: Parameters<typeof t.say>[2]) {
      await t.say("Check March.", {}, wakeup);
      const [first] = await t.drain();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
        { timeout: 60_000 }).toContain("current");
      return first!;
    }
    async function killRunner() {
      box().crashRunner();
      await waitForCondition("the Runner's end", () => box().runners() === 0);
    }
    const kept = () => idleWarmNativeSessionOwners().filter(owner => owner.environmentId === t.environmentId);
    const tryToClose = () => closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    /** The person writes, and the server does its own work until the words were heard. Its recorded waits of up to five minutes are over. */
    async function write(seconds = 90) {
      await t.say(WORDS);
      await t.drain();
      for (const end = Date.now() + seconds * 1_000; Date.now() < end && await t.heard(WORDS) === 0;) {
        await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
        await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 5 * 60_000));
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 5 * 60_000));
        await t.drain();
        await new Promise(resolve => setTimeout(resolve, 200));
      }
      const runs = await t.runs();
      const seen = JSON.stringify({ runs: runs.map(run => `${run.status} ${run.errorCode ?? "-"} ${run.nativeSessionId?.slice(0, 6)} ${run.error ?? ""}`), opens: await t.opens() }, null, 1);
      process.stdout.write(`SEEN ${seen}\n`);
      expect(await t.heard(WORDS), seen).toBe(1);
      expect(box().runners(), "one Runner in the sandbox").toBeLessThanOrEqual(1);
      return { last: runs.at(-1)!, seen, runs };
    }
    async function expectTakenUpAtOnce(first: { nativeSessionId: string | null }) {
      const { last, runs, seen } = await write();
      expect(last).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
      expect(runs, seen).toHaveLength(2);
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    }

    // The message comes when the close is over, or while it still runs. Either way the conversation goes on, with the turn before it.
    boxIt.each([["after", null], ["at the beginning of", 0], ["in the middle of", 50]] as const)("is let go by the close that failed, and a message %s it is answered in the same conversation", async (_when, ms) => {
      const first = await firstTurn();
      await killRunner();
      const closing = tryToClose();
      if (ms === null) await closing; else await new Promise(resolve => setTimeout(resolve, ms));
      await expectTakenUpAtOnce(first);
      expect(await closing).toMatchObject({ closed: 0, letGo: 1, failed: 0 });
    }, 300_000);

    boxIt("is let go by the next run on the same server, which is the first to close it", async () => {
      const first = await firstTurn();
      await killRunner();
      await expectTakenUpAtOnce(first);
    }, 300_000);

    // The check for processes nobody can account for looks at those that started after the Runner's last record of its sandbox.
    boxIt.each([["after", true], ["without", false]] as const)("goes on in the same conversation %s a failed close when a service of the sandbox started after the Runner", async (_when, closeFirst) => {
      const first = await firstTurn();
      const folder = await runnerFolder();
      const inBox = async (script: string) => String((await t.pluginWorkerManager.call("", "environmentExecute", { providerLeaseId: [...t.boxes.keys()].at(-1),
        command: "sh", args: ["-c", script] } as never) as { stdout: string }).stdout).trim();
      const pid = await inBox(`setsid ${SERVICE} >/dev/null 2>&1 </dev/null & echo $!`);
      const services = await inBox(`for p in $(pgrep -x -f '${SERVICE}'); do ps -o ppid= -p $p; done | tr -d ' '`);
      expect(services.split("\n"), "children of the sandbox's first process").toEqual(["1", "1", "1"]);
      const started = Number(await inBox(`sed 's/.*) //' /proc/${pid}/stat | cut -d' ' -f20`));
      // A command in the sandbox is a newer process that lives for some looks of the Runner: its record then passes the service.
      await expect.poll(async () => {
        await inBox("sleep 0.2");
        const journals = (await readdir(join(folder, "process-lineage"))).filter(name => /^lineage-.*\.json$/.test(name));
        const seen = await Promise.all(journals.map(async name => JSON.parse(await readFile(join(folder, "process-lineage", name), "utf8")).sampled_through as number));
        return seen.length > 0 && Math.min(...seen) > started;
      }, { timeout: 30_000 }).toBe(true);
      await killRunner();
      if (closeFirst) expect(await tryToClose()).toMatchObject({ closed: 0, letGo: 1, failed: 0 });
      await expectTakenUpAtOnce(first);
      expect(await inBox(`pgrep -x -f '${SERVICE}' | wc -l`), "nobody stopped a service").toBe("3");
    }, 300_000);

    boxIt("is let go for a run that waits on another server", async () => {
      const other = await t.otherServer();
      const first = await firstTurn(other.wakeup);
      await killRunner();
      await expectTakenUpAtOnce(first);
    }, 300_000);

    boxIt("is let go also when the Runner's folder is gone from the sandbox, and the next message is answered", async () => {
      await firstTurn();
      const folder = await runnerFolder();
      await killRunner();
      await rm(folder, { recursive: true, force: true });
      expect(await tryToClose()).toMatchObject({ closed: 0, letGo: 1, failed: 0 });
      const { last, runs, seen } = await write();
      expect(last.status, seen).toBe("succeeded");
      expect(runs.map(run => run.errorCode), seen).not.toContain("native_predecessor_retirement_unproven");
    }, 300_000);

    boxIt("is kept while the state in the sandbox still holds unsent work", async () => {
      await firstTurn();
      const folder = await runnerFolder();
      await killRunner();
      const path = join(folder, "runner-state.json"), text = await readFile(path, "utf8");
      await writeFile(path, JSON.stringify({ ...JSON.parse(text), outbox: [{ unsent: true }] }));
      expect(await tryToClose()).toMatchObject({ closed: 0, failed: 1 });
      expect(kept()).toHaveLength(1);
      await writeFile(path, text);
      expect(await tryToClose()).toMatchObject({ closed: 0, letGo: 1, failed: 0 });
    }, 300_000);
  });
});
