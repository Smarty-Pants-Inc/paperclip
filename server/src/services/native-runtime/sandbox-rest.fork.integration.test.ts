// Fork: a run is over, and its Runner still lives in the sandbox without a connection. Its server asks the sandbox every second whether that
// Runner is there, and each question is a command: it undid the stop that had just begun, the server's own or another's, and it woke a
// sandbox that slept. The person's next message waited for a stop that was never confirmed. Two server processes on one database; real
// queue, PostgreSQL, executor and Runner. The provider is a stand-in that behaves as the real one: a stop cuts the connections and takes
// four seconds, and a command meanwhile undoes it.
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, describe, expect, vi } from "vitest";
import { agents, environmentLeases, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { startSharedServerWork } from "../../__tests__/helpers/shared-server-work.fork.js";
import { conflict } from "../../errors.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { ENVIRONMENT_CLEANUP_RETRY_MS } from "../environment-cleanup-state.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

const STOP_MS = 4_000, QUESTION = "paperclip-runner-monitor";
const SUPERSEDED = { errorCode: "github_review_superseded", expectedStatus: "running", suppressImmediateRecovery: true } as const;

describeEmbeddedPostgres("the sandbox of a run that is over", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  describe.each([["servers that share the work", "true"], ["servers that each do their own", ""]])("%s", (_servers, shared) => {
    let t: Awaited<ReturnType<typeof refusingSandboxTask>>, other: Awaited<ReturnType<typeof t.otherServer>>, ends: (() => Promise<unknown> | void)[] = [];
    let orders: { at: number; what: string }[] = [], stops: { from: number; to: number; undoneBy?: string }[] = [], woken: string[] = [];
    let connection: "up" | "down" = "up", asleep = false;
    afterEach(async () => {
      connection = "up";
      for (const end of ends.splice(0).reverse()) await end();
      // What this case leaves unanswered isn't taken up in the next one: they have one database and one log of the model.
      if (t) await t.db.update(agents).set({ status: "paused" }).where(eq(agents.companyId, t.companyId));
      await t?.close();
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", undefined);
    }, 120_000);

    const box = () => [...t.boxes.values()].at(-1)!;
    const last = async () => (await t.runs()).at(-1)!;
    const seen = async () => JSON.stringify({ runs: (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.error?.slice(0, 160) ?? ""}`), stops, woken,
      orders: orders.length, leases: (await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId))).map(lease => `${lease.status} ${lease.cleanupStatus}`) }, null, 1);
    async function serverWorks() {
      // Servers that share the work do this for each other in their passes.
      if (!shared) {
        await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 5 * 60_000 });
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: ENVIRONMENT_CLEANUP_RETRY_MS });
        await t.heartbeat.resumeQueuedRuns();
      }
      return true;
    }
    const pass = async (ms: number, done = () => false) => { for (const from = Date.now(); Date.now() - from < ms && !done();) { await serverWorks(); await new Promise(resolve => setTimeout(resolve, 500)); } };

    /** A turn is at work on the other server, behind one that ended well and is saved. */
    async function turnAtWork(begin: () => Promise<unknown>, here = false) {
      orders = []; stops = []; woken = []; connection = "up"; asleep = false;
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
      t = await refusingSandboxTask(fixture, { ownProcesses: true });
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
      t.provider.reopenRecordedFolder = true;
      other = await t.otherServer(shared ? { sharesWork: here ? "later" : true } : {});
      const wakeup = here ? t.heartbeat.wakeup : other.wakeup;
      await t.say("Check February.", {}, wakeup);
      if (here) await t.drain();
      expect((await last()).status, await seen()).toBe("succeeded");
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(save => save.status), { timeout: 60_000 }).toContain("current");
      let stopping = false;
      t.provider.answers = () => connection === "up" && !stopping && !asleep;
      t.provider.before = async method => { if (method === "environmentResumeLease") asleep = false; };
      t.provider.needs = command => {
        const what = /paperclip-runner-[a-z-]+/.exec(command)?.[0] ?? command.replace(/\s+/g, " ").slice(-100);
        orders.push({ at: Date.now(), what });
        if (asleep) woken.push(what);
        return 0;
      };
      const held = box(), halt = held.halt;
      held.halt = (async () => {
        const from = Date.now(), before = orders.length;
        stopping = true;
        held.cut();
        while (Date.now() - from < STOP_MS && orders.length === before) await new Promise(resolve => setTimeout(resolve, 20));
        stopping = false;
        const undoneBy = orders[before]?.what;
        stops.push({ from, to: Date.now(), ...(undoneBy ? { undoneBy } : {}) });
        if (undoneBy) throw new Error("Boat stop failed: superseded by a start");
        asleep = true;
        halt();
      }) as never;
      await begin();
      void t.say("Check March.", {}, wakeup).catch(() => undefined);
      await expect.poll(async () => (await t.turns()).length, { timeout: 90_000 }).toBe(2);
      if (!here) await backgroundWork();
      return (await t.runs())[1]!;
    }
    async function backgroundWork() {
      const url = fixture.current.temporary.connectionString;
      const signals = deploymentNotifications(t.db, createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined }), { directDatabaseUrl: url });
      await signals.ready();
      ends.push(() => signals.stop());
      ends.push(await startSharedServerWork(t.db, t.heartbeat, t.pluginWorkerManager, url, shared === "true"));
    }

    boxIt.each([["its turn failed", "failed"], ["the server called it off for a newer one", "superseded"], ["a person stopped it", "stopped"]] as const)(
      "falls asleep at the first stop, although nobody can reach its Runner: %s", async (_how, how) => {
      const log = () => { try { return readFileSync(join(t.controller, "..", "model", "model.jsonl"), "utf8").split("\n").filter(line => line.includes('"event":"turn"')).length; } catch { return 0; } };
      let deaf = false;
      const run = await turnAtWork(async () => {
        // Nothing of the server reaches the Runner from the beginning of this turn on.
        t.provider.cutOff = () => deaf ||= log() >= 2;
        await (how === "failed" ? t.refuseNextTurn("after work") : t.holdNextTurn());
      });
      if (how !== "failed") {
        connection = "down";
        box().cut();
        await t.heartbeat.cancelRun(run.id, "Stopped here", how === "superseded" ? SUPERSEDED : {}).catch(() => undefined);
      }
      await expect.poll(async () => { await serverWorks(); return ["failed", "cancelled"].includes((await t.runs()).find(row => row.id === run.id)!.status); }, { timeout: 240_000, interval: 500 }).toBe(true)
        .catch(async error => { throw new Error(`${error.message}\n${await seen()}`); });
      connection = "up";
      await pass(90_000, () => stops.length > 0);
      await pass(45_000);
      process.stdout.write(`SEEN ${await seen()}\n`);
      expect(stops.length, await seen()).toBeGreaterThan(0);
      expect(stops.map(stop => stop.undoneBy), await seen()).toEqual(stops.map(() => undefined));
      expect(woken, "nobody asks a sandbox that sleeps").toEqual([]);
      const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, run.id));
      expect(lease!.metadata?.remoteExecutionTermination, await seen()).toMatchObject({ state: "stopped" });
    }, 600_000);

    // As a review that asks for the pull request, finds a newer commit there and is called off for it: the call is still open, and the turn never ends.
    boxIt("falls asleep at the first stop when its server called it off out of its own tool call", async () => {
      const run = await turnAtWork(() => t.endlessNextTurn(), true);
      const execute = PaperclipRunnerToolAuthority.prototype.execute;
      let called = false;
      const tool = vi.spyOn(PaperclipRunnerToolAuthority.prototype, "execute").mockImplementation(async function (this: PaperclipRunnerToolAuthority, call) {
        if (call.tool !== "search_tasks") return execute.call(this, call);
        await t.heartbeat.cancelRun(run.id, "A replacement GitHub review is queued for the current head", SUPERSEDED);
        called = true;
        throw conflict("This automatic review was requested for an older pull request head");
      });
      ends.push(() => tool.mockRestore());
      await t.calls("search_tasks", { query: "March" });
      await expect.poll(() => called, { timeout: 60_000 }).toBe(true);
      // By now the server's claim on this run has run out, and it turns the Runner away. It goes on asking whether the Runner lives.
      const from = Date.now();
      await expect.poll(() => orders.filter(order => order.at > from && order.what === QUESTION).length, { timeout: 60_000 }).toBeGreaterThan(14);
      if (shared) await other.beginSharing();
      await backgroundWork();
      // A server doesn't stop the sandbox of a run that it still has at work itself. It waits two minutes for the end of a stopped turn.
      await pass(240_000, () => stops.length > 0);
      await pass(45_000);
      expect(stops.length, await seen()).toBeGreaterThan(0);
      expect(stops.map(stop => stop.undoneBy), await seen()).toEqual(stops.map(() => undefined));
      expect(woken, "nobody asks a sandbox that sleeps").toEqual([]);
      expect(box().runners(), "its Runner is gone").toBe(0);
    }, 600_000);

    // The other side of it: a run whose connection breaks in the middle of its work is not over.
    boxIt("goes on being asked while a live run has lost its connection, and isn't put to sleep", async () => {
      const run = await turnAtWork(() => t.waitForInput());
      connection = "down";
      box().cut();
      const from = Date.now();
      await pass(100_000);
      const asked = orders.filter(order => order.at > from && order.what === QUESTION);
      connection = "up";
      await t.releaseAnswer();
      await expect.poll(async () => { await serverWorks(); return (await t.runs()).find(row => row.id === run.id)!.status; }, { timeout: 120_000, interval: 500 }).toBe("succeeded")
        .catch(async error => { throw new Error(`${error.message}\n${await seen()}`); });
      expect(asked.length, "questions in 100 seconds").toBeGreaterThan(30);
      expect(stops, "nobody stopped it").toEqual([]);
      expect(await t.turns(), "the same turn").toHaveLength(2);
    }, 500_000);
  });
});
