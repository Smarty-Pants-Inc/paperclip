// Fork: a wake can start a sandbox and still answer "expired". From then on that sandbox costs money, and nobody works in it. It
// is put down whether the new one comes or is refused, and whether or not its provider has a stop call; the only copy of a turn
// is never destroyed for it. Real queue, worker, PostgreSQL, object store, executor and Runner; only the provider and the model
// are stand-ins.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, expect } from "vitest";
import { environmentLeases, heartbeatRuns, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { nextReplacedSandboxCleanupAt } from "../replaced-sandbox-cleanup.js";
import { reusableSandboxRetired } from "../reusable-sandbox-kept-marker.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";
import { warmRetirementSaveWait } from "./native-session-executor.js";

describeEmbeddedPostgres("a sandbox that a wake started for nothing", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  // The next message waits for the refused save before it starts. Here one repeat is enough.
  const { delaysMs } = warmRetirementSaveWait, wait = { ...onlyCopyWait };
  warmRetirementSaveWait.delaysMs = [100];
  // While the newest turn is only in that sandbox, a start waits for it for minutes. Here for seconds.
  Object.assign(onlyCopyWait, { ms: 3_000, everyMs: 1_000 });
  afterAll(() => { warmRetirementSaveWait.delaysMs = delaysMs; Object.assign(onlyCopyWait, wait); });

  /** Two answered turns; the second one is saved, or it is in the sandbox alone. Then the wake starts the sandbox and answers "expired". */
  async function wokenForNothing(options: { newestSaved: boolean; cannotStop: boolean; newRefused: boolean }) {
    const t = await refusingSandboxTask(fixture);
    const saved = async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).filter(row => row.status === "current").map(row => row.runId);
    try {
      t.provider.cannotStop = options.cannotStop;
      await t.say("Check March.");
      const first = (await t.drain())[0]!;
      expect(first.status, first.error ?? "first turn").toBe("succeeded");
      await expect.poll(saved, { timeout: 15_000 }).toEqual([first.id]);
      const [box] = [...t.boxes.keys()];
      let refused = 0;
      if (!options.newestSaved) t.provider.refuse = ({ providerLeaseId, direction, to }) =>
        providerLeaseId === box && direction === "out" && to.includes("/failover-backups/") && ++refused > 0;
      await t.say("Check April too.");
      const second = (await t.drain())[1]!;
      expect(second.status).toBe("succeeded");
      if (options.newestSaved) {
        await expect.poll(saved, { timeout: 15_000 }).toEqual([second.id]);
        // This save can be made just before its run is written down as ended. Here it is the later of the two.
        await t.db.update(heartbeatRuns).set({ finishedAt: new Date(second.finishedAt!.getTime() - 5_000) }).where(eq(heartbeatRuns.id, second.id));
      }
      else await expect.poll(() => refused, { timeout: 15_000 }).toBeGreaterThan(0);
      const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, box!))).find(row => row.heartbeatRunId === second.id)!;
      t.provider.resume = () => "expired";
      // What stands at the moment the new sandbox is asked for. A server that ends there leaves exactly this behind.
      const asked: { running: boolean; owed: boolean }[] = [];
      t.provider.create = async () => {
        const row = await lease();
        asked.push({ running: t.running.has(box!), owed: row.status === "pending_cleanup" && reusableSandboxRetired(row) });
        return options.newRefused;
      };
      await t.say("Please go on.");
      await t.drain();
      return { t, lease, asked, box: box!, there: () => t.boxes.has(box!),
        heard: async () => (await t.turns()).filter(turn => turn.text!.includes("Please go on.")),
        /** The cleanup looks as often as it likes. A session that can't be saved holds the sandbox for minutes: those are over. */
        cleanUp: async (minutesLater = !options.newestSaved) => {
          if (minutesLater) await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
            '{reusableSandboxKeptAfterReplacement,recordedAt}', to_jsonb(${new Date(Date.now() - 6 * 60_000).toISOString()}::text))` })
            .where(eq(environmentLeases.id, (await lease()).id));
          for (let pass = 0; pass < 3; pass++) await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        } };
    } catch (error) { await t.close(); throw error; }
  }

  /** The provider makes sandboxes again, and the person writes once more. */
  async function goesOn(t: Awaited<ReturnType<typeof refusingSandboxTask>>, sameConversation: boolean) {
    t.provider.create = undefined;
    await t.say("And May?");
    const wrote = Date.now(); let last = (await t.drain()).at(-1)!;
    const story = async () => { const runs = await t.runs(), took = await t.turns(); return `runs ${runs.map(r => `${r.status}${r.errorCode ? ` ${r.errorCode}` : ""}`).join(", ")}; turns that carry the message ${took.filter(turn => turn.text!.includes("And May?")).length}, conversations ${new Set(took.map(turn => turn.thread)).size}`; };
    process.stdout.write(`GOES-ON after ${((Date.now() - wrote) / 1000).toFixed(0)} s: ${await story()}\n`);
    for (let k = 0; k < 40 && last.status !== "succeeded"; k++) { await new Promise(resolve => setTimeout(resolve, 15_000)); await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60 * 60_000)); last = (await t.drain()).at(-1)!; if (k % 4 === 3 || last.status === "succeeded") process.stdout.write(`GOES-ON after ${((Date.now() - wrote) / 1000).toFixed(0)} s: ${await story()}\n`); }
    expect(last.status, last.error ?? "the message is answered").toBe("succeeded");
    if (sameConversation) expect(new Set((await t.turns()).map(turn => turn.thread)).size, "one conversation").toBe(1);
    return last;
  }

  boxIt("is destroyed before the new one is asked for when its provider has no stop and every turn is saved", async () => {
    const { t, asked, there, heard } = await wokenForNothing({ newestSaved: true, cannotStop: true, newRefused: false });
    try {
      expect.soft(asked).toEqual([{ running: false, owed: false }]);
      expect.soft(there()).toBe(false);
      expect.soft(t.running.size, "one sandbox costs money").toBe(1);
      expect(await heard()).toHaveLength(1);
    } finally { await t.close(); }
  }, 1500_000);

  boxIt("is put away with its disk when its provider has no stop and it holds the only copy of a turn", async () => {
    const { t, asked, there, lease, box, heard, cleanUp } = await wokenForNothing({ newestSaved: false, cannotStop: true, newRefused: false });
    try {
      expect.soft(asked).toEqual([{ running: true, owed: true }]);
      expect(await heard()).toHaveLength(1);
      await cleanUp();
      expect.soft(there(), "the only copy").toBe(true);
      expect.soft(t.running.has(box)).toBe(false);
      expect.soft(t.running.size, "one sandbox costs money").toBe(1);
      // Nobody saw it stopped, and its record doesn't say so. The cleanup comes back to it, and it doesn't run on unseen.
      const row = await lease(), putAway = row.metadata?.sandboxPutAway as { at: string; until: string };
      expect(row.metadata?.remoteExecutionTermination).toBeUndefined();
      expect(reusableSandboxRetired(row), "still marked").toBe(true);
      expect(Date.parse(putAway.until) - Date.parse(putAway.at), "30 days").toBe(30 * 24 * 60 * 60_000);
      expect(await nextReplacedSandboxCleanupAt(t.db, 0)).toBe(Date.parse(putAway.until));
      t.running.add(box);
      await cleanUp(false);
      expect(t.running.has(box), "not before its date").toBe(true);
      await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{sandboxPutAway,until}', to_jsonb(${new Date().toISOString()}::text))` })
        .where(eq(environmentLeases.id, row.id));
      await cleanUp(false);
      expect(t.running.has(box), "put away again").toBe(false);
      expect(there(), "still the only copy").toBe(true);
    } finally { await t.close(); }
  }, 1500_000);

  boxIt.each([
    ["is removed", { newestSaved: true, cannotStop: false }, false],
    ["is stopped and keeps the only copy of a turn", { newestSaved: false, cannotStop: false }, true],
    ["is destroyed first", { newestSaved: true, cannotStop: true }, false],
    ["is put away and keeps the only copy of a turn", { newestSaved: false, cannotStop: true }, true],
  ] as const)("%s when the new one is refused (%o)", async (_what, options, stays) => {
    const { t, asked, there, heard, cleanUp } = await wokenForNothing({ ...options, newRefused: true });
    try {
      expect.soft(asked.length).toBeGreaterThan(0);
      for (const moment of asked) expect.soft(moment.owed || !moment.running, "marked or gone before the new one is asked for").toBe(true);
      expect(await heard(), "not answered yet").toHaveLength(0);
      await cleanUp();
      expect.soft(there()).toBe(stays);
      expect.soft(t.running.size, "no sandbox costs money").toBe(0);
      // The provider makes sandboxes again. A saved conversation goes on in the new one. The only copy of a turn is asked for
      // once more; it is still "expired", and the cleanup puts it down again.
      await goesOn(t, options.newestSaved);
      await cleanUp();
      expect(t.running.size, "one sandbox costs money").toBe(1);
      expect.soft(there()).toBe(stays);
    } finally { await t.close(); }
  }, 1500_000);

  boxIt.each([["before the cleanup", false, false], ["after the cleanup has stopped it", true, false], ["after it was put away", true, true]] as const)(
    "is tried once more, and knows the turn that is only in it, when the next message comes %s", async (_when, cleaned, cannotStop) => {
      const { t, lease, box, cleanUp } = await wokenForNothing({ newestSaved: false, cannotStop, newRefused: true });
      try {
        if (cleaned) {
          await cleanUp();
          expect(t.running.size).toBe(0);
        }
        // Its wake succeeds this time, and its save is still refused.
        t.provider.resume = undefined;
        await goesOn(t, true);
        expect((await t.turns()).at(-1)!.before, "it knows both turns before").toBe(2);
        expect([...t.boxes.keys()], "in the same sandbox").toEqual([box]);
        // It is an ordinary sandbox again: the cleanup leaves it alone.
        await cleanUp(false);
        expect([...t.running]).toEqual([box]);
        expect(reusableSandboxRetired(await lease())).toBe(false);
      } finally { await t.close(); }
    }, 1500_000);

  boxIt.each([["the start waits for that", false], ["the stop takes longer than the start waits, which is tried again", true]] as const)(
    "is tried once more, and knows the turn that is only in it, when the message comes while the cleanup is stopping it: %s", async (_how, long) => {
      const { t, box, cleanUp } = await wokenForNothing({ newestSaved: false, cannotStop: false, newRefused: true });
      try {
        let asked = false, stopped: () => void = () => undefined;
        t.provider.stop = () => new Promise<void>(resolve => { asked = true; stopped = resolve; });
        const cleaning = cleanUp();
        await expect.poll(() => asked, { timeout: 20_000 }).toBe(true);
        t.provider.create = undefined;
        t.provider.resume = undefined;
        await t.say("And May?");
        const start = t.drain();
        if (long) await start; else await new Promise(resolve => setTimeout(resolve, 2_000));
        expect([...t.boxes.keys()], "no other sandbox is made meanwhile").toEqual([box]);
        t.provider.stop = undefined;
        stopped();
        await cleaning;
        await start;
        for (const end = Date.now() + 60_000; Date.now() < end && !(await t.heard("And May?"));) {
          await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60 * 60_000));
          await t.drain();
        }
        const turns = (await t.turns()).filter(turn => turn.text!.includes("And May?"));
        expect(turns.map(turn => turn.before), "once, and it knows both turns before").toEqual([2]);
        expect([...t.boxes.keys()], "in the same sandbox").toEqual([box]);
      } finally { t.provider.stop = undefined; await t.close(); }
    }, 1500_000);

  // The server that still holds the session can learn of that stop only while the next message is being handed to its Runner.
  boxIt("answers in the same conversation when the server finds its Runner gone only while the next message waits for it", async () => {
    const { t, box, cleanUp } = await wokenForNothing({ newestSaved: false, cannotStop: false, newRefused: true });
    const manager = t.pluginWorkerManager, call = manager.call.bind(manager);
    try {
      let stopped = false, held = 0, handedOver: () => void = () => undefined;
      const handover = new Promise<void>(resolve => { handedOver = resolve; });
      manager.call = (async (...args: Parameters<typeof call>) => {
        const [, method, params] = args, words = JSON.stringify((params as { args?: unknown }).args ?? "");
        if (method === "environmentStopLease") stopped = true;
        // The run asks for the way to its Runner right before it waits for it.
        if (method === "environmentRunnerIngressEndpoint") handedOver();
        // The look at the Runner's process, by the server that holds the session.
        if (stopped && !held && method === "environmentExecute" && words.includes("expected_nonce=$2")) {
          held++;
          await handover;
        }
        return call(...args);
      }) as typeof manager.call;
      await cleanUp();
      t.provider.resume = undefined;
      const last = await goesOn(t, true);
      expect(held, "the look came after the hand-over began").toBe(1);
      expect(last.nativeSessionId).toBe((await t.runs())[0]!.nativeSessionId);
      expect((await t.turns()).filter(turn => turn.text!.includes("And May?")).map(turn => turn.before), "once, and it knows both turns before").toEqual([2]);
      expect([...t.boxes.keys()], "in the same sandbox").toEqual([box]);
    } finally { manager.call = call as typeof manager.call; await t.close(); }
  }, 1500_000);

  boxIt("is an ordinary sandbox again once a run has it, also when its provider hands back all it was given", async () => {
    const { t, box, cleanUp } = await wokenForNothing({ newestSaved: false, cannotStop: false, newRefused: true });
    try {
      await cleanUp();
      t.provider.handsBack = true;
      t.provider.resume = undefined;
      const last = await goesOn(t, true);
      expect([...t.boxes.keys()]).toEqual([box]);
      const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, last.id));
      expect.soft(lease!.metadata?.reusableSandboxKeptAfterReplacement, "the mark stayed with the old lease").toBeUndefined();
      await cleanUp(false);
      expect.soft([...t.running], "the cleanup leaves it alone").toEqual([box]);
      await t.say("And June?");
      expect((await t.drain()).at(-1)!.status).toBe("succeeded");
      expect((await t.turns()).at(-1)!.before, "the next message finds it").toBe(3);
      expect([...t.boxes.keys()]).toEqual([box]);
    } finally { await t.close(); }
  }, 1500_000);

  boxIt("is tried once more when the server that was cleaning it up is gone", async () => {
    const { t, box, lease } = await wokenForNothing({ newestSaved: false, cannotStop: false, newRefused: true });
    try {
      // All that a server leaves behind when it ends in the middle of a cleanup: its claim, which nobody renews. Its time is over.
      await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({
        pendingCleanupAttemptId: randomUUID(), pendingCleanupInFlight: true, pendingCleanupLeaseExpiresAtMs: Date.now() - 1_000 })}::jsonb` })
        .where(eq(environmentLeases.id, (await lease()).id));
      t.provider.resume = undefined;
      await goesOn(t, true);
      expect((await t.turns()).at(-1)!.before, "it knows both turns before").toBe(2);
      expect([...t.boxes.keys()], "in the same sandbox").toEqual([box]);
    } finally { await t.close(); }
  }, 1500_000);

  boxIt.each([["the new one is refused again", true], ["the new one comes", false]] as const)(
    "still owes its stop when it is tried once more and falls after its start, and %s", async (_what, newRefused) => {
      const { t, box, there, cleanUp } = await wokenForNothing({ newestSaved: false, cannotStop: false, newRefused: true });
      try {
        await cleanUp();
        expect(t.running.size).toBe(0);
        t.provider.resume = () => "broken";
        t.provider.create = () => newRefused;
        await t.say("And May?");
        const last = (await t.drain()).at(-1)!;
        expect(last.status, last.error ?? "").toBe(newRefused ? "failed" : "succeeded");
        expect(t.running.has(box), "it runs for nothing").toBe(true);
        await cleanUp(false);
        expect(t.running.has(box), "put down again").toBe(false);
        expect(t.running.size, "sandboxes that cost money").toBe(newRefused ? 0 : 1);
        expect(there(), "with the only copy").toBe(true);
      } finally { await t.close(); }
    }, 1500_000);

  boxIt("goes with its last save to the next message, when that comes before the cleanup", async () => {
    const { t, there, lease, cleanUp } = await wokenForNothing({ newestSaved: true, cannotStop: false, newRefused: true });
    try {
      const last = await goesOn(t, true);
      const [next] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, last.id));
      expect(next!.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "replacement" });
      expect((await lease()).metadata?.reusableSandboxKeptAfterReplacement).toMatchObject({ disposition: "retire", replacementLeaseId: next!.id });
      await cleanUp();
      expect(there()).toBe(false);
      expect(t.running.size, "one sandbox costs money").toBe(1);
    } finally { await t.close(); }
  }, 1500_000);
});
