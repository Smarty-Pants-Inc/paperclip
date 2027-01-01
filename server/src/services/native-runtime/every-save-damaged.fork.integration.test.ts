// Fork: the sandbox of a conversation is destroyed, and no save of it can be opened: every copy, in the store and on this server, is
// damaged or gone. Nothing can bring the conversation back, so the person's message is answered in a new one, and the task says so. That is
// believed at a second look, while the store gives out another task's save (unread-saved-conversation.fork.ts). Real
// queue, worker, PostgreSQL, object store, executor and Runner; only the provider and the model are stand-ins.
import { readdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { and, asc, eq, sql, inArray } from "drizzle-orm";
import { afterAll, expect, afterEach } from "vitest";
import { environmentLeases, environments, heartbeatRunEvents, issueComments, nativeHarnessBackups, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { LOST_SAVE } from "./unread-saved-conversation.fork.js";

const WORDS = "Please go on.";

describeEmbeddedPostgres("a conversation whose sandbox is destroyed", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  // The cases share a database. Some minutes later the server takes up a task that a case left open, in the sandbox of another case.
  afterEach(async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    await db.update(issues).set({ status: "cancelled" });
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(inArray(heartbeatRuns.status, ["queued", "scheduled_retry"]));
  });
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 3);

  const NEW = "New session · Your saved conversation couldn't be opened, so this answer comes in a new conversation. Earlier messages are still available.";
  /** One answered turn whose every save was refused. */
  const neverSaved = async (settings = {}) => {
    const t = await refusingSandboxTask(fixture);
    await t.db.update(environments).set({ config: sql`${environments.config} || ${JSON.stringify(settings)}::jsonb` }).where(eq(environments.id, t.environmentId));
    resetBacklogContinuationPacingForTests(t.db);
    let refused = 0;
    t.provider.refuse = ({ direction, to }) => direction === "out" && to.includes("/failover-backups/") && ++refused > 0;
    await t.say("Check March.");
    expect((await t.drain()).at(-1)!.status).toBe("succeeded");
    await expect.poll(() => refused, { timeout: 15_000 }).toBeGreaterThan(0);
    expect((await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).filter(row => row.status === "current"), "no save").toEqual([]);
    return t;
  };
  /** What the person reads meanwhile, as states of the run. */
  const connection = async (t: Awaited<ReturnType<typeof refusingSandboxTask>>) => (await t.db.select().from(heartbeatRunEvents)
    .where(and(eq(heartbeatRunEvents.runId, (await t.runs())[1]!.id), eq(heartbeatRunEvents.eventType, "native.runner_connection"))).orderBy(asc(heartbeatRunEvents.seq)))
    .map(event => event.payload?.state).filter(state => state === "not_responding" || state === "back");
  /** The cleanup looks at the old sandbox, some minutes later each time. */
  const cleanUp = async (t: Awaited<ReturnType<typeof refusingSandboxTask>>, box: string) => {
    for (let pass = 0; pass < 3; pass++) {
      await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata} || '{"pendingCleanupRetryAfterMs":0}'::jsonb,
        '{reusableSandboxKeptAfterReplacement,recordedAt}', to_jsonb(${new Date(Date.now() - 6 * 60_000).toISOString()}::text))` })
        .where(and(eq(environmentLeases.providerLeaseId, box), sql`${environmentLeases.metadata} ? 'reusableSandboxKeptAfterReplacement'`));
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    }
    return { there: t.boxes.has(box), runs: t.running.has(box), others: [...t.running].filter(id => id !== box).length };
  };
  const answered = async (t: Awaited<ReturnType<typeof refusingSandboxTask>>, skipMs?: number) => {
    await t.drain();
    if (!await t.heard(WORDS)) await serverWorksUntil(t, async () => await t.heard(WORDS) > 0, 120_000, skipMs);
    const runs = await t.runs(), notices = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map(row => row.body).filter(body => body.startsWith("New session"));
    return { runs, notices, opens: (await t.opens()).map(open => open.event), seen: runs.map(run => `${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""}`).join("\n") };
  };

  boxIt("answers at once in a new conversation when no save was ever made", async () => {
    const t = await neverSaved();
    try {
      for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }
      await t.say(WORDS);
      const { runs, notices, opens, seen } = await answered(t);
      expect(await t.heard(WORDS), seen).toBe(1);
      expect(runs, seen).toHaveLength(2);
      expect(opens, seen).toEqual(["start", "start"]);
      expect(notices).toEqual([NEW]);
    } finally { await t.close(); }
  }, 300_000);

  // Nothing is lost for a person who has asked for a new conversation.
  boxIt.each([["answers its wake with expired", "expired"], ["does not start", "refused"], ["no longer fits its settings", undefined]] as const)("begins a new conversation at once when the person asks for one and the sandbox %s", async (_how, wake) => {
    const t = await neverSaved(), usual = { ...onlyCopyWait };
    try {
      const [box] = [...t.boxes.keys()];
      Object.assign(onlyCopyWait, { ms: 60_000, everyMs: 5_000 });
      if (wake) { t.provider.resume = () => wake; t.provider.inspect = () => "active"; }
      else await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
      await t.say(WORDS, { forceFreshSession: true });
      const { runs, notices, opens, seen } = await answered(t);
      expect(await t.heard(WORDS), seen).toBe(1);
      expect(runs, seen).toHaveLength(2);
      expect(opens, seen).toEqual(["start", "start"]);
      expect(await connection(t), "nobody waits").toEqual([]);
      expect(notices, "and nothing couldn't be opened").toEqual(["New session · Earlier messages are still available."]);
      expect(await cleanUp(t, box!)).toEqual({ there: true, runs: false, others: 1 });
    } finally { Object.assign(onlyCopyWait, usual); await t.close(); }
  }, 300_000);

  // The sandbox can be there, with the only copy of the turn: "expired" and a failed check don't say that it is gone.
  boxIt.each([["answers its wake with expired", "expired"], ["fails its check", "mismatch"], ["does not start", "refused"]] as const)("asks a sandbox that %s again, and answers in a new conversation when the wait is over", async (_how, wake) => {
    const t = await neverSaved(), usual = { ...onlyCopyWait };
    try {
      const [box] = [...t.boxes.keys()];
      Object.assign(onlyCopyWait, { ms: 25_000, everyMs: 8_000 });
      t.provider.resume = () => wake;
      t.provider.inspect = () => "active";
      const since = Date.now();
      await t.say(WORDS);
      const { runs, notices, opens, seen } = await answered(t, 0);
      expect(await t.heard(WORDS), seen).toBe(1);
      expect(runs.at(-1)!.status, seen).toBe("succeeded");
      expect(Date.now() - since, "not before the wait is over").toBeGreaterThanOrEqual(25_000);
      expect(runs, "one start that waits, not one a minute").toHaveLength(2);
      expect(await connection(t)).toEqual(["not_responding"]);
      expect(opens, seen).toEqual(["start", "start"]);
      expect(notices).toEqual([NEW]);
      // It has run all the time, and answers no stop either. From the moment that it does it costs nothing more, and its disk stays.
      t.provider.stop = async () => { throw new Error("The sandbox did not answer"); };
      expect(await cleanUp(t, box!), "its stop is owed").toEqual({ there: true, runs: true, others: 1 });
      t.provider.stop = undefined;
      expect(await cleanUp(t, box!), "stopped, with the only copy").toEqual({ there: true, runs: false, others: 1 });
      expect(await cleanUp(t, box!), "and it stays").toEqual({ there: true, runs: false, others: 1 });
    } finally { Object.assign(onlyCopyWait, usual); await t.close(); }
  }, 300_000);

  // The first wake has its whole time, and the server asks again until that of the provider's own start is over.
  boxIt.each([["and the new one comes", {}], ["and the new one is refused", { newRefused: true }],
    ["and its provider can't be asked about it", { cannotInspect: true }]] as const)("stops a sandbox whose every wake times out, keeps its disk and says that the conversation is new: %s", async (_how, options) => {
    const newRefused = "newRefused" in options, cannotInspect = "cannotInspect" in options;
    const t = await neverSaved({ timeoutMs: 70_000 }), usual = { ...onlyCopyWait };
    try {
      const [box] = [...t.boxes.keys()];
      Object.assign(onlyCopyWait, { ms: 110_000, everyMs: 5_000 });
      Object.assign(t.provider, { cannotInspect, resume: () => "timeout", inspect: () => "active", create: () => newRefused });
      await t.say(WORDS);
      await t.drain();
      const after = await cleanUp(t, box!);
      expect.soft(after, "its stop is owed").toEqual({ there: true, runs: false, others: newRefused ? 0 : 1 });
      expect.soft(await connection(t)).toEqual(cannotInspect ? [] : ["not_responding"]);
      if (newRefused) return;
      const { notices, opens, seen } = await answered(t, 0);
      expect(await t.heard(WORDS), seen).toBe(1);
      expect(opens, seen).toEqual(["start", "start"]);
      expect(notices).toEqual([NEW]);
    } finally { Object.assign(onlyCopyWait, usual); await t.close(); }
  }, 300_000);

  boxIt("goes on in the same conversation when the sandbox comes back in that time", async () => {
    const t = await neverSaved(), usual = { ...onlyCopyWait };
    try {
      Object.assign(onlyCopyWait, { ms: 25_000, everyMs: 8_000 });
      let asked = 0;
      t.provider.resume = () => ++asked <= 2 ? "expired" : undefined as never;
      t.provider.inspect = () => "active";
      await t.say(WORDS);
      const { notices, opens, seen } = await answered(t, 0);
      expect(await t.heard(WORDS), seen).toBe(1);
      expect(opens.filter(event => event === "start"), seen).toHaveLength(1);
      expect((await t.turns()).at(-1)!.before).toBe(1);
      expect(notices).toEqual([]);
      expect(await connection(t)).toEqual(["not_responding", "back"]);
    } finally { Object.assign(onlyCopyWait, usual); await t.close(); }
  }, 300_000);

  boxIt("waits for the whole time again when the message after a Stop comes", async () => {
    const t = await neverSaved(), usual = { ...onlyCopyWait };
    try {
      Object.assign(onlyCopyWait, { ms: 25_000, everyMs: 8_000 });
      t.provider.resume = () => "expired";
      t.provider.inspect = () => "active";
      await t.say("Check April too.");
      const start = t.drain();
      await expect.poll(() => connection(t), { timeout: 30_000 }).toEqual(["not_responding"]);
      await t.heartbeat.cancelRun((await t.runs())[1]!.id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
      await start;
      // The time of that first wait is long over.
      await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{waitsForOnlyCopy,since}',
        to_jsonb(${new Date(Date.now() - 60 * 60_000).toISOString()}::text))` }).where(sql`${environmentLeases.metadata} ? 'waitsForOnlyCopy'`);
      const asked: number[] = [];
      t.provider.resume = () => asked.push(Date.now()) > 1 ? undefined as never : "expired";
      await t.say(WORDS);
      const { opens, seen } = await answered(t, 0);
      expect(await t.heard(WORDS), seen).toBe(1);
      expect(opens.filter(event => event === "start"), "the sandbox was back, and the same conversation goes on").toHaveLength(1);
    } finally { Object.assign(onlyCopyWait, usual); await t.close(); }
  }, 300_000);

  // The cases put the time of the second look forward, and lose more conversations than a store may at once.
  const { secondLookMs, atOnce } = LOST_SAVE;
  Object.assign(LOST_SAVE, { secondLookMs: 0, atOnce: 100 });
  afterAll(() => { Object.assign(LOST_SAVE, { secondLookMs, atOnce }); });

  /** One answered turn, saved; then nothing of that save opens any more, in the store or on this server. */
  async function everySave(how: string) {
    const t = await refusingSandboxTask(fixture);
    try {
      resetBacklogContinuationPacingForTests(t.db);
      await t.say("Check March.");
      expect((await t.drain()).at(-1)!.status).toBe("succeeded");
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
        { timeout: 15_000 }).toContain("current");
      for (const { reference } of await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))) {
        const object = `${process.env.PAPERCLIP_STORAGE_S3_ENDPOINT}/${process.env.PAPERCLIP_STORAGE_S3_BUCKET}/${(reference as { objectKey: string }).objectKey}`;
        expect((await fetch(object)).status, "the save is there").toBe(200);
        expect((await fetch(object, how === "damaged" ? { method: "PUT", body: "damaged" } : { method: "DELETE" })).ok).toBe(true);
      }
      for (const name of readdirSync(t.controller, { recursive: true }).map(String)) {
        if (name.includes("failover-backups") && name.endsWith("runner-state.json")) writeFileSync(join(t.controller, name), "{}");
      }
      return t;
    } catch (error) { await t.close(); throw error; }
  }

  // The lease still names a save as new as the turn. The cleanup must not take that for one that opens.
  boxIt.each([["damaged", false], ["gone from the store", true]] as const)("keeps the disk of a sandbox that is there when every save is %s (its provider has no stop: %s)", async (how, cannotStop) => {
    const t = await everySave(how), usual = { ...onlyCopyWait };
    try {
      t.provider.cannotStop = cannotStop;
      const [box] = [...t.boxes.keys()];
      Object.assign(onlyCopyWait, { ms: 10_000, everyMs: 8_000 });
      t.provider.resume = () => "expired";
      t.provider.inspect = () => "active";
      await t.say(WORDS);
      const { notices, opens, seen } = await answered(t, 0);
      expect(await t.heard(WORDS), seen).toBe(1);
      // Its Runner still lives there. It saves the conversation once more when it is closed, and that save opens.
      expect(opens, seen).toEqual(["start", "resume"]);
      expect((await t.turns()).at(-1)!.before, "it knew the turn before").toBe(1);
      expect(notices).toEqual([]);
      expect(await cleanUp(t, box!)).toEqual({ there: true, runs: false, others: 1 });
    } finally { Object.assign(onlyCopyWait, usual); await t.close(); }
  }, 300_000);

  // An earlier conversation of the task has a good save. That says nothing about the one that the person is in.
  const keepsWhatNoLongerFits = async (how: string) => {
    const t = await refusingSandboxTask(fixture);
    try {
      resetBacklogContinuationPacingForTests(t.db);
      const saves = async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).filter(row => row.status === "current");
      const turn = async (words: string, context = {}) => {
        await t.say(words, context);
        const run = (await t.drain()).at(-1)!;
        expect(run.status, run.error ?? words).toBe("succeeded");
        expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
        return run;
      };
      const older = await turn("Check March."), newest = await turn("Check April in a new conversation.", { forceFreshSession: true });
      expect(newest.nativeSessionId).not.toBe(older.nativeSessionId);
      expect((await saves()).map(row => row.runId).sort(), "each conversation has its save").toEqual([older.id, newest.id].sort());
      const [box] = [...t.boxes.keys()];
      expect(t.boxes.size, "both in one sandbox").toBe(1);
      for (const { runId, reference } of await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))) {
        if (runId !== newest.id) continue;
        if (how === "closed to its own key") {
          // The object is whole. Nobody has opened it since it was written, and nobody can.
          await t.db.update(nativeHarnessBackups).set({ reference: sql`jsonb_set(${nativeHarnessBackups.reference} - 'fullRead', '{material,tag}', '"AAAAAAAAAAAAAAAAAAAAAA=="'::jsonb)` })
            .where(eq(nativeHarnessBackups.runId, newest.id));
          continue;
        }
        const object = `${process.env.PAPERCLIP_STORAGE_S3_ENDPOINT}/${process.env.PAPERCLIP_STORAGE_S3_BUCKET}/${(reference as { objectKey: string }).objectKey}`;
        expect((await fetch(object, how === "damaged" ? { method: "PUT", body: "damaged" } : { method: "DELETE" })).ok).toBe(true);
      }
      for (const name of readdirSync(t.controller, { recursive: true }).map(String)) {
        if (name.includes("failover-backups") && name.endsWith("runner-state.json")) writeFileSync(join(t.controller, name), "{}");
      }
      await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
      await t.say(WORDS);
      const { seen, opens } = await answered(t);
      expect(await t.heard(WORDS), seen).toBe(1);
      expect(await cleanUp(t, box!), seen).toEqual({ there: true, runs: false, others: 1 });
    } finally { await t.close(); }
  };
  boxIt.each(["damaged", "gone from the store"])("keeps the disk of a sandbox that no longer fits when the save of its last conversation is %s and an older conversation's is good", keepsWhatNoLongerFits, 300_000);

  boxIt.each(["damaged", "gone from the store"])("answers the person's message in a new conversation when every save is %s", async how => {
    const t = await everySave(how);
    try {
      for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }
      await t.say(WORDS);
      await t.drain();
      if (!await t.heard(WORDS)) await serverWorksUntil(t, async () => await t.heard(WORDS) > 0, 200_000);
      const runs = await t.runs(), seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} fresh=${run.contextSnapshot?.forceFreshSession} ${run.error ?? ""}`).join("\n")
        + JSON.stringify((await t.holds()).map(hold => [hold.kind, hold.cause, hold.status, hold.outcome]));
      expect(await t.heard(WORDS), seen).toBe(1);
      expect(runs.at(-1)!.status, seen).toBe("succeeded");
      expect((await t.opens()).map(open => open.event), seen).toEqual(["start", "start"]);
      expect(runs.filter(run => run.status === "failed").length, "not at the first look").toBeGreaterThan(1);
      const notices = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map(row => row.body).filter(body => body.startsWith("New session"));
      expect(notices, "said once").toHaveLength(1);
    } finally { await t.close(); }
  }, 420_000);

  // The object is whole, but nobody can open it. Every start ended with the same error, and a Retry, a message and a new session as well.
  boxIt("keeps the disk of a sandbox that no longer fits, and answers, when the key of the last conversation's save does not open it", async () => {
    // A save is given up only while the store gives out another task's save.
    const other = await refusingSandboxTask(fixture);
    try {
      await other.say("Check January.");
      await other.drain();
      await expect.poll(async () => (await other.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, other.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    } finally { await other.close(); }
    await keepsWhatNoLongerFits("closed to its own key");
  }, 300_000);
});
