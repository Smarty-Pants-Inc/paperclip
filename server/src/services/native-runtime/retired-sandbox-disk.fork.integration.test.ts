// Fork: a replacement leaves the only copy of an answered turn on the old disk.
// test-budget:allow-standalone-db: Real board, warm Runner, provider calls and cleanup claims on one task.
import { and, eq, sql } from "drizzle-orm";
import { afterAll, expect } from "vitest";
import { environmentLeases, issueComments, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { sandboxBoard } from "../../__tests__/helpers/sandbox-board.fork.js";
import { nextEnvironmentCleanupAt } from "../environment-cleanup-state.js";
import { cleanUpReplacedSandboxes } from "../replaced-sandbox-cleanup.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";
import { warmRetirementSaveWait } from "./native-session-executor.js";

const HOUR = 3_600_000, DAY = 24 * HOUR;

describeEmbeddedPostgres("a disk kept for an unsaved turn", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const wait = onlyCopyWait.ms, delays = warmRetirementSaveWait.delaysMs;
  onlyCopyWait.ms = 0;
  warmRetirementSaveWait.delaysMs = [100];
  afterAll(() => { onlyCopyWait.ms = wait; warmRetirementSaveWait.delaysMs = delays; });

  async function replaced(cannotStop: boolean, noReplacement = false) {
    const t = await refusingSandboxTask(fixture);
    try {
      t.provider.cannotStop = cannotStop;
      t.provider.reopenRecordedFolder = true;
      await t.say("Check March.");
      const [first] = await t.drain();
      expect(first!.status, first!.error ?? "first").toBe("succeeded");
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(and(
        eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current"))))[0]?.runId,
      { timeout: 30_000 }).toBe(first!.id);
      const box = [...t.boxes.keys()][0]!;
      let refused = false;
      t.provider.refuse = ({ providerLeaseId, direction, to }) => providerLeaseId === box && direction === "out"
        && to.includes("/failover-backups/") && (refused = true);
      await t.say("Check April too.");
      const second = (await t.drain()).at(-1)!;
      expect(second.status, second.error ?? "second").toBe("succeeded");
      await expect.poll(() => refused, { timeout: 30_000 }).toBe(true);
      t.provider.resume = () => "expired";
      if (noReplacement) t.provider.create = () => true;
      await sandboxBoard(t.db, t.pluginWorkerManager, t).comment("And May?", true);
      if (noReplacement) await expect.poll(async () => (await t.runs())[2]?.status, { timeout: 90_000 }).toBe("failed");
      else await expect.poll(() => t.heard("And May?"), { timeout: 90_000 }).toBe(1);
      await t.drain();
      const lease = async () => (await t.db.select().from(environmentLeases).where(and(
        eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.heartbeatRunId, second.id))))[0]!;
      const comments = () => t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system")));
      const offer = (await comments()).find(row => row.clientRequestId === `last-saved-turn:${second.id}`);
      expect(Boolean(offer), "the task already says which answer did not come with it").toBe(!noReplacement);
      const sweep = async () => { for (let pass = 0; pass < 3; pass++) await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); };
      return { t, box, lease, comments, sweep };
    } catch (error) { await t.close(); throw error; }
  }

  boxIt("starts the full period now if the refused replacement never offered the unsaved turn", async () => {
    const { t, box, lease, comments, sweep } = await replaced(true, true);
    try {
      const before = Date.now(), row = await lease();
      // An old hold without a notice. Neither the mark nor a date on its own is permission to discard the turn.
      await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
        '{reusableSandboxKeptAfterReplacement,recordedAt}', to_jsonb(${new Date(before - 31 * DAY).toISOString()}::text))
        || ${JSON.stringify({ sandboxPutAway: { at: new Date(before - 31 * DAY), until: new Date(before - DAY) } })}::jsonb` })
        .where(eq(environmentLeases.id, row.id));
      await sweep();
      expect(t.boxes.has(box)).toBe(true);
      const [offer] = (await comments()).filter(c => c.clientRequestId?.startsWith("sandbox-disk:"));
      expect(offer?.body).toContain("Retry");
      const disk = (await lease()).metadata?.sandboxPutAway as { at: string; until: string };
      expect(Date.parse(disk.at)).toBeGreaterThanOrEqual(before);
      expect(Date.parse(disk.until)).toBe(Date.parse(disk.at) + 30 * DAY);
    } finally { await t.close(); }
  }, 240_000);

  boxIt.each(["stopped", "no receipt", "release throws"])("names the last day on the task and removes only the old disk then: %s", async stop => {
    const { t, box, lease, comments, sweep } = await replaced(stop !== "stopped");
    try {
      if (stop === "release throws") t.provider.before = async (method, id) => {
        if (id === box && method === "environmentReleaseLease") throw new Error("release unavailable");
      };
      const before = Date.now();
      await sweep();
      const after = Date.now();
      const notices = async () => (await comments()).filter(row => row.clientRequestId?.startsWith("sandbox-disk:"));
      const date = new Intl.DateTimeFormat("en-US", { month: "long", day: "numeric", year: "numeric", timeZone: "UTC" });
      expect.soft((await notices()).map(n => n.body)).toEqual([expect.stringContaining(date.format(after + 30 * DAY))]);
      const old = await lease();
      if (stop === "release throws") expect(old.status).toBe("pending_cleanup");
      expect(t.boxes.has(box)).toBe(true);
      // Only this hold ages, not the active Runner on the new sandbox. A look today doesn't buy another month.
      await cleanUpReplacedSandboxes(t.db, new Date(before + 30 * DAY - 1));
      await sweep();
      expect(t.boxes.has(box), "not before the date").toBe(true);
      const then = new Date(before - 30 * DAY), until = new Date(before);
      for (const n of await notices()) await t.db.update(issueComments).set({ createdAt: then }).where(eq(issueComments.id, n.id));
      await t.db.update(environmentLeases).set({ updatedAt: new Date(), metadata: sql`jsonb_set(${environmentLeases.metadata},
        '{sandboxPutAway}', ${JSON.stringify({ at: then.toISOString(), until: until.toISOString() })}::jsonb)` }).where(eq(environmentLeases.id, old.id));
      await sweep();
      expect(t.boxes.has(box), "one period from the first hold").toBe(false);
      expect(t.boxes.size, "the new sandbox").toBe(1);
      expect(await notices()).toHaveLength(1);
      expect((await lease()).metadata?.remoteExecutionTermination).toMatchObject({ state: "destroyed", providerLeaseId: box });
    } finally { await t.close(); }
  }, 240_000);

  boxIt("keeps trying a throwing release, signals it after a day and accepts the next stop", async () => {
    const { t, box, lease, sweep } = await replaced(true);
    try {
      let asks = 0;
      t.provider.before = async (method, id) => {
        if (id === box && method === "environmentReleaseLease" && ++asks < 3) throw new Error("release unavailable");
      };
      await sweep();
      expect(asks).toBe(1);
      expect((await lease()).metadata?.sandboxStopOverdue).toBeUndefined();
      const row = await lease();
      const due = async () => t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
        '{reusableSandboxKeptAfterReplacement,recordedAt}', to_jsonb(${new Date(Date.now() - DAY).toISOString()}::text))
        || '{"pendingCleanupRetryAfterMs":0}'::jsonb` }).where(eq(environmentLeases.id, row.id));
      await due();
      await sweep();
      expect(asks).toBe(2);
      expect((await lease()).metadata?.sandboxStopOverdue).toBe(true);
      t.provider.stopsAtRelease = true;
      expect(Number((await lease()).metadata?.pendingCleanupRetryAfterMs)).toBeLessThanOrEqual(Date.now() + HOUR);
      await due();
      await sweep();
      expect(asks).toBe(3);
      expect((await lease()).metadata?.remoteExecutionTermination).toMatchObject({ state: "stopped", providerLeaseId: box });
    } finally { await t.close(); }
  }, 240_000);

  boxIt("asks for a release again within the hour until the provider confirms a stop", async () => {
    const { t, box, lease, sweep } = await replaced(true);
    try {
      let asks = 0;
      t.provider.before = async (method, id) => { if (id === box && method === "environmentReleaseLease") asks++; };
      await sweep();
      expect(asks).toBe(1);
      const row = await lease();
      expect(row.metadata?.remoteExecutionTermination).toBeUndefined();
      const putAway = row.metadata?.sandboxPutAway as { at: string; until: string };
      const first = Date.parse(putAway.at);
      expect.soft(await nextEnvironmentCleanupAt(t.db)).toBeLessThanOrEqual(first + HOUR);
      await cleanUpReplacedSandboxes(t.db, new Date(first + HOUR));
      await sweep();
      expect(asks).toBe(2);
      expect((await lease()).metadata?.sandboxPutAway).toMatchObject({ at: putAway.at, until: putAway.until });
      t.provider.stopsAtRelease = true;
      await cleanUpReplacedSandboxes(t.db, new Date(first + 2 * HOUR));
      await sweep();
      expect(asks).toBe(3);
      expect((await lease()).metadata?.remoteExecutionTermination).toMatchObject({ state: "stopped", providerLeaseId: box });
      await cleanUpReplacedSandboxes(t.db, new Date(first + DAY));
      await sweep();
      expect(asks).toBe(3);
      expect(t.boxes.has(box)).toBe(true);
    } finally { await t.close(); }
  }, 240_000);
});
