// Fork: a replacement leaves the only copy of an answered turn on the old disk.
// test-budget:allow-standalone-db: Real board, warm Runner, provider calls and cleanup claims on one task.
import { and, eq, sql } from "drizzle-orm";
import { afterAll, expect, vi } from "vitest";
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

  async function replaced(cannotStop: boolean, saved = true) {
    const t = await refusingSandboxTask(fixture);
    try {
      t.provider.cannotStop = cannotStop;
      t.provider.reopenRecordedFolder = true;
      let refused = false;
      t.provider.refuse = ({ direction, to }) => !saved && direction === "out" && to.includes("/failover-backups/") && (refused = true);
      await t.say("Check March.");
      const [first] = await t.drain();
      expect(first!.status, first!.error ?? "first").toBe("succeeded");
      if (saved) await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(and(
        eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current"))))[0]?.runId,
      { timeout: 30_000 }).toBe(first!.id);
      const box = [...t.boxes.keys()][0]!;
      t.provider.refuse = ({ providerLeaseId, direction, to }) => providerLeaseId === box && direction === "out"
        && to.includes("/failover-backups/") && (refused = true);
      await t.say("Check April too.");
      const second = (await t.drain()).at(-1)!;
      expect(second.status, second.error ?? "second").toBe("succeeded");
      await expect.poll(() => refused, { timeout: 30_000 }).toBe(true);
      t.provider.resume = () => "expired";
      await sandboxBoard(t.db, t.pluginWorkerManager, t).comment("And May?", true);
      await expect.poll(() => t.heard("And May?"), { timeout: 90_000 }).toBe(1);
      await t.drain();
      const lease = async () => (await t.db.select().from(environmentLeases).where(and(
        eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.heartbeatRunId, second.id))))[0]!;
      const sweep = async () => { for (let pass = 0; pass < 3; pass++) await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); };
      return { t, box, lease, sweep };
    } catch (error) { await t.close(); throw error; }
  }

  boxIt.each([false, true])("keeps the only copy stopped on days 31 and 61 even after a notice (no stop method: %s)", async cannotStop => {
    const { t, box, lease, sweep } = await replaced(cannotStop);
    try {
      await sweep();
      const old = await lease();
      const notices = and(eq(issueComments.companyId, t.companyId), eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system"));
      expect((await t.db.select().from(issueComments).where(notices)).some(c => c.clientRequestId === `last-saved-turn:${old.heartbeatRunId}`)).toBe(true);
      for (const days of [31, 61]) {
        // Age just this hold and the task's notices, not the active Runner on the new sandbox.
        const at = new Date(Date.now() - days * DAY);
        await t.db.update(issueComments).set({ createdAt: at }).where(notices);
        await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
          '{reusableSandboxKeptAfterReplacement,recordedAt}', to_jsonb(${at.toISOString()}::text))
          || case when ${environmentLeases.metadata} ? 'sandboxPutAway' then ${JSON.stringify({ sandboxPutAway: {
            at, until: new Date(at.getTime() + 30 * DAY) } })}::jsonb else '{}'::jsonb end` }).where(eq(environmentLeases.id, old.id));
        await sweep();
        expect(t.boxes.has(box), `only copy on day ${days}`).toBe(true);
        expect(t.running.has(box)).toBe(false);
        expect(t.cleanup.some(c => c.providerLeaseId === box && c.method === "environmentDestroyLease")).toBe(false);
      }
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

  // E2B, Daytona and boxd have a fallback of their own: when a sandbox can't be paused at its release, they delete it, unless the
  // lease says that it holds a conversation.
  boxIt.each([["no save yet", false], ["an older save", true]] as const)("a sandbox that can't be paused stands with the only copy of a turn: %s", async (_name, saved) => {
    const { t, box, lease, sweep } = await replaced(true, saved);
    const { call } = t.pluginWorkerManager;
    let pauses = false, asks = 0;
    const provider = vi.spyOn(t.pluginWorkerManager, "call").mockImplementation((async (...args: Parameters<typeof call>) => {
      const [plugin, method, params] = args as unknown as [string, string, { providerLeaseId?: string; leaseMetadata?: Record<string, unknown> }];
      if (method !== "environmentReleaseLease" || params.providerLeaseId !== box) return call(...args);
      asks++;
      if (pauses) return call(...args);
      if (params.leaseMetadata?.nativeHarnessBackup) throw new Error("the sandbox can't be paused");
      return call(plugin, "environmentDestroyLease", params as never);
    }) as typeof call);
    try {
      expect(Boolean((await lease()).metadata?.nativeHarnessBackup), "what the lease itself says of a save").toBe(saved);
      await sweep();
      expect(asks).toBeGreaterThan(0);
      expect(t.boxes.has(box), "the only copy").toBe(true);
      expect(Boolean((await lease()).metadata?.nativeHarnessBackup), "the lease names no save that isn't there").toBe(saved);
      // It is asked again, and then the pause works.
      pauses = true;
      await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || '{"pendingCleanupRetryAfterMs":0}'::jsonb` })
        .where(eq(environmentLeases.id, (await lease()).id));
      await sweep();
      expect(t.running.has(box), "put away").toBe(false);
      expect(t.boxes.has(box)).toBe(true);
    } finally { provider.mockRestore(); await t.close(); }
  }, 240_000);
});
