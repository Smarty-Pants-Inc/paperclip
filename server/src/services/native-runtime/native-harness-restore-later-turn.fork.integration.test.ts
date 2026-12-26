// Fork: when a server restores a conversation, it never puts an older turn over a later one. Real server processes, Runner,
// sandboxes, PostgreSQL and files, and the real S3 client; the store, the provider's API and the model are stand-ins.
import { existsSync, readdirSync } from "node:fs";
import { chmod, readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { heartbeatRuns, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

describeEmbeddedPostgres("the turns that a restored conversation has", () => {
  let box: Awaited<ReturnType<typeof sandboxConversation>> | undefined;
  afterEach(async () => { await box?.close(); vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", ""); });
  const fixture = nativeRestartFixture();
  const store = objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const succeeded = { status: "succeeded" };

  async function conversation() {
    const t = box = await sandboxConversation(fixture), { db, companyId, issueId } = t;
    /** The run that made the store's newest save. */
    const stored = async () => (await db.select({ runId: nativeHarnessBackups.runId }).from(nativeHarnessBackups).where(and(
      eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.status, "current")))).map(row => row.runId);
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId)))
      .orderBy(asc(heartbeatRuns.createdAt));
    /** Where the server with this data folder keeps its own copies of the conversation. */
    const copies = (server: number) => {
      const [scope] = existsSync(t.sessions(server)) ? readdirSync(t.sessions(server)) : [];
      return join(t.sessions(server), scope ?? "none", "failover-backups");
    };
    /** The run whose turn is the last one in such a copy. */
    const lastTurn = (server: number, copy = "current") => readFile(join(copies(server), copy, "runner", "runner-state.json"), "utf8")
      .then(state => JSON.parse(state).runId as string, () => null);
    return { t, stored, runs, copies, lastTurn };
  }

  /** The second turn is only on the first server's disk. The store has the first one, the sandbox is gone, and the server has ended while its next run
   * put the second turn into a new one. */
  async function secondTurnOnlyOnDisk() {
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true");
    const c = await conversation(), before = await c.t.startController(0);
    const first = await before.wake();
    expect(first).toMatchObject(succeeded);
    await waitForCondition("the first turn in the store", async () => (await c.stored()).length === 1, 30_000);
    const refused = store.refused();
    store.refuseSaves(true);
    const second = await before.say("Check April.");
    expect(second).toMatchObject(succeeded);
    await waitForCondition("the second turn on the server's disk", async () => store.refused() > refused && await c.lastTurn(0, "warm/current") === second.id, 30_000);
    await before.kill();
    await c.t.loseBox();
    store.refuseSaves(false);

    const after = await c.t.startController(0);
    const copied = new Promise<void>(resolve => c.t.duringNextCopyIn(async () => {
      await after.kill();
      resolve();
      return new Promise(() => {}); // Nobody is left to answer.
    }));
    void after.say("Check May.").catch(() => undefined);
    await copied;
    expect([await c.stored(), await c.lastTurn(0)]).toEqual([[first.id], second.id]);
    return { ...c, second };
  }

  boxIt("include one that only this server has, when it takes up the run that had fetched it", async () => {
    const { t } = await secondTurnOnlyOnDisk();
    expect(await (await t.startController(0)).recover()).toMatchObject(succeeded);
    const turns = await t.turns();
    expect(turns).toEqual([0, 1, 2].map(before => ({ thread: turns[0]!.thread, before })));
  }, 280_000);

  boxIt("aren't replaced when this server can't read its own later copy: the run ends by name, and the copy stays", async () => {
    const { t, runs, copies, lastTurn, second } = await secondTurnOnlyOnDisk();
    const file = join(copies(0), "current", "runner", "runner-state.json");
    await chmod(file, 0);
    try { expect(await (await t.startController(0)).recover()).toMatchObject({ status: "failed" }); }
    finally { await chmod(file, 0o600); }
    expect((await runs()).at(-1)!.error).toBe("native_harness_storage_local_save_unreadable");
    expect(await lastTurn(0)).toBe(second.id);
  }, 280_000);

  boxIt("are those of a later run on another server, though the clock of this one was an hour ahead", async () => {
    const { t, stored, runs, copies } = await secondTurnOnlyOnDisk();
    const file = join(copies(0), "current", "manifest.json");
    await writeFile(file, JSON.stringify({ ...JSON.parse(await readFile(file, "utf8")), completedAt: new Date(Date.now() + 3_600_000).toISOString() }));
    // The other server doesn't have the second turn. It works the third one, and the store gets it.
    const other = await t.startController(1);
    expect(await other.recover()).toMatchObject(succeeded);
    const third = (await runs()).at(-1)!;
    await waitForCondition("the third turn in the store", async () => (await stored())[0] === third.id, 30_000);
    await other.kill();
    await t.loseBox();
    expect(await (await t.startController(0)).say("Check June.")).toMatchObject(succeeded);
    const [turn, next] = (await t.turns()).slice(-2);
    expect(next).toEqual({ thread: turn!.thread, before: turn!.before! + 1 });
  }, 280_000);

  /** The store has the first turn. The first server has worked the second one and still holds it, as it does until its idle close. */
  async function secondTurnUnsavedElsewhere() {
    const c = await conversation(), first = await c.t.startController(0);
    expect(await first.wake()).toMatchObject(succeeded);
    expect(await first.pause()).toMatchObject({ closed: 1, failed: 0 });
    const second = await first.say("Check April.");
    expect(second).toMatchObject(succeeded);
    return { ...c, second, idleClose: async () => expect(await first.pause()).toMatchObject({ closed: 1, failed: 0 }), other: await c.t.startController(1) };
  }

  boxIt("include one that another server saves while this one is downloading", async () => {
    const { t, stored, lastTurn, second, idleClose, other } = await secondTurnUnsavedElsewhere();
    store.duringNextRead(idleClose);
    expect(await other.say("Check May.")).toMatchObject(succeeded);
    expect(await stored()).toEqual([second.id]);
    expect(await lastTurn(1)).toBe(second.id);
    const turns = await t.turns();
    expect(turns).toEqual([0, 1, 2].map(before => ({ thread: turns[0]!.thread, before })));
  }, 280_000);

  boxIt("stay whole when a person stops the run in the second download", async () => {
    const { t, copies, idleClose, other } = await secondTurnUnsavedElsewhere();
    let stop: Promise<unknown> | undefined;
    store.duringNextRead(async () => {
      await idleClose();
      store.duringNextRead(async () => { stop = other.stop(); await stop; });
    });
    expect(await other.say("Check May.")).toMatchObject({ status: "cancelled" });
    expect(await stop).toMatchObject({ status: "cancelled" });
    expect(await readdir(copies(1)).catch(() => [])).toEqual([]);
    expect(await other.say("Check June.")).toMatchObject(succeeded);
    const turns = await t.turns();
    expect(turns).toEqual([0, 1, 2].map(before => ({ thread: turns[0]!.thread, before })));
  }, 280_000);
});
