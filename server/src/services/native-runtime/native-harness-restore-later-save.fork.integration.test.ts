// Fork: a server that is still downloading a conversation while another one saves a later turn of it goes on with the later
// turn. Real server processes, Runner, sandbox, PostgreSQL and files, and the real S3 client; the store, the provider's API
// and the model are stand-ins.
import { existsSync, readdirSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, desc, eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { heartbeatRuns, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

describeEmbeddedPostgres("a conversation that is saved while another server downloads it", () => {
  let box: Awaited<ReturnType<typeof sandboxConversation>> | undefined;
  afterEach(async () => { await box?.close(); });
  const fixture = nativeRestartFixture();
  const store = objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const succeeded = { status: "succeeded" };

  /** The store has the first turn. The first server has worked the second one and holds it until its idle close. */
  async function secondTurnUnsaved() {
    const t = box = await sandboxConversation(fixture), first = await t.startController();
    expect(await first.wake()).toMatchObject(succeeded);
    const idleClose = async () => expect(await first.pause()).toMatchObject({ closed: 1, failed: 0 });
    await idleClose();
    const second = await first.say("Check April.");
    expect(second).toMatchObject(succeeded);
    /** The store's newest save: the run that made it, and its object. */
    const newest = async () => {
      const [row] = await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, t.companyId),
        eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current")));
      return { runId: row!.runId, key: row!.reference.objectKey as string };
    };
    /** The folder in which the second server keeps its own copy, once it has one. */
    const copies = () => {
      const [scope] = existsSync(t.sessions(1)) ? readdirSync(t.sessions(1)) : [];
      return scope ? join(t.sessions(1), scope, "failover-backups") : null;
    };
    return { t, second, idleClose, newest, copies, other: await t.startController() };
  }

  boxIt("goes on with the later turn", async () => {
    const { t, second, idleClose, newest, copies, other } = await secondTurnUnsaved(), older = await newest(), read: string[] = [];
    const before = store.saves();
    let both: typeof before = {};
    store.duringNextRead(async key => { read.push(key); await idleClose(); both = store.saves(); });
    const third = await other.say("Check May.");
    expect(read).toEqual([older.key]);
    const later = await newest();
    expect(later.runId).toBe(second.id);
    expect(later.key).not.toBe(older.key);
    // The store keeps both saves, each under its own name and as it was written.
    expect(both).toEqual({ ...before, [later.key]: expect.any(String) });
    expect(before).toHaveProperty([older.key]);
    expect(store.saves()).toMatchObject(both);
    const copy = copies()!;
    expect(JSON.parse(await readFile(join(copy, "current", "runner", "runner-state.json"), "utf8")).runId).toBe(second.id);
    expect(readdirSync(copy)).toEqual(["current"]);
    expect(third).toMatchObject(succeeded);
    const turns = await t.turns();
    expect(turns).toEqual([0, 1, 2].map(before => ({ thread: turns[0]!.thread, before })));
  }, 280_000);

  boxIt("keeps nothing half-done when a person stops the run in the second download, and then goes on with the later turn", async () => {
    const { t, idleClose, newest, copies, other } = await secondTurnUnsaved(), keys: string[] = [];
    store.duringNextRead(async key => {
      keys.push(key);
      await idleClose();
      store.duringNextRead(async key => {
        keys.push(key);
        expect(await other.stop()).toMatchObject({ status: "cancelled" });
      });
    });
    const third = await other.say("Check May.");
    expect(keys).toEqual([expect.any(String), (await newest()).key]);
    expect(new Set(keys).size).toBe(2);
    expect(third).toMatchObject({ status: "cancelled" });
    const copy = copies();
    expect(copy && existsSync(copy) ? readdirSync(copy) : []).toEqual([]);
    await other.say("Check June.");
    // The message waits until a server has taken in the files of the stopped start. No server here does such work by itself.
    await expect.poll(async () => {
      await other.pass();
      const [last] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, t.agentId)).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
      return last!.status;
    }, { timeout: 120_000, interval: 1_000 }).toBe("succeeded");
    const turns = await t.turns();
    expect(turns).toEqual([0, 1, 2].map(before => ({ thread: turns[0]!.thread, before })));
  }, 280_000);
});
