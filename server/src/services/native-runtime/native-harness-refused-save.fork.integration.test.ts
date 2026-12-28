// Fork: a finished turn that the store refused outlives a next start that fails too. Real server processes, Runner,
// sandboxes, PostgreSQL and files, and the real S3 client; the store, the provider's API and the model are stand-ins.
import { existsSync, readdirSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

describeEmbeddedPostgres("a finished turn that the store refused", () => {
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
    /** Where the server with this data folder keeps its own copies of the conversation. */
    const copies = (server: number) => {
      const [scope] = existsSync(t.sessions(server)) ? readdirSync(t.sessions(server)) : [];
      return join(t.sessions(server), scope ?? "none", "failover-backups");
    };
    /** The run whose turn is the last one in such a copy. */
    const lastTurn = (server: number, copy = "current") => readFile(join(copies(server), copy, "runner", "runner-state.json"), "utf8")
      .then(state => JSON.parse(state).runId as string, () => null);
    return { t, stored, lastTurn };
  }

  /** The store has the first turn. The second one is only on the server's disk. That server has ended, its sandbox is gone, and the
   * server after it is up with the same data folder. */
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
    return { ...c, after: await c.t.startController(0), onlyOnDisk: async () =>
      expect([await c.stored(), await c.lastTurn(0)]).toEqual([[first.id], second.id]) };
  }
  const oneConversation = (turns: Array<{ thread: string }>) =>
    expect(turns).toEqual([0, 1, 2].map(before => ({ thread: turns[0]!.thread, before })));

  boxIt("is there when a server takes up the start that had fetched it", async () => {
    const { t, after, onlyOnDisk } = await secondTurnOnlyOnDisk();
    const copied = new Promise<void>(resolve => t.duringNextCopyIn(async () => {
      await after.kill();
      resolve();
      return new Promise(() => {}); // Nobody is left to answer.
    }));
    void after.say("Check May.").catch(() => undefined);
    await copied;
    await onlyOnDisk();
    expect(await (await t.startController(0)).recover()).toMatchObject(succeeded);
    oneConversation(await t.turns());
  }, 280_000);
});
