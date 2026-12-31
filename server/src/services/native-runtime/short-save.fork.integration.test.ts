// Fork: a save that came short is noticed. The box still has the whole conversation; the copy that arrived has not.
// test-budget:allow-standalone-db: each fault needs an isolated controller, sandbox and durable store.
import { nativeHarnessBackups as backups } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

describeEmbeddedPostgres("the save of a conversation whose transfer comes short", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  /** With PAPERCLIP_CROSS_PROCESS_WORK=true the server shares its work with others through the database. */
  async function startServer() {
    const server = await t.startController();
    if (process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true") await server.shareWork();
    return server;
  }
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const succeeded = { status: "succeeded", errorCode: null }, saved = { closed: 1, busy: 0, failed: 0 };
  /** For each turn: how many earlier turns the model knew. */
  const known = async () => (await t.turns()).map(({ before }) => before);

  async function twoTurns(transfersCutShort: number, measures: Parameters<typeof t.saves.spoilMeasures>[0] = null) {
    t = await sandboxConversation(fixture);
    const server = await startServer();
    expect(await server.wake()).toMatchObject(succeeded);
    expect(await server.pause()).toMatchObject(saved);
    expect(await server.say("Check April.")).toMatchObject(succeeded);
    t.saves.shorten(transfersCutShort);
    t.saves.spoilMeasures(measures);
    return server;
  }

  boxIt.each([null, "none just before the copy" as const])("is made again, and then a new box knows every turn (measures: %s)", async measures => {
    const server = await twoTurns(1, measures);
    expect(await server.pause()).toMatchObject(saved);
    const transfers = t.saves.transfers();
    await t.loseBox();
    expect(await server.say("Check May.")).toMatchObject(succeeded);
    expect(await known()).toEqual([0, 1, 2]);
    expect(transfers).toEqual({ copies: 2, spoiled: measures ? 1 : 0 });
  }, 300_000);

  boxIt.each([null, "cut after a short save" as const, "none once after a short save" as const])("does not count when it comes short every time: the box stays, and has every turn (its measures: %s)", async measures => {
    const server = await twoTurns(99, measures);
    const current = () => t.db.select({ id: backups.id }).from(backups).where(and(
      eq(backups.companyId, t.companyId), eq(backups.issueId, t.issueId), eq(backups.status, "current")));
    const prior = await current();
    expect(prior).toHaveLength(1);
    expect(await server.pause()).toMatchObject({ closed: 0, failed: 1 });
    expect(await current()).toEqual(prior);
    expect(t.saves.transfers()).toEqual(measures === "cut after a short save"
      ? { copies: 1, spoiled: 2 } : { copies: 2, spoiled: measures ? 1 : 0 });
    await t.saves.finish();
    expect(t.saves.boxes()).toBe(1);
    t.saves.shorten(0);
    t.saves.spoilMeasures(null);
    expect(await server.say("Check May.")).toMatchObject(succeeded);
    expect(await known()).toEqual([0, 1, 2]);
  }, 300_000);
});
