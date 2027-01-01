// Fork: the server has a later provider pack for a sleeping conversation, and its copy of that pack is damaged. Real server process, queue,
// PostgreSQL, executor and Runner; only the sandbox provider and the model are stand-ins.
import { cp, readFile } from "node:fs/promises";
import { join } from "node:path";
import { afterEach, expect } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { changeOneByte, refusedStarts, turnLink } from "../../__tests__/helpers/refused-starts.fork.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

describeEmbeddedPostgres("a damaged provider pack on the server", () => {
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof sandboxConversation>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const succeeded = { status: "succeeded", errorCode: null }, INVALID = "runner_remote_provider_archive_invalid";
  type Server = Awaited<ReturnType<typeof t.startController>>;
  /** A conversation sleeps on the first pack. Then the link that the setting names is turned to a later one, without a restart. */
  async function asleepOnTheOlderPack(damage: (pack: string) => Promise<void>) {
    t = await sandboxConversation(fixture);
    const versions = join(t.root, "packs"), link = join(versions, "current"), pack = join(versions, "later", "pack"), starts = refusedStarts(t);
    await cp(t.pack, join(versions, "first", "pack"), { recursive: true });
    await turnLink(link, "first");
    const server = await t.startController({ PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT: JSON.stringify({ [t.environmentId]: join(link, "pack") }) });
    expect(await server.wake()).toMatchObject(succeeded);
    await starts.sleep(server);
    await t.laterPack(pack);
    await damage(pack);
    await turnLink(link, "later");
    t.uploads.length = 0;
    return { ...starts, pack, archive: `${pack}.archives/overlay.tar.zst`, server };
  }
  const packHealth = async (server: Server) => (await (await fetch(`${await server.serve()}/api/health`)).json() as
    { providerPacks?: { digest: string; state: string }[] }).providerPacks;
  const sentPacks = () => t.uploads.filter(path => path.includes("/provider-pack.upload-")).length;

  boxIt("waits while the archive is damaged, and answers the message once in the same conversation when it is whole again", async () => {
    const { server, archive, refused, given, oneConversation } = await asleepOnTheOlderPack(pack => changeOneByte(`${pack}.archives/overlay.tar.zst`));
    await server.say("Check April.");
    await refused(INVALID);
    await server.nextTry();
    await refused(INVALID, 2);
    await changeOneByte(archive);
    expect(await server.nextTry()).toMatchObject(succeeded);
    expect(await given("Check April.")).toBe(1);
    expect(sentPacks()).toBe(1);
    await oneConversation(2);
  }, 300_000);

  boxIt("still has the conversation when the archive is put right only after the last try", async () => {
    const { server, archive, runs, given, tryToTheEnd, oneConversation } = await asleepOnTheOlderPack(pack => changeOneByte(`${pack}.archives/overlay.tar.zst`));
    await server.say("Check April.");
    const last = await tryToTheEnd(server);
    expect(last).toMatchObject({ status: "failed", errorCode: INVALID, scheduledRetryAttempt: 30,
      error: "The server's copy of the agent's tool pack is damaged, so the agent was not started. Paperclip stopped trying after 30 tries. "
        + "Put the file right, then press Retry or send a message: the agent goes on in the same conversation." });
    expect((await runs()).filter(run => run.errorCode === INVALID)).toHaveLength(31);
    // Whatever the server does by itself afterwards opens no new conversation either.
    for (let round = 0; round < 3; round++) await server.pass();
    await changeOneByte(archive);
    expect(await server.say("Check May.")).toMatchObject(succeeded);
    expect([await given("Check April."), await given("Check May.")]).toEqual([1, 1]);
    await oneConversation(2);
  }, 900_000);

  boxIt("goes on with the older pack while only the later one's folder is damaged, says so once, and takes the later one when it is whole", async () => {
    const { server, pack, sleep, given, oneConversation } = await asleepOnTheOlderPack(pack => changeOneByte(`${pack}/pi-resources/addon.js`));
    const { digest } = JSON.parse(await readFile(`${pack}/provider-pack.json`, "utf8")) as { digest: string };
    const damage = () => server.log().filter(line => /ERROR:.*provider pack's folder on the server is damaged/.test(line));
    for (const words of ["Check April.", "Check May."]) {
      expect(await server.say(words)).toMatchObject(succeeded);
      expect(sentPacks()).toBe(0);
      await sleep(server);
    }
    expect(damage()).toHaveLength(1);
    for (const part of [digest, "Pi resources digest mismatch"]) expect(damage()[0]).toContain(part);
    expect(await packHealth(server)).toEqual([{ digest, state: "mismatch" }]);

    await changeOneByte(`${pack}/pi-resources/addon.js`);
    expect(await server.say("Check June.")).toMatchObject(succeeded);
    expect(sentPacks()).toBe(1);
    expect(await packHealth(server)).toEqual([{ digest, state: "ok" }]);
    expect(server.log().filter(line => /INFO:.*provider pack's folder on the server is whole again/.test(line))).toHaveLength(1);
    expect(await given("Check April.")).toBe(1);
    await oneConversation(4);
  }, 300_000);
});
