// Fork: before each start the server compares its Runner program with the checksums an operator wrote down. Real server process, queue,
// PostgreSQL, executor and Runner; only the sandbox provider and the model are stand-ins.
import { createHash } from "node:crypto";
import { appendFile, copyFile, mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agents, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { changeOneByte, refusedStarts, turnLink } from "../../__tests__/helpers/refused-starts.fork.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";
import { defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";

describeEmbeddedPostgres("the Runner program of a server and its expected checksum", () => {
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof sandboxConversation>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const succeeded = { status: "succeeded", errorCode: null }, MISMATCH = "runner_remote_artifact_checksum_mismatch";
  type Server = Awaited<ReturnType<typeof t.startController>>;
  const sumOf = async (path: string) => createHash("sha256").update(await readFile(path)).digest("hex");

  /** The setting names a link, as on a server where an operator turns links to change a version. `first` is the folder it leads to. */
  async function installed({ sums = true } = {}) {
    t = await sandboxConversation(fixture);
    const folder = join(t.root, "runners"), link = join(folder, "current"), list = join(folder, "sums");
    const program = (version: string) => join(folder, version, "paperclip-runnerd");
    /** Another version: the same program with a few more bytes behind it. Its checksum is not in the list yet. */
    async function add(version: string, more = "") {
      await mkdir(join(folder, version), { recursive: true });
      await copyFile(defaultCapabilityRunnerdBinary(), program(version));
      if (more) await appendFile(program(version), more);
    }
    const turnTo = (version: string) => turnLink(link, version);
    const list_ = async (...versions: string[]) => writeFile(list, `${(await Promise.all(versions.map(version => sumOf(program(version))))).join("\n")}\n`);
    await add("first");
    await turnTo("first");
    await list_("first");
    // A server that starts anew finds its own data folder again.
    const settings = { PAPERCLIP_HOME: join(t.root, "server"), PAPERCLIP_RUNNER_STATE_DIR: join(t.root, "server", "sessions"),
      PAPERCLIP_RUNNER_REMOTE_BINARY_PATH: join(link, "paperclip-runnerd"), ...(sums ? { PAPERCLIP_RUNNER_REMOTE_BINARY_SUMS_FILE: list } : {}) };
    const starts = refusedStarts(t);
    return { ...starts, settings, list, program, add, turnTo, write: list_, configured: settings.PAPERCLIP_RUNNER_REMOTE_BINARY_PATH,
      start: () => t.startController(settings),
      /** The next message, to a conversation whose Runner has ended: it needs a new one. */
      async next(server: Server, words: string) {
        await starts.sleep(server);
        t.uploads.length = 0;
        return server.say(words);
      } };
  }
  /** What the full health answer says of the one configured program. */
  async function health(server: Server) {
    const address = await server.serve();
    const body = await (await fetch(`${address}/api/health`)).json() as { status: string; runnerBinaries: { binaries: { state: string; path: string }[]; sumsFile?: { problem: string | null } } };
    expect(body.runnerBinaries.binaries).toHaveLength(1);
    return { ...body.runnerBinaries.binaries[0]!, problem: body.runnerBinaries.sumsFile?.problem };
  }
  const logged = (server: Server, level: "ERROR" | "WARN" | "INFO", words: RegExp) => server.log().filter(line => line.includes(`${level}:`) && words.test(line));
  const run = async (id: string) => (await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;
  /** The server process that owns this run. */
  const controllerOf = async (id: string) => (await t.db.select({ boot: nativeRunFinalizations.controllerBootId }).from(nativeRunFinalizations)
    .where(eq(nativeRunFinalizations.runId, id)))[0]!.boot;
  const sentRunners = () => t.uploads.filter(path => path.endsWith("/paperclip-runnerd")).length;

  boxIt("runs the expected program, refuses a changed one without touching the sandbox, and answers the waiting message once it is right again", async () => {
    const { start, next, program, configured, refused, given, oneConversation } = await installed();
    const server = await start();
    expect(await server.wake()).toMatchObject(succeeded);
    expect(await health(server)).toMatchObject({ state: "ok", path: configured, problem: null });
    expect(logged(server, "ERROR", /Runner program/)).toEqual([]);
    expect(logged(server, "WARN", /Runner program/)).toEqual([]);

    const expected = (await sumOf(program("first"))).slice(0, 12);
    await changeOneByte(program("first"));
    const actual = (await sumOf(program("first"))).slice(0, 12);
    await next(server, "Check April.");
    await refused(MISMATCH);
    await server.nextTry();
    await refused(MISMATCH, 2);
    expect(await health(server)).toMatchObject({ state: "mismatch" });
    const errors = logged(server, "ERROR", /Runner program/);
    expect(errors).toHaveLength(1);
    for (const part of [program("first"), expected, actual]) expect(errors[0]).toContain(part);
    expect(logged(server, "ERROR", /checksum/)).toHaveLength(1);

    await changeOneByte(program("first"));
    expect(await server.nextTry()).toMatchObject(succeeded);
    expect(await given("Check April.")).toBe(1);
    await oneConversation(2);
    expect(await health(server)).toMatchObject({ state: "ok" });
    expect(logged(server, "INFO", /is the expected one again/)).toHaveLength(1);
  }, 300_000);

  boxIt("keeps the conversation and both messages when the program is put right only after the last try", async () => {
    const { start, next, program, runs, given, tryToTheEnd, oneConversation } = await installed();
    const server = await start();
    expect(await server.wake()).toMatchObject(succeeded);
    await changeOneByte(program("first"));
    await next(server, "Check April.");
    expect(await tryToTheEnd(server)).toMatchObject({ status: "failed", errorCode: MISMATCH, scheduledRetryAttempt: 30,
      error: "The Runner program on the server does not have the expected checksum, so the agent was not started. Paperclip stopped trying after 30 tries. "
        + "Put the file right, then press Retry or send a message: the agent goes on in the same conversation." });
    expect((await runs()).filter(run => run.errorCode === MISMATCH)).toHaveLength(31);
    for (let round = 0; round < 3; round++) await server.pass();
    expect(t.uploads.filter(path => /paperclip-runnerd|provider-pack/.test(path))).toEqual([]);
    await changeOneByte(program("first"));
    expect(await server.say("Check May.")).toMatchObject(succeeded);
    expect([await given("Check April."), await given("Check May.")]).toEqual([1, 1]);
    await oneConversation(2);
  }, 900_000);

  boxIt("follows a link that is turned to another listed program and back, without a restart", async () => {
    const { start, next, add, turnTo, write, oneConversation } = await installed();
    const server = await start();
    expect(await server.wake()).toMatchObject(succeeded);
    await add("second", "a later version");
    await write("first", "second");
    await turnTo("second");
    expect(await next(server, "Check April.")).toMatchObject(succeeded);
    expect([sentRunners(), (await health(server)).state]).toEqual([1, "ok"]);
    await turnTo("first");
    expect(await next(server, "Check May.")).toMatchObject(succeeded);
    expect([sentRunners(), (await health(server)).state]).toEqual([1, "ok"]);
    await oneConversation(3);
    expect(logged(server, "ERROR", /Runner program|SUMS_FILE/)).toEqual([]);
  }, 300_000);

  boxIt("waits for a program whose line was forgotten, and refuses no start because the list itself is broken or gone", async () => {
    const { start, next, add, turnTo, write, list, refused, given, oneConversation } = await installed();
    let server = await start();
    expect(await server.wake()).toMatchObject(succeeded);
    await add("second", "a later version");
    await turnTo("second");
    await next(server, "Check April.");
    await refused(MISMATCH);
    await write("first", "second");
    expect(await server.nextTry()).toMatchObject(succeeded);
    expect(await given("Check April.")).toBe(1);

    // The last good list goes on counting.
    await writeFile(list, "no checksum\n");
    expect(await next(server, "Check May.")).toMatchObject(succeeded);
    expect(await health(server)).toMatchObject({ state: "ok", problem: "line 1 is no SHA-256 checksum" });
    await rm(list);
    expect(await next(server, "Check June.")).toMatchObject(succeeded);
    expect(await next(server, "Check July.")).toMatchObject(succeeded);
    expect(await health(server)).toMatchObject({ state: "ok", problem: "ENOENT" });
    expect(logged(server, "ERROR", /SUMS_FILE can't be used/)).toHaveLength(2);

    // A server that never read a good one checks nothing, and says so.
    await next(server, "Check August.");
    await server.pause();
    await server.kill();
    server = await start();
    expect(await server.say("Check September.")).toMatchObject(succeeded);
    expect(await health(server)).toMatchObject({ state: "unchecked", problem: "ENOENT" });
    expect([logged(server, "ERROR", /SUMS_FILE can't be used/).length, logged(server, "WARN", /not compared with a checksum/).length]).toEqual([1, 1]);
    await write("second");
    expect(await next(server, "Check October.")).toMatchObject(succeeded);
    expect(await health(server)).toMatchObject({ state: "ok", problem: null });
    await oneConversation(8);
  }, 400_000);

  boxIt("lets a Runner at work finish its turn when the program turns wrong and the server restarts", async () => {
    const { start, program, refused, runs, oneConversation } = await installed();
    let server = await start();
    expect(await server.wake()).toMatchObject(succeeded);
    await t.sight.sayWords();
    const cut = server.say("Check April.").catch(() => undefined);
    await expect.poll(() => t.sight.said() > 4, { timeout: 90_000 }).toBe(true);
    const atWork = (await runs()).at(-1)!, [runner] = t.sight.runners(), killed = await controllerOf(atWork.id);
    await changeOneByte(program("first"));
    await server.kill();
    void cut;
    server = await start();
    t.uploads.length = 0;
    await server.work();
    // The lease of the server that was killed has to run out first.
    await expect.poll(() => controllerOf(atWork.id), { timeout: 180_000, interval: 1_000 }).not.toBe(killed);
    await t.sight.endWords();
    await expect.poll(async () => (await run(atWork.id)).status, { timeout: 60_000 }).not.toBe("running");
    expect(await run(atWork.id)).toMatchObject(succeeded);
    expect(t.sight.runners()).toEqual([runner]);
    expect(sentRunners()).toBe(0);
    // The same Runner still takes the next message. Only a new one is refused.
    expect(await server.say("Check May.")).toMatchObject(succeeded);
    expect([t.sight.runners(), sentRunners()]).toEqual([[runner], 0]);
    await server.pause();
    await server.say("Check June.");
    await refused(MISMATCH);
    await oneConversation(3);
  }, 400_000);

  boxIt.each(["the server restarts", "the agent gets another model"])("keeps the message when the start first has to close an idle Runner, because %s", async why => {
    const { start, program, refused, given, oneConversation } = await installed();
    let server = await start();
    expect(await server.wake()).toMatchObject(succeeded);
    await changeOneByte(program("first"));
    if (why.includes("restarts")) { await server.kill(); server = await start(); }
    else await t.db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "example/second", lifecycleMode: "warm", idleTimeoutMs: 600_000 } }).where(eq(agents.id, t.agentId));
    t.uploads.length = 0;
    // All that the server does by itself is at work, as on a real one. Saving the files of the failed run would take the next try away.
    await server.work();
    await server.say("Check April.");
    await new Promise(done => setTimeout(done, 15_000));
    await refused(MISMATCH);
    await server.nextTry();
    await refused(MISMATCH, 2);
    await changeOneByte(program("first"));
    expect(await server.nextTry()).toMatchObject(succeeded);
    expect(await given("Check April.")).toBe(1);
    await oneConversation(2);
  }, 400_000);

  boxIt("refuses a person's test of the agent's settings in the same way, and sends nothing for it", async () => {
    const { start, program, sleep } = await installed();
    const server = await start(), address = await server.serve();
    /** The button on the agent's page, and what the page shows of its answer. */
    const test = async () => {
      const response = await fetch(`${address}/api/companies/${t.companyId}/adapters/paperclip_runner/test-environment`, { method: "POST",
        headers: { "content-type": "application/json" }, body: JSON.stringify({ agentId: t.agentId, environmentId: t.environmentId,
          adapterConfig: { provider: "pi_rpc", model: "example/first", env: { PAPERCLIP_AI_PROVIDER_URL: "https://model.example", PAPERCLIP_AI_PROVIDER_KEY: "made-up" } } }) });
      return await response.json() as { status: string; checks: { code: string; message: string }[] };
    };
    expect(await server.wake()).toMatchObject(succeeded);
    await sleep(server);
    await changeOneByte(program("first"));
    t.uploads.length = 0;
    const refused = await test();
    expect(refused).toMatchObject({ status: "fail" });
    expect(refused.checks).toContainEqual(expect.objectContaining({ code: MISMATCH,
      message: "The Runner program on the server does not have the expected checksum, so nothing was tested. Put the file right, then test again." }));
    expect(t.uploads.filter(path => /paperclip-runnerd|provider-pack/.test(path))).toEqual([]);
    await changeOneByte(program("first"));
    const again = await test();
    expect(again.checks.map(({ code }) => code)).not.toContain(MISMATCH);
    expect(sentRunners()).toBe(1);
  }, 300_000);

  boxIt.each([["codex", { provider: "codex", model: "gpt-5" }], ["opencode", { provider: "opencode", model: "openai/gpt-5" }],
    ["acpx", { provider: "acpx", acpxAgent: "claude", model: "claude-sonnet-4-5" }]])("refuses the wrong program also for %s, in the first start of a conversation", async (_name, config) => {
    const { start, program, refused, runs } = await installed();
    await t.db.update(agents).set({ adapterConfig: { ...config, env: { OPENAI_API_KEY: "made-up", ANTHROPIC_API_KEY: "made-up" } } }).where(eq(agents.id, t.agentId));
    await changeOneByte(program("first"));
    const server = await start();
    await server.wake();
    await refused(MISMATCH);
    expect(await runs()).toHaveLength(2);
    expect(t.uploads).toEqual([]);
  }, 200_000);

  boxIt("changes nothing but a warning while no list is set", async () => {
    const { start, next, program, oneConversation } = await installed({ sums: false });
    const server = await start();
    expect(await server.wake()).toMatchObject(succeeded);
    await changeOneByte(program("first"));
    expect(await next(server, "Check April.")).toMatchObject(succeeded);
    expect(sentRunners()).toBe(1);
    expect(await health(server)).toMatchObject({ state: "unchecked" });
    expect(logged(server, "WARN", /not compared with a checksum/)).toHaveLength(1);
    expect(logged(server, "ERROR", /Runner program/)).toEqual([]);
    await oneConversation(2);
  }, 300_000);

  boxIt.each(["the link leads nowhere", "the program behind the link is gone"])("waits while %s", async how => {
    const { start, next, program, turnTo, refused, given, oneConversation } = await installed();
    const server = await start(), gone = how.includes("gone");
    expect(await server.wake()).toMatchObject(succeeded);
    if (gone) await rename(program("first"), `${program("first")}.away`); else await turnTo("nowhere");
    await next(server, "Check April.");
    await refused(MISMATCH);
    await server.nextTry();
    await refused(MISMATCH, 2);
    expect(await health(server)).toMatchObject({ state: "mismatch" });
    expect(logged(server, "ERROR", /Runner program/)).toHaveLength(1);
    if (gone) await rename(`${program("first")}.away`, program("first")); else await turnTo("first");
    expect(await server.nextTry()).toMatchObject(succeeded);
    expect(await given("Check April.")).toBe(1);
    await oneConversation(2);
    expect(await health(server)).toMatchObject({ state: "ok" });
  }, 300_000);
});
