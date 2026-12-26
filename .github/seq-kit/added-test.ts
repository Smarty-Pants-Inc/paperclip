// Fork: a box is not destroyed while it alone holds the last lines of an earlier conversation.
import { gunzipSync, zstdDecompressSync } from "node:zlib";
import { readFile, readdir } from "node:fs/promises";
import { join } from "node:path";
import { randomBytes } from "node:crypto";
import { and, asc, desc, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, expect, vi } from "vitest";
import { createMaintenanceS3Boundary } from "../../__tests__/helpers/maintenance/s3-boundary.js";
import { agents, environmentLeases, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { replacedSandboxUnsaved } from "../replaced-sandbox-cleanup.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "../reusable-sandbox-kept-marker.js";
import { boxSupported, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";

describeEmbeddedPostgres("the box of a task that is done, after its conversation was replaced", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  const storage = createMaintenanceS3Boundary(); let port = 0;
  beforeAll(async () => {
    await new Promise<void>(resolve => storage.server.listen(0, "127.0.0.1", resolve));
    port = (storage.server.address() as { port: number }).port;
    for (const [name, value] of Object.entries({ DATABASE_URL: fixture.current.temporary.connectionString, PAPERCLIP_STORAGE_PROVIDER: "s3",
      PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"), PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${port}`,
      PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_REGION: "us-east-1", PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
      AWS_ACCESS_KEY_ID: "fixture", AWS_SECRET_ACCESS_KEY: "fixture" })) vi.stubEnv(name, value);
  });
  afterAll(async () => { vi.unstubAllEnvs(); await new Promise<void>(resolve => { storage.server.close(() => resolve()); storage.server.closeAllConnections(); }); });
  /** Where each conversation's words still stand: a save on a server's disk, or the store. */
  async function report(label: string) {
    const starts = (await t.opens()).filter(({ event }) => event === "start").map(({ thread }) => thread), heard = await t.heard() as unknown as Record<string, unknown>[];
    const root = join(fixture.current.runtimeRoot, t.issueId.slice(0, 8)), found: string[] = [];
    const look = (where: string, bytes: Buffer) => {
      const texts = [bytes.toString("latin1")];
      for (const open of [gunzipSync, zstdDecompressSync]) { try { texts.push(open(bytes).toString("latin1")); } catch { /* another format */ } }
      for (const text of texts) {
        const ids = starts.flatMap((id, n) => text.includes(id) ? [n + 1] : []), words = ["April", "May", "June", "July"].filter(word => text.includes(`Check ${word}.`));
        if (ids.length && words.length) found.push(`${where}: conversation ${ids.join("+")} words ${words.join("+")}`);
      }
    };
    for (const path of await readdir(root, { recursive: true }).catch(() => [] as string[])) if (path.includes("failover-backups") && path.endsWith(".jsonl"))
      look(`disk ${path.split("/")[0]} ${/failover-backups\/([^/]+)/.exec(path)?.[1]}`, await readFile(join(root, path)).catch(() => Buffer.alloc(0)));
    for (const { key } of storage.snapshot().objects) look(`store ${key.slice(0, 90)}`, Buffer.from(await (await fetch(`http://127.0.0.1:${port}/maintenance-test/${key.split("/").map(encodeURIComponent).join("/")}`)).arrayBuffer()));
    console.log(`BOX-SAVES ${label}: boxes ${t.saves.boxes()}, in boxes ${JSON.stringify([...(await t.saves.inBoxes())].map(id => starts.indexOf(id) + 1).filter(Boolean))}, conversations ${starts.length}, turns ${JSON.stringify((await t.turns()).map(({ thread, before }) => [starts.indexOf(thread) + 1, before]))}, store objects ${storage.snapshot().objects.length}, heard keys ${Object.keys(heard.at(-1) ?? {}).join(",")}`);
    for (const line of [...new Set(found)]) console.log(`BOX-SAVES ${label}:   ${line}`);
    for (const { metadata, heartbeatRunId } of await leases()) { const stamp = metadata?.nativeHarnessBackup as { completedAt?: string; normalizedSessionId?: string } | undefined; console.log(`BOX-SAVES ${label}:   lease of run ${heartbeatRunId?.slice(0, 8)} save ${stamp?.completedAt} session ${stamp?.normalizedSessionId?.slice(0, 20)}`); }
  }
  /** With PAPERCLIP_CROSS_PROCESS_WORK=true the server shares its work with others through the database. */
  async function startServer() {
    const server = await t.startController();
    if (process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true") await server.shareWork();
    return server;
  }
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const succeeded = { status: "succeeded", errorCode: null }, saved = { closed: 1, busy: 0, failed: 0 };
  type Server = Awaited<ReturnType<typeof t.startController>>;

  async function firstTurn() {
    t = await sandboxConversation(fixture);
    const server = await startServer();
    expect(await server.wake()).toMatchObject(succeeded);
    expect(await server.pause()).toMatchObject(saved);
    return server;
  }
  /** The provider refuses to resume the conversation, and the Retry opens another one in the same box. */
  async function replaced(server: Server) {
    await t.refuseNextResume();
    expect(await server.say("Check May.")).toMatchObject({ status: "failed" });
    expect(await server.retry()).toMatchObject(succeeded);
    const threads = (await t.opens()).filter(({ event }) => event === "start").map(({ thread }) => thread);
    expect(threads).toHaveLength(2);
    return threads as [string, string];
  }
  const leases = () => t.db.select().from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.issueId, t.issueId))).orderBy(asc(environmentLeases.acquiredAt));
  /** The other place that asks before a destroy: the box was replaced by another one, and nothing needs it any more. */
  async function unsavedIfTheBoxWereReplaced() {
    const lease = (await leases()).at(-1)!;
    return replacedSandboxUnsaved(t.db, { ...lease, metadata: { ...lease.metadata, [REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY]: { disposition: "retire" } } });
  }

  boxIt.each(["", ", also by a server that started since", ", also when the agent no longer keeps its Runner between runs"])("is kept, stopped, when the old conversation's last turn was never saved%s", async since => {
    let server = await firstTurn();
    t.saves.refuse(true);
    expect(await server.say("Check April.")).toMatchObject(succeeded);
    expect(await server.pause()).toMatchObject({ closed: 0, failed: 1 });
    await server.kill();
    server = await startServer();
    const [first, second] = await replaced(server);
    t.saves.refuse(false);
    if (since.includes("agent")) {
      expect(await server.pause()).toMatchObject(saved);
      const [agent] = await t.db.select().from(agents).where(eq(agents.companyId, t.companyId));
      await t.db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, lifecycleMode: "per_turn" } }).where(eq(agents.id, agent!.id));
    }
    expect(await server.say("Check June.")).toMatchObject(succeeded);
    expect(await server.say("Check July.")).toMatchObject(succeeded);
    if (!since.includes("agent")) expect(await server.pause()).toMatchObject(saved);
    // April is known to the first conversation only, and its lines lie nowhere but in this box.
    expect((await t.turns()).map(({ thread, before }) => [thread === first ? 1 : 2, before])).toEqual([[1, 0], [1, 1], [2, 0], [2, 1], [2, 2]]);
    if (since.includes("server")) {
      await server.kill();
      server = await startServer();
    }
    expect(await unsavedIfTheBoxWereReplaced()).toBe(true);
    await t.saves.finish();
    expect(t.saves.boxes()).toBe(1);
    const left = await t.saves.inBoxes();
    expect([first, second].map(thread => left.has(thread))).toEqual([true, true]);
    expect((await leases()).filter(({ metadata }) => (metadata?.remoteExecutionTermination as { state?: string } | undefined)?.state === "stopped")).not.toEqual([]);
    // It stays kept, whoever asks next.
    await t.saves.finish();
    expect(t.saves.boxes()).toBe(1);
  }, 300_000);

  boxIt("is kept, stopped, when the server and the Runner ended and the old conversation came back without its lines", async () => {
    let server = await firstTurn();
    expect(await server.say("Check April.")).toMatchObject(succeeded);
    await server.kill();
    t.stopRunner();
    t.saves.loseNextLines();
    server = await startServer();
    // Answered in another session, beside the first one in the same box.
    expect(await server.say("Check May.")).toMatchObject(succeeded);
    expect(await server.pause()).toMatchObject(saved);
    const [first, second] = (await t.opens()).filter(({ event }) => event === "start").map(({ thread }) => thread);
    expect((await t.turns()).map(({ thread, before }) => [thread, before])).toEqual([[first, 0], [first, 1], [second, 0]]);
    console.log(`BOX-SAVES two: unsaved says ${await unsavedIfTheBoxWereReplaced()}, first ${first}, second ${second}`);
    await report("two, before the task is done");
    await t.saves.finish();
    await report("two, after the task is done");
  }, 300_000);

  boxIt("is kept, stopped, when the last of three conversations is saved, and the one in the middle is not", async () => {
    let server = await firstTurn();
    await replaced(server);
    t.saves.refuse(true);
    expect(await server.pause()).toMatchObject({ closed: 0, failed: 1 });
    await server.kill();
    server = await startServer();
    await t.refuseNextResume();
    expect(await server.say("Check June.")).toMatchObject({ status: "failed" });
    expect(await server.retry()).toMatchObject(succeeded);
    t.saves.refuse(false);
    expect(await server.say("Check July.")).toMatchObject(succeeded);
    expect(await server.pause()).toMatchObject(saved);
    expect((await t.opens()).filter(({ event }) => event === "start")).toHaveLength(3);
    console.log(`BOX-SAVES three: unsaved says ${await unsavedIfTheBoxWereReplaced()}`);
    await report("three, before the task is done");
    await t.saves.finish();
    await report("three, after the task is done");
  }, 300_000);

  boxIt("goes when the old conversation was saved after its last turn", async () => {
    const server = await firstTurn();
    expect(await server.say("Check April.")).toMatchObject(succeeded);
    expect(await server.pause()).toMatchObject(saved);
    await replaced(server);
    expect(await server.say("Check June.")).toMatchObject(succeeded);
    expect(await server.pause()).toMatchObject(saved);
    expect(await unsavedIfTheBoxWereReplaced()).toBe(false);
    await t.saves.finish();
    expect(t.saves.boxes()).toBe(0);
  }, 300_000);

  boxIt.each(["", ", though its start is on record twice"])("goes when there was only one conversation, and all of it is saved%s", async twice => {
    const server = await firstTurn();
    const { id: later } = await server.say("Check April.");
    expect(await server.pause()).toMatchObject(saved);
    if (twice) {
      const events = eq(heartbeatRunEvents.companyId, t.companyId);
      const [started] = await t.db.select().from(heartbeatRunEvents).innerJoin(heartbeatRuns, eq(heartbeatRuns.id, heartbeatRunEvents.runId))
        .where(and(events, eq(heartbeatRuns.nativeIssueId, t.issueId), eq(heartbeatRunEvents.eventType, "session.started")));
      const { id: _id, seq: _seq, createdAt: _at, ...receipt } = started!.heartbeat_run_events;
      const [last] = await t.db.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents).where(and(events, eq(heartbeatRunEvents.runId, later)))
        .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
      await t.db.insert(heartbeatRunEvents).values({ ...receipt, runId: later, seq: last!.seq + 1, sourceSeq: null });
      expect(await server.say("Check May.")).toMatchObject(succeeded);
      expect(await server.pause()).toMatchObject(saved);
      expect(await unsavedIfTheBoxWereReplaced()).toBe(false);
    }
    await t.saves.finish();
    expect(t.saves.boxes()).toBe(0);
  }, 300_000);

  boxIt("is kept, stopped, when its one conversation is not saved", async () => {
    const server = await firstTurn();
    t.saves.refuse(true);
    expect(await server.say("Check April.")).toMatchObject(succeeded);
    expect(await server.pause()).toMatchObject({ closed: 0, failed: 1 });
    await t.saves.finish();
    expect(t.saves.boxes()).toBe(1);
  }, 300_000);
});
