// Fork-only: run logs as numbered pieces, one object for each write.
//
// The processes are real ones: controllers that own a run and write its log (fixtures/run-log-end-controller.fork.ts), and the real API
// routes in another process that serves it. They share PostgreSQL, with every migration, and an object store on the loopback interface that
// lists in pages of three, checks the sums it is sent, and refuses to delete anything of a log in this form. Controllers opt in. The API process does not.
import { fork, type ChildProcess } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { connect, createServer, type Socket } from "node:net";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it, onTestFinished } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, environmentLeases, executionWorkspaces, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRunEvents, heartbeatRuns, instanceUserRoles, issues, nativeRunFinalizations,
  startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import type { EndControllerCommand } from "../__tests__/fixtures/run-log-end-controller.fork.js";
import { startLoopbackObjectStore, type StoreRequest } from "../__tests__/helpers/loopback-object-store.fork.js";
import type { PrpEvent } from "../vendor/paperclip-runner/index.js";

const FILES = "run-log-pieces-files", PIECES = FILES;
const root = await mkdtemp(path.join(tmpdir(), "run-log-pieces-"));
const objects = await startLoopbackObjectStore(FILES, { pageSize: 3, refusesDelete: key => key.includes("/pieces-v2/") || key.includes("/logs-v2/") });
const storeEnvironment = (endpoint: string) => ({
  AWS_ACCESS_KEY_ID: "fixture-access-key", AWS_SECRET_ACCESS_KEY: "fixture-secret-key", AWS_EC2_METADATA_DISABLED: "true",
  BETTER_AUTH_SECRET: randomUUID(), PAPERCLIP_HOME: root, PAPERCLIP_CONFIG: path.join(root, "config.json"), PAPERCLIP_DISABLE_CWD_ENV_FILE: "true",
  PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: FILES, PAPERCLIP_STORAGE_S3_REGION: "us-east-1",
  PAPERCLIP_STORAGE_S3_ENDPOINT: endpoint, PAPERCLIP_STORAGE_S3_PREFIX: "fixture", PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
});
const environment = storeEnvironment(objects.endpoint);
const inPieces = { PAPERCLIP_RUN_LOG_PIECES: "true" };
const markKey = "fixture/run-logs/logs-v2/store.json";
const mark = { form: "paperclip.run-log-store.v1", name: "main", address: objects.endpoint, bucket: FILES, digits: "0123456789abcdef" };
const companyId = randomUUID(), agentId = randomUUID(), person = randomUUID();
let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
type Reader = Awaited<ReturnType<typeof startReader>>;
let reader: Reader;

/** One of the server's processes, from its TypeScript source. */
function startProcess(file: string, env: Record<string, string>) {
  const inherited = { ...process.env };
  delete inherited.PAPERCLIP_RUN_LOG_PIECES;
  delete inherited.PAPERCLIP_RUN_LOG_STORES;
  return fork(fileURLToPath(new URL(file, import.meta.url)), { execArgv: ["--import", import.meta.resolve("tsx")],
    stdio: ["ignore", "ignore", "inherit", "ipc"], env: { ...inherited, ...environment, LOG_LEVEL: "fatal", ...env } });
}
async function answer(child: ChildProcess): Promise<unknown> {
  const ended = new AbortController();
  try {
    return await Promise.race([
      once(child, "message", { signal: ended.signal }).then(([message]) => message as unknown),
      once(child, "exit", { signal: ended.signal }).then(([code]) => { throw new Error(`the process ended early (${String(code)})`); }),
    ]);
  } finally { ended.abort(); }
}
async function addReader(userId: string) {
  await db.insert(authUsers).values({ id: userId, name: "Reader", email: `${userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  await db.insert(instanceUserRoles).values({ userId, role: "instance_admin" });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
  return userId;
}
async function startReader(userId: string, env: Record<string, string> = {}) {
  await addReader(userId);
  const api = startProcess("../__tests__/fixtures/run-log-reader-api.fork.ts", { ...env, RUN_LOG_API_DATABASE_URL: database.connectionString });
  const { apiUrl } = await answer(api) as { apiUrl: string };
  api.send({ signIn: userId });
  const { cookie } = await answer(api) as { cookie: string };
  return { apiUrl, cookie, async close() { const exited = once(api, "exit"); api.send("close"); await exited; } };
}

beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("run-log-pieces-");
  db = createDb(database.connectionString);
  await db.insert(companies).values({ id: companyId, name: "Logs", issuePrefix: "LOG" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
  await putFixture(FILES, markKey, Buffer.from(JSON.stringify(mark)));
  reader = await startReader(person);
}, 2 * EMBEDDED_POSTGRES_TEST_TIMEOUT_MS); // One startup budget each for PostgreSQL and the API process.
afterAll(async () => {
  await reader?.close();
  await db?.$client.end({ timeout: 0 });
  await database?.cleanup();
  await objects.close();
  await rm(root, { recursive: true, force: true });
});

async function startRun(runtimeMode: "native" | "legacy" = "native") {
  const runId = randomUUID(), issueId = randomUUID(), sessionId = randomUUID(), native = runtimeMode === "native";
  await db.insert(issues).values({ id: issueId, companyId, title: "Work", responsibleUserId: person, assigneeAgentId: agentId, status: "in_progress" });
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, scopeKind: "issue", status: "running", runtimeMode, nativeIssueId: native ? issueId : null,
    nativeSessionId: native ? sessionId : null, startedAt: new Date(), contextSnapshot: { issueId } });
  const binding = { companyId, runId, issueId, agentId, sessionId, sourceInstanceId: randomUUID(),
    controlPlaneSourceInstanceId: randomUUID(), completionContractId: randomUUID(), completionContractSha256: "fixture" };
  let sent = 0;
  /** `opening` runs while the process starts, for a test that stops it before it has its log. */
  async function controller({ databaseUrl = database.connectionString, takeover = false, exportsEvents = true, env = inPieces as Record<string, string>, asksInsideWrite = true, endsFailedStart = false, lease = "own" as "own" | "none", opening = undefined as undefined | (() => Promise<void>) } = {}) {
    const child = startProcess("../__tests__/fixtures/run-log-end-controller.fork.ts", { ...env,
      RUN_LOG_CONTROLLER: JSON.stringify({ databaseUrl, runId, binding, takeover, exportsEvents, asksInsideWrite, endsFailedStart, lease }) });
    const exited = once(child, "exit");
    const kill = async () => { child.kill("SIGKILL"); await exited; };
    onTestFinished(kill);
    if (opening) {
      await opening();
      await kill();
      return null;
    }
    const startup = await answer(child) as { startupError?: string };
    if (startup.startupError) throw new Error(startup.startupError);
    let commands = 0;
    const waiting = new Map<number, (reply: { error?: string }) => void>();
    child.on("message", (reply: { id: number; error?: string }) => { waiting.get(reply.id)?.(reply); waiting.delete(reply.id); });
    const tell = async (command: EndControllerCommand) => {
      const id = ++commands;
      const reply = await new Promise<{ error?: string; result?: unknown }>(resolve => { waiting.set(id, resolve); child.send({ id, command }); });
      if (reply.error) throw new Error(reply.error);
      return reply.result;
    };
    const emit = async (words: string) => {
      sent++;
      await tell({ do: "event", event: { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceInstanceId: binding.sourceInstanceId,
        sourceEventId: `${binding.sourceInstanceId}:${sent}`, sourceSeq: sent, sourceKind: "runner", runId, normalizedSessionId: binding.sessionId,
        turnId: "turn-1", itemId: "item-1", priority: 2, emittedAt: new Date().toISOString(), eventType: "item.delta",
        payload: { kind: "agentMessage", text: `${words} 再開 ${"x".repeat(300)}` } } as PrpEvent });
    };
    return {
      emit, kill, tell,
      /** Returns once the store holds this event's own piece. */
      async emitPiece(words: string) {
        const before = pieces(runId).length;
        await emit(words);
        await objects.published(runId, () => pieces(runId).length > before);
      },
      /** Ends the run. With `stays`, the process lives on, as a server does. */
      async end(outcome: "finish" | "fail" = "finish", stays = false) {
        await tell({ do: outcome });
        if (stays) return;
        child.disconnect();
        await exited;
      },
    };
  }
  const start = async (options?: Omit<NonNullable<Parameters<typeof controller>[0]>, "opening">) => (await controller(options))!;
  return { runId, issueId, sessionId, controller, start, get sent() { return sent; } };
}

type Head = { number: number; kind: string; writer: string; generation: number; start: number; end: number; firstLine: number; lines: number;
  sha256: string; previous: string | null; owner?: unknown; companyId: string; runId: string };
const sha256 = (value: Buffer | string) => createHash("sha256").update(value).digest("hex");
/** The log as the store alone holds it, found by company and run, without the database and without the agent. */
function pieces(runId: string, bucket = PIECES) {
  const prefix = `fixture/run-logs/pieces-v2/${companyId}/${runId}/n-`;
  return objects.keys(bucket).filter(key => key.startsWith(prefix)).map(key => {
    const bytes = objects.bytes(key, bucket)!, split = bytes.indexOf(10);
    return { key, digest: sha256(bytes), head: JSON.parse(bytes.subarray(0, split).toString("utf8")) as Head, lines: bytes.subarray(split + 1) };
  });
}
/** Numbered from 1 without a gap, each naming the one before it, and each sum right. */
function expectWholeChain(runId: string, bucket = PIECES) {
  const chain = pieces(runId, bucket);
  chain.forEach(({ key, head, lines }, index) => {
    const before = chain[index - 1];
    expect(key.endsWith(`/n-${String(index + 1).padStart(10, "0")}`)).toBe(true);
    expect(head).toMatchObject({ companyId, runId, number: index + 1, start: before?.head.end ?? 0, end: (before?.head.end ?? 0) + lines.length,
      previous: before?.digest ?? null, sha256: sha256(lines), firstLine: before ? before.head.firstLine + before.head.lines : 1,
      lines: lines.toString("utf8").split("\n").length - 1 });
    expect(lines.length === 0 || lines.at(-1) === 10).toBe(true);
  });
  return chain;
}

const rowOf = async (runId: string) => (await db.select({ status: heartbeatRuns.status, logStore: heartbeatRuns.logStore, logBytes: heartbeatRuns.logBytes,
  logSha256: heartbeatRuns.logSha256 }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
/** The log as a person reads it, through the server's own route, in pages of this size. */
async function read(runId: string, { apiUrl, cookie }: Pick<Reader, "apiUrl" | "cookie"> = reader, limitBytes = 1_000_000) {
  let content = "", offset: number | undefined = 0;
  while (offset !== undefined) {
    const response: Response = await fetch(`${apiUrl}/api/heartbeat-runs/${runId}/log?offset=${offset}&limitBytes=${limitBytes}`, { headers: { cookie, origin: apiUrl } });
    if (!response.ok) throw new Error(`the log could not be read: ${response.status} ${await response.text()}`);
    const page = await response.json() as { content: string; nextOffset?: number };
    content += page.content;
    offset = page.nextOffset;
  }
  const chunks = !content ? [] : content.trim().split("\n").map(line => (JSON.parse(line) as { chunk: string }).chunk);
  return { content, events: chunks.filter(chunk => chunk.includes('"paperclip.prp.event"')).map(chunk => (JSON.parse(chunk) as { event: PrpEvent }).event.sourceSeq) };
}
const all = (count: number) => Array.from({ length: count }, (_, index) => index + 1);
/** Every committed event once and in order, the same through the API as in the store, and the size and sum in the run's row. */
async function expectWholeLog(run: { runId: string; sent: number }, status = "succeeded") {
  const log = await read(run.runId), chain = expectWholeChain(run.runId);
  expect(log.events).toEqual(all(run.sent));
  expect(Buffer.concat(chain.map(({ lines }) => lines)).toString("utf8")).toBe(log.content);
  expect(await rowOf(run.runId)).toEqual({ status, logStore: "s3_logs_v2:main", logBytes: Buffer.byteLength(log.content), logSha256: sha256(log.content) });
  return chain;
}
const isPiece = (runId: string, kind?: "line") => ({ method, key }: StoreRequest) =>
  method === "PUT" && key.includes(`/pieces-v2/${companyId}/${runId}/`) && (!kind || !key.endsWith("n-0000000001"));

/** Until the test ends, PostgreSQL refuses every write that names a log in this run's row. */
async function refuseLogName(runId: string) {
  await db.execute(sql.raw(`create function refuse_log_name() returns trigger language plpgsql as $$ begin raise exception 'refused by the test'; end $$`));
  await db.execute(sql.raw(`create trigger refuse_log_name before update on heartbeat_runs for each row
    when (new.id = '${runId}' and new.log_store is distinct from old.log_store) execute function refuse_log_name()`));
  onTestFinished(async () => { await db.execute(sql.raw("drop function refuse_log_name cascade")); });
}

it("does not restart after an empty list when the row now names the log", async () => {
  const run = await startRun();

  const list = objects.hold(req => !!req.listPrefix?.includes(run.runId));
  const start = run.start({ env: { PAPERCLIP_RUN_LOG_PIECES: "true" } });
  try {
    expect(await Promise.race([list.reached.then(() => "list"), start.then(() => "started")])).toBe("list");
    await db.update(heartbeatRuns).set({ logStore: "s3_logs_v2:main", logRef: `${companyId}/${agentId}/${run.runId}` }).where(eq(heartbeatRuns.id, run.runId));
  } finally { list.release(); }
  await expect(start).rejects.toThrow("run_log_piece_missing");
  expect(objects.writes(run.runId)).toBe(0);
}, 60_000);

it("writes a new log in today's form while the setting is off, and keeps an open log in it when the setting is on", async () => {
  const run = await startRun(), before = objects.all().length;
  const first = await run.start({ env: {} });
  for (const n of all(3)) await first.emit(`before ${n}`);
  await objects.published(run.runId, ({ end }) => end > 0);
  await first.kill();
  const second = await run.start({ takeover: true });
  await second.emit("after");
  await second.end();
  const log = await read(run.runId);
  expect(log.events).toEqual(all(4));
  expect(await rowOf(run.runId)).toEqual({ status: "succeeded", logStore: "s3_segments", logBytes: Buffer.byteLength(log.content), logSha256: sha256(log.content) });
  expect(objects.all().slice(before).filter(r => r.key.includes("-v2") || r.listPrefix?.includes("-v2"))).toEqual([]);
  expect(pieces(run.runId)).toEqual([]);
}, 120_000);

it("makes one object for each write, which company and run number alone find", async () => {
  const run = await startRun(), controller = await run.start();
  for (const n of all(12)) await controller.emitPiece(`event ${n}`);
  await controller.end();
  const chain = await expectWholeLog(run);
  expect(chain.map(({ head }) => head.kind)).toEqual(["claim", ...all(12).map(() => "lines"), "close"]);
  expect(chain[0]!.head.owner).toEqual({ agentId, issueId: run.issueId, sessionId: run.sessionId });
  // Each write made an object of its own, with its sum for the store to check. None was written twice, and nothing was deleted.
  const requests = objects.all().filter(({ key }) => key.includes(run.runId));
  const writes = requests.filter(({ method }) => method === "PUT");
  expect(writes).toHaveLength(chain.length);
  expect(new Set(writes.map(({ key }) => key)).size).toBe(writes.length);
  expect(writes.every(({ checked }) => checked)).toBe(true);
  expect(objects.all().filter(({ method, key }) => method === "DELETE" && key.includes("-v2"))).toEqual([]);
  expect(writes.filter(({ key }) => key.includes(agentId))).toEqual([]);
  // A process that has never seen this log reads it in small pages, from the first byte to the last.
  const fresh = await startReader(randomUUID());
  try { expect((await read(run.runId, fresh, 700)).content).toBe((await read(run.runId)).content); }
  finally { await fresh.close(); }
}, 120_000 + EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

it("goes on in the new form after a kill, on a server whose setting is off", async () => {
  const run = await startRun(), first = await run.start();
  for (const n of all(3)) await first.emitPiece(`before ${n}`);
  await first.emit("maybe not in the store yet");
  await first.kill();
  const second = await run.start({ takeover: true, env: {} });
  await second.emit("after");
  await second.end("fail");
  const chain = await expectWholeLog(run, "failed");
  expect(chain.filter(({ head }) => head.kind === "claim").map(({ head }) => head.generation)).toEqual([1, 2]);
}, 120_000);

it.each(["after", "before"])("keeps a second writer out whose write arrives %s the other server's claim", async order => {
  const run = await startRun(), first = await run.start();
  await first.emitPiece("before");
  const write = objects.hold(isPiece(run.runId));
  await first.emit("on its way");
  await write.reached;
  let second: Awaited<ReturnType<typeof run.start>>;
  if (order === "after") {
    second = await run.start({ takeover: true });
    write.release();
  } else {
    const claim = objects.hold(isPiece(run.runId));
    const taking = run.start({ takeover: true });
    await claim.reached;
    const landed = objects.published(run.runId, () => pieces(run.runId).length === 3);
    write.release();
    await landed;
    claim.release();
    second = await taking;
  }
  await second.emit("after the takeover");
  // The first server still lives, and is told of one more event. Its log takes nothing any more.
  await first.emit("from the server that lost the run").catch(() => undefined);
  await second.end();
  const chain = await expectWholeLog(run);
  const claims = chain.filter(({ head }) => head.kind === "claim").map(({ head }) => head);
  expect(new Set(claims.map(c => c.writer)).size).toBe(2);
  expect(claims.map(({ generation }) => generation)).toEqual([1, 2]);
  expect(chain.filter(({ head }) => head.writer === claims[0]!.writer && head.number > claims[1]!.number)).toEqual([]);
}, 120_000);

it.each(["the claim", "a line", "the close"])("uses no number twice when the answer to %s is lost", async lost => {
  const run = await startRun();
  const early = lost === "the claim" ? objects.loseAnswer(isPiece(run.runId)) : undefined;
  const controller = await run.start();
  await early;
  const line = lost === "a line" ? objects.loseAnswer(isPiece(run.runId)) : undefined;
  await controller.emitPiece("the first");
  await line;
  await controller.emitPiece("the second");
  const close = lost === "the close" ? objects.loseAnswer(isPiece(run.runId)) : undefined;
  await controller.end();
  await close;
  expect((await expectWholeLog(run)).map(({ head }) => head.kind)).toEqual(["claim", "lines", "lines", "close"]);
}, 120_000);

it.each(["losing the first writer and receipt of its claim", "sending the claim and its arrival"])("opens a log that a killed server left between %s", async between => {
  const run = await startRun();
  const claim = objects.hold(isPiece(run.runId));
  await run.controller({ opening: () => claim.reached });
  const landed = between === "sending the claim and its arrival" ? objects.published(run.runId, () => true) : undefined;
  if (landed) { claim.release(); await landed; }
  const second = await run.start();
  // The killed server's claim arrives only now, at a number that is taken.
  if (!landed) claim.release();
  await second.emit("the only event");
  await second.end();
  expect((await expectWholeLog(run)).filter(({ head }) => head.kind === "claim")).toHaveLength(landed ? 2 : 1);
}, 120_000);

it("goes on after a server was killed while it closed the log", async () => {
  const run = await startRun(), first = await run.start();
  await first.emitPiece("before");
  const close = objects.hold(isPiece(run.runId)), ending = first.end().catch(() => undefined);
  await close.reached;
  await first.kill();
  const closed = objects.published(run.runId, publication => publication.closed);
  close.release();
  await closed;
  await Promise.race([ending, Promise.resolve()]);
  // The row was never told. The next read finds a closed log and gives its size back to the row.
  await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.runId));
  expect((await read(run.runId)).events).toEqual([1]);
  expect((await rowOf(run.runId)).logBytes).toBe(pieces(run.runId).at(-1)!.head.end);
  expectWholeChain(run.runId);
}, 120_000);

it("catches up when a read fails while the log it took over is compared, and when a write is refused later", async () => {
  const run = await startRun(), first = await run.start();
  for (const n of all(4)) await first.emitPiece(`before ${n}`);
  await first.kill();
  const read3 = objects.refuse(({ method, key }) => method === "GET" && key.includes(run.runId) && key.endsWith("n-0000000003"));
  const second = await run.start({ takeover: true });
  await read3;
  // The run goes on, and a later event tries again.
  const before = objects.publications(run.runId).at(-1)!.end;
  while (objects.publications(run.runId).at(-1)!.end === before) await second.emit("after the failed read");
  const refused = objects.refuse(isPiece(run.runId));
  await second.emit("refused");
  await refused;
  const writes = objects.writes(run.runId);
  await second.emit("after");
  await second.end();
  expect(objects.writes(run.runId)).toBe(writes);
  expect((await rowOf(run.runId)).logBytes).toBeNull();
  const log = await read(run.runId), chain = expectWholeChain(run.runId);
  expect(log.events).toEqual(all(run.sent));
  expect(Buffer.concat(chain.map(({ lines }) => lines)).toString("utf8")).toBe(log.content);
}, 120_000);

it("adds an event that came after the close behind it, and then writes nothing more", async () => {
  const run = await startRun(), controller = await run.start();
  await controller.emit("before the close");
  await controller.end("finish", true);
  const closed = pieces(run.runId), { content } = await read(run.runId);
  await controller.emit("after the close");
  const log = await read(run.runId);
  expect(log.events).toEqual([1, 2]);
  expect(log.content.startsWith(content)).toBe(true);
  const chain = expectWholeChain(run.runId);
  expect(chain.slice(0, closed.length)).toEqual(closed);
  expect(chain.slice(closed.length).map(({ head }) => head.kind)).toEqual(["claim", "lines", "close"]);
  expect((await read(run.runId)).content).toBe(log.content);
  expect(pieces(run.runId)).toHaveLength(chain.length);
}, 120_000);

it.each(["in the middle", "at the end"])("reports a log whose pieces are missing %s, and never shows a shorter one", async where => {
  const run = await startRun(), controller = await run.start();
  for (const n of all(6)) await controller.emitPiece(`event ${n}`);
  await controller.end();
  const chain = await expectWholeLog(run), row = await rowOf(run.runId);
  for (const { key } of where === "in the middle" ? [chain[3]!] : chain.slice(-3)) objects.lose(key, PIECES);
  const fresh = await startReader(randomUUID());
  try { await expect(read(run.runId, fresh)).rejects.toThrow("the log could not be read"); }
  finally { await fresh.close(); }
  expect(await rowOf(run.runId)).toEqual(row);
}, 120_000 + EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

it.each([FILES])("opens no log in a store that replaces a taken name in %s", async bucket => {
  const replacing = await startLoopbackObjectStore(FILES, { replacesTakenNames: bucket });
  await fetch(`${replacing.endpoint}/${bucket}/${markKey}`, { method: "PUT", body: JSON.stringify({ ...mark, address: replacing.endpoint }) });
  onTestFinished(() => replacing.close());
  const run = await startRun();
  await expect(run.start({ env: { ...inPieces, PAPERCLIP_STORAGE_S3_ENDPOINT: replacing.endpoint } }))
    .rejects.toThrow("Object storage does not enforce conditional publication");
  expect(replacing.all().filter(r => r.method === "PUT" && r.bucket === bucket && r.key.endsWith("/conditional-probe-v2"))).toHaveLength(2);
  expect(replacing.keys(bucket).filter(key => key.includes(run.runId))).toEqual([]);
  expect((await rowOf(run.runId)).logStore).toBeNull();
}, 120_000);

/** Mutate only the local store's synthetic input. No production writer can replace a piece. */
async function putFixture(bucket: string, key: string, bytes: Buffer) {
  const result = await fetch(`${objects.endpoint}/${bucket}/${key}`, { method: "PUT", body: new Uint8Array(bytes) });
  expect(result.status).toBe(200);
}
const closedFile = (runId: string) => `fixture/run-logs/logs-v2/${companyId}/${runId}.closed.json`;
const lists = (runId: string) => objects.all().filter(request => request.listPrefix?.includes(runId));

it("reports a gap beyond a warm open tail and shares one list across readers", async () => {
  const run = await startRun(), first = await run.start();
  await first.emitPiece("the remembered tail");
  const api = await first.tell({ do: "serve", userId: await addReader(randomUUID()) }) as Pick<Reader, "apiUrl" | "cookie">;
  const second = await run.start({ takeover: true });
  await second.emitPiece("past the gap");
  const chain = expectWholeChain(run.runId);
  expect(chain.map(piece => piece.head.kind)).toEqual(["claim", "lines", "claim", "lines"]);
  objects.lose(chain[2]!.key, PIECES);
  const before = lists(run.runId).length;
  const responses = await Promise.allSettled([read(run.runId, api), read(run.runId, api)]);
  expect(responses.map(result => result.status)).toEqual(["rejected", "rejected"]);
  await expect(read(run.runId, api)).rejects.toThrow("run_log_piece_missing");
  expect(lists(run.runId).length - before).toBe(1);
}, 180_000);

it("a warm reader taking over never fills a gap with its claim", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("seen");
  expect((await read(run.runId)).events).toEqual([1]);
  await writer.emitPiece("lost");
  await writer.emitPiece("still there");
  await writer.kill();
  const chain = expectWholeChain(run.runId);
  objects.lose(chain[2]!.key, PIECES);
  await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null })
    .where(eq(nativeRunFinalizations.runId, run.runId));
  await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.runId));
  const before = objects.writes(run.runId), scans = lists(run.runId).length;
  const outcome = read(run.runId);
  await expect.soft(outcome).rejects.toThrow("run_log_piece_missing");
  expect(objects.writes(run.runId)).toBe(before);
  expect(lists(run.runId).length).toBeGreaterThan(scans);
  expect(pieces(run.runId)).toEqual([chain[0], chain[1], chain[3]]);
}, 120_000);

it("checks a takeover's complete paged list when a piece on the second page disappears", async () => {
  const run = await startRun(), writer = await run.start();
  for (const n of all(6)) await writer.emitPiece(String(n));
  await writer.kill();
  const chain = expectWholeChain(run.runId);
  objects.lose(chain[4]!.key, PIECES);
  const before = objects.writes(run.runId);
  await expect(run.start({ takeover: true })).rejects.toThrow("run_log_piece_missing");
  expect(objects.writes(run.runId)).toBe(before);
  expect(lists(run.runId).length).toBeGreaterThanOrEqual(2);
}, 120_000);

it("finds another server's new lines after a remembered close even without a row size", async () => {
  const run = await startRun(), first = await run.start();
  await first.emit("first");
  await first.end();
  expect((await read(run.runId)).events).toEqual([1]);
  const afterClose = objects.all().length;
  expect((await read(run.runId)).events).toEqual([1]);
  expect(objects.all().slice(afterClose).some(r => r.method === "GET" && r.key.endsWith("n-0000000004"))).toBe(true);
  // Another execution starts. Its log is open, and the row no longer has a size.
  await db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, run.runId));
  const next = await run.start({ takeover: true });
  await next.emitPiece("second");
  expect((await rowOf(run.runId)).logBytes).toBeNull();
  expect((await read(run.runId)).events).toEqual([1, 2]);
  await next.end();
  await expectWholeLog(run);
}, 120_000);

it.each(["first lines", "close", "empty close"])("checks the link at the %s in a whole read", async which => {
  const run = await startRun(), writer = await run.start();
  if (which !== "empty close") await writer.emit("only line");
  await writer.end();
  const chain = expectWholeChain(run.runId), piece = which === "first lines" ? chain[1]! : chain.at(-1)!;
  const broken = { ...piece.head, previous: sha256("not the previous piece") };
  await putFixture(PIECES, piece.key, pack(broken, piece.lines));
  await expect(read(run.runId)).rejects.toThrow("run_log_piece_chain_broken");
}, 120_000);

it("keeps the recorded size and pieces when a later release finished the log", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emit("saved");
  await writer.end("finish", true);
  const before = expectWholeChain(run.runId), row = await rowOf(run.runId);
  const marker = closedFile(run.runId);
  await putFixture(FILES, marker, Buffer.from("{}"));
  const count = () => objects.all().filter(r => r.key === marker && r.method !== "PUT").length;
  const atStart = count();
  expect((await read(run.runId)).events).toEqual([1]);
  expect(count()).toBe(atStart);
  await writer.emit("too late");
  const events = await eventTypes(run.runId);
  const log = await read(run.runId);
  expect(await eventTypes(run.runId)).toEqual(events);
  expect(log.events).toEqual([1]);
  expect(count()).toBeGreaterThan(atStart);
  expect(await rowOf(run.runId)).toEqual(row);
  expect(pieces(run.runId)).toEqual(before);
  expect(objects.all().filter(r => r.method === "DELETE" && r.key.includes(run.runId))).toEqual([]);
}, 120_000);

it("also refuses a direct continuation of a log with a final file", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emit("saved");
  await writer.end();
  const before = expectWholeChain(run.runId);
  await putFixture(FILES, closedFile(run.runId), Buffer.from("{}"));
  await db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, run.runId));
  const row = await rowOf(run.runId);
  await expect(run.start({ takeover: true })).rejects.toThrow("run_log_piece_finalized");
  expect(await rowOf(run.runId)).toEqual(row);
  expect(pieces(run.runId)).toEqual(before);
}, 120_000);

it("shares one 64 MiB pending budget between segments and pieces in one server", async () => {
  const run = await startRun(), original = await run.start({ env: {} });
  await original.kill();
  const controller = await run.start({ takeover: true });
  const more = await Promise.all(all(9).map(() => startRun()));
  await controller.tell({ do: "open writers", runIds: more.map(other => other.runId) });
  expect((await rowOf(run.runId)).logStore).toBe("s3_segments");
  expect((await rowOf(more[8]!.runId)).logStore).toBe("s3_logs_v2:main");
  const holds = all(4).map(() => objects.hold(r => r.method === "PUT" && r.key.includes("/run-logs/")));
  try {
    // Each line carries 192 KiB. Nine writers hold 62.44 MiB plus envelopes; none holds 8 MiB.
    await controller.tell({ do: "burst", first: 0, last: 9, count: 37 });
    await Promise.all(holds.map(hold => hold.reached));
    // Only eight more fit, then 32 can wait. The 41st must report overload through the real recorder.
    await controller.tell({ do: "burst", first: 9, last: 10, count: 41 });
    const events = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, more[8]!.runId));
    expect(events.map(event => event.payload)).toContainEqual(expect.objectContaining({ reason: "object_log_persistence_failed" }));
  } finally {
    for (const hold of holds) hold.release();
    await controller.tell({ do: "drain" });
  }
  const lines = pieces(more[8]!.runId).reduce((total, piece) => total + piece.head.lines, 0);
  expect(lines).toBe(40);
}, 180_000);

it("only the winning takeover writes after two servers claim the same next number", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("old");
  await writer.kill();
  const earlier = objects.hold(isPiece(run.runId)), later = objects.hold(isPiece(run.runId));
  const losing = run.start({ takeover: true });
  await earlier.reached;
  const taking = run.start({ takeover: true });
  await later.reached;
  later.release();
  const winner = await taking;
  earlier.release();
  await expect(losing).rejects.toThrow("The output journal is owned by another writer");
  await winner.emit("after");
  await winner.end();
  const chain = await expectWholeLog(run);
  expect(chain.filter(p => p.head.kind === "claim").map(p => p.head.generation)).toEqual([1, 2]);
}, 120_000);

it("continues when the dead writer's first claim arrives between the list and the successor's claim", async () => {
  const run = await startRun();
  const earlier = objects.hold(isPiece(run.runId));
  await run.controller({ opening: () => earlier.reached });
  const later = objects.hold(isPiece(run.runId));
  const starting = run.start();
  await later.reached;
  earlier.release();
  await objects.published(run.runId, () => true);
  later.release();
  const winner = await starting;
  await winner.emit("after");
  await winner.end();
  expect((await expectWholeLog(run)).map(p => p.head.kind)).toEqual(["claim", "claim", "lines", "close"]);
}, 120_000);

it("resumes when the claim landed before the server died without its answer", async () => {
  const run = await startRun();
  const held = objects.hold(isPiece(run.runId), "answer");
  await run.controller({ opening: async () => {
    await held.reached;
    expect(expectWholeChain(run.runId).map(p => p.head.kind)).toEqual(["claim"]);
  } });
  held.release();
  const next = await run.start();
  await next.emit("after");
  await next.end();
  expect((await expectWholeLog(run)).map(p => p.head.kind)).toEqual(["claim", "claim", "lines", "close"]);
}, 120_000);

const isList = (runId: string) => ({ listPrefix }: StoreRequest) => listPrefix?.includes(runId) ?? false;

it("asks the store again on the next read after it refused a list call", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("kept");
  const scans = lists(run.runId).length;
  const refused = objects.refuse(isList(run.runId));
  await expect(read(run.runId)).rejects.toThrow("the log could not be read");
  await refused;
  expect((await read(run.runId)).events).toEqual([1]);
  // What the store then said is shared again.
  await writer.emitPiece("next");
  expect((await read(run.runId)).events).toEqual([1, 2]);
  expect(lists(run.runId)).toHaveLength(scans + 2);
}, 120_000);

it("shares one failing list call among the readers that wait for it, and no later one", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("kept");
  const scans = lists(run.runId).length;
  const busy = objects.beBusy(isList(run.runId));
  const waiting = await Promise.allSettled([read(run.runId), read(run.runId)]);
  await busy;
  expect(lists(run.runId)).toHaveLength(scans + 9);
  for (const result of waiting) expect.soft(String((result as PromiseRejectedResult).reason)).toMatch(/could not be read: 503 .*"storage_unavailable"/);
  expect((await read(run.runId)).events).toEqual([1]);
  expect(lists(run.runId)).toHaveLength(scans + 10);
}, 120_000);

it.each(["the list", "its own claim after the answer to it was lost"])("waits with a takeover while the store is too busy to give it %s", async what => {
  const run = await startRun(), first = await run.start();
  await first.emitPiece("before");
  await first.kill();
  const lost = what === "the list" ? undefined : objects.loseAnswer(isPiece(run.runId));
  const busy = objects.beBusy(what === "the list" ? isList(run.runId) : ({ method, key }) => method === "GET" && key.includes(run.runId) && key.endsWith("n-0000000003"));
  const second = await run.start({ takeover: true });
  await Promise.all([lost, busy]);
  await second.emit("after");
  await second.end();
  await expectWholeLog(run);
}, 120_000);

it("shows a log that another server opened after this one had found it empty and failed to open it", async () => {
  const other = await startRun(), server = await other.start();
  const api = await server.tell({ do: "serve", userId: await addReader(randomUUID()) }) as Pick<Reader, "apiUrl" | "cookie">;
  const run = await startRun();
  // Neither empty list may obscure the next writer's claim.
  for (const _ of all(2)) {
    const refused = objects.refuse(isPiece(run.runId));
    await expect(server.tell({ do: "open writers", runIds: [run.runId] })).rejects.toThrow("AccessDenied");
    await refused;
    await db.delete(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.runId));
  }
  expect(lists(run.runId)).toHaveLength(2);
  const writer = await run.start();
  await writer.emitPiece("opened elsewhere");
  expect((await read(run.runId, api)).events).toEqual([1]);
}, 180_000);

// Exercises the wire format, not the server's encoder. Include whitespace that JSON.stringify would discard.
function pack(fields: Record<string, unknown>, lines: Buffer = Buffer.alloc(0)) {
  const { headSha256: _, ...head } = fields;
  const prefix = JSON.stringify(head).slice(0, -1) + ', "headSha256":"';
  return Buffer.concat([Buffer.from(prefix + sha256(prefix) + '"}\n'), lines]);
}
async function page(runId: string, offset = 0, limit = 256000, api = reader) {
  const response = await fetch(`${api.apiUrl}/api/heartbeat-runs/${runId}/log?offset=${offset}&limitBytes=${limit}`,
    { headers: { cookie: api.cookie, origin: api.apiUrl } });
  if (!response.ok) throw new Error(await response.text());
  return await response.json() as { store: string; content: string; mayHaveLostLines?: boolean };
}
async function settle(runId: string) {
  await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, runId));
  await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
}
async function eventTypes(runId: string) {
  return (await db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId))).map(e => e.type);
}

it("uses the named store for live pages and late repair", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("now");
  const live = await page(run.runId);
  await writer.end("finish", true);
  await writer.emit("later");
  expect((await read(run.runId)).events).toEqual([1, 2]);
  expect(live.store).toBe("s3_logs_v2:main");
  expect((await page(run.runId)).store).toBe(live.store);
  expect(await rowOf(run.runId)).toMatchObject({ logStore: live.store, logBytes: pieces(run.runId).at(-1)!.head.end });
}, 120_000);

it("sums the exact header including unknown fields and detects damage to the tail", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("before");
  await writer.kill();
  const { key, head, lines } = pieces(run.runId).at(-1)!;
  const packed = pack({ ...head, future: "some text" }, lines);
  await putFixture(FILES, key, packed);
  expect((await read(run.runId)).events).toEqual([1]);
  packed[packed.indexOf("some text")] = 83;
  await putFixture(FILES, key, packed);
  await expect(run.start({ takeover: true })).rejects.toThrow("run_log_piece_damaged");
  expect(pieces(run.runId)).toHaveLength(2);
}, 120_000);

it("verifies the link of a listed tail even outside the range", async () => {
  const run = await startRun(), writer = await run.start();
  for (const n of all(3)) await writer.emitPiece(String(n));
  await writer.kill();
  const { key, head, lines } = pieces(run.runId).at(-1)!;
  await putFixture(FILES, key, pack({ ...head, previous: sha256("unrelated") }, lines));
  await expect.soft(page(run.runId, 0, 1)).rejects.toThrow("run_log_piece_chain_broken");
  await expect(run.start({ takeover: true })).rejects.toThrow("run_log_piece_chain_broken");
}, 120_000);

it("lists again on losing the number to lines and sees a gap behind them", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("one");
  const claim = objects.hold(isPiece(run.runId)), starting = run.start({ takeover: true });
  await claim.reached;
  try {
    for (const words of ["two", "lost", "four"]) await writer.emitPiece(words);
    objects.lose(pieces(run.runId)[3]!.key, FILES);
  } finally { claim.release(); }
  await expect(starting).rejects.toThrow("run_log_piece_missing");
  expect(pieces(run.runId).map(p => p.head.number)).toEqual([1, 2, 3, 5]);
}, 120_000);

it.each(["final", "file"])("restores a missing finished size and refuses a new start (%s)", async how => {
  const run = await startRun(), writer = await run.start();
  await writer.emit("saved preview");
  await writer.end();
  const row = await rowOf(run.runId);
  const { head, key } = pieces(run.runId).at(-1)!;
  if (how === "final") await putFixture(FILES, key, pack({ ...head, kind: "final", logSha256: row.logSha256 }));
  else await putFixture(FILES, closedFile(run.runId), Buffer.from("{}"));
  const before = objects.writes(run.runId);
  const { apiUrl, cookie } = reader;
  const detail = await fetch(`${apiUrl}/api/heartbeat-runs/${run.runId}`, { headers: { cookie, origin: apiUrl } });
  expect((await detail.json() as { stdoutExcerpt: string }).stdoutExcerpt).toContain("saved preview");
  await db.update(heartbeatRuns).set({ logBytes: null, logSha256: null }).where(eq(heartbeatRuns.id, run.runId));
  expect((await read(run.runId)).events).toEqual([1]);
  expect.soft(await rowOf(run.runId)).toEqual(row);
  expect.soft(await eventTypes(run.runId)).not.toContain("run_log.repair_deferred");
  await db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, run.runId));
  await expect(run.start({ takeover: true })).rejects.toThrow("run_log_piece_finalized");
  expect(objects.writes(run.runId)).toBe(before);
}, 120_000);

it("refuses a lost suffix proved only by progress for read and takeover", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("one");
  await writer.kill();
  const lost = pieces(run.runId).at(-1)!;
  await db.update(heartbeatRuns).set({ lastOutputBytes: lost.head.end }).where(eq(heartbeatRuns.id, run.runId));
  objects.lose(lost.key, FILES);
  await expect.soft(read(run.runId)).rejects.toThrow("run_log_piece_missing");
  await expect(run.start({ takeover: true })).rejects.toThrow("run_log_piece_missing");
  expect(pieces(run.runId)).toHaveLength(1);
}, 120_000);

it("sees a claim behind a remembered close and a third event despite the stale seal", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emit("first preview");
  await writer.end("finish", true);
  const old = await rowOf(run.runId);
  expect((await read(run.runId)).events).toEqual([1]);
  await writer.emit("second");
  const held = objects.hold(isPiece(run.runId));
  const repairing = read(run.runId);
  await held.reached;
  expect.soft((await rowOf(run.runId)).logBytes).toBeNull();
  held.release();
  expect((await repairing).events).toEqual([1, 2]);
  const chain = pieces(run.runId);
  objects.lose(chain.at(-1)!.key, FILES);
  await db.update(heartbeatRuns).set({ logBytes: old.logBytes, logSha256: old.logSha256 }).where(eq(heartbeatRuns.id, run.runId));
  await writer.emit("third");
  const cold = await startReader(randomUUID());
  try { expect((await read(run.runId, cold)).events).toEqual([1, 2, 3]); }
  finally { await cold.close(); }
}, 180_000);

it.each([true, false])("stops a late start after publication but before recording the store (pieces %s)", async enabled => {
  const run = await startRun();
  const held = objects.hold(r => r.method === "PUT" && r.key.includes(run.runId) && (enabled ? isPiece(run.runId)(r) : r.key.endsWith("/head.json")), "answer");
  const late = run.start({ env: enabled ? inPieces : {} });
  await held.reached;
  try {
    await db.update(nativeRunFinalizations).set({ leaseOwner: randomUUID() }).where(eq(nativeRunFinalizations.runId, run.runId));
    await db.update(heartbeatRuns).set({ logStore: enabled ? "s3_segments" : "s3_logs_v2:main",
      logRef: `${companyId}/${agentId}/${run.runId}` }).where(eq(heartbeatRuns.id, run.runId));
  } finally { held.release(); }
  await expect.soft(late).rejects.toThrow("run_log_writer_authority_lost");
  expect((await rowOf(run.runId)).logStore).toBe(enabled ? "s3_segments" : "s3_logs_v2:main");
}, 120_000);

it.each(["cannot be written", "says that another server has the run"])("today's form: a legacy run whose row %s fails, and closes only a log of its own", async why => {
  const run = await startRun("legacy"), ours = why === "cannot be written";
  const held = objects.hold(({ method, key }) => method === "PUT" && key.includes(run.runId) && key.endsWith("/head.json"), "answer");
  const start = run.start({ env: {}, endsFailedStart: true });
  await held.reached;
  try {
    if (ours) await refuseLogName(run.runId);
    else await db.update(heartbeatRuns).set({ controllerBootId: randomUUID() }).where(eq(heartbeatRuns.id, run.runId));
  } finally { held.release(); }
  await expect.soft(start).rejects.toThrow(ours ? 'update "heartbeat_runs"' : "run_log_writer_authority_lost");
  expect.soft((await rowOf(run.runId)).logStore).toBeNull();
  const head = objects.keys().find(key => key.includes(run.runId) && key.endsWith("/head.json"))!;
  expect(JSON.parse(objects.bytes(head)!.toString("utf8"))).toMatchObject({ end: 0, closed: ours });
}, 120_000);

it("refuses a start in pieces that cannot ask for its lease inside the write to the row", async () => {
  const run = await startRun();
  await expect.soft(run.start({ asksInsideWrite: false })).rejects.toThrow("run_log_writer_authority_lost");
  expect((await rowOf(run.runId)).logStore).toBeNull();
  expect(pieces(run.runId).map(({ head }) => head.kind)).toEqual(["claim"]);
  // The claim it leaves behind is in nobody's way.
  const next = await run.start();
  await next.emit("one");
  await next.end();
  await expectWholeLog(run);
}, 120_000);

it("gives an empty repair a digest but no output progress", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.kill();
  await settle(run.runId);
  expect((await read(run.runId)).content).toBe("");
  const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId));
  expect(row).toMatchObject({ lastOutputBytes: null, logBytes: 0, logSha256: sha256("") });
}, 120_000);

it("reports possible loss once, through another repair and in every subsequent piece", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("one");
  await writer.kill();
  await settle(run.runId);
  expect(await page(run.runId)).toMatchObject({ mayHaveLostLines: true });
  await db.update(heartbeatRuns).set({ logBytes: null, logSha256: null }).where(eq(heartbeatRuns.id, run.runId));
  expect(await page(run.runId)).toMatchObject({ mayHaveLostLines: true });
  const later = pieces(run.runId).slice(2);
  expect(later.length).toBeGreaterThanOrEqual(2);
  for (const piece of later) expect(piece.head).toMatchObject({ mayHaveLostLines: true });
  expect((await eventTypes(run.runId)).filter(type => type === "run_log.possible_loss")).toHaveLength(1);
}, 120_000);

it.each(["absent", "other", "copied"])("refuses an invalid mark (%s) before any probe or repair pause", async problem => {
  const other = await startLoopbackObjectStore(FILES);
  onTestFinished(() => other.close());
  if (problem !== "absent") await fetch(`${other.endpoint}/${FILES}/${markKey}`, { method: "PUT",
    body: JSON.stringify(problem === "copied" ? mark : { ...mark, name: "other", address: other.endpoint }) });
  const env = { ...inPieces, PAPERCLIP_STORAGE_S3_ENDPOINT: other.endpoint };
  const fresh = await startRun();
  await expect.soft(fresh.start({ env })).rejects.toThrow("run_log_piece_store");
  expect.soft((await rowOf(fresh.runId)).logStore).toBeNull();
  const run = await startRun(), writer = await run.start();
  await writer.kill();
  const api = await startReader(randomUUID(), env);
  try {
    await expect.soft(read(run.runId, api)).rejects.toThrow("run_log_piece_store");
    await expect.soft(run.start({ takeover: true, env })).rejects.toThrow("run_log_piece_store");
    await settle(run.runId);
    const before = await rowOf(run.runId);
    await expect.soft(read(run.runId, api)).rejects.toThrow("run_log_piece_store");
    expect(await rowOf(run.runId)).toEqual(before);
    expect(await eventTypes(run.runId)).not.toContain("run_log.repair_deferred");
    expect(other.all().every(r => r.key === markKey)).toBe(true);
  } finally { await api.close(); }
}, 180_000);

it("locates a byte among over a thousand pieces in at most fourteen piece reads", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.kill();
  let { key, head, digest } = pieces(run.runId)[0]!;
  const line = Buffer.from('{"chunk":"one"}\n');
  for (let number = 2; number <= 4096; number++) {
    const earlier = [];
    for (let n = number - 1; n; n &= n - 1) earlier.push([n, (n - 1) * line.length]);
    const body = pack({ ...head, owner: undefined, number, previous: digest, kind: "lines", firstLine: number - 1, lines: 1,
      start: (number - 2) * line.length, end: (number - 1) * line.length, sha256: sha256(line), earlier }, line);
    await putFixture(FILES, key.slice(0, -10) + String(number).padStart(10, "0"), body);
    digest = sha256(body);
  }
  // Two actual takeover claims just past a power of two. Stop after each PUT, before comparison.
  for (const n of [4097, 4098]) {
    const held = objects.hold(r => isPiece(run.runId)(r) && r.key.endsWith(String(n)), "answer");
    try { await run.controller({ takeover: true, opening: () => held.reached }); }
    finally { held.release(); }
  }
  const before = objects.all().length;
  expect((await page(run.runId, 1, 1)).content).toBe('"');
  const gets = objects.all().slice(before).filter(r => r.method === "GET" && r.key.includes("/pieces-v2/"));
  expect(gets.length).toBeLessThanOrEqual(14);
}, 120_000);

it("does not adopt a row that learned the first piece before its answer", async () => {
  const run = await startRun(), hold = objects.hold(isPiece(run.runId), "answer");
  const late = run.start();
  await hold.reached;
  const scans = lists(run.runId).length;
  await db.update(heartbeatRuns).set({ logStore: "s3_logs_v2:main", logRef: `${companyId}/${agentId}/${run.runId}` }).where(eq(heartbeatRuns.id, run.runId));
  hold.release();
  await expect(late).rejects.toThrow(run.runId);
  expect(lists(run.runId).length).toBe(scans + 1);
  expect(objects.writes(run.runId)).toBe(1);
}, 120_000);

it("checks a newer byte floor immediately after a takeover claim", async () => {
  const run = await startRun(), first = await run.start();
  await first.kill();
  const hold = objects.hold(isPiece(run.runId), "answer");
  const late = run.start({ takeover: true });
  await hold.reached;
  await db.update(heartbeatRuns).set({ lastOutputBytes: 1 }).where(eq(heartbeatRuns.id, run.runId));
  hold.release();
  await expect(late).rejects.toThrow("run_log_piece_missing");
}, 120_000);

it("refuses to forget a vanished zero-byte tail seen by a warm reader", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.end();
  await read(run.runId);
  objects.lose(pieces(run.runId).at(-1)!.key, FILES);
  await db.update(heartbeatRuns).set({ logBytes: null, logSha256: null }).where(eq(heartbeatRuns.id, run.runId));
  const writes = objects.writes(run.runId);
  await expect(read(run.runId)).rejects.toThrow("run_log_piece_missing");
  expect(objects.writes(run.runId)).toBe(writes);
}, 120_000);

it("keeps a newer seal when another repair advances the row while a claim is pending", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emit("one");
  await writer.end("finish", true);
  const original = await rowOf(run.runId);
  await writer.emit("late");
  const held = objects.hold(isPiece(run.runId));
  const reading = read(run.runId);
  await held.reached;
  expect.soft((await rowOf(run.runId)).logBytes).toBeNull();
  const newer = { logBytes: original.logBytes! + 500, logSha256: sha256("newer") };
  await db.update(heartbeatRuns).set(newer).where(eq(heartbeatRuns.id, run.runId));
  held.release();
  await reading.catch(() => undefined);
  expect(await rowOf(run.runId)).toMatchObject(newer);
}, 120_000);

it("never seals over an event that arrived during close", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("first");
  const hold = objects.hold(isPiece(run.runId), "answer");
  const end = writer.end("finish", true);
  await hold.reached;
  try { await writer.emit("during close"); }
  finally { hold.release(); }
  await end;
  expect.soft((await rowOf(run.runId)).logBytes).toBeNull();
  expect((await read(run.runId)).events).toEqual([1, 2]);
}, 120_000);

it("refuses a divergent source prefix before exporting new rows", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("first");
  await writer.kill();
  const { head, key, lines } = pieces(run.runId).at(-1)!;
  const changed = Buffer.from(lines.toString().replace("first", "wrong"));
  expect(changed).not.toEqual(lines);
  await putFixture(FILES, key, pack({ ...head, sha256: sha256(changed) }, changed));
  await expect(run.start()).rejects.toThrow("native_log_source_coverage_unproven");
  expect(pieces(run.runId).map(p => p.head.kind)).toEqual(["claim", "lines", "claim"]);
}, 120_000);

it("accepts a person's Retry for a settled failed preparation with an empty log", async () => {
  const { runId, issueId } = await startRun();
  const workspace = randomUUID(), lease = randomUUID(), providerLeaseId = randomUUID(), error = "Preparation failed";
  const releasedAt = new Date(Date.now() - 180_000);
  await db.insert(executionWorkspaces).values({ id: workspace, companyId, sourceIssueId: issueId,
    mode: "isolated_workspace", strategyType: "git_worktree", name: "Task workspace", providerType: "cloud_sandbox" });
  await db.update(issues).set({ status: "todo", executionWorkspaceId: workspace }).where(eq(issues.id, issueId));
  await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "legacy", nativeIssueId: null, nativeSessionId: null,
    errorCode: "setup_failed", error, executionStage: "preparing", startedAt: new Date(releasedAt.getTime() - 5000), finishedAt: releasedAt,
    logStore: "s3_logs_v2:main", logRef: `${companyId}/${agentId}/${runId}`, logBytes: 0, logSha256: sha256(""),
    runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } },
    resultJson: { stopReason: "adapter_failed", executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
  }).where(eq(heartbeatRuns.id, runId));
  const event = { companyId, agentId, runId, stream: "system" };
  await db.insert(heartbeatRunEvents).values([
    { ...event, seq: 1, eventType: "error", level: "error", message: error },
    { ...event, seq: 2, eventType: "lifecycle", level: "info", message: "task.run.measured",
      payload: { phase: "task.run.measured", outcome: "failed", durationMs: 5000, durableSettlement: true } },
  ]);
  await db.insert(environmentLeases).values({ id: lease, companyId, issueId, heartbeatRunId: runId, executionWorkspaceId: workspace,
    provider: "daytona", providerLeaseId, status: "expired", leasePolicy: "reuse_by_environment", releasedAt, cleanupStatus: "success",
    metadata: { pendingCleanupInFlight: false, remoteExecutionTermination: { schema: "paperclip.remote-termination.v1",
      companyId, runId, leaseId: lease, provider: "daytona", providerLeaseId, state: "destroyed", confirmedAt: releasedAt.toISOString() } } });
  const { apiUrl, cookie } = reader;
  const answer = await fetch(`${apiUrl}/api/issues/${issueId}/retry`, { method: "POST", headers: { origin: apiUrl, cookie, "content-type": "application/json" },
    body: JSON.stringify({ observedRunId: runId, idempotencyKey: randomUUID() }) });
  expect(await answer.json()).toMatchObject({ accepted: true });
}, 120_000);

it("guard: an ended controller makes no store request even before the list", async () => {
  const run = await startRun();
  await settle(run.runId);
  const isolated = await startLoopbackObjectStore(FILES);
  onTestFinished(() => isolated.close());
  const env = { ...inPieces, PAPERCLIP_STORAGE_S3_ENDPOINT: isolated.endpoint };
  await expect(run.start({ env })).rejects.toThrow("run_log_writer_authority_lost");
  expect(isolated.all()).toEqual([]);
}, 120_000);

it("guard: compares the whole read with the observed tail, even when both versions have valid sums", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("published");
  await writer.kill();
  const { head, key } = pieces(run.runId).at(-1)!;
  // Larger than the immutable-object cache entry limit. The reader remembers the digest, not these bytes.
  const replace = async (suffix: string) => {
    const lines = Buffer.from(JSON.stringify({ chunk: "x".repeat(1024 * 1024) + suffix }) + "\n");
    await putFixture(FILES, key, pack({ ...head, sha256: sha256(lines), end: lines.length }, lines));
  };
  await replace("a");
  expect((await page(run.runId, 0, 1)).content).toBe("{");
  await replace("b");
  // The route caps each response at one MiB; the comparison belongs to the last page.
  await expect(read(run.runId)).rejects.toThrow("run_log_piece_chain_broken");
}, 120_000);

it("guard: a slow reader cannot undo another reader's knowledge of a longer tail", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("first");
  await writer.kill();
  const { head, key, digest } = pieces(run.runId).at(-1)!;
  const slow = objects.hold(r => r.method === "GET" && r.key === key);
  const first = page(run.runId, 0, 1);
  await slow.reached;
  const next = key.slice(0, -1) + "3";
  try {
    // This entry is too big to cache. Losing it removes the only way to learn the newer end again.
    const lines = Buffer.from(JSON.stringify({ chunk: "x".repeat(1024 * 1024) }) + "\n");
    await putFixture(FILES, next, pack({ ...head, number: 3, previous: digest, firstLine: 2, start: head.end,
      end: head.end + lines.length, sha256: sha256(lines), earlier: [[2, head.end]] }, lines));
    expect((await page(run.runId, head.end + 1, 1)).content).toBe('"');
    objects.lose(next, FILES);
  } finally { slow.release(); }
  await first;
  await settle(run.runId);
  const before = objects.writes(run.runId);
  await expect(read(run.runId)).rejects.toThrow("run_log_piece_missing");
  expect(objects.writes(run.runId)).toBe(before);
}, 120_000);

it("guard: the short preview survives a valid extension beyond the remembered seal", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emit("preview text");
  await writer.end();
  const { head, key, digest } = pieces(run.runId).at(-1)!;
  const nextWriter = randomUUID(), generation = head.generation + 1;
  const claim = pack({ ...head, kind: "claim", writer: nextWriter, generation, number: 4, previous: digest, earlier: [[3, head.end], [2, head.end]] });
  await putFixture(FILES, key.slice(0, -1) + "4", claim);
  const line = Buffer.from('{"chunk":"another attempt"}\n');
  await putFixture(FILES, key.slice(0, -1) + "5", pack({ ...head, writer: nextWriter, generation, number: 5,
    kind: "lines", end: head.end + line.length, lines: 1, previous: sha256(claim), sha256: sha256(line), earlier: [[4, head.end]] }, line));
  const { apiUrl, cookie } = reader;
  const response = await fetch(`${apiUrl}/api/heartbeat-runs/${run.runId}`, { headers: { cookie, origin: apiUrl } });
  expect(await response.json()).toMatchObject({ stdoutExcerpt: expect.stringContaining("preview text") });
  expect((await rowOf(run.runId)).logBytes).toBe(head.end);
}, 120_000);

it("guard: a final piece alone protects its seal against a late event", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emit("before");
  await writer.end("finish", true);
  const row = await rowOf(run.runId), { head, key } = pieces(run.runId).at(-1)!;
  await putFixture(FILES, key, pack({ ...head, kind: "final", logSha256: row.logSha256 }));
  const before = objects.all().length;
  await writer.emit("after");
  expect((await read(run.runId)).events).toEqual([1]);
  expect(await rowOf(run.runId)).toEqual(row);
  const requests = objects.all().slice(before).filter(r => r.key.includes(run.runId));
  expect(requests.some(r => r.method === "PUT" || r.key.endsWith("n-0000000004"))).toBe(false);
}, 120_000);

it("guard: the run digit selects the configured endpoint even when the default bucket also exists", async () => {
  const run = await startRun(), digit = run.runId[0]!;
  const side = await startLoopbackObjectStore("side");
  onTestFinished(() => side.close());
  const selected = { ...mark, name: "alternate", bucket: "side", digits: digit, address: side.endpoint };
  await fetch(`${side.endpoint}/side/${markKey}`, { method: "PUT", body: JSON.stringify(selected) });
  const entry = ({ name, bucket, digits, address }: typeof mark) => ({ name, bucket, digits, address: address + "/", region: "us-east-1" });
  const env = { PAPERCLIP_RUN_LOG_STORES: JSON.stringify([entry({ ...mark, digits: mark.digits.replace(digit, "") }), entry(selected)]) };
  const writer = await run.start({ env: { ...env, ...inPieces } });
  await writer.emit("selected");
  await writer.end("finish", true);
  expect((await rowOf(run.runId)).logStore).toBe("s3_logs_v2:alternate");
  expect(objects.writes(run.runId)).toBe(0);
  expect(side.all()[1]).toMatchObject({ method: "GET", key: markKey });
  await expect(read(run.runId)).rejects.toThrow("run_log_piece_store");
  const api = await startReader(randomUUID(), env);
  try {
    await writer.emit("late");
    expect((await read(run.runId, api)).events).toEqual([1, 2]);
    expect(side.keys().filter(key => key.includes(run.runId))).toHaveLength(6);
  } finally { await api.close(); }
}, 180_000);

it("guard: an empty listing is not shared with the next read", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.kill();
  const { key } = pieces(run.runId)[0]!, saved = objects.bytes(key)!;
  objects.lose(key);
  const count = lists(run.runId).length;
  await expect(read(run.runId)).rejects.toThrow("run_log_piece_missing");
  await putFixture(FILES, key, saved);
  expect((await read(run.runId)).content).toBe("");
  expect(lists(run.runId).length - count).toBe(2);
}, 120_000);

it("guard: a repair waits out a busy listing and publishes only one new claim", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("recorded");
  await writer.kill();
  await settle(run.runId);
  const busy = objects.beBusy(isList(run.runId));
  const reading = read(run.runId);
  await busy;
  expect((await reading).events).toEqual([1]);
  expect(expectWholeChain(run.runId).map(p => p.head.kind)).toEqual(["claim", "lines", "claim", "close"]);
  expect(await eventTypes(run.runId)).not.toContain("run_log.repair_deferred");
}, 120_000);

it("guard: a closed marker also stops takeover of an open tail", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("unclosed");
  await writer.kill();
  await putFixture(FILES, closedFile(run.runId), Buffer.from("{}"));
  const before = objects.writes(run.runId);
  await expect(run.start({ takeover: true })).rejects.toThrow("run_log_piece_finalized");
  expect(objects.writes(run.runId)).toBe(before);
}, 120_000);

it("guard: a lost commit response ends the start and does not resend the binding", async () => {
  // Pass through to the same loopback PostgreSQL. After the first claim has landed,
  // cut the return path on the binding UPDATE's committed, idle ReadyForQuery.
  const upstream = new URL(database.connectionString);
  const clients = new Set<Socket>();
  let armed = false, dropped = false;
  const relay = createServer(client => {
    const dbSocket = connect(Number(upstream.port), upstream.hostname);
    clients.add(client);
    client.once("close", () => { clients.delete(client); dbSocket.destroy(); });
    dbSocket.once("close", () => client.destroy());
    dbSocket.on("error", () => client.destroy());
    client.on("error", () => dbSocket.destroy());
    client.pipe(dbSocket);
    let updated = false;
    dbSocket.on("data", (chunk: Buffer) => {
      if (armed) {
        if (chunk.includes("UPDATE 1\u0000")) updated = true;
        if (updated && chunk.includes(Buffer.from([90, 0, 0, 0, 5, 73]))) {
          dropped = true;
          armed = false;
          client.destroy();
          return;
        }
      }
      client.write(chunk);
    });
  });
  relay.listen(0, "127.0.0.1");
  await once(relay, "listening");
  onTestFinished(async () => {
    for (const client of clients) client.destroy();
    await new Promise<void>(resolve => relay.close(() => resolve()));
  });
  const address = relay.address();
  if (!address || typeof address === "string") throw new Error("expected loopback");
  const via = new URL(upstream);
  via.hostname = "127.0.0.1";
  via.port = String(address.port);
  const run = await startRun(), claim = objects.hold(isPiece(run.runId), "answer");
  const attempted = run.start({ databaseUrl: via.href });
  await claim.reached;
  armed = true;
  claim.release();
  await expect(attempted).rejects.toThrow();
  expect(dropped).toBe(true);
  expect((await rowOf(run.runId)).logStore).toBe("s3_logs_v2:main");
  expect(pieces(run.runId).map(piece => piece.head.kind)).toEqual(["claim"]);
  expect(lists(run.runId)).toHaveLength(1);
}, 120_000);

it("keeps preview text if another process commits a source row during close", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emitPiece("original preview");
  const closed = objects.hold(isPiece(run.runId), "answer"), ending = writer.end();
  await closed.reached;
  try {
    const [source] = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.runId));
    const first = source!.payload!.prpEvent as PrpEvent;
    const event = { ...first, sourceEventId: `${first.sourceInstanceId}:2`, sourceSeq: 2, payload: { kind: "agentMessage", text: "outside" } };
    const canonical = JSON.stringify(event, (_key, value) => value && typeof value === "object" && !Array.isArray(value)
      ? Object.fromEntries(Object.keys(value).sort().map(key => [key, value[key]])) : value);
    await db.transaction(async tx => {
      const [row] = await tx.update(heartbeatRuns).set({ nextEventSeq: sql`${heartbeatRuns.nextEventSeq} + 1` })
        .where(eq(heartbeatRuns.id, run.runId)).returning({ next: heartbeatRuns.nextEventSeq });
      await tx.insert(heartbeatRunEvents).values({ companyId, agentId, runId: run.runId, seq: row!.next - 1, eventType: event.eventType,
        sourceEventId: event.sourceEventId, sourceInstanceId: event.sourceInstanceId, sourceSeq: 2, protocolSchemaVersion: 1,
        sourcePayloadSha256: sha256(canonical), payload: { prpEvent: event } });
    });
  } finally { closed.release(); }
  await ending;
  const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId));
  expect.soft(row).toMatchObject({ logBytes: null, logSha256: null, stdoutExcerpt: expect.stringContaining("original preview") });
  const { apiUrl, cookie } = reader;
  for (const phase of ["before", "after"]) {
    const detail = await fetch(`${apiUrl}/api/heartbeat-runs/${run.runId}`, { headers: { cookie, origin: apiUrl } });
    expect.soft(detail.status, phase).toBe(200);
    expect.soft((await detail.json() as { stdoutExcerpt: string }).stdoutExcerpt).toEqual(expect.stringContaining("original preview"));
    expect((await read(run.runId)).events).toEqual([1, 2]);
  }
}, 120_000);

it("guard: never sends a later diagnostic or close when a write fails", async () => {
  const run = await startRun(), writer = await run.start();
  const refused = objects.refuse(isPiece(run.runId));
  await writer.tell({ do: "line", text: "refused\n" });
  await expect(writer.tell({ do: "drain" })).rejects.toThrow("AccessDenied");
  await refused;
  const count = objects.writes(run.runId);
  await writer.tell({ do: "line", text: "not allowed now\n" });
  await expect(writer.tell({ do: "drain" })).rejects.toThrow("AccessDenied");
  await writer.end();
  expect(objects.writes(run.runId)).toBe(count);
  expect((await rowOf(run.runId)).logBytes).toBeNull();
  expect(pieces(run.runId).map(p => p.head.kind)).toEqual(["claim"]);
}, 120_000);

it("guard: reopens only the size seen before checking for a closed file", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emit("first");
  await writer.end("finish", true);
  const row = await rowOf(run.runId);
  await writer.emit("later");
  const marker = objects.hold(r => r.method === "HEAD" && r.key === closedFile(run.runId));
  const reading = read(run.runId);
  await marker.reached;
  const bytes = row.logBytes! + 1;
  try {
    await db.update(heartbeatRuns).set({ logBytes: bytes }).where(eq(heartbeatRuns.id, run.runId));
  } finally { marker.release(); }
  await reading.catch(() => undefined);
  expect((await rowOf(run.runId)).logBytes).toBe(bytes);
  expect(pieces(run.runId).map(p => p.head.kind)).toEqual(["claim", "lines", "close"]);
}, 120_000);

it("guard: gives up the recorded size before the repair can send a claim", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emit("first");
  await writer.end("finish", true);
  const seal = await rowOf(run.runId);
  await writer.emit("later");
  const held = objects.hold(isPiece(run.runId));
  const reading = read(run.runId);
  try {
    expect(await Promise.race([held.reached.then(() => "put"), reading.then(() => "no put")])).toBe("put");
    const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId));
    expect(row).toMatchObject({ logBytes: null, logSha256: null, lastOutputBytes: seal.logBytes });
  } finally { held.release(); }
  expect((await reading).events).toEqual([1, 2]);
}, 120_000);

it("guard: a finished tail restores a smaller seal and keeps its original preview", async () => {
  const run = await startRun(), writer = await run.start();
  await writer.emit("retained preview");
  await writer.end();
  const row = await rowOf(run.runId);
  const { head, key, digest } = pieces(run.runId).at(-1)!;
  const extra = Buffer.from('{"chunk":"after the preview"}\n');
  const extension = pack({ ...head, kind: "lines", number: 4, lines: 1, previous: digest, sha256: sha256(extra),
    end: head.end + extra.length, earlier: [[3, head.end], [2, head.end]] }, extra);
  const total = head.end + extra.length;
  const sum = sha256(Buffer.concat([...pieces(run.runId).map(p => p.lines), extra]));
  await putFixture(FILES, key.slice(0, -1) + "4", extension);
  await putFixture(FILES, key.slice(0, -1) + "5", pack({ ...head, number: 5, kind: "final", previous: sha256(extension),
    start: total, end: total, firstLine: head.firstLine + 1, earlier: [[4, total]], logSha256: sum }));
  const before = objects.writes(run.runId);
  expect((await page(run.runId)).content).toContain("after the preview");
  expect(await rowOf(run.runId)).toEqual({ ...row, logBytes: total, logSha256: sum });
  const { apiUrl, cookie } = reader;
  const answer = await fetch(`${apiUrl}/api/heartbeat-runs/${run.runId}`, { headers: { cookie, origin: apiUrl } });
  expect((await answer.json() as { stdoutExcerpt: string }).stdoutExcerpt).toContain("retained preview");
  expect(objects.writes(run.runId)).toBe(before);
}, 120_000);

const bothForms = [["numbered pieces", inPieces as Record<string, string>], ["today's form", {} as Record<string, string>]] as const;
const firstWrite = (runId: string) => ({ method, key }: StoreRequest) => method === "PUT" && key.includes(runId);
const rowNames = async (runId: string) => (await rowOf(runId)).logStore;

it.each(bothForms)("%s: a start stops before its first line when its run's content was deleted meanwhile", async (_form, env) => {
  const run = await startRun(), held = objects.hold(firstWrite(run.runId), "answer");
  const start = run.start({ env });
  await held.reached;
  try { await db.update(heartbeatRuns).set({ resultJson: { contentDeletedAt: new Date().toISOString() } }).where(eq(heartbeatRuns.id, run.runId)); }
  finally { held.release(); }
  await expect.soft(start).rejects.toThrow("run_log_content_deleted");
  expect.soft(await rowNames(run.runId)).toBeNull();
  if (env.PAPERCLIP_RUN_LOG_PIECES) expect(pieces(run.runId).map(({ head }) => head.kind)).toEqual(["claim"]);
  else expect(JSON.parse(objects.bytes(objects.keys().find(key => key.includes(run.runId) && key.endsWith("/head.json"))!)!.toString("utf8"))).toMatchObject({ end: 0, closed: false });
}, 120_000);

it.each([1, 0])("today's form: a start goes on only if the log holds what the row counts (%s more)", async more => {
  const run = await startRun(), writer = await run.start({ env: {} });
  await writer.emit("before");
  await writer.tell({ do: "drain" });
  await writer.kill();
  const { content } = await read(run.runId), bytes = Buffer.byteLength(content);
  expect(bytes).toBeGreaterThan(0);
  await db.update(heartbeatRuns).set({ lastOutputBytes: bytes + more }).where(eq(heartbeatRuns.id, run.runId));
  const next = run.start({ env: {}, takeover: true });
  if (more) await expect.soft(next).rejects.toThrow("run_log_missing_bytes");
  else await (await next).kill();
  // Refused or not, the log stays open, and a person can still read it.
  expect((await read(run.runId)).content).toBe(content);
  const head = objects.keys().find(key => key.includes(run.runId) && key.endsWith("/head.json"))!;
  expect(JSON.parse(objects.bytes(head)!.toString("utf8"))).toMatchObject({ end: bytes, closed: false });
}, 120_000);

/** Another server's lease for this run waits, after its foreign key has locked the run's row, until the test lets it commit. */
async function holdLeaseCommit(runId: string) {
  const gate = Math.floor(Math.random() * 1e9), own = createDb(database.connectionString, { maxConnections: 1 });
  await own.execute(sql.raw(`select pg_advisory_lock(${gate})`));
  await db.execute(sql.raw(`create function hold_lease() returns trigger language plpgsql as $$ begin perform pg_advisory_xact_lock(${gate}); return null; end $$`));
  await db.execute(sql.raw(`create trigger zz_hold_lease after insert or update on native_run_finalizations for each row
    when (new.run_id = '${runId}') execute function hold_lease()`));
  let open = false;
  const release = async () => { if (!open) { open = true; await own.execute(sql.raw(`select pg_advisory_unlock(${gate})`)); } };
  onTestFinished(async () => { await release(); await own.$client.end({ timeout: 0 }); await db.execute(sql.raw("drop function if exists hold_lease cascade")); });
  return release;
}
const waitsFor = (query: string, event: string) => expect.poll(async () => ((await db.execute(sql`select count(*)::int as n from pg_stat_activity
  where wait_event_type = 'Lock' and wait_event = ${event} and query ilike ${query}`)) as unknown as { n: number }[])[0]!.n, { timeout: 60_000 }).toBeGreaterThan(0);

it.each(bothForms.flatMap(([form, env]) => (["none", "own"] as const).map(lease => [form, lease === "none" ? "first" : "next", env, lease] as const)))(
  "%s: a start stops when another server's %s lease of the run commits while it waits for the run's row", async (_form, _lease, env, lease) => {
  const run = await startRun(), claim = objects.hold(firstWrite(run.runId), "answer");
  const start = run.start({ env, lease });
  const refused = expect.soft(start).rejects.toThrow("run_log_writer_authority_lost");
  await claim.reached;
  const letCommit = await holdLeaseCommit(run.runId);
  const looks = objects.hold(req => Boolean(req.listPrefix?.includes(run.runId)) || (req.method === "GET" && req.key.includes(run.runId)));
  const taking = run.start({ env, takeover: true });
  await waitsFor("%native_run_finalizations%", "advisory");
  claim.release();
  await waitsFor(lease === "none" ? "%heartbeat_runs%" : "%native_run_finalizations%", "transactionid");
  await letCommit();
  await refused;
  expect.soft(await rowNames(run.runId)).toBeNull();
  looks.release();
  const next = await taking;
  await next.emit("from the server that has the run");
  await next.end();
  expect((await read(run.runId)).events).toEqual([1]);
  if (env.PAPERCLIP_RUN_LOG_PIECES) await expectWholeLog(run);
}, 120_000);
