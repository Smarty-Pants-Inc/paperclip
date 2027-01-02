// Fork-only: the log of an ended run is closed only when it holds every committed event of the run, once and in order.
//
// The processes are real ones. A controller process owns the run and writes its log (fixtures/run-log-end-controller.fork.ts), the real
// API routes serve it from another process. They share PostgreSQL, with every migration. The log goes through the real S3 provider to an
// object store on the loopback interface, behind a door that can refuse a request, as S3 does, or hold it.
import { fork, type ChildProcess } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, request as httpRequest } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it as vitestIt, onTestFinished } from "vitest";
import { inParts } from "../__tests__/helpers/test-parts.fork.js";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRunEvents, heartbeatRuns,
  instanceUserRoles, issues, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import type { EndControllerCommand } from "../__tests__/fixtures/run-log-end-controller.fork.js";
import { startLoopbackObjectStore } from "../__tests__/helpers/loopback-object-store.fork.js";
import type { PrpEvent } from "../vendor/paperclip-runner/index.js";

const it = inParts(vitestIt, 2);

const BUCKET = "run-log-closed-whole";
type Refusal = { method: string; matches: (key: string) => boolean; once: boolean; met: () => void; until?: Promise<void>; missing?: boolean };

/** Passes every request on to the object store, except the ones that a test wants refused, or held for a while. */
async function startDoor(target: string) {
  const refusals = new Set<Refusal>();
  const server = createServer(async (req, res) => {
    const refusal = [...refusals].find(({ method, matches }) => method === req.method && matches(req.url!));
    if (refusal?.until) {
      refusals.delete(refusal);
      refusal.met();
      await refusal.until;
    } else if (refusal) {
      if (refusal.once) refusals.delete(refusal);
      req.resume().once("end", () => {
        res.writeHead(refusal.missing ? 404 : 403, { "content-type": "application/xml" });
        res.end(refusal.missing ? "<Error><Code>NoSuchKey</Code></Error>" :
          "<Error><Code>AccessDenied</Code><Message>provider_detail_marker</Message></Error>");
        refusal.met();
      });
      return;
    }
    const { host: _host, ...headers } = req.headers;
    req.pipe(httpRequest(new URL(req.url!, target), { method: req.method, headers }, answer => {
      res.writeHead(answer.statusCode!, answer.headers);
      answer.pipe(res);
    }).once("error", () => res.destroy()));
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  return {
    endpoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    refuse(refusal: Pick<Refusal, "method" | "matches" | "missing"> & { once?: boolean }) {
      let met!: () => void, count = 0;
      const reached = new Promise<void>(resolve => { met = resolve; });
      const entry = { once: false, ...refusal, met() { count++; met(); } };
      refusals.add(entry);
      return { reached, get count() { return count; }, lift: () => { refusals.delete(entry); } };
    },
    /** The next such request arrives at the store only after `release`. */
    hold(request: Pick<Refusal, "method" | "matches">) {
      let met!: () => void, release!: () => void;
      const reached = new Promise<void>(resolve => { met = resolve; });
      const until = new Promise<void>(resolve => { release = resolve; });
      refusals.add({ ...request, once: true, met, until });
      return { reached, release };
    },
    async close() { server.closeAllConnections(); await new Promise<void>(resolve => server.close(() => resolve())); },
  };
}

const root = await mkdtemp(path.join(tmpdir(), "run-log-closed-whole-"));
const objects = await startLoopbackObjectStore(BUCKET);
const door = await startDoor(objects.endpoint);
const environment = {
  AWS_ACCESS_KEY_ID: "fixture-access-key", AWS_SECRET_ACCESS_KEY: "fixture-secret-key", AWS_EC2_METADATA_DISABLED: "true",
  BETTER_AUTH_SECRET: randomUUID(), PAPERCLIP_HOME: root, PAPERCLIP_CONFIG: path.join(root, "config.json"), PAPERCLIP_DISABLE_CWD_ENV_FILE: "true",
  PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: BUCKET, PAPERCLIP_STORAGE_S3_REGION: "us-east-1",
  PAPERCLIP_STORAGE_S3_ENDPOINT: door.endpoint, PAPERCLIP_STORAGE_S3_PREFIX: "fixture", PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
};
const companyId = randomUUID(), agentId = randomUUID(), person = randomUUID();
let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
const off = { PAPERCLIP_REPAIR_CLOSED_RUN_LOGS: "false" };
const readers: ChildProcess[] = [];
let reader: { apiUrl: string; cookie: string }, otherReader: typeof reader;

async function startReader(userId: string, env: Record<string, string>) {
  await db.insert(authUsers).values({ id: userId, name: "Reader", email: `${userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  await db.insert(instanceUserRoles).values({ userId, role: "instance_admin" });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
  const api = startProcess("../__tests__/fixtures/run-log-reader-api.fork.ts", { RUN_LOG_API_DATABASE_URL: database.connectionString, ...env });
  readers.push(api);
  const { apiUrl } = await answer(api) as { apiUrl: string };
  api.send({ signIn: userId });
  const { cookie } = await answer(api) as { cookie: string };
  return { apiUrl, cookie, close: () => stopReader(api) };
}

async function stopReader(api: ChildProcess) {
  if (api.exitCode !== null || api.signalCode !== null) return;
  const exited = once(api, "exit");
  api.send("close");
  await exited;
}

beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("run-log-closed-whole-");
  db = createDb(database.connectionString);
  await db.insert(companies).values({ id: companyId, name: "Logs", issuePrefix: "LOG" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
  reader = await startReader(person, {});
  otherReader = await startReader(randomUUID(), off);
}, 3 * EMBEDDED_POSTGRES_TEST_TIMEOUT_MS); // One startup budget each for PostgreSQL and the two API processes.

afterAll(async () => {
  for (const api of readers) await stopReader(api);
  await db?.$client.end({ timeout: 0 });
  await database?.cleanup();
  await door.close();
  await objects.close();
  await rm(root, { recursive: true, force: true });
});

/** One of the server's processes, from its TypeScript source. */
function startProcess(file: string, env: Record<string, string>, capture = false) {
  return fork(fileURLToPath(new URL(file, import.meta.url)), { execArgv: ["--import", import.meta.resolve("tsx")],
    stdio: ["ignore", capture ? "pipe" : "ignore", "inherit", "ipc"], env: { ...process.env, ...environment, LOG_LEVEL: "fatal", ...env } });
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

type Shape = { eventType: string; payload: Record<string, unknown> };
const text = (part: string): Shape => ({ eventType: "item.delta", payload: { kind: "agentMessage", text: `${part} 再開 ${"x".repeat(300)}` } });
/** A command as long as the event schema allows. In the log its short token is a longer mark, so the saved record is over that limit. */
const longCommand = (): Shape => ({ eventType: "tool.execution.started", payload: {
  schema: "paperclip.tool.execution.v1", executionId: "toolu_fixture", name: "bash", namespace: null, operation: "unknown", transport: "builtin",
  status: "running", output: "", outputBytes: 0, outputDigest: `sha256:${createHash("sha256").update("").digest("hex")}`, outputTruncated: false,
  durationMs: null, exitCode: null, progress: null, readOnly: null, target: null, subject: "MY_TOKEN=abc run ".padEnd(4000, "y") } });

async function startRun() {
  const runId = randomUUID(), issueId = randomUUID();
  await db.insert(issues).values({ id: issueId, companyId, title: "Work", responsibleUserId: person, assigneeAgentId: agentId, status: "in_progress" });
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, scopeKind: "issue", status: "running", runtimeMode: "native", nativeIssueId: issueId,
    startedAt: new Date(), contextSnapshot: { issueId } });
  const binding = { companyId, runId, issueId, agentId, sessionId: randomUUID(), sourceInstanceId: randomUUID(),
    controlPlaneSourceInstanceId: randomUUID(), completionContractId: randomUUID(), completionContractSha256: "fixture" };
  let sent = 0;
  async function controller({ takeover = false, exportsEvents = true, capture = false, env = {} } = {}) {
    const child = startProcess("../__tests__/fixtures/run-log-end-controller.fork.ts", {
      ...env, ...(capture ? { NODE_ENV: "production", PAPERCLIP_LOG_LEVEL: "warn" } : {}),
      RUN_LOG_CONTROLLER: JSON.stringify({ databaseUrl: database.connectionString, runId, binding, takeover, exportsEvents }) }, capture);
    let output = "";
    child.stdout?.setEncoding("utf8").on("data", chunk => { output += chunk; });
    const exited = Promise.all([once(child, "exit"), child.stdout && once(child.stdout, "end")]);
    onTestFinished(async () => { child.kill("SIGKILL"); await exited; });
    await answer(child);
    let commands = 0;
    const waiting = new Map<number, (reply: { error?: string }) => void>();
    child.on("message", (reply: { id: number; error?: string }) => { waiting.get(reply.id)?.(reply); waiting.delete(reply.id); });
    const tell = async (command: EndControllerCommand) => {
      const id = ++commands;
      const reply = await new Promise<{ error?: string }>(resolve => { waiting.set(id, resolve); child.send({ id, command }); });
      if (reply.error) throw new Error(reply.error);
    };
    return {
      get output() { return output; },
      emit: async (shape: Shape) => {
        sent++;
        await tell({ do: "event", event: { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceInstanceId: binding.sourceInstanceId,
          sourceEventId: `${binding.sourceInstanceId}:${sent}`, sourceSeq: sent, sourceKind: "runner", runId, normalizedSessionId: binding.sessionId,
          turnId: "turn-1", itemId: "item-1", priority: 2, emittedAt: new Date().toISOString(), ...shape } as PrpEvent });
      },
      line: (line: string) => tell({ do: "line", text: line }),
      /** Ends the run. With `stays`, the process lives on, as a server does. */
      async end(outcome: "finish" | "fail" = "finish", stays = false) {
        await tell({ do: outcome });
        if (stays) return;
        child.disconnect();
        await exited;
      },
      async kill() { child.kill("SIGKILL"); await exited; },
    };
  }
  const isSegment = (key: string) => key.includes(`/${runId}/`) && /\/objects\/[a-f0-9]{64}(?:\?|$)/.test(key);
  return {
    runId, controller, isSegment,
    get sent() { return sent; },
    /** The first controller writes these events to the log, and is killed. The next one reads that log before it adds to it. */
    async firstControllerDies(shapes: Shape[]) {
      const first = await controller();
      for (const shape of shapes.slice(0, -1)) await first.emit(shape);
      const written = objects.publications(runId).at(-1)?.end ?? 0;
      await first.emit(shapes.at(-1)!);
      await objects.published(runId, ({ end }) => end > written);
      await first.kill();
    },
  };
}

/** A log that its own writer began is closed without reading it again. Another server that takes the run over reads what the first one
 * wrote when it ends the log, so only such an end can fail on a read. Returns that server, once it writes itself. */
async function takenOver(run: Awaited<ReturnType<typeof startRun>>, first: { kill(): Promise<void> }, options: { env?: Record<string, string> } = {}) {
  await first.kill();
  const written = objects.publications(run.runId).at(-1)!.end;
  const second = await run.controller({ ...options, takeover: true });
  await second.line("[paperclip-runner] taken over\n");
  await objects.published(run.runId, ({ end }) => end > written);
  return second;
}

const endOf = async (runId: string) => (await db.select({ status: heartbeatRuns.status, logBytes: heartbeatRuns.logBytes, logSha256: heartbeatRuns.logSha256 })
  .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
/** What the run's own page says went wrong with its log. */
const warnings = async (runId: string) => (await db.select({ level: heartbeatRunEvents.level, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
  .where(eq(heartbeatRunEvents.runId, runId))).filter(({ level }) => level === "warn").map(({ payload }) => payload?.reason);

/** The run's row, and its log as a person reads it, through the server's own route. */
async function ended(runId: string, { apiUrl, cookie } = reader) {
  let content = "", offset: number | undefined = 0;
  while (offset !== undefined) {
    const response: Response = await fetch(`${apiUrl}/api/heartbeat-runs/${runId}/log?offset=${offset}&limitBytes=1000000`,
      { headers: { cookie, origin: apiUrl } });
    if (!response.ok) throw new Error(`the log could not be read: ${response.status} ${await response.text()}`);
    const page = await response.json() as { content: string; nextOffset?: number };
    content += page.content;
    offset = page.nextOffset;
  }
  const chunks = content.trim().split("\n").map(line => (JSON.parse(line) as { chunk: string }).chunk);
  return { row: await endOf(runId), content, bytes: Buffer.byteLength(content), sha256: createHash("sha256").update(content).digest("hex"),
    events: chunks.filter(chunk => chunk.includes('"paperclip.prp.event"')).map(chunk => (JSON.parse(chunk) as { event: PrpEvent }).event.sourceSeq) };
}
const all = (count: number) => Array.from({ length: count }, (_, index) => index + 1);

const whole = (status: string, log: { bytes: number; sha256: string }) => ({ status, logBytes: log.bytes, logSha256: log.sha256 });
it("closes a whole log after one read fails while another controller takes the run over", async () => {
  const run = await startRun();
  await run.firstControllerDies(all(5).map(n => text(`before ${n}`)));
  const read = door.refuse({ method: "GET", matches: run.isSegment, once: true });
  const second = await run.controller({ takeover: true });
  await read.reached;
  // The run goes on, and its log catches up long before the end: a later event tries again.
  const before = objects.publications(run.runId).at(-1)!.end;
  while (objects.publications(run.runId).at(-1)!.end === before) await second.emit(text("after"));
  await second.end();
  const log = await ended(run.runId);
  expect(log.events).toEqual(all(run.sent));
  expect(log.row).toEqual(whole("succeeded", log));
}, 120_000);

it.each([["finish", "succeeded"], ["fail", "failed"]] as const)("closes a whole log when the failure is not tried again before the run ends (%s)", async (outcome, status) => {
  const run = await startRun();
  await run.firstControllerDies(all(5).map(n => text(`before ${n}`)));
  const read = door.refuse({ method: "GET", matches: run.isSegment, once: true });
  const second = await run.controller({ takeover: true });
  await read.reached;
  await second.emit(text("the last"));
  await second.end(outcome);
  const log = await ended(run.runId);
  expect(log.events).toEqual(all(6));
  expect(log.row).toEqual(whole(status, log));
}, 120_000);

it("takes over a log in which redaction made a record longer than the event schema allows", async () => {
  const run = await startRun();
  await run.firstControllerDies([text("before"), longCommand(), text("between")]);
  const second = await run.controller({ takeover: true });
  for (const n of all(10)) await second.emit(text(`after ${n}`));
  await second.end();
  expect(await warnings(run.runId)).toEqual([]);
  const log = await ended(run.runId);
  expect(log.content).toContain("MY_TOKEN=***REDACTED***");
  expect(log.events).toEqual(all(13));
  expect(log.row).toEqual(whole("succeeded", log));
}, 120_000);

it("ends whole after one write is refused in the middle of a run", async () => {
  const run = await startRun();
  const controller = await run.controller();
  await controller.emit(text("before"));
  await objects.published(run.runId, ({ end }) => end > 0);
  const write = door.refuse({ method: "PUT", matches: run.isSegment, once: true });
  await controller.emit(text("refused"));
  await write.reached;
  for (const n of all(10)) await controller.emit(text(`after ${n}`));
  await controller.end();
  const log = await ended(run.runId);
  expect(log.events).toEqual(all(12));
  // The run's short preview shows the refused event too, once.
  const [row] = await db.select({ stdoutExcerpt: heartbeatRuns.stdoutExcerpt }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId));
  expect(row!.stdoutExcerpt!.split("refused 再開")).toHaveLength(2);
}, 120_000);

it.each(["an event", "only a diagnostic line"])("adds an event that was committed while the log closed, and one after it, at the next read (%s in the log)", async (logged) => {
  const run = await startRun();
  const controller = await run.controller();
  if (logged === "an event") await controller.emit(text("before"));
  else await controller.line("[paperclip-runner] a line before any event\n");
  await objects.published(run.runId, ({ end }) => end > 0);
  const closing = door.hold({ method: "PUT", matches: key => key.includes(`/${run.runId}/head.json`) });
  const end = controller.end("finish", true);
  await closing.reached;
  await controller.emit(text("while the log closed"));
  closing.release();
  await end;
  const closed = await endOf(run.runId);
  const log = await ended(run.runId);
  expect(log.events).toEqual(all(run.sent));
  expect(createHash("sha256").update(Buffer.from(log.content).subarray(0, closed.logBytes!)).digest("hex")).toBe(closed.logSha256);
  await controller.emit(text("after the end"));
  expect((await ended(run.runId)).events).toEqual(all(run.sent));
  // The log is whole now, so another read changes nothing.
  const [row, writes] = [await endOf(run.runId), objects.writes(run.runId)];
  const again = await ended(run.runId);
  expect(again.events).toEqual(all(run.sent));
  expect(again.row).toEqual(row);
  expect(row.logBytes).toBe(again.bytes);
  expect(objects.writes(run.runId)).toBe(writes);
}, 120_000);

it("leaves a log open that it cannot complete, and a later read completes it", async () => {
  const run = await startRun();
  await run.firstControllerDies(all(5).map(n => text(`before ${n}`)));
  const reads = door.refuse({ method: "GET", matches: run.isSegment });
  const second = await run.controller({ takeover: true });
  for (const n of all(10)) await second.emit(text(`after ${n}`));
  await second.end("finish", true);
  expect(await warnings(run.runId)).toContain("native_log_short_at_run_end");
  expect(await endOf(run.runId)).toEqual({ status: "succeeded", logBytes: null, logSha256: null });
  expect(objects.publications(run.runId).some(({ closed }) => closed)).toBe(false);
  await expect(ended(run.runId)).rejects.toThrow("the log could not be read");
  expect((await endOf(run.runId)).logBytes).toBeNull();
  reads.lift();
  const log = await ended(run.runId);
  expect(log.events).toEqual(all(15));
  expect((await endOf(run.runId)).logBytes).toBe(log.bytes);
  // The controller of the run has nothing left that could notice this event.
  await second.emit(text("after the read"));
  expect((await ended(run.runId)).events).toEqual(all(16));
}, 120_000);

it("completes a log that was closed short, by adding the missing events at its end", async () => {
  const run = await startRun();
  await run.firstControllerDies([text("before"), longCommand(), text("between")]);
  const second = await run.controller({ takeover: true, exportsEvents: false });
  await second.line("[paperclip-runner] a line of the second controller\n");
  for (const n of all(40)) await second.emit(text(`after ${n}`));
  await second.end();
  const short = await endOf(run.runId);
  expect(objects.publications(run.runId).at(-1)).toMatchObject({ end: short.logBytes, closed: true });
  const rowsBefore = await runEvents(run.runId);

  // Two pages open at once: both get the whole log, and no event is in it twice.
  const [log, other] = await Promise.all([ended(run.runId), ended(run.runId)]);
  expect(log.events).toEqual(all(run.sent));
  expect(other.content).toBe(log.content);
  expect(log.bytes).toBeGreaterThan(short.logBytes!);
  expect(createHash("sha256").update(Buffer.from(log.content).subarray(0, short.logBytes!)).digest("hex")).toBe(short.logSha256);
  expect((await runEvents(run.runId)).filter(row => row.payload?.reason !== "native_log_reopened")).toEqual(rowsBefore);
  expect(await endOf(run.runId)).toEqual({ status: "succeeded", logBytes: log.bytes, logSha256: null });
}, 120_000);

it("completes a short log also when its reader leaves", async () => {
  const run = await startRun();
  await run.firstControllerDies(all(3).map(n => text(`before ${n}`)));
  const second = await run.controller({ takeover: true, exportsEvents: false });
  for (const n of all(40)) await second.emit(text(`after ${n}`));
  await second.end();
  const { logBytes } = await endOf(run.runId);
  const adding = door.hold({ method: "PUT", matches: run.isSegment });
  const abort = new AbortController();
  const { apiUrl, cookie } = reader;
  const read = fetch(`${apiUrl}/api/heartbeat-runs/${run.runId}/log?offset=0&limitBytes=1000000`, { headers: { cookie, origin: apiUrl }, signal: abort.signal });
  await adding.reached;
  abort.abort();
  await expect(read).rejects.toThrow();
  adding.release();
  await objects.published(run.runId, ({ end, closed }) => closed && end > logBytes!);
  expect((await ended(run.runId)).events).toEqual(all(run.sent));
}, 120_000);

async function closedRun() {
  const run = await startRun();
  const controller = await run.controller();
  await controller.emit(text("before close"));
  await controller.end("finish", true);
  const closed = await endOf(run.runId);
  expect(closed.logSha256).toBeTruthy();
  return { ...run, controller, closed };
}

const runEvents = (runId: string) => db.select().from(heartbeatRunEvents)
  .where(eq(heartbeatRunEvents.runId, runId)).orderBy(heartbeatRunEvents.seq);
const reopenings = async (runId: string) => (await runEvents(runId)).filter(row => row.payload?.reason === "native_log_reopened");

/** The earlier head format did not store a source cursor. The records and the seal are identical. */
async function withoutCursor() {
  const run = await closedRun();
  const { key } = objects.publications(run.runId).at(-1)!;
  const url = `${objects.endpoint}/${BUCKET}/${key}`;
  const head = await (await fetch(url)).json() as Record<string, unknown>;
  expect(head.sourceCursor).toBeGreaterThan(0);
  delete head.sourceCursor;
  expect((await fetch(url, { method: "PUT", body: JSON.stringify(head) })).ok).toBe(true);
  return run;
}

it("checks a whole log without a cursor only once, even across readers and a restart", async () => {
  const { runId } = await withoutCursor();
  // Warm one process with a non-final page before the other process verifies the old log.
  const { apiUrl, cookie } = reader;
  const page = await fetch(`${apiUrl}/api/heartbeat-runs/${runId}/log?offset=0&limitBytes=64`, { headers: { cookie, origin: apiUrl } });
  expect((await page.json() as { nextOffset?: number }).nextOffset).toBeGreaterThan(0);
  const peer = await startReader(randomUUID(), {});
  const first = await ended(runId, peer);
  await peer.close();
  expect(first.events).toEqual([1]);
  const writes = objects.writes(runId), rows = await runEvents(runId);
  const fresh = await startReader(randomUUID(), {});
  try {
    for (const api of [reader, fresh, reader]) expect((await ended(runId, api)).content).toBe(first.content);
  } finally { await fresh.close(); }
  expect(await reopenings(runId)).toHaveLength(1);
  expect(objects.writes(runId)).toBe(writes);
  expect(await runEvents(runId)).toEqual(rows);
}, 120_000 + 2 * EMBEDDED_POSTGRES_TEST_TIMEOUT_MS); // Includes two cold API starts.

it.each([false, true])("restores the digest after verifying an unchanged log without a cursor (first read refused: %s)", async denied => {
  const { runId, closed, isSegment } = await withoutCursor();
  if (denied) {
    const refusal = door.refuse({ method: "GET", matches: isSegment, once: true });
    expect((await ended(runId)).row.logBytes).toBeNull();
    expect(refusal.count).toBe(1);
  }
  const verified = await ended(runId);
  expect(whole("succeeded", verified)).toEqual(closed);
  expect(verified.row).toEqual(closed);
  expect(await reopenings(runId)).toHaveLength(1);
}, 120_000);

it("adds a late event on the next read of a verified log without a cursor and then makes no writes", async () => {
  const { runId, controller, closed } = await withoutCursor();
  const first = await ended(runId);
  await controller.emit(text("late after verification"));
  const log = await ended(runId);
  expect(log.events).toEqual([1, 2]);
  expect(log.content.startsWith(first.content)).toBe(true);
  expect(log.row).toMatchObject({ logBytes: log.bytes, logSha256: null });
  const writes = objects.writes(runId), rows = await runEvents(runId);
  expect(await ended(runId)).toEqual(log);
  expect(objects.writes(runId)).toBe(writes);
  expect(await runEvents(runId)).toEqual(rows);
  expect((await reopenings(runId)).map(row => row.payload?.oldLogSha256)).toEqual([closed.logSha256, closed.logSha256]);
}, 120_000);

it("completes an already short log without a cursor in one reopening", async () => {
  const { runId, controller, closed } = await withoutCursor();
  await controller.emit(text("missing before the first read"));
  const log = await ended(runId);
  expect(log.events).toEqual([1, 2]);
  expect(createHash("sha256").update(Buffer.from(log.content).subarray(0, closed.logBytes!)).digest("hex")).toBe(closed.logSha256);
  expect(log.row).toMatchObject({ logBytes: log.bytes, logSha256: null });
  const writes = objects.writes(runId);
  expect(await ended(runId)).toEqual(log);
  expect(objects.writes(runId)).toBe(writes);
  expect(await reopenings(runId)).toHaveLength(1);
}, 120_000);

it("keeps a good digest when the store reports a missing head once", async () => {
  const { runId, closed } = await closedRun();
  const writes = objects.writes(runId);
  const missing = door.refuse({ method: "GET", matches: key => key.includes(`/${runId}/head.json`), once: true, missing: true });
  const log = await ended(runId);
  expect(missing.count).toBe(1);
  expect(log.sha256).toBe(closed.logSha256);
  expect(log.row).toEqual(closed);
  expect(objects.writes(runId)).toBe(writes);
  expect(await reopenings(runId)).toEqual([]);
}, 120_000);

it("finds the first late event after completing a diagnostic-only log", async () => {
  const run = await startRun();
  const starter = await run.controller();
  await starter.line("[paperclip-runner] diagnostic only\n");
  await objects.published(run.runId, ({ end }) => end > 0);
  const controller = await takenOver(run, starter);
  // Losing the digest read leaves the size unknown. The first page completes the log with no native events.
  const denied = door.refuse({ method: "GET", matches: run.isSegment, once: true });
  await controller.end("finish", true);
  expect(denied.count).toBe(1);
  expect((await endOf(run.runId)).logBytes).toBeNull();
  const first = await ended(run.runId);
  expect(first.events).toEqual([]);
  expect(first.row.logBytes).toBe(first.bytes);
  await controller.emit(text("first source row"));
  expect((await ended(run.runId)).events).toEqual([1]);
  expect((await ended(run.runId)).events).toEqual([1]);
}, 120_000);

it("uses only a fixed failure code in the completion warning", async () => {
  const run = await startRun();
  await run.firstControllerDies([text("before")]);
  const denied = door.refuse({ method: "GET", matches: run.isSegment });
  const second = await run.controller({ takeover: true, capture: true });
  await denied.reached;
  await second.emit(text("after"));
  await second.end();
  denied.lift();
  expect(await warnings(run.runId)).toContain("native_log_short_at_run_end");
  const warning = second.output.split("\n").find(line => line.includes("the log lacks committed events"));
  expect(warning).toContain('"failure":"native_run_log_export_failed"');
  expect(second.output).not.toContain("provider_detail_marker");
}, 120_000);

it.each(["head", "segment"])("backs off across page reads and processes when the store refuses a %s write", async kind => {
  const { runId, controller, isSegment } = await closedRun();
  await controller.emit(text("missing"));
  const denied = door.refuse({ method: "PUT", matches: kind === "head" ? key => key.includes(`/${runId}/head.json`) : isSegment });
  try {
    const prefix = await ended(runId);
    expect(prefix.events).toEqual([1]);
    expect(prefix.row.logBytes).toBeNull();
    const attempts = denied.count, writes = objects.writes(runId);
    expect(attempts).toBeGreaterThan(0);
    for (const page of [reader, otherReader, reader]) expect((await ended(runId, page)).content).toBe(prefix.content);
    expect(denied.count).toBe(attempts);
    expect(objects.writes(runId)).toBe(writes);
  } finally { denied.lift(); }
}, 120_000);

it("records the old seal and both cursors just once when two readers reopen the same log", async () => {
  const { runId, controller, closed, isSegment } = await closedRun();
  await controller.emit(text("after close"));
  const before = await runEvents(runId);
  const [first, last] = before.filter(row => row.sourceEventId !== null);
  const adding = door.hold({ method: "PUT", matches: isSegment });
  const pages = Promise.all([ended(runId), ended(runId)]);
  await adding.reached;
  const open = await endOf(runId);
  const receipts = await reopenings(runId);
  adding.release();
  const [log, other] = await pages;
  expect(open).toMatchObject({ logBytes: null, logSha256: null });
  expect(receipts).toMatchObject([{
    companyId, runId, agentId, eventType: "lifecycle", stream: "system", sourceEventId: null,
    payload: { oldLogBytes: closed.logBytes, oldLogSha256: closed.logSha256, lastLoggedSeq: first!.seq, newestSourceSeq: last!.seq },
  }]);
  expect(log.events).toEqual([1, 2]);
  expect(other.content).toBe(log.content);
  const writes = objects.writes(runId);
  expect((await ended(runId)).content).toBe(log.content);
  expect(objects.writes(runId)).toBe(writes);
  expect(await runEvents(runId)).toEqual([...before, ...receipts]);
}, 120_000);

it("can disable closed-log comparison without disabling completion or open-log recovery", async () => {
  const run = await startRun();
  await run.firstControllerDies([text("before")]);
  const denied = door.refuse({ method: "GET", matches: run.isSegment, once: true });
  const second = await run.controller({ takeover: true, env: off });
  await denied.reached;
  await second.emit(text("before end"));
  await second.end("finish", true);
  const closed = await endOf(run.runId);
  await second.emit(text("late"));
  const writes = objects.writes(run.runId);
  const prefix = await ended(run.runId, otherReader);
  expect(prefix.events).toEqual([1, 2]);
  expect(closed).toEqual(whole("succeeded", prefix));
  expect(objects.writes(run.runId)).toBe(writes);
  expect(await reopenings(run.runId)).toEqual([]);
  expect((await ended(run.runId)).events).toEqual([1, 2, 3]);

  const open = await startRun();
  const starter = await open.controller({ env: off });
  await starter.emit(text("open"));
  await objects.published(open.runId, ({ end }) => end > 0);
  const writer = await takenOver(open, starter, { env: off });
  door.refuse({ method: "GET", matches: open.isSegment, once: true });
  await writer.end();
  expect((await endOf(open.runId)).logBytes).toBeNull();
  const recovered = await ended(open.runId, otherReader);
  expect(recovered.events).toEqual([1]);
  expect(recovered.row.logBytes).toBe(recovered.bytes);
}, 120_000);
