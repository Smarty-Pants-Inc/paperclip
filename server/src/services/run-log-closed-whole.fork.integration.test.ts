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
import { afterAll, beforeAll, expect, it, onTestFinished } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRunEvents, heartbeatRuns,
  instanceUserRoles, issues, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import type { EndControllerCommand } from "../__tests__/fixtures/run-log-end-controller.fork.js";
import { startLoopbackObjectStore } from "../__tests__/helpers/loopback-object-store.fork.js";
import type { PrpEvent } from "../vendor/paperclip-runner/index.js";

const BUCKET = "run-log-closed-whole";
type Refusal = { method: string; matches: (key: string) => boolean; once: boolean; met: () => void; until?: Promise<void> };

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
        res.writeHead(403, { "content-type": "application/xml" });
        res.end("<Error><Code>AccessDenied</Code></Error>");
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
    refuse(refusal: Pick<Refusal, "method" | "matches"> & { once?: boolean }) {
      let met!: () => void;
      const reached = new Promise<void>(resolve => { met = resolve; });
      const entry = { once: false, ...refusal, met };
      refusals.add(entry);
      return { reached, lift: () => { refusals.delete(entry); } };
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
let api: ChildProcess;
let apiUrl: string, cookie: string;

beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("run-log-closed-whole-");
  db = createDb(database.connectionString);
  await db.insert(companies).values({ id: companyId, name: "Logs", issuePrefix: "LOG" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
  await db.insert(authUsers).values({ id: person, name: "Reader", email: `${person}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  await db.insert(instanceUserRoles).values({ userId: person, role: "instance_admin" });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
  api = startProcess("../__tests__/fixtures/run-log-reader-api.fork.ts", { RUN_LOG_API_DATABASE_URL: database.connectionString });
  ({ apiUrl } = await answer(api) as { apiUrl: string });
  api.send({ signIn: person });
  ({ cookie } = await answer(api) as { cookie: string });
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

afterAll(async () => {
  if (api?.exitCode === null) {
    const exited = once(api, "exit");
    api.send("close");
    await exited;
  }
  await db?.$client.end({ timeout: 0 });
  await database?.cleanup();
  await door.close();
  await objects.close();
  await rm(root, { recursive: true, force: true });
});

/** One of the server's processes, from its TypeScript source. */
function startProcess(file: string, env: Record<string, string>) {
  return fork(fileURLToPath(new URL(file, import.meta.url)), { execArgv: ["--import", import.meta.resolve("tsx")],
    stdio: ["ignore", "ignore", "inherit", "ipc"], env: { ...process.env, ...environment, LOG_LEVEL: "fatal", ...env } });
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
  async function controller({ takeover = false, exportsEvents = true } = {}) {
    const child = startProcess("../__tests__/fixtures/run-log-end-controller.fork.ts", {
      RUN_LOG_CONTROLLER: JSON.stringify({ databaseUrl: database.connectionString, runId, binding, takeover, exportsEvents }) });
    const exited = once(child, "exit");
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

const endOf = async (runId: string) => (await db.select({ status: heartbeatRuns.status, logBytes: heartbeatRuns.logBytes, logSha256: heartbeatRuns.logSha256 })
  .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
/** What the run's own page says went wrong with its log. */
const warnings = async (runId: string) => (await db.select({ level: heartbeatRunEvents.level, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
  .where(eq(heartbeatRunEvents.runId, runId))).filter(({ level }) => level === "warn").map(({ payload }) => payload?.reason);

/** The run's row, and its log as a person reads it, through the server's own route. */
async function ended(runId: string) {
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
  const rows = () => db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.runId)).orderBy(heartbeatRunEvents.seq);
  const rowsBefore = await rows();

  // Two pages open at once: both get the whole log, and no event is in it twice.
  const [log, other] = await Promise.all([ended(run.runId), ended(run.runId)]);
  expect(log.events).toEqual(all(run.sent));
  expect(other.content).toBe(log.content);
  expect(log.bytes).toBeGreaterThan(short.logBytes!);
  expect(createHash("sha256").update(Buffer.from(log.content).subarray(0, short.logBytes!)).digest("hex")).toBe(short.logSha256);
  expect(await rows()).toEqual(rowsBefore);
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
  const reader = new AbortController();
  const read = fetch(`${apiUrl}/api/heartbeat-runs/${run.runId}/log?offset=0&limitBytes=1000000`, { headers: { cookie, origin: apiUrl }, signal: reader.signal });
  await adding.reached;
  reader.abort();
  await expect(read).rejects.toThrow();
  adding.release();
  await objects.published(run.runId, ({ end, closed }) => closed && end > logBytes!);
  expect((await ended(run.runId)).events).toEqual(all(run.sent));
}, 120_000);
