// Fork-only: the log of an ended run is closed only when it holds every committed event of the run, once and in order.
//
// The processes are real ones. A controller process owns the run and writes its log (fixtures/run-log-end-controller.fork.ts), the real
// API routes serve it, and the operator's repair runs as its own process. They share PostgreSQL, with every migration. The log goes
// through the real S3 provider to an object store on the loopback interface, behind a door that can refuse a request, as S3 does.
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
type Refusal = { method: string; status: 403 | 404; matches: (key: string) => boolean; once: boolean; met: () => void };

/** Passes every request on to the object store, except the ones that a test wants refused. */
async function startDoor(target: string) {
  const refusals = new Set<Refusal>();
  const server = createServer((req, res) => {
    const refusal = [...refusals].find(({ method, matches }) => method === req.method && matches(req.url!));
    if (refusal) {
      if (refusal.once) refusals.delete(refusal);
      req.resume().once("end", () => {
        res.writeHead(refusal.status, { "content-type": "application/xml" });
        res.end(`<Error><Code>${refusal.status === 404 ? "NoSuchKey" : "AccessDenied"}</Code></Error>`);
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
    refuse(refusal: Pick<Refusal, "method" | "status" | "matches"> & { once?: boolean }) {
      let met!: () => void;
      const reached = new Promise<void>(resolve => { met = resolve; });
      const entry = { once: false, ...refusal, met };
      refusals.add(entry);
      return { reached, lift: () => { refusals.delete(entry); } };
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
  api = startProcess("../__tests__/fixtures/run-log-reader-api.fork.ts", [], { RUN_LOG_API_DATABASE_URL: database.connectionString });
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
function startProcess(file: string, args: string[], env: Record<string, string>, stdout: "ignore" | "pipe" = "ignore") {
  return fork(fileURLToPath(new URL(file, import.meta.url)), args, { execArgv: ["--import", import.meta.resolve("tsx")],
    stdio: ["ignore", stdout, "inherit", "ipc"], env: { ...process.env, ...environment, LOG_LEVEL: "fatal", ...env } });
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
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, scopeKind: "issue", status: "running", runtimeMode: "native",
    startedAt: new Date(), contextSnapshot: { issueId } });
  const binding = { companyId, runId, issueId, agentId, sessionId: randomUUID(), sourceInstanceId: randomUUID(),
    controlPlaneSourceInstanceId: randomUUID(), completionContractId: randomUUID(), completionContractSha256: "fixture" };
  let sent = 0;
  async function controller({ takeover = false, exportsEvents = true } = {}) {
    const child = startProcess("../__tests__/fixtures/run-log-end-controller.fork.ts", [], {
      RUN_LOG_CONTROLLER: JSON.stringify({ databaseUrl: database.connectionString, runId, binding, takeover, exportsEvents }) });
    const exited = once(child, "exit");
    onTestFinished(async () => { child.kill("SIGKILL"); await exited; });
    await answer(child);
    let commands = 0;
    const tell = async (command: EndControllerCommand) => {
      child.send({ id: ++commands, command });
      const reply = await answer(child) as { result?: unknown; error?: string };
      if (reply.error) throw new Error(reply.error);
      return reply.result;
    };
    return {
      emit: async (shape: Shape) => {
        sent++;
        await tell({ do: "event", event: { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceInstanceId: binding.sourceInstanceId,
          sourceEventId: `${binding.sourceInstanceId}:${sent}`, sourceSeq: sent, sourceKind: "runner", runId, normalizedSessionId: binding.sessionId,
          turnId: "turn-1", itemId: "item-1", priority: 2, emittedAt: new Date().toISOString(), ...shape } as PrpEvent });
      },
      line: (line: string) => tell({ do: "line", text: line }),
      async finish() {
        const { warnings } = await tell({ do: "finish" }) as { warnings: string[] };
        child.disconnect();
        await exited;
        return warnings;
      },
      async kill() { child.kill("SIGKILL"); await exited; },
    };
  }
  const isSegment = (key: string) => key.includes(`/${runId}/`) && /\/objects\/[a-f0-9]{64}(?:\?|$)/.test(key);
  return {
    runId, controller, isSegment,
    get sent() { return sent; },
    /** The first controller dies after its last write reached the store, and before that write's proof did. */
    async firstControllerDies(shapes: Shape[]) {
      const first = await controller();
      const proof = door.refuse({ method: "GET", status: 404, matches: key => key.includes(`/${runId}/`) && key.includes("source-prefix-proof") });
      for (const shape of shapes) await first.emit(shape);
      const written = objects.publications(runId).at(-1)?.end ?? 0;
      await objects.published(runId, ({ end }) => end > written);
      await first.kill();
      return proof;
    },
  };
}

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
  const [row] = await db.select({ logBytes: heartbeatRuns.logBytes, logSha256: heartbeatRuns.logSha256 }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  return { row: row!, content, bytes: Buffer.byteLength(content), sha256: createHash("sha256").update(content).digest("hex"),
    events: chunks.filter(chunk => chunk.includes('"paperclip.prp.event"')).map(chunk => (JSON.parse(chunk) as { event: PrpEvent }).event.sourceSeq) };
}
const all = (count: number) => Array.from({ length: count }, (_, index) => index + 1);

it("closes a whole log after one read fails while another controller takes the run over", async () => {
  const run = await startRun();
  await run.firstControllerDies(all(5).map(n => text(`before ${n}`)));
  const read = door.refuse({ method: "GET", status: 403, matches: run.isSegment, once: true });
  const second = await run.controller({ takeover: true });
  await read.reached;
  // The run goes on, and its log catches up long before the end: a later event tries again.
  const before = objects.publications(run.runId).at(-1)!.end;
  while (objects.publications(run.runId).at(-1)!.end === before) await second.emit(text("after"));
  await second.finish();
  const log = await ended(run.runId);
  expect(log.events).toEqual(all(run.sent));
  expect(log.row).toEqual({ logBytes: log.bytes, logSha256: log.sha256 });
}, 120_000);

it("closes a whole log when the failure is not tried again before the run ends", async () => {
  const run = await startRun();
  await run.firstControllerDies(all(5).map(n => text(`before ${n}`)));
  const read = door.refuse({ method: "GET", status: 403, matches: run.isSegment, once: true });
  const second = await run.controller({ takeover: true });
  await read.reached;
  await second.emit(text("the last"));
  await second.finish();
  const log = await ended(run.runId);
  expect(log.events).toEqual(all(6));
  expect(log.row).toEqual({ logBytes: log.bytes, logSha256: log.sha256 });
}, 120_000);

it("takes over a log in which redaction made a record longer than the event schema allows", async () => {
  const run = await startRun();
  await run.firstControllerDies([text("before"), longCommand(), text("between")]);
  const second = await run.controller({ takeover: true });
  for (const n of all(10)) await second.emit(text(`after ${n}`));
  expect(await second.finish()).toEqual([]);
  const log = await ended(run.runId);
  expect(log.content).toContain("MY_TOKEN=***REDACTED***");
  expect(log.events).toEqual(all(13));
  expect(log.row).toEqual({ logBytes: log.bytes, logSha256: log.sha256 });
}, 120_000);

it("ends whole after one write is refused in the middle of a run", async () => {
  const run = await startRun();
  const controller = await run.controller();
  await controller.emit(text("before"));
  await objects.published(run.runId, ({ end }) => end > 0);
  const write = door.refuse({ method: "PUT", status: 403, matches: run.isSegment, once: true });
  await controller.emit(text("refused"));
  await write.reached;
  for (const n of all(10)) await controller.emit(text(`after ${n}`));
  await controller.finish();
  expect((await ended(run.runId)).events).toEqual(all(12));
}, 120_000);

it("leaves a log open that it cannot complete, and the next read completes it", async () => {
  const run = await startRun();
  await run.firstControllerDies(all(5).map(n => text(`before ${n}`)));
  const reads = door.refuse({ method: "GET", status: 403, matches: run.isSegment });
  const second = await run.controller({ takeover: true });
  for (const n of all(10)) await second.emit(text(`after ${n}`));
  expect(await second.finish()).toContain("native_log_short_at_run_end");
  const [row] = await db.select({ logBytes: heartbeatRuns.logBytes, logSha256: heartbeatRuns.logSha256 }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId));
  expect(row).toEqual({ logBytes: null, logSha256: null });
  expect(objects.publications(run.runId).some(({ closed }) => closed)).toBe(false);
  reads.lift();
  const log = await ended(run.runId);
  expect(log.events).toEqual(all(15));
  expect((await ended(run.runId)).row.logBytes).toBe(log.bytes);
}, 120_000);

it("repairs a log that was closed short, by adding the missing events at its end", async () => {
  const run = await startRun();
  await run.firstControllerDies([text("before"), longCommand(), text("between")]);
  const second = await run.controller({ takeover: true, exportsEvents: false });
  await second.line("[paperclip-runner] a line of the second controller\n");
  for (const n of all(40)) await second.emit(text(`after ${n}`));
  await second.finish();
  const short = await ended(run.runId);
  // The takeover itself still wrote the events that were there when it looked.
  const missing = run.sent - short.events.length;
  expect(missing).toBeGreaterThan(0);
  expect(short.events).toEqual(all(run.sent - missing));
  expect(short.row).toEqual({ logBytes: short.bytes, logSha256: short.sha256 });

  const repair = async (...args: string[]) => {
    const child = startProcess("../maintenance/repair-run-log.fork.ts", [...args, run.runId], { DATABASE_URL: database.connectionString }, "pipe");
    let printed = "";
    child.stdout!.setEncoding("utf8").on("data", part => { printed += part as string; });
    const [code] = await once(child, "close") as [number];
    return { code, ...JSON.parse(printed) as Record<string, unknown> };
  };
  const rows = () => db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.runId)).orderBy(heartbeatRunEvents.seq);
  const rowsBefore = await rows();
  expect(await repair()).toMatchObject({ code: 2, state: "short", missingEvents: missing, bytes: short.bytes, sha256: short.sha256 });
  expect(await ended(run.runId)).toEqual(short);

  expect(await repair("--apply")).toMatchObject({ code: 0, state: "repaired", missingEvents: 0 });
  const log = await ended(run.runId);
  expect(log.events).toEqual(all(run.sent));
  expect(log.content.startsWith(short.content)).toBe(true);
  expect(log.row).toEqual({ logBytes: log.bytes, logSha256: log.sha256 });
  expect(await rows()).toEqual(rowsBefore);
  expect(await repair("--apply")).toMatchObject({ code: 0, state: "whole", bytes: log.bytes });
}, 180_000);
