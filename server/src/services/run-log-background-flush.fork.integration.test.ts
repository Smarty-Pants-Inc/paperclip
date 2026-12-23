// Fork-only: a run that nobody watches writes its log to the object store at a longer interval, and loses nothing by it.
//
// Every process here is a real one. A controller process owns the run and writes its log (fixtures/run-log-controller.fork.ts).
// Another is the API server, with the real routes and the real page socket (fixtures/run-log-api-server.fork.ts). They share
// PostgreSQL, with every migration, and hear of each other only through its notifications. The log goes through the real S3 provider
// to an object store on the loopback interface, which records when more of the log became readable and counts the requests.
import { fork, type ChildProcess } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, request } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { setInterval as cadence } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { eq, sql } from "drizzle-orm";
import { WebSocket } from "ws";
import { afterAll, beforeAll, describe, expect, it, onTestFinished } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRunEvents, heartbeatRuns, instanceUserRoles, issues,
  startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { DATABASE_WORK_CHANNEL } from "@paperclipai/db/work-signals";
import type { ControllerCommand } from "../__tests__/fixtures/run-log-controller.fork.js";
import { startLoopbackObjectStore } from "../__tests__/helpers/loopback-object-store.fork.js";
import type { PrpEvent } from "../vendor/paperclip-runner/index.js";

const SHORT_MS = 1_000, LONG_MS = 30_000;
const BUCKET = "run-log-background";

const root = await mkdtemp(path.join(tmpdir(), "run-log-background-"));
const objects = await startLoopbackObjectStore(BUCKET);
const environment = {
  AWS_ACCESS_KEY_ID: "fixture-access-key", AWS_SECRET_ACCESS_KEY: "fixture-secret-key", AWS_EC2_METADATA_DISABLED: "true",
  BETTER_AUTH_SECRET: randomUUID(), PAPERCLIP_HOME: root, PAPERCLIP_CONFIG: path.join(root, "config.json"), PAPERCLIP_DISABLE_CWD_ENV_FILE: "true",
  PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: BUCKET,
  PAPERCLIP_STORAGE_S3_REGION: "us-east-1", PAPERCLIP_STORAGE_S3_ENDPOINT: objects.endpoint, PAPERCLIP_STORAGE_S3_PREFIX: "fixture",
  PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
};
const companyId = randomUUID(), agentId = randomUUID();
const primary = { companyId, agentId };
let person: string;
let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let api: ChildProcess;
let apiUrl: string, cookie: string;

/** One of the server's processes, from its TypeScript source. */
function startProcess(file: string, env: Record<string, string>) {
  return fork(fileURLToPath(new URL(`../__tests__/fixtures/${file}`, import.meta.url)), { execArgv: ["--import", import.meta.resolve("tsx")],
    stdio: ["ignore", "ignore", "inherit", "ipc"], env: { ...process.env, ...environment, LOG_LEVEL: "error", ...env } });
}
async function answer<T>(child: ChildProcess): Promise<T> {
  const ended = new AbortController();
  try {
    return await Promise.race([
      once(child, "message", { signal: ended.signal }).then(([message]) => message as T),
      once(child, "exit", { signal: ended.signal }).then(([code]) => { throw new Error(`the process ended early (${String(code)})`); }),
    ]);
  } finally { ended.abort(); }
}

beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("run-log-background-");
  db = createDb(database.connectionString);
  await db.insert(companies).values({ id: companyId, name: "Logs", issuePrefix: "LOG" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

/** The API server of a group of tests, with the same setting as its controllers. */
function withApiServer(backgroundMs?: number) {
  beforeAll(async () => {
    person = randomUUID();
    await db.insert(authUsers).values({ id: person, name: "Reader", email: `${person}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(instanceUserRoles).values({ userId: person, role: "instance_admin" });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    api = startProcess("run-log-api-server.fork.ts", { RUN_LOG_API_DATABASE_URL: database.connectionString,
      ...(backgroundMs === undefined ? {} : { PAPERCLIP_RUN_LOG_BACKGROUND_FLUSH_MS: String(backgroundMs) }) });
    ({ apiUrl } = await answer<{ apiUrl: string }>(api));
    api.send({ signIn: person });
    ({ cookie } = await answer<{ cookie: string }>(api));
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    if (api.exitCode !== null) return;
    const exited = once(api, "exit");
    api.send("close");
    await exited;
  }, 60_000);
}

afterAll(async () => {
  await db?.$client.end({ timeout: 0 });
  await database?.cleanup();
  await objects.close();
  await rm(root, { recursive: true, force: true });
});

/** What each harness's driver reports for a turn: a session, streamed text, tool calls and the end. */
const captured = JSON.parse(readFileSync(new URL("../__tests__/fixtures/native-plan-write-events.json", import.meta.url), "utf8")) as {
  captures: Array<{ provider: string; events: Array<{ eventType: string; payload: { prpEvent: { payload: Record<string, unknown> } } }> }>;
};
type Shape = { eventType: string; payload: Record<string, unknown> };
const text = (part: string): Shape => ({ eventType: "item.delta", payload: { kind: "agentMessage", text: `${part} 再開 ${"x".repeat(300)}` } });
const digest = (output: string) => `sha256:${createHash("sha256").update(output).digest("hex")}`;
const piTool = (state: string, status: string, output: string): Shape => ({ eventType: `tool.execution.${state}`, payload: {
  schema: "paperclip.tool.execution.v1", executionId: "toolu_fixture", name: "bash", namespace: null, operation: "unknown", transport: "builtin",
  status, output, outputBytes: Buffer.byteLength(output), outputDigest: digest(output), outputTruncated: false, durationMs: null, exitCode: null,
  progress: null, readOnly: null, target: null } });
const harnesses: Record<string, Shape[]> = {
  Pi: [text("reading"), piTool("started", "running", ""), piTool("progressed", "running", "a\n"), piTool("completed", "completed", "a\nb\n")],
  // The retained captures replace each string by "fixture"; the schema wants a real digest.
  ...Object.fromEntries(captured.captures.map(({ provider, events }) => [provider, [text("planning"), ...events.map(event => {
    const { payload } = event.payload.prpEvent;
    return { eventType: event.eventType, payload: "outputDigest" in payload ? { ...payload, outputDigest: digest("fixture") } : payload };
  })]])),
};

async function startRun(options: { chat?: boolean; tenant?: { companyId: string; agentId: string } } = {}) {
  const { companyId, agentId } = options.tenant ?? primary;
  const runId = randomUUID(), issueId = randomUUID();
  await db.insert(issues).values({ id: issueId, companyId, title: "Work", responsibleUserId: person, assigneeAgentId: agentId, status: "in_progress" });
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, scopeKind: "issue", status: "running", runtimeMode: "native",
    startedAt: new Date(), contextSnapshot: { issueId } });
  const binding = { companyId, runId, issueId, agentId, sessionId: randomUUID(), sourceInstanceId: randomUUID(),
    controlPlaneSourceInstanceId: randomUUID(), completionContractId: randomUUID(), completionContractSha256: "fixture" };
  let sent = 0;
  const event = (shape: Shape): PrpEvent => {
    sent++;
    return { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceInstanceId: binding.sourceInstanceId, sourceEventId: `${binding.sourceInstanceId}:${sent}`,
      sourceSeq: sent, sourceKind: "runner", runId, normalizedSessionId: binding.sessionId, turnId: "turn-1", itemId: "item-1",
      priority: 2, emittedAt: new Date().toISOString(), ...shape } as PrpEvent;
  };
  async function controller(settings: { backgroundMs?: number; endpoint?: string; deaf?: boolean; others?: Array<typeof binding> } = {}) {
    const child = startProcess("run-log-controller.fork.ts", {
      ...(settings.endpoint ? { PAPERCLIP_STORAGE_S3_ENDPOINT: settings.endpoint } : {}),
      ...(settings.backgroundMs === undefined ? {} : { PAPERCLIP_RUN_LOG_BACKGROUND_FLUSH_MS: String(settings.backgroundMs) }),
      RUN_LOG_CONTROLLER: JSON.stringify({ databaseUrl: database.connectionString, runId, binding, chat: options.chat, deaf: settings.deaf, others: settings.others }),
    });
    const answers = new Map<number, (answer: { at: number; result?: unknown; error?: string }) => void>();
    let commands = 0;
    const exited = once(child, "exit");
    onTestFinished(async () => { child.kill("SIGKILL"); await exited; });
    await answer(child);
    child.on("message", (message: { id: number; at: number; result?: unknown; error?: string }) => {
      answers.get(message.id)?.(message);
      answers.delete(message.id);
    });
    const tell = async (command: ControllerCommand) => {
      const id = ++commands;
      const reply = await new Promise<{ at: number; result?: unknown; error?: string }>(resolve => {
        answers.set(id, resolve);
        child.send({ id, command });
      });
      if (reply.error) throw new Error(reply.error);
      return reply;
    };
    return {
      tell,
      emit: (shape: Shape) => tell({ do: "event", event: event(shape) }),
      async finish(endAll = false) {
        const { result } = await tell({ do: "finish", endAll });
        child.disconnect();
        await exited;
        return result as { bytes: number; sha256: string };
      },
      async kill() { child.kill("SIGKILL"); await exited; },
    };
  }
  return { runId, issueId, binding, event, controller };
}

/** A gate on the real HTTP path. Pass every byte through; the test can hold a
 * publication until the intended input or page has actually arrived. */
async function gateUploads(runId: string, beforePut: (head: boolean) => Promise<void>) {
  const proxy = createServer(async (req, res) => {
    const target = new URL(req.url!, objects.endpoint);
    if (req.method === "PUT" && target.pathname.includes(`/${runId}/`)) {
      await beforePut(target.pathname.endsWith("/head.json"));
    }
    const upstream = request(target, { method: req.method, headers: req.headers }, reply => {
      res.writeHead(reply.statusCode!, reply.headers);
      reply.pipe(res);
    });
    upstream.on("error", () => res.destroy());
    req.pipe(upstream);
  });
  proxy.listen(0, "127.0.0.1");
  await once(proxy, "listening");
  onTestFinished(() => { proxy.close(); proxy.closeAllConnections(); });
  return `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
}

/** What a person reads: the run's log, through the server's own route. */
async function readLog(runId: string) {
  let content = "", offset = 0;
  for (;;) {
    const response = await fetch(`${apiUrl}/api/heartbeat-runs/${runId}/log?offset=${offset}&limitBytes=1000000`,
      { headers: { cookie, origin: apiUrl } });
    if (!response.ok) throw new Error(`the log could not be read: ${response.status} ${await response.text()}`);
    const page = await response.json() as { content: string; nextOffset?: number };
    content += page.content;
    if (page.nextOffset === undefined) break;
    offset = page.nextOffset;
  }
  const lines = content.trim() ? content.trim().split("\n").map(line => JSON.parse(line) as { stream: string; chunk: string; seq: number }) : [];
  return {
    sha256: createHash("sha256").update(content).digest("hex"),
    events: lines.filter(line => line.chunk.includes('"paperclip.prp.event"')).map(line => (JSON.parse(line.chunk) as { event: PrpEvent }).event),
    others: lines.filter(line => !line.chunk.includes('"paperclip.prp.event"')).map(line => line.chunk),
  };
}
const committedRows = (runId: string) => db.select({ seq: heartbeatRunEvents.sourceSeq }).from(heartbeatRunEvents)
  .where(eq(heartbeatRunEvents.runId, runId)).orderBy(heartbeatRunEvents.seq);

/** A page on the run's task, or an older client, which never names the runs it shows and receives them all. */
async function openPage(runId: string, options: { older?: boolean; company?: string; renewOnResync?: boolean } = {}) {
  const socket = new WebSocket(`${apiUrl.replace("http:", "ws:")}/api/companies/${options.company ?? companyId}/events/ws`,
    { headers: { origin: apiUrl, cookie } });
  onTestFinished(() => { socket.terminate(); });
  await once(socket, "open");
  const seen: Array<{ type: string; revision?: number; payload?: { runId?: string; seq?: number; chunk?: string; truncated?: boolean } }> = [];
  const waiting = new Set<() => void>();
  socket.on("message", data => { seen.push(JSON.parse(String(data)) as typeof seen[number]); for (const wake of [...waiting]) wake(); });
  socket.on("close", () => { for (const wake of [...waiting]) wake(); });
  const until = <T>(find: () => T | undefined) => new Promise<T>((resolve, reject) => {
    const check = () => {
      const found = find();
      if (found !== undefined) { waiting.delete(check); resolve(found); }
      else if (socket.readyState === WebSocket.CLOSED) {
        waiting.delete(check);
        reject(new Error("the live socket closed before delivery"));
      }
    };
    waiting.add(check);
    check();
  });
  const openedAt = Date.now();
  let revision = 0;
  let interests: string[] = [];
  const show = (runIds: string[]) => {
    interests = runIds;
    socket.send(JSON.stringify({ type: "live.interests", version: 1, revision: ++revision, runIds }));
  };
  // A current page renews its interests on a delivery gap. Only actual live
  // pieces count towards progress, never a history read or a subscription.
  if (options.renewOnResync) socket.on("message", () => {
    if (seen.at(-1)?.type === "live.resync") show(interests);
  });
  if (!options.older) {
    socket.send(JSON.stringify({ type: "live.hello", version: 1, capabilities: ["run-interests"] }));
    show([runId]);
    await until(() => seen.find(message => message.type === "live.subscribed"));
  }
  return { openedAt, until, show,
    async sync() {
      show(interests);
      await until(() => seen.find(m => m.type === "live.subscribed" && m.revision === revision));
    },
    row: (of: string, seq: number) => seen.find(message => message.type === "heartbeat.run.event"
      && message.payload?.runId === of && message.payload.seq === seq),
    logPieces: (of = runId) => seen.filter(message => message.type === "heartbeat.run.log" && message.payload?.runId === of) };
}

/** The cadence drives the input only. Delivery and persistence have their own observable signals. */
async function atRate(count: number, everyMs: number, send: (index: number) => Promise<unknown>) {
  let sent = 0;
  for await (const _ of cadence(everyMs)) {
    await send(sent++);
    if (sent === count) break;
  }
}

/** A run's own pace: a piece of output every 100 ms. */
async function stream(controller: Awaited<ReturnType<Awaited<ReturnType<typeof startRun>>["controller"]>>, pieces: number) {
  for (let piece = 0; piece < pieces; piece++) {
    await controller.emit(text(`piece ${piece}`));
    await new Promise<void>(resolve => setTimeout(resolve, 100));
  }
}

/** 12 seconds of output at 10 pieces a second. */
async function measure(backgroundMs?: number) {
  const run = await startRun();
  const controller = await run.controller({ backgroundMs });
  await stream(controller, 120);
  const summary = await controller.finish();
  const log = await readLog(run.runId);
  expect(log.events.map(event => event.sourceSeq)).toEqual(Array.from({ length: 120 }, (_, index) => index + 1));
  expect(log.sha256).toBe(summary.sha256);
  const open = objects.publications(run.runId).filter(publication => !publication.closed);
  return { writes: objects.writes(run.runId), requests: objects.requests(run.runId),
    gaps: open.slice(1).map((publication, index) => publication.at - open[index]!.at) };
}

/** 900 KB of output as fast as it goes, less than the 1 MiB at which every run writes at once: how many store writes. */
async function burst(backgroundMs?: number) {
  const run = await startRun();
  const controller = await run.controller({ backgroundMs });
  await Promise.all(Array.from({ length: 30 }, () => controller.emit({ eventType: "item.delta", payload: { kind: "agentMessage", text: "z".repeat(30_000) } })));
  await objects.published(run.runId, publication => publication.end > 900_000);
  await controller.finish();
  expect((await readLog(run.runId)).events.map(event => event.sourceSeq)).toEqual(Array.from({ length: 30 }, (_, index) => index + 1));
  return objects.writes(run.runId);
}

/** Two bursts, the second while the store is still busy with the first: count every object, not just heads. */
async function overlap(backgroundMs?: number) {
  const run = await startRun();
  objects.slowDown(run.runId, 125);
  const controller = await run.controller({ backgroundMs });
  const output = (count: number, bytes: number) => Promise.all(Array.from({ length: count }, () =>
    controller.emit({ eventType: "item.delta", payload: { kind: "agentMessage", text: "z".repeat(bytes) } })));
  const began = Date.now();
  const at = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, began + ms - Date.now()));
  await output(8, 28_000);
  await at(1_800);
  await output(2, 25_000);
  await output(27, 29_000);
  await at(2_500);
  await output(2, 25_000);
  await at(4_000);
  await controller.finish();
  expect((await readLog(run.runId)).events.map(event => event.sourceSeq)).toEqual(Array.from({ length: 39 }, (_, index) => index + 1));
  return objects.writes(run.runId);
}

describe("without the setting", () => {
  withApiServer();

  it("writes every run's log each second, and sends nothing about who watches", async () => {
    const listener = createDb(database.connectionString, { maxConnections: 1 });
    onTestFinished(() => listener.$client.end({ timeout: 0 }));
    const topics: string[] = [];
    await listener.$client.listen(DATABASE_WORK_CHANNEL, payload => { topics.push((JSON.parse(payload) as { topic: string }).topic); });
    const run = await startRun();
    const page = await openPage(run.runId), older = await openPage(run.runId, { older: true });
    const controller = await run.controller();
    await controller.emit(text("watched"));
    await Promise.all([page, older].map(client => client.until(() => client.logPieces()[0])));
    await readLog(run.runId);
    await controller.finish();
    const unset = await measure();
    expect(Math.min(...unset.gaps)).toBeLessThan(2 * SHORT_MS);
    expect(topics).toContain("live-events");
    expect(topics.filter(topic => topic === "run-log-watch")).toEqual([]);
  }, 120_000);
});

// The controller has the setting and waits: it serves pages as well, so it hears itself. The API server has not and says nothing, which is
// as good as a signal that is late or lost, for any length of time.
describe("without the setting on the process that holds the page", () => {
  withApiServer();

  // A marker on the same company socket, published after the controllers have exited, fences their last batch.
  // No timer can tell us how many of the pieces were really delivered.
  async function atExit(count: number, backgroundMs?: number) {
    const runs = await Promise.all(Array.from({ length: count }, () => startRun()));
    const marker = await startRun();
    const fence = await marker.controller();
    const page = await openPage(runs[0]!.runId, { older: true });
    const controllers = await Promise.all(runs.map(run => run.controller({ backgroundMs })));
    for (let piece = 0; piece < 30; piece++) {
      await Promise.all(controllers.map(controller => controller.emit(text("y".repeat(7_600)))));
      // These same 1.4 MB also travel *before* any log write as live event rows.
      // Keep that independent stream below the socket limit while filling the logs.
      // Do not pace their release: all six writers still close on the very next step.
      if (count > 1 && (piece + 1) % 10 === 0) {
        await Promise.all(runs.map(run => page.until(() => page.row(run.runId, piece + 1))));
      }
    }
    for (const run of runs) expect(objects.publications(run.runId)).toEqual([]);
    await Promise.all(controllers.map(controller => controller.finish()));
    await fence.emit(text("after"));
    await fence.finish();
    await page.until(() => page.logPieces(marker.runId)[0]);
    const counts = [];
    for (const run of runs) {
      const saved = (await readLog(run.runId)).events.map(event => event.sourceSeq);
      const live = page.logPieces(run.runId).map(piece => piece.payload!.seq);
      expect(saved).toEqual(Array.from({ length: 30 }, (_, i) => i + 1));
      counts.push(live.length);
      expect.soft(live).toEqual(saved);
    }
    console.info("pieces at controller exit", { backgroundMs, counts });
  }

  it("drains thirty pieces before controller exit", async () => {
    await atExit(1);
    await atExit(1, LONG_MS);
  }, 120_000);

  it("drains full logs when several runs end together", async () => {
    await atExit(6, LONG_MS);
  }, 120_000);

  it("delivers the second company's piece while the first log still waits", async () => {
    const tenant = { companyId: randomUUID(), agentId: randomUUID() };
    await db.insert(companies).values({ id: tenant.companyId, name: "Other", issuePrefix: "OTH" });
    await db.insert(agents).values({ id: tenant.agentId, companyId: tenant.companyId, name: "Worker", adapterType: "paperclip_runner" });
    await db.insert(companyMemberships).values({ companyId: tenant.companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    const busy = await startRun(), other = await startRun({ tenant });
    const a = await openPage(busy.runId, { older: true });
    const b = await openPage(other.runId, { older: true, company: tenant.companyId });
    const controller = await busy.controller({ backgroundMs: LONG_MS, others: [other.binding] });
    for (let i = 0; i < 90; i++) await controller.emit(text("a".repeat(1_700)));
    await controller.tell({ do: "event", event: other.event(text("b")) });
    await b.until(() => b.logPieces()[0]);
    const written = objects.publications(busy.runId).length;
    await a.until(() => a.logPieces()[89]);
    await controller.tell({ do: "server-shutdown" });
    await controller.finish();
    expect(written).toBe(0);
    expect(a.logPieces(other.runId)).toEqual([]);
    expect(b.logPieces(busy.runId)).toEqual([]);
    expect(b.logPieces().map(piece => piece.payload!.seq)).toEqual([1]);
    expect(a.logPieces().map(piece => piece.payload!.seq)).toEqual(Array.from({ length: 90 }, (_, i) => i + 1));
  }, 120_000);

  it("delivers every piece and end when one busy controller stops", async () => {
    const runs = await Promise.all(Array.from({ length: 28 }, () => startRun()));
    const controller = await runs[0]!.controller({ backgroundMs: LONG_MS, others: runs.slice(1).map(run => run.binding) });
    // Measure the sender at its destination, before socket backlog limits. These pieces
    // each fit in one packet. An independent notification after exit fences the count.
    const wire = createDb(database.connectionString, { maxConnections: 1 });
    onTestFinished(() => wire.$client.end({ timeout: 0 }));
    const received = new Map(runs.map(run => [run.runId, [] as Array<number | string>]));
    const fence = randomUUID();
    let passed!: () => void;
    const exited = new Promise<void>(resolve => { passed = resolve; });
    await wire.$client.listen(DATABASE_WORK_CHANNEL, raw => {
      const notice = JSON.parse(raw) as { topic: string; hints?: string[] };
      if (notice.topic === fence) passed();
      if (notice.topic !== "live-events") return;
      for (const packet of notice.hints ?? []) {
        for (const [kind, event] of JSON.parse(packet)[5]) {
          if (kind !== "f") continue;
          const list = received.get(event.payload.runId);
          if (event.type === "heartbeat.run.log") list?.push(event.payload.seq);
          if (event.type === "heartbeat.run.status") list?.push(event.payload.status);
        }
      }
    });
    // Spread the input across the short ticks. Releasing the logs all at once would
    // take over sixty full wire batches, even without the end notifications.
    const rounds = 70;
    await atRate(rounds * runs.length, 12, i =>
      controller.tell({ do: "event", event: runs[i % runs.length]!.event(text("s".repeat(4_600))) }));
    await controller.tell({ do: "server-shutdown" });
    await controller.finish(true);
    await db.execute(sql`select pg_notify(${DATABASE_WORK_CHANNEL}, ${JSON.stringify({ topic: fence })})`);
    await exited;
    const all = [...received.values()].flat();
    const live = all.filter(value => typeof value === "number").length;
    const ended = all.filter(value => value === "succeeded").length;
    console.info("one controller stopped", { live, expected: rounds * runs.length, ended });
    expect.soft(live).toBe(rounds * runs.length);
    expect.soft(ended).toBe(runs.length);
    const expected = [...Array.from({ length: rounds }, (_, i) => i + 1), "succeeded"];
    for (const list of received.values()) expect(list).toEqual(expected);
  }, 180_000);

  it("stores no extra objects across segment boundaries", async () => {
    // Each publication of a diagnostic on a separate run marks a short interval. The first
    // part fits the longer wait; the next part can carry it across a segment boundary.
    const clock = await startRun(), ticker = await clock.controller();
    let ticks = 0;
    async function play(parts: number[], backgroundMs?: number) {
      const run = await startRun();
      const controller = await run.controller({ backgroundMs });
      let sent = 0;
      for (const count of parts) {
        if (sent) {
          await ticker.tell({ do: "line", text: "tick\n" });
          ticks++;
          await objects.published(clock.runId, p => p === objects.publications(clock.runId)[ticks - 1]);
        }
        await Promise.all(Array.from({ length: count }, () => controller.emit(text("z".repeat(30_000)))));
        sent += count;
      }
      await controller.finish();
      expect((await readLog(run.runId)).events).toHaveLength(sent);
      return objects.writes(run.runId);
    }
    for (const parts of [[7, 24], [7, 30], [7, 30, 30], [7, 30, 30, 30, 13]]) {
      const off = await play(parts);
      const on = await play(parts, LONG_MS);
      console.info("segment boundary", { parts, off, on });
      expect.soft(on).toBeLessThanOrEqual(off);
    }
    await ticker.finish();
  }, 180_000);

  it("sends every piece live, in order, also to an older client that the controller never hears of", async () => {
    const run = await startRun();
    const older = await openPage(run.runId, { older: true });
    const controller = await run.controller({ backgroundMs: 6_000 });
    await stream(controller, 80);
    await controller.finish();
    await older.until(() => older.logPieces().find(piece => piece.payload!.seq === 80));
    expect(older.logPieces().map(piece => piece.payload!.seq)).toEqual(Array.from({ length: 80 }, (_, index) => index + 1));
  }, 120_000);

  it("sends the pieces of many runs live, though one write commits more of them than the queue between the processes holds", async () => {
    const runs = await Promise.all(Array.from({ length: 6 }, () => startRun()));
    const page = await openPage(runs[0]!.runId, { older: true });
    const controller = await runs[0]!.controller({ backgroundMs: 3_000, others: runs.slice(1).map(run => run.binding) });
    // 6 runs with 30 pieces of 8 KB each: 1.4 MB, committed by six writes at nearly the same time. The queue holds 1 MiB.
    for (let piece = 0; piece < 30; piece++) {
      await Promise.all(runs.map(run => controller.tell({ do: "event", event: run.event(text("y".repeat(7_600))) })));
    }
    for (const run of runs) await page.until(() => page.logPieces(run.runId).length === 30 ? true : undefined);
    for (const run of runs) expect(page.logPieces(run.runId).map(piece => piece.payload!.seq)).toEqual(Array.from({ length: 30 }, (_, index) => index + 1));
  }, 120_000);
});

// Losing a publisher can close legacy sockets. Give this takeover its own page server.
describe("takeover without a watch signal", () => {
  withApiServer();

  it("does not repeat early text on takeover or pass an earlier diagnostic", async () => {
    const run = await startRun();
    const page = await openPage(run.runId, { older: true });
    const controller = await run.controller({ backgroundMs: LONG_MS });
    await controller.tell({ do: "line", text: "first\n" });
    await controller.emit(text("second"));
    await page.until(() => page.logPieces().find(piece => piece.payload!.seq === 2));
    const written = objects.publications(run.runId).length;
    await controller.emit(text("third"));
    await page.until(() => page.logPieces().find(piece => piece.payload!.seq === 3));
    await controller.kill();
    expect(objects.publications(run.runId)).toHaveLength(written);
    const successor = await run.controller({ backgroundMs: LONG_MS });
    await successor.emit(text("fourth"));
    await successor.finish();
    await page.until(() => page.logPieces().find(piece => piece.payload!.seq === 4));
    const pieces = page.logPieces().map(piece => piece.payload!);
    expect(pieces.filter(piece => piece.chunk).map(piece => piece.seq)).toEqual([1, 2, 3, 4]);
    expect(pieces.filter(piece => !piece.chunk)).toMatchObject([{ seq: 3, truncated: true }]);
    expect((await readLog(run.runId)).events.map(event => event.sourceSeq)).toEqual([1, 2, 3]);
  }, 120_000);
});

describe("the log of a run that nobody watches", () => {
  withApiServer(LONG_MS);

  it("reaches the store at the longer interval, with fewer writes and the same bytes", async () => {
    const unset = await measure();
    const background = await measure(6_000);
    console.info("12 s of output at 10 pieces a second:", JSON.stringify({ unset, background }));
    expect(background.writes * 3).toBeLessThan(unset.writes);
    expect(background.requests * 3).toBeLessThan(unset.requests);
  }, 120_000);

  it.each([
    ["a line of the runner itself", { do: "line", text: "[paperclip-runner] transport mode=provider_ingress state=ready\n" }],
    ["a kind the store does not know", { do: "unknown-kind", text: "added later\n", sourceCursor: 2 }],
  ] as const)("does not wait with %s, which no committed row could give back", async (_name, command) => {
    const run = await startRun();
    const controller = await run.controller({ backgroundMs: LONG_MS });
    await controller.emit(text("first"));
    const { at } = await controller.tell(command);
    // What waited before it goes out with it.
    const published = await objects.published(run.runId, publication => publication.end > 0);
    expect(published.at - at).toBeLessThan(LONG_MS / 3);
    const log = await readLog(run.runId);
    expect([log.events.length, log.others.length]).toEqual([1, 1]);
    await controller.finish();
  }, 120_000);

  it("does not go on waiting once a process that serves pages falls silent", async () => {
    const run = await startRun();
    const controller = await run.controller({ backgroundMs: LONG_MS });
    const clock = await startRun(), ticker = await clock.controller();
    // One more server process, which the controller hears beside the ones that go on.
    const peer = startProcess("run-log-peer.fork.ts", { RUN_LOG_API_DATABASE_URL: database.connectionString, PAPERCLIP_RUN_LOG_BACKGROUND_FLUSH_MS: String(LONG_MS) });
    const exited = once(peer, "exit");
    onTestFinished(async () => { peer.kill("SIGKILL"); await exited; });
    await answer(peer);
    peer.kill("SIGKILL");
    await exited;
    const silentFrom = Date.now();
    // Observe fifteen ordinary writes on a separate run. Our piece should then be released by the
    // missing peer's lease, not spend a further thirty seconds waiting for its own deadline.
    let end = 0;
    for (let tick = 0; tick < 15; tick++) {
      await ticker.tell({ do: "line", text: "tick\n" });
      end = (await objects.published(clock.runId, publication => publication.end > end)).end;
    }
    await controller.emit(text("first"));
    const { at } = await objects.published(run.runId, publication => publication.end > 0);
    expect(at - silentFrom).toBeLessThan(LONG_MS + LONG_MS / 3);
    await ticker.finish();
    await controller.finish();
  }, 120_000);

  it("does not wait while more changes than one signal can name are on their way", async () => {
    const run = await startRun();
    const controller = await run.controller({ backgroundMs: LONG_MS });
    const page = await openPage(randomUUID());
    const { at } = await controller.emit(text("first"));
    for (let round = 0; round < 5; round++) page.show(Array.from({ length: 1_000 }, () => randomUUID()));
    expect((await objects.published(run.runId, publication => publication.end > 0)).at - at).toBeLessThan(LONG_MS / 3);
    await controller.finish();
  }, 120_000);

  it("does not wait in a process that cannot hear who watches", async () => {
    const run = await startRun();
    const controller = await run.controller({ backgroundMs: LONG_MS, deaf: true });
    const { at } = await controller.emit(text("first"));
    expect((await objects.published(run.runId, publication => publication.end > 0)).at - at).toBeLessThan(LONG_MS / 3);
    await controller.finish();
  }, 120_000);

  it("stores no extra objects for a steady stream of small records during uploads", async () => {
    async function play(backgroundMs?: number) {
      const run = await startRun(), controller = await run.controller({ backgroundMs });
      const clock = await startRun(), ticker = await clock.controller();
      objects.slowDown(run.runId, 50);
      // Start with a small batch that can skip a tick. Observe that tick on an ordinary writer.
      await controller.emit(text("first"));
      await ticker.tell({ do: "line", text: "tick\n" });
      await objects.published(clock.runId, publication => publication.end > 0);
      // Each PUT spans several arrivals. Count all the writes, including the last partial batch.
      const piece = { eventType: "item.delta", payload: { kind: "agentMessage", text: "x".repeat(2_000) } };
      await atRate(6_000, 10, () => controller.emit(piece));
      const summary = await controller.finish();
      await ticker.finish();
      const counts = { writes: objects.writes(run.runId), requests: objects.requests(run.runId) };
      const log = await readLog(run.runId);
      expect(log.events.map(event => event.sourceSeq)).toEqual(Array.from({ length: 6_001 }, (_, i) => i + 1));
      expect(log.sha256).toBe(summary.sha256);
      return counts;
    }
    const off = await play(), on = await play(LONG_MS);
    console.info("steady small records", JSON.stringify({ off, on }));
    expect(on.writes).toBeLessThanOrEqual(off.writes);
  }, 360_000);

  it("stores no extra objects for steady bursts across busy uploads", async () => {
    async function play(backgroundMs?: number) {
      const run = await startRun(), controller = await run.controller({ backgroundMs });
      objects.slowDown(run.runId, 100);
      await controller.emit(text("first"));
      // 20 bursts of about 424 KB, 1.2 s apart. The next burst overlaps a three-PUT upload.
      await atRate(20, 1_200, () => Promise.all(Array.from({ length: 14 }, () => controller.emit(text("z".repeat(30_000))))));
      await controller.finish();
      expect((await readLog(run.runId)).events).toHaveLength(281);
      return objects.writes(run.runId);
    }
    const off = await play(), on = await play(LONG_MS);
    console.info("steady bursts", { off, on });
    expect(on).toBeLessThanOrEqual(off);
  }, 240_000);

  it("gets new text on opening a busy controller without draining the other logs first", async () => {
    async function play(backgroundMs?: number) {
      const runs = await Promise.all(Array.from({ length: 20 }, () => startRun()));
      const first = runs[0]!;
      const controller = await first.controller({ backgroundMs, others: runs.slice(1).map(run => run.binding) });
      const clock = await startRun(), ticker = await clock.controller();
      const rounds = 36;
      await atRate(rounds * runs.length, 15, i =>
        controller.tell({ do: "event", event: runs[i % runs.length]!.event(text("p".repeat(7_600))) }));
      const page = await openPage(clock.runId);
      page.show([clock.runId, ...runs.map(run => run.runId)]);
      await Promise.all(runs.map(run => objects.published(run.runId, publication => publication.end > 0)));
      const start = Date.now();
      await controller.emit(text("after opening"));
      // Count entire short log intervals that get past this piece on the same page, not
      // elapsed seconds on the host. A congested page or slow store slows this clock too.
      const arrived = page.until(() => page.logPieces(first.runId).find(piece => piece.payload!.seq === rounds + 1));
      let ticks = 0;
      for (;;) {
        await ticker.tell({ do: "line", text: "tick\n" });
        if (await Promise.race([arrived.then(() => true), page.until(() => page.logPieces()[ticks]).then(() => false)])) break;
        ticks++;
      }
      const elapsed = Date.now() - start;
      await ticker.finish();
      await controller.tell({ do: "server-shutdown" });
      await controller.finish();
      return { ticks, elapsed };
    }
    const off = await play(), on = await play(LONG_MS);
    console.info("first new text", { off, on });
    expect(on.ticks).toBeLessThanOrEqual(off.ticks + 2);
  }, 180_000);

  it("shows new text to a joining page while the same run keeps filling uploads", async () => {
    async function play(backgroundMs?: number) {
      const run = await startRun(), clock = await startRun();
      // This load keeps a full segment arriving during each upload. If the
      // input falls behind on a busy host, keep the publication open for it.
      let sent = 0, streaming = false, need = 0, resume: (() => void) | undefined;
      let arrived!: () => void, release!: () => void;
      const uploading = new Promise<void>(resolve => { arrived = resolve; });
      const joined = new Promise<void>(resolve => { release = resolve; });
      const endpoint = await gateUploads(run.runId, async head => {
        if (!streaming) return;
        if (!head) {
          need ||= sent + 132; // 132 * 8,000 > 1 MiB
          arrived();
        } else if (need) {
          await joined;
          if (streaming && sent < need) await new Promise<void>(resolve => { resume = resolve; });
          need = 0;
          resume = undefined;
        }
      });
      const controller = await clock.controller({ backgroundMs, endpoint, others: [run.binding] });
      const send = (shape: Shape) => controller.tell({ do: "event", event: run.event(shape) });
      objects.slowDown(run.runId, 500);
      await send(text("first"));
      await controller.tell({ do: "line", text: "tick\n" });
      await objects.published(clock.runId, publication => publication.end > 0);

      const piece = { eventType: "item.delta", payload: { kind: "agentMessage", text: "x".repeat(8_000) } };
      sent = 1;
      streaming = true;
      const pump = (async () => {
        for await (const _ of cadence(10)) {
          if (!streaming) break;
          await send(piece);
          if (++sent >= need) resume?.();
        }
      })();
      async function observe() {
        // Join during an upload, not just after a publication when the writer may be idle.
        await uploading;
        await controller.emit(text("witness"));
        const page = await openPage(run.runId, { renewOnResync: true });
        page.show([run.runId, clock.runId]);
        // A piece sent before the controller hears the watch would give a false pass.
        // The other run's marker on this socket fences that notification.
        if (backgroundMs) await page.until(() => page.logPieces(clock.runId).find(p => p.payload?.chunk === ""));
        const through = sent + 1; // also exclude an input already in flight
        let end = objects.publications(run.runId).at(-1)?.end ?? 0;
        release();
        // Count actual publications, not seconds on the host. Keep feeding through
        // both the current and next upload, then three more and a socket fence.
        for (let i = 0; i < 5; i++) {
          end = (await objects.published(run.runId, publication => publication.end > end)).end;
        }
        await page.sync();
        const fresh = page.logPieces().filter(p => p.payload?.chunk && p.payload.seq! > through);
        return { through, sent, firstFresh: fresh[0]?.payload?.seq, fresh: fresh.length };
      }
      try {
        return await Promise.race([observe(), pump.then(() => { throw new Error("stream ended early"); })]);
      } finally {
        streaming = false;
        release();
        resume?.();
        await pump;
        await controller.finish(true);
      }
    }
    const off = await play(), on = await play(LONG_MS);
    console.info("joining a continuous stream", JSON.stringify({ off, on }));
    expect(off.fresh).toBeGreaterThan(0);
    expect(on.fresh).toBeGreaterThan(0);
  }, 240_000);

  it("makes a joining page reread the entire upload even with nothing waiting behind it", async () => {
    async function play(backgroundMs?: number) {
      const run = await startRun(), witness = await startRun();
      // Hold just the publication PUT at the wire, after the initial writer claim.
      // Nothing else is sent to this run until the page has read it twice.
      let armed = false, arrived!: () => void, release!: () => void;
      const uploading = new Promise<void>(resolve => { arrived = resolve; });
      const resume = new Promise<void>(resolve => { release = resolve; });
      const endpoint = await gateUploads(run.runId, async head => {
        if (!armed || !head) return;
        armed = false;
        arrived();
        await resume;
      });
      onTestFinished(release);
      const controller = await run.controller({ backgroundMs, endpoint, others: [witness.binding] });
      armed = true;
      const batch = Array.from({ length: 10 }, (_, i) => text(`${i}:${"y".repeat(30_000)}`));
      for (const piece of batch) await controller.emit(piece);
      await uploading;
      await controller.tell({ do: "event", event: witness.event(text("witness")) });
      const page = await openPage(run.runId);
      const delivered = page.until(() => page.logPieces().find(p => p.payload?.seq === batch.length
        && (backgroundMs ? p.payload.chunk === "" && p.payload.truncated : p.payload.chunk)))
        .then(async () => ({ published: objects.publications(run.runId).length, log: await readLog(run.runId) }));
      page.show([run.runId, witness.runId]);
      // With the setting on, see the watch reach this controller before releasing
      // the PUT. Unset sends the actual text after storage instead of a marker.
      if (backgroundMs) await page.until(() => page.logPieces(witness.runId).find(p => p.payload?.chunk === ""));
      const first = await readLog(run.runId);
      release();
      const { published, log } = await delivered;
      console.info("joining an active upload", { backgroundMs, first: first.events.length, published, refreshed: log.events.length });
      expect(first.events).toHaveLength(0);
      expect(published).toBe(1);
      expect(log.events.map(event => event.sourceSeq)).toEqual(batch.map((_, i) => i + 1));
      expect(log.events.map(event => event.payload)).toEqual(batch.map(piece => piece.payload));
      await controller.finish(true);
    }
    await play();
    await play(LONG_MS);
  }, 180_000);

  it("asks a late page to reread quiet output after the write, even without another piece", async () => {
    const run = await startRun(), clock = await startRun();
    const probe = await openPage(clock.runId);
    const controller = await clock.controller({ backgroundMs: LONG_MS, others: [run.binding] });
    objects.slowDown(run.runId, 200);
    for (let i = 0; i < 5; i++) await controller.tell({ do: "event", event: run.event(text("quiet")) });
    // Fence the early publications at the page server before opening the late
    // socket. The probe watches only a different run on the same publisher.
    await controller.tell({ do: "line", text: "after the quiet output\n" });
    await probe.until(() => probe.logPieces()[0]);
    expect(objects.publications(run.runId)).toEqual([]);
    const page = await openPage(run.runId);
    const first = await readLog(run.runId);
    await page.until(() => page.logPieces().find(piece => piece.payload!.seq === 5));
    expect(page.logPieces().map(piece => piece.payload)).toMatchObject([{ seq: 5, chunk: "", truncated: true }]);
    const refreshed = await readLog(run.runId);
    console.info("quiet page", { first: first.events.length, refreshed: refreshed.events.length });
    expect(refreshed.events.map(event => event.sourceSeq)).toEqual([1, 2, 3, 4, 5]);
    await controller.finish(true);
  }, 120_000);

  it("does not hold a heavy run's answers for the live sender", async () => {
    async function play(backgroundMs?: number) {
      const run = await startRun(), controller = await run.controller({ backgroundMs });
      const listener = createDb(database.connectionString, { maxConnections: 1 });
      onTestFinished(() => listener.$client.end({ timeout: 0 }));
      let batches = 0, lastBatch = 0;
      await listener.$client.listen(DATABASE_WORK_CHANNEL, raw => {
        const notice = JSON.parse(raw) as { topic: string; hints?: string[] };
        if (notice.topic !== "live-events") return;
        for (const hint of notice.hints ?? []) {
          if (!hint.includes(run.runId)) continue;
          const sequence = JSON.parse(hint)[2] as number;
          if (sequence !== lastBatch) batches++;
          lastBatch = sequence;
        }
      });
      let worst = 0, elapsed = 0;
      async function send() {
        const before = batches, start = Date.now();
        await controller.emit(text("h".repeat(7_600)));
        worst = Math.max(worst, batches - before);
        elapsed = Math.max(elapsed, Date.now() - start);
      }
      // Start small enough to skip a tick, then fill several MiB. Probe again when
      // the upload releases the burst. Count sends that overtake one admission.
      const clock = await startRun(), ticker = await clock.controller();
      await controller.emit(text("start"));
      await ticker.tell({ do: "line", text: "tick\n" });
      await objects.published(clock.runId, publication => publication.end > 0);
      await atRate(360, 12, send);
      await objects.published(run.runId, publication => publication.end > 2_700_000);
      await atRate(30, 20, send);
      await controller.finish();
      await ticker.finish();
      return { worst, elapsed };
    }
    const off = await play(), on = await play(LONG_MS);
    console.info("slowest answer in publisher batches and ms", { off, on });
    expect(on.worst).toBeLessThanOrEqual(off.worst + 4);
  }, 180_000);

  it("refuses no record of a heavy run on a slow store", async () => {
    async function play(backgroundMs?: number) {
      const run = await startRun(), controller = await run.controller({ backgroundMs });
      const clock = await startRun(), ticker = await clock.controller();
      objects.slowDown(run.runId, 1_000);
      await controller.emit(text("first"));
      await ticker.tell({ do: "line", text: "tick\n" });
      await objects.published(clock.runId, publication => publication.end > 0);
      await atRate(285, 95, () => controller.emit(text("w".repeat(30_000))));
      const rows = await committedRows(run.runId);
      expect(rows).toHaveLength(286);
      const summary = await controller.finish();
      await ticker.finish();
      expect(summary.bytes).not.toBeNull();
      expect(summary.bytes).toBeGreaterThan(8 * 1024 * 1024);
      const log = await readLog(run.runId);
      expect(log.sha256).toBe(summary.sha256);
      expect(log.events.map(event => event.sourceSeq)).toEqual(rows.map(row => row.seq));
      console.info("slow store", { backgroundMs, rows: rows.length, bytes: summary.bytes });
    }
    await play();
    await play(LONG_MS);
  }, 240_000);

  it("never costs a fast stream more writes", async () => {
    const unsetBurst = await burst(), unsetOverlap = await overlap();
    expect(await burst(LONG_MS)).toBeLessThanOrEqual(unsetBurst);
    expect(await overlap(LONG_MS)).toBeLessThanOrEqual(unsetOverlap);
  }, 120_000);

  it("does not hold more than a small batch of a busy run", async () => {
    const run = await startRun();
    const controller = await run.controller({ backgroundMs: LONG_MS });
    const long: Shape = { eventType: "item.delta", payload: { kind: "agentMessage", text: "y".repeat(30_000) } };
    let last = 0;
    for (let piece = 0; piece < 9; piece++) ({ at: last } = await controller.emit(long));
    const published = await objects.published(run.runId, publication => publication.end > 0);
    expect(published.at - last).toBeLessThan(LONG_MS / 3);
    expect(published.end).toBeGreaterThan(256 * 1024);
    await controller.finish();
    expect((await readLog(run.runId)).events).toHaveLength(9);
  }, 120_000);

  it("does not hold a chat's first words", async () => {
    const run = await startRun({ chat: true });
    const controller = await run.controller({ backgroundMs: LONG_MS });
    const { at } = await controller.emit(text("hello"));
    expect((await objects.published(run.runId, publication => publication.end > 0)).at - at).toBeLessThan(LONG_MS / 3);
    await controller.finish();
  }, 120_000);

  it.each([["the run is stopped", "stop"], ["the server is told to shut down", "server-shutdown"]] as const)("is written at once when %s", async (_name, way) => {
    const run = await startRun();
    const controller = await run.controller({ backgroundMs: LONG_MS });
    await controller.emit(text("first"));
    expect(objects.publications(run.runId)).toEqual([]);
    const { at } = await controller.tell({ do: way });
    expect((await objects.published(run.runId, publication => publication.end > 0)).at - at).toBeLessThan(LONG_MS / 3);
    await controller.finish();
  }, 120_000);

  it("is written at once when a page opens, and then as often as before", async () => {
    const run = await startRun();
    const controller = await run.controller({ backgroundMs: LONG_MS });
    await stream(controller, 45);
    expect(objects.publications(run.runId)).toEqual([]);
    const page = await openPage(run.runId);
    const first = await objects.published(run.runId, publication => publication.end > 0);
    expect(first.at - page.openedAt).toBeLessThan(LONG_MS / 3);
    await page.until(() => page.logPieces().find(piece => piece.payload!.seq === 45));
    expect((await readLog(run.runId)).events).toHaveLength(45);
    await stream(controller, 30);
    await page.until(() => page.logPieces().find(piece => piece.payload!.seq === 75));
    expect(page.logPieces()[0]!.payload).toMatchObject({ seq: 45, chunk: "", truncated: true });
    expect(page.logPieces().slice(1).map(piece => piece.payload!.seq)).toEqual(Array.from({ length: 30 }, (_, index) => index + 46));
    const open = objects.publications(run.runId);
    expect(open.length).toBeGreaterThan(2);
    expect(Math.max(...open.slice(1).map((publication, index) => publication.at - open[index]!.at))).toBeLessThan(LONG_MS / 3);
    await controller.finish();
  }, 120_000);

  it.each(["alone", "just after another page names its runs"])("sends an older client every piece as before, from its connection on (%s)", async when => {
    const run = await startRun(), other = await startRun();
    const controller = await run.controller({ backgroundMs: LONG_MS });
    if (when !== "alone") await openPage(other.runId);
    const older = await openPage(run.runId, { older: true });
    let last = 0;
    for (let piece = 0; piece < 3; piece++) ({ at: last } = await controller.emit(text(`piece ${piece}`)));
    await older.until(() => older.logPieces().find(piece => piece.payload!.seq === 3));
    expect(older.logPieces().map(piece => piece.payload!.seq)).toEqual([1, 2, 3]);
    expect((await objects.published(run.runId, publication => publication.end > 0)).at - last).toBeLessThan(LONG_MS / 3);
    await controller.finish();
  }, 120_000);

  describe.each(Object.entries(harnesses))("when its controller is killed between two writes (%s)", (_harness, shapes) => {
    it.each(["another process reads the ended run", "another process takes the run over"])("keeps every event once and in order: %s", async way => {
      const run = await startRun();
      const controller = await run.controller({ backgroundMs: LONG_MS });
      await controller.tell({ do: "line", text: "[paperclip-runner] ready\n" });
      await objects.published(run.runId, publication => publication.end > 0);
      const atStart = objects.publications(run.runId).length;
      for (let round = 0; round < 12; round++) for (const shape of shapes) await controller.emit(shape);
      await controller.kill();
      const rows = await committedRows(run.runId);
      expect(rows.map(row => row.seq)).toEqual(Array.from({ length: 12 * shapes.length }, (_, index) => index + 1));
      expect(objects.publications(run.runId)).toHaveLength(atStart);

      if (way.endsWith("over")) {
        const successor = await run.controller({ backgroundMs: LONG_MS });
        await successor.emit(text("after the takeover"));
        await successor.finish();
        rows.push({ seq: rows.length + 1 });
      } else {
        await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.runId));
      }
      const log = await readLog(run.runId);
      expect(log.events.map(event => event.sourceSeq)).toEqual(rows.map(row => row.seq));
      expect(log.others).toEqual(["[paperclip-runner] ready\n"]);
    }, 120_000);
  });

  it("never holds an event whose row was refused: it is neither in the log nor waiting, and its repeat is there once", async () => {
    const run = await startRun();
    const controller = await run.controller({ backgroundMs: LONG_MS });
    await controller.emit(text("first"));
    const refused = run.event(text("refused"));
    await db.execute(sql.raw(`create function refuse_event() returns trigger language plpgsql as $$ begin
      if new.source_event_id = '${refused.sourceEventId}' then raise exception 'refused for the test'; end if; return new; end $$`));
    await db.execute(sql`create trigger refuse_event before insert on heartbeat_run_events for each row execute function refuse_event()`);
    onTestFinished(async () => {
      await db.execute(sql`drop trigger if exists refuse_event on heartbeat_run_events`);
      await db.execute(sql`drop function if exists refuse_event()`);
    });
    await expect(controller.tell({ do: "event", event: refused })).rejects.toThrow();
    await db.execute(sql`drop trigger refuse_event on heartbeat_run_events`);
    await controller.tell({ do: "event", event: refused });
    await controller.finish();
    expect((await readLog(run.runId)).events.map(event => event.sourceSeq)).toEqual([1, 2]);
  }, 120_000);

  it.each(["0", "999", "30001", "1e4", "ten"])("refuses the setting %s when the server starts", async value => {
    const run = await startRun();
    await expect(run.controller({ backgroundMs: value as unknown as number })).rejects.toThrow("ended early");
  }, 120_000);
});

it("the object store stand-in met no request it does not know", () => { expect(objects.errors).toEqual([]); });
