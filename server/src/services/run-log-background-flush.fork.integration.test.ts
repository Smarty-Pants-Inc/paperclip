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
import { tmpdir } from "node:os";
import path from "node:path";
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
  async function controller(settings: { backgroundMs?: number; deaf?: boolean; others?: Array<typeof binding> } = {}) {
    const child = startProcess("run-log-controller.fork.ts", {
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
      async finish() {
        const { result } = await tell({ do: "finish" });
        child.disconnect();
        await exited;
        return result as { bytes: number; sha256: string };
      },
      async kill() { child.kill("SIGKILL"); await exited; },
    };
  }
  return { runId, issueId, binding, event, controller };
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
async function openPage(runId: string, options: { older?: boolean; company?: string } = {}) {
  const socket = new WebSocket(`${apiUrl.replace("http:", "ws:")}/api/companies/${options.company ?? companyId}/events/ws`,
    { headers: { origin: apiUrl, cookie } });
  onTestFinished(() => { socket.terminate(); });
  await once(socket, "open");
  const seen: Array<{ type: string; payload?: { runId?: string; seq?: number } }> = [];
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
  const show = (runIds: string[]) => socket.send(JSON.stringify({ type: "live.interests", version: 1, revision: ++revision, runIds }));
  if (!options.older) {
    socket.send(JSON.stringify({ type: "live.hello", version: 1, capabilities: ["run-interests"] }));
    show([runId]);
    await until(() => seen.find(message => message.type === "live.subscribed"));
  }
  return { openedAt, until, show,
    row: (of: string, seq: number) => seen.find(message => message.type === "heartbeat.run.event"
      && message.payload?.runId === of && message.payload.seq === seq),
    logPieces: (of = runId) => seen.filter(message => message.type === "heartbeat.run.log" && message.payload?.runId === of) };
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

  it("does not put another company behind a large backlog", async () => {
    const tenant = { companyId: randomUUID(), agentId: randomUUID() };
    await db.insert(companies).values({ id: tenant.companyId, name: "Other", issuePrefix: "OTH" });
    await db.insert(agents).values({ id: tenant.agentId, companyId: tenant.companyId, name: "Worker", adapterType: "paperclip_runner" });
    await db.insert(companyMemberships).values({ companyId: tenant.companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    const busy = await startRun(), other = await startRun({ tenant });
    const a = await openPage(busy.runId, { older: true });
    const b = await openPage(other.runId, { older: true, company: tenant.companyId });
    // Read the order off the wire: callbacks on two different sockets can themselves race.
    const listener = createDb(database.connectionString, { maxConnections: 1 });
    onTestFinished(() => listener.$client.end({ timeout: 0 }));
    const order: string[] = [];
    await listener.$client.listen(DATABASE_WORK_CHANNEL, raw => {
      const notice = JSON.parse(raw) as { topic: string; hints?: string[] };
      if (notice.topic !== "live-events") return;
      for (const packet of notice.hints ?? []) {
        // A split event has its type and run id together in its first fragment.
        for (const entry of JSON.parse(packet)[5]) {
          const data = entry[0] === "s" ? entry[3] : JSON.stringify(entry);
          if (!data.includes("heartbeat.run.log")) continue;
          if (data.includes(busy.runId)) order.push("busy");
          if (data.includes(other.runId)) order.push("other");
        }
      }
    });
    const controller = await busy.controller({ backgroundMs: LONG_MS, others: [other.binding] });
    for (let i = 0; i < 90; i++) await controller.emit(text("a".repeat(7_600)));
    await controller.tell({ do: "event", event: other.event(text("b")) });
    // Let the larger write commit first. Both are released by the same shutdown.
    objects.slowDown(other.runId, 30);
    await controller.tell({ do: "server-shutdown" });
    await b.until(() => b.logPieces()[0]);
    await a.until(() => a.logPieces()[89]);
    await controller.finish();
    expect(a.logPieces(other.runId)).toEqual([]);
    expect(b.logPieces(busy.runId)).toEqual([]);
    expect(b.logPieces().map(piece => piece.payload!.seq)).toEqual([1]);
    expect(a.logPieces().map(piece => piece.payload!.seq)).toEqual(Array.from({ length: 90 }, (_, i) => i + 1));
    expect(order.filter(label => label === "busy")).toHaveLength(90);
    expect(order.indexOf("other")).toBeGreaterThanOrEqual(0);
    expect(order.indexOf("other")).toBeLessThan(90);
  }, 120_000);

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
    // One more server process, which the controller hears beside the ones that go on.
    const peer = startProcess("run-log-peer.fork.ts", { RUN_LOG_API_DATABASE_URL: database.connectionString, PAPERCLIP_RUN_LOG_BACKGROUND_FLUSH_MS: String(LONG_MS) });
    const exited = once(peer, "exit");
    onTestFinished(async () => { peer.kill("SIGKILL"); await exited; });
    await answer(peer);
    peer.kill("SIGKILL");
    await exited;
    const silentFrom = Date.now();
    // Its lease ends 20 to 30 seconds from here. A piece that comes before that must not wait its own 30 seconds to the end.
    await new Promise<void>(resolve => setTimeout(resolve, 15_000));
    await controller.emit(text("first"));
    const { at } = await objects.published(run.runId, publication => publication.end > 0);
    expect(at - silentFrom).toBeLessThan(LONG_MS + LONG_MS / 3);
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
    expect(page.logPieces().map(piece => piece.payload!.seq)).toEqual(Array.from({ length: 75 }, (_, index) => index + 1));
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
