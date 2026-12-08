import { AsyncLocalStorage } from "node:async_hooks";
import { randomUUID } from "node:crypto";
import { renameSync, writeFileSync } from "node:fs";
import type { Logger } from "drizzle-orm";
import type postgres from "postgres";

let statements = 0;

export const statementCountingLogger: Logger = {
  logQuery(query): void {
    statements += 1;
    sourceProbe?.record(query);
  },
};

export function databaseStatementCount(): number {
  return statements;
}

const sampleRate = Number(process.env.PAPERCLIP_STATEMENT_SOURCE_SAMPLE);
const sourceFile = process.env.PAPERCLIP_STATEMENT_SOURCE_FILE;
const sourceProbe = sourceFile && Number.isSafeInteger(sampleRate) && sampleRate >= 1
  ? createSourceProbe(sourceFile) : undefined;

type EventKind = "delta" | "other" | "mixed";
export const statementSourceEventContext = sourceProbe?.events;

export function recordRawDatabaseStatement(query: string): void {
  sourceProbe?.record(query, "raw");
}

export function installStatementSourceBeginProbe(client: postgres.Sql): void {
  if (!sourceProbe) return;
  const begin = client.begin;
  client.begin = (async (...args: unknown[]) => {
    const frames = serverFrames(), context = { frames, active: true };
    const options = typeof args[0] === "string" ? args[0] : "";
    sourceProbe.record(`begin ${options.replace(/[^a-z ]/ig, "")}`, "driverBegin", frames);
    try { return await sourceProbe.transaction.run(context, () => Reflect.apply(begin, client, args)); }
    finally { context.active = false; }
  }) as typeof client.begin;
}

function serverFrames(): string[] {
  const limit = Error.stackTraceLimit;
  let stack: string | undefined;
  try {
    Error.stackTraceLimit = 40;
    stack = new Error().stack;
  } finally {
    Error.stackTraceLimit = limit;
  }
  const frames: string[] = [];
  for (const line of stack?.split("\n") ?? []) {
    const match = /^\s*at (?:async )?(?:(.*?) \()?(?:file:\/\/)?(?:[a-zA-Z]:)?[/\\].*?[/\\](server[/\\](?:src|dist)[/\\].+?):\d+:\d+\)?$/.exec(line);
    const file = match?.[2]?.replaceAll("\\", "/");
    if (file && !file.includes("/__tests__/") && !/\.test\.[cm]?[jt]s$/.test(file)) {
      frames.push(`${file}:${match?.[1] ?? "<anonymous>"}`);
    }
    if (frames.length === 3) break;
  }
  return frames;
}

function createSourceProbe(file: string) {
  const probeId = randomUUID(), temp = `${file}.${probeId}.tmp`;
  const counts = new Map<string, number>(), begins = new Map<string, number>();
  const eventKinds = { delta: new Map<string, number>(), other: new Map<string, number>(), mixed: new Map<string, number>() };
  const events = new AsyncLocalStorage<EventKind>();
  const transaction = new AsyncLocalStorage<{ frames: string[]; active: boolean }>();
  const inc = (map: Map<string, number>, key: string) => map.set(key, (map.get(key) ?? 0) + 1);
  let totalStatements = 0, rawStatements = 0, driverBegins = 0, warned = false;
  const write = () => {
    try {
      writeFileSync(temp, JSON.stringify({ probeId, pid: process.pid, sampleRate, totalStatements,
        drizzleStatements: statements, rawStatements, driverBegins, uptimeSeconds: process.uptime(),
        counts: Object.fromEntries(counts), begins: Object.fromEntries(begins),
        eventKinds: Object.fromEntries(Object.entries(eventKinds).map(([kind, map]) => [kind, Object.fromEntries(map)])),
      }) + "\n", { mode: 0o600 });
      renameSync(temp, file);
    } catch (error) {
      if (!warned) process.stderr.write(`Statement source snapshot failed: ${String(error)}\n`);
      warned = true;
    }
  };
  setInterval(write, 10_000).unref();
  process.once("exit", write);
  return { events, transaction, record(query: string, origin?: "raw" | "driverBegin", framesAtBegin?: string[]) {
    if (origin === "raw") rawStatements++;
    if (origin === "driverBegin") driverBegins++;
    totalStatements++;
    // Random, not every Nth: a fixed stride can line up with recurring statement sequences.
    const sampled = sampleRate === 1 || Math.random() * sampleRate < 1;
    const begin = origin === "driverBegin" || /^\s*(?:begin|start transaction)\b/i.test(query);
    if (!sampled && !begin) return;
    const frames = framesAtBegin ?? serverFrames();
    const context = transaction.getStore();
    for (const frame of (context?.active ? context.frames : [])) {
      if (frames.length >= 3) break;
      if (!frames.includes(frame)) frames.push(frame);
    }
    if (begin) inc(begins, frames[0] ?? "<no-server-frame>");
    if (!sampled) return;
    const key = `${frames.join(" > ") || "<no-server-frame>"} | ${query.slice(0, 60)}`;
    inc(counts, key);
    const event = events.getStore();
    if (event) inc(eventKinds[event], key);
  } };
}
