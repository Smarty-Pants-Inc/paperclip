// Fork: a server that lays deltas beside its whole saves compares them by itself. It reads both back from the store, one pair at a time, in a process of
// its own. Nothing waits for that: no save, no end of a turn, no cleanup. The result stands on the whole save's row, in `metadata.beside.compared`.
import { fork } from "node:child_process";
import { randomInt } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { sql } from "drizzle-orm";
import { executionWorkspaceSnapshots as snapshots, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { loadWorkspaceDeltaSaves } from "../storage/config.js";
import { recordOutcome, writeOnSave } from "./remote-workspace-delta-record.fork.js";
import { admitWorkspaceSave } from "./workspace-save-admission.js";

/** `bytes`: the size of the three objects together, as the store has them. `folderBytes`: what the folder's files add up to. */
export type Pair = { companyId: string; workspaceId: string; saveId: string; besideId: string; bytes: number; folderBytes: number };
/** `not_compared`: the base or one of the two is gone, or the comparison itself failed. `left_out`: by lot, because too many were waiting.
 * `written`: all that the comparison wrote to the disk, as the system counted it. */
export type Comparison = { result: "equal" | "different" | "not_compared" | "left_out"; reason?: string; seconds?: number; entries?: number; written?: number;
  bytes?: { whole: number; delta: number; base: number } };

/** So many pairs wait at most. Of one more, any of them is left out. */
const MOST_WAITING = 5;
/** When a pair whose comparison couldn't begin stands in line again. */
const AGAIN_MS = 10_000;
const LIMIT_MS = 60 * 60_000;
const waiting: Array<{ db: Db; pair: Pair }> = [];
let working = false;

/** Takes a pair up for comparison and returns at once. What waits here when the server ends is not compared: its row simply says nothing of a result. */
export function compareLater(db: Db, pair: Pair) {
  waiting.push({ db, pair });
  if (waiting.length > MOST_WAITING) { const [left] = waiting.splice(randomInt(waiting.length), 1); record(left!.db, left!.pair, { result: "left_out" }); }
  if (!working) void work();
}

const samePair = (pair: Pair) => sql`${snapshots.metadata}->'beside'->>'id' = ${pair.besideId}`;

/**
 * Says on the save's row that this pair is being compared, before anybody looks at it. Without that it isn't compared now: if a server ends before its result
 * is written, the pair must not look like one that nobody has looked at.
 */
async function begins(db: Db, pair: Pair): Promise<boolean> {
  try { return await writeOnSave(db, pair, sql`jsonb_set(${snapshots.metadata}, '{beside,comparing}', ${JSON.stringify(new Date().toISOString())}::jsonb)`, samePair(pair)); } catch (error) {
    logger.warn({ err: error, ...pair }, "The comparison of a workspace save with the delta beside it could not begin. It stands in line again");
    setTimeout(() => compareLater(db, pair), AGAIN_MS).unref();
    return false;
  }
}

async function work() {
  working = true;
  for (let next = waiting.shift(); next; next = waiting.shift()) {
    const { bytes, folderBytes } = next.pair;
    // A comparison writes as much as a large save, so it takes one of the same slots, and no save runs beside it. It begins only with the slot:
    // a pair that still waits for one is a pair that nobody has looked at.
    const slot = await admitWorkspaceSave(bytes, performance.now()).catch(() => null), began = performance.now();
    if (slot === null) { record(next.db, next.pair, { result: "not_compared", reason: "no_slot" }); continue; }
    const comparison = await begins(next.db, next.pair).then(begun => begun ? compareInOwnProcess(next.pair) : null).finally(() => slot?.release());
    if (!comparison) continue;
    record(next.db, next.pair, comparison);
    // It writes to the disk that the saves of this server need too: each object encrypted and not, one that looked damaged once more, and the
    // folder's Git objects. So the next pair waits until all of that is fair. Of a process that broke off nobody knows it, so the most is taken.
    const written = comparison.written ?? 4 * bytes + folderBytes, rest = written / loadWorkspaceDeltaSaves().compareBytesPerSecond * 1_000 - (performance.now() - began);
    // The wait keeps no server from ending.
    if (rest > 0) await new Promise(resolve => { setTimeout(resolve, rest).unref(); });
  }
  working = false;
}

/** Nothing waits until it is on the row, not even the next pair. */
function record(db: Db, pair: Pair, comparison: Comparison) {
  if (comparison.result === "different") logger.error({ ...pair, ...comparison }, "The delta beside a workspace save does not make the same folder as the save itself");
  void recordOutcome(db, pair, comparison, sql`jsonb_set(${snapshots.metadata}, '{beside,compared}', ${JSON.stringify({ ...comparison, at: new Date().toISOString() })}::jsonb)`, samePair(pair), pair.besideId);
}

async function compareInOwnProcess(pair: Pair): Promise<Comparison> {
  let scratch: string | undefined;
  try {
    scratch = await mkdtemp(path.join(os.tmpdir(), "pc-workspace-compare-"));
    const source = import.meta.url.endsWith(".ts"), entry = fileURLToPath(new URL(`./remote-workspace-delta-compare-process.fork.${source ? "ts" : "js"}`, import.meta.url));
    const child = fork(entry, [JSON.stringify(pair), scratch], { cwd: path.dirname(entry), execArgv: source ? ["--import", "tsx"] : [], stdio: "ignore", timeout: LIMIT_MS, killSignal: "SIGKILL" });
    // Neither the process nor its channel keeps this server from ending. Without the channel the process ends too.
    child.unref(); child.channel?.unref();
    return await new Promise<Comparison>(resolve => {
      let found: Comparison = { result: "not_compared", reason: "process_ended" };
      child.once("message", message => { found = message as Comparison; });
      child.once("error", () => resolve({ result: "not_compared", reason: "process_not_started" }));
      child.once("exit", () => resolve(found));
    });
  } catch { return { result: "not_compared", reason: "process_not_started" }; }
  finally { if (scratch) await rm(scratch, { recursive: true, force: true }).catch(() => undefined); }
}
