import { createHash, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join, posix } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { historyStoreClaim, type StoreClaim } from "./history-store-claim.fork.js";
import { savedPiHistory } from "./native-harness-session-export.js";
import { readBoundedResponse } from "./runner-api-client.js";

export type RestoredHistory = Pick<StoreClaim, "agentId" | "issueId" | "owner" | "leaseId"> & {
  savedRunId: unknown; providerSessionId: unknown;
  runner: Pick<CommandManagedRuntimeRunner, "execute">; stateDirectory: string;
};

type Piece = { runId: string; part: number; receiptVersionId: string; end: number; throughSha256: string };
type Snapshot = Piece & {
  companyId: string; agentId: string; issueId: string; successorRunId: string; sessionId: string; normalizedSessionId: string;
  chapter: boolean; pieces: (Piece & { start: number; sha256: string; prefixSha256: string; dataBase64: string })[];
};
const MAX_BYTES = 8 * 1024 * 1024, BUSY_WRITER_WAIT_MS = 1_500;
const sum = (bytes: Buffer | string) => createHash("sha256").update(bytes).digest("hex");

// One writer snapshot, not a moving /next followed by an unpinned list. The origin and read credential
// come only from the server. The writer must authorize the successor and guarantee chapter handover.
type Reader = Pick<StoreClaim, "companyId" | "agentId" | "issueId" | "runId" | "normalizedSessionId" | "providerSessionId">;

async function snapshot(input: Reader, signal: AbortSignal): Promise<Snapshot | null> {
  const token = process.env.PAPERCLIP_PI_HISTORY_READER_TOKEN, writer = process.env.PAPERCLIP_PI_HISTORY_WRITER_URL;
  if (!token || !writer) return null;
  const origin = new URL(writer);
  if (origin.protocol !== "https:" || origin.username || origin.password) return null;
  const url = new URL(`/v1/continuation/${input.runId}/${encodeURIComponent(input.providerSessionId)}`, origin);
  const ask = () => fetch(url, { signal, cache: "no-store", redirect: "error", headers: { Authorization: `Bearer ${token}` } });
  let response = await ask();
  // When a whole host falls over, many ask at once and the writer answers a few at a time. Once more, inside the same seconds.
  if (response.status === 429 || response.status === 503) {
    await response.body?.cancel();
    await delay(BUSY_WRITER_WAIT_MS, undefined, { signal });
    response = await ask();
  }
  if (response.status !== 200) { await response.body?.cancel(); return null; }
  return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(await readBoundedResponse(response, MAX_BYTES * 2)));
}

async function verifiedTail(input: StoreClaim, backupRoot: string, directory: string) {
  const { pin, providerSessionId, normalizedSessionId } = input;
  const signal = AbortSignal.timeout(10_000);
  const saved = await savedPiHistory({ root: backupRoot, normalizedSessionId, providerSessionId, signal });
  if (saved.bytes >= MAX_BYTES) return null;
  const prefix = await readFile(join(backupRoot, "runner", directory, "session.jsonl"), { signal });
  if (prefix.length !== saved.bytes || prefix.at(-1) !== 10) return null;
  return verifyChain(input, pin, signal, { saved, prefix, save: input.save });
}

// The same bounded read and receipt chain for both cases. With no local prefix the
// first line must be this Pi session's header, and every byte must be from the cut.
export async function firstTurnHistory(input: Reader & { lostRunId: string }, signal: AbortSignal) {
  return verifyChain(input, input, signal);
}

async function verifyChain(input: Reader, pin: { lostRunId: string; openingRunIds?: string[] }, signal: AbortSignal,
  local?: { saved: Awaited<ReturnType<typeof savedPiHistory>>; prefix: Buffer; save: Record<string, unknown> }) {
  const { normalizedSessionId, providerSessionId } = input;
  const { saved, prefix, save } = local ?? { saved: { bytes: 0, sha256: sum("") }, prefix: Buffer.alloc(0), save: { sessionId: providerSessionId } as Record<string, unknown> };
  const tip = await snapshot(input, signal);
  if (!tip || tip.chapter !== true || tip.companyId !== input.companyId || tip.agentId !== input.agentId || tip.issueId !== input.issueId
    || tip.successorRunId !== input.runId || tip.sessionId !== providerSessionId || tip.normalizedSessionId !== normalizedSessionId
    || tip.runId !== pin.lostRunId || !Number.isSafeInteger(tip.end) || tip.end <= saved.bytes || tip.end > MAX_BYTES
    || !Array.isArray(tip.pieces) || tip.pieces.length > 16_384) return null;
  const bytes = Buffer.alloc(tip.end), hash = createHash("sha256");
  let end = 0, through = hash.copy().digest("hex"), part = 0, reachedSave = !local;
  for (const piece of tip.pieces) {
    if (piece.start !== end || !Number.isSafeInteger(piece.end) || piece.end < end || piece.end > tip.end
      || piece.prefixSha256 !== through || typeof piece.dataBase64 !== "string" || !Number.isSafeInteger(piece.part) || piece.part < 1
      || typeof piece.runId !== "string" || !piece.runId || piece.runId === input.runId || pin.openingRunIds?.includes(piece.runId)
      || typeof piece.receiptVersionId !== "string" || !piece.receiptVersionId.trim() || piece.receiptVersionId.length > 1024) return null;
    const chunk = Buffer.from(piece.dataBase64, "base64");
    if (chunk.toString("base64") !== piece.dataBase64 || chunk.length !== piece.end - end || sum(chunk) !== piece.sha256) return null;
    through = hash.update(chunk).copy().digest("hex");
    if (through !== piece.throughSha256) return null;
    // Require the save's own receipt on this chain, then only pieces of the cut run. The save can be settled by a piece without bytes of its own,
    // and a number missing between two pieces belongs to a helper of that turn: the sums say that no byte is missing.
    if (!reachedSave) {
      if (piece.end > saved.bytes || piece.runId === pin.lostRunId) return null;
      reachedSave = piece.end === saved.bytes && piece.runId === save.runId && piece.part === (save.part ?? 1)
        && piece.receiptVersionId === save.receiptVersionId && through === saved.sha256;
    } else {
      if (piece.runId !== pin.lostRunId || piece.part <= part) return null;
      part = piece.part;
    }
    chunk.copy(bytes, end);
    end = piece.end;
  }
  if (!reachedSave || end !== tip.end || through !== tip.throughSha256 || part !== tip.part || tip.pieces.at(-1)?.receiptVersionId !== tip.receiptVersionId
    || !bytes.subarray(0, saved.bytes).equals(prefix)) return null;
  const tail = bytes.subarray(saved.bytes);
  if (tail.at(-1) !== 10) return null;
  // The chain proves bytes, not Pi entry identity or order. Fall back on ambiguity.
  const ids = new Set<string>();
  const known = new TextDecoder("utf-8", { fatal: true }).decode(prefix.subarray(0, -1));
  for (const line of known ? known.split("\n") : []) {
    const entry = JSON.parse(line);
    if (entry.type === "session") continue;
    if (typeof entry.id !== "string" || !entry.id || ids.has(entry.id)) return null;
    ids.add(entry.id);
  }
  let userEntries = 0;
  const lines = new TextDecoder("utf-8", { fatal: true }).decode(tail.subarray(0, -1)).split("\n");
  if (!local) {
    const header = JSON.parse(lines.shift()!);
    if (header?.type !== "session" || header.id !== providerSessionId || header.version !== 3) return null;
  }
  let leaf: string | null = null;
  for (const line of lines) {
    const entry = JSON.parse(line);
    if (entry?.type === "message" && entry.message?.role === "user" && entry.message.content?.length) userEntries++;
    if (typeof entry?.type !== "string" || entry.type === "session"
      || typeof entry.id !== "string" || !entry.id || ids.has(entry.id)
      || entry.parentId !== null && !ids.has(entry.parentId) || !local && entry.parentId !== leaf) return null;
    leaf = entry.id;
    ids.add(entry.id);
  }
  if (!local && !userEntries) return null;
  return { tail, saved, end, through, userEntries, place: { ...save, runId: tip.runId, part, receiptVersionId: tip.receiptVersionId } };
}

// Use the already installed Node, with the suffix on stdin, never in a command line. Append to a private
// copy: a short transfer, full disk or failed claim must leave the restored file and its stamp alone.
const install = `
const fs = require('node:fs'), crypto = require('node:crypto');
const [action, file, pending, size, prefix, end, through] = process.argv.slice(1);
function check(path, length, sum) {
  const stat = fs.lstatSync(path);
  if (!stat.isFile() || stat.nlink !== 1 || stat.size !== Number(length) || fs.realpathSync(path) !== path) return false;
  return crypto.createHash('sha256').update(fs.readFileSync(path)).digest('hex') === sum;
}
if (action === 'discard') {
  fs.rmSync(pending, { force: true });
  console.log(check(file, end, through) ? 'store' : check(file, size, prefix) ? 'save' : 'unknown');
} else {
  if (!check(file, size, prefix)) process.exit(1);
  if (action === 'prepare') {
    fs.copyFileSync(file, pending, fs.constants.COPYFILE_EXCL);
    fs.chmodSync(pending, 0o600);
    fs.appendFileSync(pending, Buffer.from(fs.readFileSync(0, 'utf8'), 'base64'));
  }
  if (!check(pending, end, through)) process.exit(1);
  if (action === 'publish') fs.renameSync(pending, file);
  console.log(action);
}`;

export async function continueFromStore(db: Db, input: Omit<StoreClaim, "providerSessionId"> & RestoredHistory & { backupRoot: string }) {
  const { providerSessionId, pin, save } = input;
  if (typeof providerSessionId !== "string" || providerSessionId !== save.sessionId || pin.savedRunId !== input.savedRunId || save.runId !== pin.savedRunId) return;
  const claim = { ...input, providerSessionId };
  const directory = posix.join("pi-sessions", sum(input.normalizedSessionId));
  const expected = await historyStoreClaim(db, claim).catch(() => null);
  if (!expected) return;
  const verified = await verifiedTail(claim, input.backupRoot, directory).catch(() => null);
  // The task may have changed hands during the fetch. Don't even stage the tail for a different owner.
  if (!verified) return;
  const checked = { ...claim, userEntries: verified.userEntries };
  if (await historyStoreClaim(db, checked).catch(() => null) !== expected) return;
  const { tail, saved, end, through, place } = verified;
  const file = posix.join(input.stateDirectory, directory, "session.jsonl"), pending = `${file}.${randomUUID()}.pending`;
  const apply = async (action: "prepare" | "publish" | "discard") => {
    const result = await input.runner.execute({ command: "node", bypassSession: true, timeoutMs: 10_000,
      args: ["-e", install, action, file, pending, String(saved.bytes), saved.sha256, String(end), through],
      ...(action === "prepare" ? { stdin: tail.toString("base64") } : {}) });
    return !result.timedOut && result.exitCode === 0 ? result.stdout.trim() : null;
  };
  if (await apply("prepare").catch(() => null) !== "prepare") {
    await apply("discard").catch(() => null);
    return;
  }
  const named = await historyStoreClaim(db, checked, { expected, place }).catch(() => "uncertain");
  if (named === expected && await apply("publish").catch(() => null) === "publish") return;
  // An unacknowledged rename can have happened. Remove its unique source before deciding which file won;
  // even a delayed publish can no longer replace the save after this point.
  let installed = await apply("discard").catch(() => null);
  if (!named) return;
  if (named === expected) {
    if (!installed) installed = await apply("discard").catch(() => null);
    if (installed === "store") return;
    // Losing the sandbox itself after dispatching the rename is not a writer outage. Never run with an unknown pair.
    if (installed !== "save") throw new Error("runner_harness_state_mismatch: history installation unconfirmed");
  }
  const fallback = { historyRecovery: "save", historyContinueAfter: save };
  const [restored] = await db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify(fallback)}::jsonb` })
    .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId),
      sql`${heartbeatRuns.runnerProfileJson}->'historyContinueAfter' = ${JSON.stringify(place)}::jsonb`)).returning({ id: heartbeatRuns.id });
  if (!restored && named === expected) throw new Error("runner_harness_state_mismatch: history receipt changed");
}
