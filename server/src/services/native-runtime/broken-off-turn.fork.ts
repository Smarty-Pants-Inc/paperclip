// Fork: a turn that breaks off (a Stop, a newer commit under review, a lost connection, a restart of this server) is in no save:
// the ordinary save wants a Runner that was suspended in order. Its conversation lies on the disk of its sandbox alone, and the
// provider keeps that for a while only. This takes it out as it is and stores it as a RECORD, encrypted and read back like a save.
// A record is never the copy a conversation goes on from: every reader of saves asks for "current" or "superseded".
import { createHash } from "node:crypto";
import { createReadStream, createWriteStream } from "node:fs";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, posix, relative } from "node:path";
import { pipeline } from "node:stream/promises";
import { and, eq, sql, type SQL } from "drizzle-orm";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { heartbeatRuns, nativeHarnessBackups, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { durableNativeHarnessStorage, NATIVE_HARNESS_UPLOAD_IDLE_TIMEOUT_MS, persistNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { MAX_NATIVE_HARNESS_BYTES, MAX_NATIVE_HARNESS_ENTRIES, restoreNativeHarnessArchive } from "./native-harness-backup-archive.js";
import { assertNativeHarnessPlaintext, createNativeHarnessObjectDecipher, decodeNativeHarnessArchive, digest, receiveObject, reference, unwrapNativeHarnessObjectKey } from "./native-harness-object.js";
import { LAST_SAVED_TURN_KEY } from "./last-saved-turn-pin.fork.js";
import { nativeSessionScopeDigest, syncRemoteRunnerDirectoryOut } from "./native-session-executor.js";
import { parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";

/** The status of such a row in native_harness_backups. */
export const BROKEN_OFF = "broken_off";
/** In a run's result: a record is still owed, or there was nothing to take. A run with a record has its row instead. */
export const BROKEN_OFF_KEY = "brokenOffTurn";
/** The provider keeps the disk of a stopped sandbox for 14 days. */
export const BROKEN_OFF_KEPT_DAYS = 14;
export type NothingToTake = "sandbox_gone" | "no_conversation" | "conversation_went_on" | "too_large";
/** What the store takes in one piece. A session folder beyond that is not fetched at all, and not tried again. A test can change these. */
export const brokenOffTurnLimit = { maxBytes: MAX_NATIVE_HARNESS_BYTES, maxFiles: MAX_NATIVE_HARNESS_ENTRIES - 100 };
export type BrokenOffMark = { schema: "paperclip.broken-off-turn-mark.v1"; at: string }
  & ({ state: "owed"; tries: number; nextAt: string; reason: string } | { state: "nothing_to_take"; reason: NothingToTake });

/**
 * The run, named by its alias, began a turn that never ended in order, and nothing in the store holds that turn. A later save of the
 * same conversation from the same sandbox holds it too, unless the conversation went back behind this turn in between.
 */
export function brokenOffWithoutRecordSql(run: string): SQL {
  const r = sql.raw(run);
  return sql`(${r}.runtime_mode = 'native' and ${r}.driver_kind = 'pi_rpc' and ${r}.status in ('cancelled', 'failed', 'interrupted', 'timed_out')
    and ${r}.finished_at is not null and ${r}.native_session_id is not null and ${r}.native_issue_id is not null
    and ${r}.finished_at > now() - make_interval(days => ${BROKEN_OFF_KEPT_DAYS})
    and coalesce(${r}.result_json#>>${`{${BROKEN_OFF_KEY},state}`}, '') <> 'nothing_to_take'
    and exists (select 1 from native_run_finalizations ended where ended.run_id = ${r}.id and ended.result_id is null)
    and exists (select 1 from heartbeat_run_events begun where begun.company_id = ${r}.company_id and begun.run_id = ${r}.id and begun.event_type = 'turn.started')
    and not exists (select 1 from native_harness_backups own where own.company_id = ${r}.company_id and own.run_id = ${r}.id
      and own.status in ('current', 'superseded', ${BROKEN_OFF}))
    and not exists (select 1 from native_harness_backups later join heartbeat_runs after on after.id = later.run_id and after.company_id = later.company_id
      join environment_leases held on held.company_id = after.company_id and held.heartbeat_run_id = after.id
      join environment_leases mine on mine.company_id = ${r}.company_id and mine.heartbeat_run_id = ${r}.id
        and mine.provider = held.provider and mine.provider_lease_id = held.provider_lease_id
      where later.company_id = ${r}.company_id and later.issue_id = ${r}.native_issue_id and later.status in ('current', 'superseded')
        and after.native_session_id = ${r}.native_session_id and after.created_at > ${r}.created_at
        and not exists (select 1 from heartbeat_runs back where back.company_id = ${r}.company_id and back.native_issue_id = ${r}.native_issue_id
          and back.created_at > ${r}.created_at and back.created_at <= after.created_at
          and back.runner_profile_json#>${`{${LAST_SAVED_TURN_KEY},missingRunIds}`} @> to_jsonb(array[${r}.id::text]))))`;
}

export async function owesBrokenOffRecord(db: Pick<Db, "select">, input: { companyId: string; runId: string }): Promise<boolean> {
  const [row] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, input.runId), brokenOffWithoutRecordSql("heartbeat_runs")));
  return row !== undefined;
}

export async function markBrokenOff(db: Db, input: { companyId: string; runId: string }, mark: BrokenOffMark | null) {
  const result = sql`(case when jsonb_typeof(${heartbeatRuns.resultJson}) = 'object' then ${heartbeatRuns.resultJson} else '{}'::jsonb end)`;
  await db.update(heartbeatRuns).set({ resultJson: mark ? sql`${result} || ${JSON.stringify({ [BROKEN_OFF_KEY]: mark })}::jsonb` : sql`${result} - ${BROKEN_OFF_KEY}::text` })
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
}

/** Written once, with its reason. It is not looked for again, and its sandbox is not kept for it. */
export async function markNothingToTake(db: Db, input: { companyId: string; runId: string }, reason: NothingToTake) {
  await markBrokenOff(db, input, { schema: "paperclip.broken-off-turn-mark.v1", state: "nothing_to_take", reason, at: new Date().toISOString() });
  logger.info({ runId: input.runId, reason }, "nothing to record of a turn that broke off");
}

const RUNNER_ROOT = [".paperclip-runtime", "paperclip-runner", "sessions"];
/** The session folder of the turn, where its Runner left it or where a start that went back behind it put it. */
const FIND = 'cd "$1" 2>/dev/null || exit 0; for folder in "$2" "$2".crashed-before-*; do state="$folder/runner/runner-state.json"; '
  + 'if test -d "$folder" && test ! -L "$folder" && test -f "$state" && test ! -L "$state"; then printf "%s " "$folder"; '
  // Its size without the home, in KB, and how many files. A sandbox that can't say it leaves that to the store.
  + 'printf "%s %s " "$(du -sk --exclude=pi-home "$folder/runner" 2>/dev/null | cut -f1 | grep -E "^[0-9]+$" || echo 0)" "$(find "$folder/runner" -name pi-home -prune -o -print 2>/dev/null | wc -l | tr -d "[:space:]")"; base64 < "$state" | tr -d "\\n"; echo; fi; done';

const sha256 = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
async function fileSum(path: string) {
  const hash = createHash("sha256"); let bytes = 0;
  for await (const chunk of createReadStream(path)) { hash.update(chunk as Buffer); bytes += (chunk as Buffer).length; }
  return { bytes, sha256: hash.digest("hex") };
}

/**
 * Takes the record out of a sandbox that is awake and that the caller holds. Nothing in the sandbox is changed. Its home stays out:
 * the conversation is not in it, and it can be of any size.
 */
export async function recordBrokenOffTurn(input: { db: Db; companyId: string; runId: string; providerLeaseId: string; remoteCwd: string;
  runner: CommandManagedRuntimeRunner; assertHeld: () => Promise<void> }): Promise<"recorded" | "not_owed" | "no_store" | NothingToTake> {
  const { db, companyId, runId, runner } = input;
  const storage = durableNativeHarnessStorage();
  if (!storage) return "no_store";
  if (!await owesBrokenOffRecord(db, input)) return "not_owed";
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  if (!run) return "not_owed";
  const execution = parseNativeExecutionInput(run.runnerProfileJson?.nativeExecutionInput);
  if (execution.binding.runId !== run.id || execution.binding.companyId !== companyId || execution.binding.agentId !== run.agentId
    || execution.binding.issueId !== run.nativeIssueId) throw new Error("broken_off_turn_binding_mismatch");
  const sessions = posix.join(input.remoteCwd, ...RUNNER_ROOT), session = sha256(run.nativeSessionId!);
  const look = async () => {
    const seen = await runner.execute({ command: "sh", args: ["-c", FIND, "paperclip-broken-off-turn", sessions, session], bypassSession: true, timeoutMs: 30_000 });
    if (seen.exitCode !== 0 || seen.timedOut) throw new Error("broken_off_turn_unreadable");
    return seen.stdout.split("\n").filter(Boolean).map(line => {
      const [folder = "", kilobytes = "0", files = "0", encoded = ""] = line.split(" "), bytes = Buffer.from(encoded, "base64");
      let state: Record<string, unknown> = {};
      try { state = JSON.parse(bytes.toString("utf8")) ?? {}; } catch { /* Cut off in the middle of a write: it names nobody. */ }
      return { folder, bytes: Number(kilobytes) * 1024, files: Number(files), sum: sha256(bytes), state };
    });
  };
  const folders = await look();
  // More than one can name the run: a Runner that was still ending can leave an empty twin where its folder was.
  const named = folders.filter(({ state }) => state.runId === run.id && state.normalizedSessionId === run.nativeSessionId);
  if (!named.length) return nothing(folders.length ? "conversation_went_on" : "no_conversation");
  if (named.some(({ bytes, files }) => bytes > brokenOffTurnLimit.maxBytes || files > brokenOffTurnLimit.maxFiles)) return nothing("too_large");
  for (const found of named) if (await take(found)) return "recorded";
  return nothing("no_conversation");

  async function nothing(reason: NothingToTake) {
    // A start that took the sandbox over changes what lies there.
    await input.assertHeld();
    await markNothingToTake(db, input, reason);
    return reason;
  }

  async function take(found: (typeof folders)[number]): Promise<boolean> {
    if (!storage || !run) return false;
    await input.assertHeld();
    const root = await mkdtemp(join(tmpdir(), "pc-broken-off-"));
    try {
      const copy = join(root, "runner");
      await syncRemoteRunnerDirectoryOut({ runner, sourcePath: posix.join(sessions, found.folder, "runner"), targetPath: copy, mode: 0o700,
        excludeEntries: [`pi-sessions/${session}/pi-home`] });
      // Nobody may have written meanwhile, and the copy has to be of this very state.
      const after = (await look()).find(({ folder }) => folder === found.folder);
      if (after?.sum !== found.sum || sha256(await readFile(join(copy, "runner-state.json"))) !== found.sum) throw new Error("broken_off_turn_changed");
      const files = (await readdir(copy, { recursive: true, withFileTypes: true })).filter(entry => entry.isFile() && entry.name.endsWith(".jsonl"))
        .map(entry => join(entry.parentPath, entry.name)).filter(path => relative(copy, path).split(/[\\/]/u)[0] === "pi-sessions").sort();
      if (!files.length) return false;
      const conversation = await Promise.all(files.map(async path => ({ path: relative(root, path), ...await fileSum(path) })));
      const whose = { agentId: run.agentId, responsibleUserId: run.responsibleUserId, sessionId: run.nativeSessionId!,
        turnEnded: run.status, reason: run.errorCode, finishedAt: run.finishedAt!.toISOString() };
      await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.broken-off-turn.v1", companyId, issueId: run.nativeIssueId, runId,
        ...whose, runnerInstanceId: run.runnerInstanceId, sourceProviderLeaseId: input.providerLeaseId, movedAside: found.folder !== session,
        notHeld: ["home"], conversation, takenAt: new Date().toISOString() }), { mode: 0o600 });
      await input.assertHeld();
      await persistNativeHarnessBackup({ db, storage, root, scopeDigest: nativeSessionScopeDigest(execution), transferIdleTimeoutMs: NATIVE_HARNESS_UPLOAD_IDLE_TIMEOUT_MS,
        owner: { kind: "broken_off_turn", companyId, issueId: run.nativeIssueId!, runId, whose } });
      if (run.resultJson?.[BROKEN_OFF_KEY]) await markBrokenOff(db, input, null);
      return true;
    } finally { await rm(root, { recursive: true, force: true }); }
  }
}

/** How long after the n-th failure it is tried again: from ten minutes to six hours. */
const RETRY_MS = (tries: number) => Math.min(6 * 60 * 60_000, 10 * 60_000 * 2 ** Math.min(tries - 1, 6));

/** Writes down that the record is still owed. The sandbox is kept for it. */
export async function markBrokenOffOwed(db: Db, input: { companyId: string; runId: string }, reason: string): Promise<Date> {
  const [run] = await db.select({ mark: sql<BrokenOffMark | null>`${heartbeatRuns.resultJson}->${BROKEN_OFF_KEY}` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  const tries = (run?.mark?.state === "owed" ? run.mark.tries : 0) + 1, nextAt = new Date(Date.now() + RETRY_MS(tries));
  await markBrokenOff(db, input, { schema: "paperclip.broken-off-turn-mark.v1", state: "owed", tries, nextAt: nextAt.toISOString(), reason, at: new Date().toISOString() });
  return nextAt;
}

/** A failure's own short code, never its text: that can hold what the sandbox said. */
export const brokenOffFailure = (error: unknown) => {
  const text = error instanceof Error ? error.message : "";
  return /^[a-z][a-z0-9_]{3,80}/u.exec(text)?.[0] ?? (error instanceof Error ? error.name : "unknown");
};

/** Reads a record back into an empty folder, by its sums. It starts nothing and changes no save. */
export async function readBrokenOffTurn(db: Db, input: { companyId: string; runId: string; target: string }): Promise<Record<string, unknown> | null> {
  const storage = durableNativeHarnessStorage();
  const [row] = await db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, input.companyId), eq(nativeHarnessBackups.runId, input.runId),
    eq(nativeHarnessBackups.status, BROKEN_OFF)));
  if (!storage || !row) return null;
  const ref = reference(row), wrapped = unwrapNativeHarnessObjectKey(ref, createLocalEncryptedCipher("read")), key = Buffer.from(wrapped.key, "base64");
  const scratch = await mkdtemp(join(tmpdir(), "pc-broken-off-read-"));
  try {
    const encrypted = join(scratch, "encrypted"), archive = join(scratch, "archive");
    await receiveObject(await storage.getObject(ref.companyId, ref.objectKey), ref, encrypted);
    const opened = ref.encoding ? join(scratch, "opened") : archive;
    await pipeline(createReadStream(encrypted), createNativeHarnessObjectDecipher(ref, wrapped, key), createWriteStream(opened, { flags: "wx", mode: 0o600 }));
    if (ref.encoding) await decodeNativeHarnessArchive(ref, opened, createWriteStream(archive, { flags: "wx", mode: 0o600 }));
    assertNativeHarnessPlaintext(await digest(archive), wrapped);
    await restoreNativeHarnessArchive(archive, input.target);
    const manifest = await readFile(join(input.target, "manifest.json"));
    if (`sha256:${sha256(manifest)}` !== ref.manifestSha256) throw new Error("broken_off_turn_manifest_mismatch");
    return JSON.parse(manifest.toString("utf8"));
  } finally { key.fill(0); await rm(scratch, { recursive: true, force: true }); }
}
