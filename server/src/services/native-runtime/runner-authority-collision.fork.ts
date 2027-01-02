import { createHash, randomUUID } from "node:crypto";
import { posix, join } from "node:path";
import { and, desc, eq, inArray, isNull, ne, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { createReadStream } from "node:fs";
import { readdir, readFile, stat } from "node:fs/promises";
import { createInterface } from "node:readline";
import { isUuidLike } from "@paperclipai/shared";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { inspectDurablePrpCheckpointHeader, type DurableRecoveryIdentity, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { loadNativeRunnerCheckpoint, loadNativeRunnerCheckpointHeader } from "./native-runner-checkpoint.js";
import { retiredReusableLeasePredecessors } from "../environment-lease-handoff.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE, readKeptPiCrash } from "./native-terminal-hold.js";
import { startEndedByStop } from "./stopped-start-proof.fork.js";
import { ENDING_ORDERS, fellOpeningConversation } from "./fallen-start.fork.js";
import { sandboxRunRunnerGone } from "./sandbox-runner-port-holders.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./provider-event-types.fork.js";

const sha = (data: Buffer | string) => createHash("sha256").update(data).digest("hex");
// Match authorityArchiveDirectory in the Runner transport, including identity member order.
export const authorityArchiveKey = (identity: DurableRecoveryIdentity) => sha(JSON.stringify(identity)).slice(0, 24);
const fields = ["runnerInstanceId", "environmentLeaseId", "runId", "normalizedSessionId", "turnId", "itemId"] as const;
const matches = (state: Record<string, unknown>, expected: DurableRecoveryIdentity) =>
  fields.every(key => typeof expected[key] === "string" && expected[key] && state[key] === expected[key]);

/** A conversation file as the current save has it, named as in the Runner's state directory. */
export type SavedFile = { path: string; bytes: number; sha256: string; /** In place of the checksum for a damaged file of a save that has no record of it. */ entries?: number };
type Run = { db: Db; execution: NativeExecutionInput; savedHistories?: () => Promise<SavedFile[]> };
/** What names a start, also before its input is written. */
type RunName = { db: Db; execution: { binding: Pick<NativeExecutionInput["binding"], "companyId" | "agentId" | "issueId" | "runId">;
  provider: Pick<NativeExecutionInput["provider"], "kind">; session: Pick<NativeExecutionInput["session"], "normalizedSessionId"> } };

/** Pi also keeps turn-<id>.json beside the folders. There is no session.jsonl under a regular file. */
function missingConversationFile(error: NodeJS.ErrnoException) {
  if (error.code === "ENOENT" || error.code === "ENOTDIR") return null;
  throw error;
}

/** Fork: the conversation files in this session's save, or none when the save is not of this session. The save's own record tells them as
 * they were saved, whatever became of the files since. A save from before that record can only show the files that are there now. */
export async function savedConversationFiles(backup: string, sessionId: string | undefined, damaged = false): Promise<SavedFile[]> {
  const text = await readFile(join(backup, "manifest.json"), "utf8").catch((error: NodeJS.ErrnoException) => { if (error.code === "ENOENT") return null; throw error; });
  const manifest = text === null ? null : JSON.parse(text) as { normalizedSessionId?: unknown; conversationFiles?: SavedFile[] };
  if (!manifest || manifest.normalizedSessionId !== sessionId) return [];
  return manifest.conversationFiles ?? conversationFilesIn(backup, damaged);
}

/** Fork: the conversation files in this folder as they are now. A save keeps them in its manifest. */
export async function conversationFilesIn(backup: string, damaged = false): Promise<SavedFile[]> {
  const missing = (error: NodeJS.ErrnoException) => { if (error.code === "ENOENT") return null; throw error; };
  const names = await readdir(join(backup, "runner", "pi-sessions")).catch(missing) ?? [];
  const files: SavedFile[] = [];
  for (const name of names) {
    const path = posix.join("pi-sessions", name, "session.jsonl"), saved = join(backup, "runner", path);
    if (!(await stat(saved).catch(missingConversationFile))?.isFile()) continue;
    const hash = createHash("sha256");
    let bytes = 0;
    for await (const chunk of createReadStream(saved) as AsyncIterable<Buffer>) { hash.update(chunk); bytes += chunk.length; }
    files.push({ path, bytes, sha256: hash.digest("hex"), ...damaged && { entries: await entriesIn(saved) } });
  }
  return files;
}

/** The entries of a conversation file, one after the other: each by its own id, or whole when it has none. */
async function* entriesOf(file: string) {
  for await (const line of createInterface({ input: createReadStream(file), crlfDelay: Infinity })) {
    let entry: { type?: unknown; id?: unknown } | null = null;
    try { entry = JSON.parse(line); } catch { /* A line cut short is no entry. */ }
    if (entry) yield { id: typeof entry.id === "string" ? entry.id : line, begins: entry.type === "session" };
  }
}

async function entriesIn(file: string) { let entries = 0; for await (const _ of entriesOf(file)) entries++; return entries; }

async function shaOfBeginning(file: string, bytes: number) {
  const hash = createHash("sha256");
  for await (const chunk of createReadStream(file, { end: bytes - 1 }) as AsyncIterable<Buffer>) hash.update(chunk);
  return hash.digest("hex");
}

/** Fork: what a new copy of this session is beside the current save. Null: it holds the whole conversation of the save, or
 * another conversation. `older`: it lacks entries and has none that the save doesn't know. A sandbox that was just woken can
 * show such a version for a while. `parted`: a turn was answered on an older version, so each has entries that the other
 * lacks, and no later copy can hold them all. The file only grows; a newer Pi may write it anew, with the same entries. */
export async function besideTheSave(saved: string, copy: string, sessionId: string | undefined): Promise<"older" | "parted" | null> {
  for (const { path, bytes, sha256 } of await savedConversationFiles(saved, sessionId)) {
    if (!bytes) continue;
    const file = join(copy, "runner", path);
    if (!(await stat(file).catch(missingConversationFile))?.isFile()) return "older";
    if (await shaOfBeginning(file, bytes) === sha256) continue;
    const known: { id: string; begins: boolean }[] = [];
    for await (const entry of entriesOf(join(saved, "runner", path))) known.push(entry);
    const ids = new Set(known.map(entry => entry.id));
    let held = 0, another = false, own = false;
    for await (const entry of entriesOf(file)) {
      if (held === 0 && entry.begins && known[0]?.begins && entry.id !== known[0].id) { another = true; break; }
      if (entry.id === known[held]?.id) held++;
      else if (!ids.has(entry.id)) own = true;
    }
    if (!another && held < known.length) return own ? "parted" : "older";
  }
  return null;
}

/** Fork: whether a new copy can lack something of the last save, whose file on this server is damaged or gone while the store gives no whole one
 * to compare with. The copy must begin with exactly what was saved. Beside a save that has no record of it, it must be as long as the
 * damaged file and have as many entries. */
export async function mayLackEntries(saved: string, copy: string, sessionId: string | undefined): Promise<boolean> {
  for (const { path, bytes, sha256, entries } of await savedConversationFiles(saved, sessionId, true)) {
    const file = join(copy, "runner", path), found = await stat(file).catch(missingConversationFile);
    if (!found?.isFile() || found.size < bytes) return true;
    if (entries !== undefined ? await entriesIn(file) < entries : bytes > 0 && await shaOfBeginning(file, bytes) !== sha256) return true;
  }
  return false;
}

/** Every state a Runner writes for itself. */
const LIFECYCLES = ["connecting", "ready", "backpressure", "recoverable_failure", "unrecoverable", "suspended", "stopped", "revoked"];

async function isRunning(db: Db, { binding }: NativeExecutionInput, prior: DurableRecoveryIdentity) {
  const [current] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, binding.companyId),
    eq(heartbeatRuns.nativeIssueId, binding.issueId), eq(heartbeatRuns.agentId, binding.agentId),
    eq(heartbeatRuns.nativeSessionId, prior.normalizedSessionId), eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.status, "running")));
  return !!current;
}
/** The failed start's own identity, when it is the one in the live state and on the same Runner, workspace and session as A. */
function sameRunner(header: string | null | undefined, prior: DurableRecoveryIdentity, live: Record<string, unknown>) {
  const identity = inspectDurablePrpCheckpointHeader(header ?? "");
  return identity && matches(live, identity) && identity.runnerInstanceId === prior.runnerInstanceId &&
    identity.environmentLeaseId === prior.environmentLeaseId && identity.normalizedSessionId === prior.normalizedSessionId ? identity : null;
}

/** Every event of a turn, its items and its tool calls, also those that `PROVIDER_WORK_EVENT_TYPES` does not name. */
const OF_A_TURN = /^(turn|item|tool|semantic_tool)\./;

/** What a Runner says after it opened the saved conversation, when no turn is under way in it. */
const openedWithoutTurn = (result: unknown) => (result as { status?: unknown } | undefined)?.status === "resumed"
  && (result as { activeProviderTurnId?: unknown }).activeProviderTurnId === null;

/** A start that failed before any turn gives way to the next start of the same saved conversation, whoever begins it:
 * the server's own repeat, a Retry or a person's message. The live state only names the failed run B. B's own rows and
 * journal prove the failed attach, on the same Runner, workspace and session as A. A Runner that ended in order shows it
 * in its state; of any other the box must say that its process is gone (`gone`). */
async function failedAttachIdentity({ db, execution }: Run, prior: DurableRecoveryIdentity, live: Record<string, unknown>,
  gone: (runId: string) => Promise<boolean>) {
  const { companyId, issueId, agentId, runId: currentRunId } = execution.binding, runId = live.runId;
  if (execution.provider.kind !== "pi_rpc" || execution.session.normalizedSessionId !== prior.normalizedSessionId ||
      typeof runId !== "string" || runId === prior.runId || runId === currentRunId) return null;
  if (!await isRunning(db, execution, prior) || !await fellOpeningConversation(db, { companyId, issueId, agentId, runId, normalizedSessionId: prior.normalizedSessionId,
    runnerInstanceId: prior.runnerInstanceId })) return null;
  const journal = await loadNativeRunnerCheckpoint(db, { companyId, issueId, runId });
  if (!journal || journal.predecessor || journal.workCommandIds.length !== 1) return null;
  const identity = sameRunner(journal.records.get("header"), prior, live);
  if (!identity || identity.runId !== runId) return null;
  const receipts = live.processedCommands as Record<string, Record<string, unknown>> | undefined;
  if (!receipts || live.compactedThroughControllerSeq !== 0 || live.warmTransition != null || !Array.isArray(live.outbox)) return null;
  // The journal holds every command before it is sent. After the attach only the orders to end may follow. The attach failed, or
  // the Runner fell silent after it (fellSilentAfterAttach).
  const sent = [...journal.records.keys()].filter(key => key.startsWith("command:")).length;
  const commands = Array.from({ length: sent }, (_, index) => JSON.parse(journal.records.get(`command:${index + 1}`) ?? "null"));
  const seen = Object.keys(receipts).length;
  if (seen < 1 || seen > sent || live.lastControllerCommandSeq !== seen) return null;
  for (const [index, command] of commands.entries()) {
    const receipt = receipts[command?.commandId], first = index === 0;
    if (!command || (first ? command.type !== "run.attach" || command.status !== "failed" && !(command.status === "completed" && openedWithoutTurn(command.result?.result))
      : !ENDING_ORDERS.includes(command.type))) return null;
    if (!receipt ? index < seen : receipt.commandId !== command.commandId || receipt.commandType !== command.type ||
        receipt.controllerSeq !== index + 1 || (first && (receipt.status !== command.status || receipt.status === "completed" && !openedWithoutTurn(receipt.result)))) return null;
  }
  const ended = live.lifecycle === "suspended" && sent === 3 && seen === 3 && live.outbox.length === 0 &&
    live.pendingTerminalDelivery == null && live.pendingProviderCleanup == null && commands.every((command, index) =>
      command.type === ["run.attach", ...ENDING_ORDERS][index] && command.status === (index ? "completed" : "failed") &&
      receipts[command.commandId]!.status === command.status);
  if (ended) return identity;
  // Cut off while it ended: what it could not deliver or finish may only belong to those orders, never to a turn.
  const open = [live.pendingTerminalDelivery, live.pendingProviderCleanup].filter(value => value != null) as Record<string, unknown>[];
  if (open.some(value => !commands.some((command, index) => index > 0 && command.commandId === value.commandId)) ||
      live.outbox.some(entry => typeof entry?.eventType !== "string" || PROVIDER_WORK_EVENT_TYPES.includes(entry.eventType) || OF_A_TURN.test(entry.eventType))) return null;
  return await gone(runId) ? identity : null;
}

/** Fork: B's Runner wrote its first state and ended before it listened, because its port was taken. No order and no
 * connection ever reached it. B's own rows prove that; the box must say that no process of it is left. */
async function neverListenedIdentity({ db, execution }: Run, prior: DurableRecoveryIdentity, live: Record<string, unknown>,
  gone: (runId: string) => Promise<boolean>) {
  const { companyId, issueId, agentId, runId: currentRunId } = execution.binding, runId = live.runId;
  if (execution.provider.kind !== "pi_rpc" || execution.session.normalizedSessionId !== prior.normalizedSessionId ||
      typeof runId !== "string" || !isUuidLike(runId) || runId === prior.runId || runId === currentRunId ||
      live.lastConnectionProtocolVersion != null || live.ackedSourceSeq !== 0 || live.compactedThroughControllerSeq !== 0 ||
      live.pendingTerminalDelivery != null || live.pendingProviderCleanup != null || live.warmTransition != null ||
      !Array.isArray(live.outbox) || live.outbox.some(entry => entry?.eventType !== "runner.reconciled") ||
      !live.processedCommands || Object.keys(live.processedCommands).length || !await isRunning(db, execution, prior)) return null;
  const binding = { companyId, agentId, issueId, runId };
  const { preTurnFailure } = await import("./pre-turn-session.js");
  if ((await preTurnFailure(db, binding))?.detail?.runnerExitedBeforeSessionOpen !== true) return null;
  const identity = sameRunner(await loadNativeRunnerCheckpointHeader(db, binding), prior, live);
  if (!identity) return null;
  const [shared] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, companyId), eq(environmentLeases.issueId, issueId),
    eq(environmentLeases.heartbeatRunId, currentRunId), eq(environmentLeases.status, "active"),
    sql`exists (select 1 from ${environmentLeases} other where other.company_id <> ${companyId} and other.status = 'active'
      and other.provider = ${environmentLeases.provider} and other.provider_lease_id = ${environmentLeases.providerLeaseId})`)).limit(1);
  return !shared && await gone(runId) ? identity : null;
}

// Fork: unlike the suspended crash above, this Runner was stopped while
// connecting. Its journal received no command. Bind it to the successor's
// checked writer and the exact preceding lease, not a filename.
async function stoppedSignInIdentity({ db, execution }: Run, prior: DurableRecoveryIdentity, live: Record<string, unknown>) {
  const empty = (value: unknown) => !!value && typeof value === "object" && !Array.isArray(value) && !Object.keys(value).length;
  if (execution.provider.kind !== "pi_rpc" || execution.session.normalizedSessionId !== prior.normalizedSessionId ||
      live.lifecycle !== "connecting" || live.generation !== 1 || live.lastConnectionProtocolVersion != null ||
      live.lastControllerCommandSeq !== 0 || live.nextSourceSeq !== 1 || live.ackedSourceSeq !== 0 ||
      live.compactedThroughControllerSeq !== 0 || live.pendingTerminalDelivery != null || live.pendingProviderCleanup != null ||
      live.warmTransition != null || !Array.isArray(live.outbox) || live.outbox.length || !empty(live.processedCommands) ||
      !empty(live.processedCommandFingerprints) || !empty(live.executorEventReceipts) || !empty(live.v2ReplayEvents)) return null;
  const { companyId, agentId, issueId, runId } = execution.binding;
  const [current, other] = await db.select({ context: heartbeatRuns.contextSnapshot, lease: environmentLeases }).from(heartbeatRuns)
    .innerJoin(environmentLeases, and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.issueId, issueId),
      eq(environmentLeases.heartbeatRunId, runId), eq(environmentLeases.status, "active")))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.nativeSessionId, prior.normalizedSessionId), eq(heartbeatRuns.status, "running"))).limit(2);
  if (other) return null;
  const id = current?.context?.previousRunId, lease = current?.lease;
  const pin = current?.context?.preTurnRetrySession as Record<string, unknown> | undefined;
  if (typeof id !== "string" || id !== live.runId || pin?.receivingRunId !== runId || pin.lastRunId !== prior.runId ||
      !lease?.providerLeaseId || !lease.provider) return null;
  // Fork: a shared box proves no handoff. Check once in the same snapshot,
  // without fetching any other company's lease data.
  const all = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
    eq(environmentLeases.provider, lease.provider), eq(environmentLeases.providerLeaseId, lease.providerLeaseId),
    sql`not exists (select 1 from ${environmentLeases} other where other.company_id <> ${companyId}
      and other.provider = ${lease.provider} and other.provider_lease_id = ${lease.providerLeaseId} limit 1)`));
  const previous = retiredReusableLeasePredecessors(lease, all.filter(l => l.id !== lease.id))?.[0];
  if (previous?.heartbeatRunId !== id || previous.issueId !== issueId) return null;
  const binding = { companyId, agentId, issueId, runId: id };
  const { preTurnFailure } = await import("./pre-turn-session.js");
  const proof = await preTurnFailure(db, binding);
  if (proof?.detail?.piSignInWait !== "await_remote_stop" || proof.inherited !== prior.runId || !("retiredLeases" in proof)
    || !proof.retiredLeases.some(row => row.id === previous.id)) return null;
  const identity = inspectDurablePrpCheckpointHeader(await loadNativeRunnerCheckpointHeader(db, binding) ?? "");
  return identity && matches(live, identity) && identity.runnerInstanceId === prior.runnerInstanceId &&
    identity.environmentLeaseId === prior.environmentLeaseId && identity.normalizedSessionId === prior.normalizedSessionId ? identity : null;
}

/** Fork: a person's Stop ended the start of the run before this one, before there was a session. Its Runner stopped in order: it was told
 * to open the conversation, to drain and to suspend, and nothing else. The conversation is as the run before it left it. Require that very
 * run, directly before this one, on the same Runner, lease and session, without a turn, an event of work or a result. */
async function stoppedStartIdentity({ db, execution }: RunName, prior: DurableRecoveryIdentity, live: Record<string, unknown>) {
  if (execution.provider.kind !== "pi_rpc" || execution.session.normalizedSessionId !== prior.normalizedSessionId || typeof live.runId !== "string") return null;
  const { companyId, agentId, issueId } = execution.binding, runId = live.runId;
  const [before] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.agentId, agentId),
      ne(heartbeatRuns.id, execution.binding.runId))).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (before?.id !== runId) return null;
  const stopped = await startEndedByStop(db, { companyId, agentId, issueId, normalizedSessionId: prior.normalizedSessionId, runId });
  if (!stopped || stopped.runnerInstanceId !== prior.runnerInstanceId) return null;
  const journal = await loadNativeRunnerCheckpoint(db, { companyId, issueId, runId });
  if (!journal || journal.predecessor) return null;
  const identity = inspectDurablePrpCheckpointHeader(journal.records.get("header") ?? "");
  if (!identity || !matches(live, identity) || identity.runId !== runId || identity.runnerInstanceId !== prior.runnerInstanceId
    || identity.environmentLeaseId !== prior.environmentLeaseId || identity.normalizedSessionId !== prior.normalizedSessionId) return null;
  const commands = live.processedCommands as Record<string, Record<string, unknown>> | undefined;
  const sent = [...journal.records.keys()].filter(key => key.startsWith("command:")).map(key => JSON.parse(journal.records.get(key)!) as Record<string, unknown>)
    .sort((a, b) => Number(a.controllerSeq) - Number(b.controllerSeq));
  if (!commands || live.compactedThroughControllerSeq !== 0 || live.pendingTerminalDelivery != null || live.pendingProviderCleanup != null
    || live.warmTransition != null || !Array.isArray(live.outbox) || live.outbox.length !== 0
    || live.lastControllerCommandSeq !== sent.length || Object.keys(commands).length !== sent.length) return null;
  // A close that was asked for twice drains twice.
  if (sent.length < 3 || !sent.every((command, index) => {
    const receipt = commands[String(command.commandId)], type = index === 0 ? "run.attach" : index === sent.length - 1 ? "runner.suspend" : "runner.drain";
    // The Runner can also have opened the saved conversation before it was told to end. It then says so, and that no turn is under way in it.
    const opened = receipt?.result as { status?: unknown; activeProviderTurnId?: unknown } | undefined;
    const over = index > 0 ? command.status === "completed" : command.status === "failed"
      || command.status === "completed" && opened?.status === "resumed" && opened.activeProviderTurnId === null;
    return over && command.type === type && Number(command.controllerSeq) === index + 1
      && receipt?.commandType === type && receipt.controllerSeq === index + 1 && receipt.status === command.status;
  })) return null;
  return identity;
}

type StoppedStartLook = { runner: Pick<CommandManagedRuntimeRunner, "execute">; stateDirectory: string;
  prior: DurableRecoveryIdentity; live: Record<string, unknown>; current: RunName };

const priorOf = ({ prior }: Pick<StoppedStartLook, "prior">) => Object.fromEntries(fields.map(key => [key, prior[key]])) as Record<(typeof fields)[number], string>;
const asidePath = (input: Pick<StoppedStartLook, "stateDirectory" | "prior">) =>
  posix.join(posix.dirname(input.stateDirectory), "authority-epochs", `epoch-${authorityArchiveKey(priorOf(input))}`, "runner-state.json");

/** Fork: the state of `prior` that a later start has put aside in the sandbox. False: nothing lies there, or something else. Null: no answer. */
async function stateSetAside(input: Pick<StoppedStartLook, "runner" | "stateDirectory" | "prior">): Promise<{ state: Record<string, unknown>; sha256: string } | false | null> {
  const prior = priorOf(input);
  const result = await input.runner.execute({ command: "node", args: ["-e", `
const fs = require('node:fs'), stat = fs.lstatSync(process.argv[1], { throwIfNoEntry: false });
process.stdout.write(!stat || !stat.isFile() || stat.size === 0 || stat.size > 16777216 ? 'none'
  : fs.readFileSync(process.argv[1], { flag: fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW }).toString('base64'));
`, asidePath(input)], bypassSession: true, timeoutMs: 10_000 }).catch(() => null);
  if (!result || result.exitCode !== 0 || result.timedOut) return null;
  try {
    const bytes = Buffer.from(result.stdout, "base64"), state: Record<string, unknown> = JSON.parse(bytes.toString("utf8"));
    return state.schema === "paperclip.runner.durable.state.v1" && state.lifecycle === "suspended" && matches(state, prior) ? { state, sha256: sha(bytes) } : false;
  } catch { return false; }
}

/** Fork: another server than the one that ran the conversation's last turn asks the sandbox how that turn's Runner ended. Since then a start that
 * a person's Stop ended has put its own state there, and the asked one lies in its archive. Returns that archived state, or null. */
export async function stateBeforeStoppedStart(input: StoppedStartLook): Promise<Record<string, unknown> | null> {
  return await provedStoppedStart(input) && (await stateSetAside(input) || null)?.state || null;
}

const provedStoppedStart = async ({ live, prior, current }: StoppedStartLook) =>
  live.runId !== prior.runId && live.lifecycle === "suspended" && await stoppedStartIdentity(current, prior, live) !== null;

/** Fork: the same as a question, before the start chooses its conversation. Null: the sandbox gave no answer. */
export async function conversationBehindStoppedStart(input: StoppedStartLook): Promise<boolean | null> {
  if (!await provedStoppedStart(input)) return false;
  const aside = await stateSetAside(input);
  return aside && true;
}

/** Fork: a start puts the old Runner state aside, and only then its Runner writes a new one. A Stop between the two leaves the place empty.
 * Put a copy of that state in the place; the one aside stays as it is, and the next start's own move settles two equal ones. The caller has
 * proved that this start did nothing, and `prior` names the state. The copy is written whole under a name of its own and then linked, so that a
 * file that lies in the place by now is never replaced: "taken". False: nothing whole of `prior` lies aside, or a Runner works on this folder,
 * or the sandbox couldn't tell. Null: no answer. The copy may lie in the place then, and a second call says "taken". */
export async function putBackStateSetAside(input: Omit<StoppedStartLook, "live" | "current">): Promise<"back" | "taken" | false | null> {
  const aside = await stateSetAside(input);
  if (!aside) return aside;
  const result = await input.runner.execute({ command: "node", args: ["-e", `
const fs = require('node:fs'), [aside, folder, sha256, name] = process.argv.slice(1), copy = folder + '/' + name;
for (const id of fs.readdirSync('/proc').filter(entry => Number(entry))) {
  let args = [];
  try { args = fs.readFileSync('/proc/' + id + '/cmdline', 'utf8').split(String.fromCharCode(0)); }
  catch (error) { if (error.code !== 'ENOENT' && error.code !== 'ESRCH') throw error; }
  if ((args[0] || '').split('/').pop() === 'paperclip-runnerd' && args.includes(folder)) process.exit(1);
}
const bytes = fs.readFileSync(aside, { flag: fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW });
if (require('node:crypto').createHash('sha256').update(bytes).digest('hex') !== sha256) process.exit(1);
let answer = 'back';
try {
  fs.writeFileSync(copy, bytes, { flag: 'wx', mode: 0o600, flush: true });
  try { fs.linkSync(copy, folder + '/runner-state.json'); } catch (error) { if (error.code !== 'EEXIST') throw error; answer = 'taken'; }
} finally { fs.rmSync(copy, { force: true }); }
process.stdout.write(answer);
`, asidePath(input), input.stateDirectory, aside.sha256, `runner-state.put-back-${randomUUID()}`], bypassSession: true, timeoutMs: 10_000 }).catch(() => null);
  // The script itself ends with 0 or 1. Anything else ended it from outside.
  if (!result || result.timedOut || result.exitCode !== 0 && result.exitCode !== 1) return null;
  return result.exitCode === 0 && (result.stdout === "back" || result.stdout === "taken") ? result.stdout : false;
}

// Only after the stock script refuses two different regular copies. Use the same box and
// filesystem. No state bytes in argv; check the source again after the decision. A link
// that survived a lost reply is safe to finish only if it still names the same file.
const files = `
const fs = require('node:fs'), path = require('node:path'), crypto = require('node:crypto');
const [live, archived, liveHash, archiveHash, destination, start] = process.argv.slice(1);
function check(ok) { if (!ok) process.exit(1); }
function directory(p) { check(fs.lstatSync(p).isDirectory()); }
function read(p) {
  const stat = fs.lstatSync(p);
  check(stat.isFile() && stat.size > 0 && stat.size <= 16777216);
  const data = fs.readFileSync(p, { flag: fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW });
  check(data.length === stat.size);
  return data;
}
function verify(p, expected) { check(crypto.createHash('sha256').update(read(p)).digest('hex') === expected); }
directory(path.dirname(live)); directory(path.dirname(path.dirname(archived))); directory(path.dirname(archived));
`;
const readPair = files + `
process.stdout.write(read(live).toString('base64') + '\\n' + read(archived).toString('base64'));
`;
const movePair = files + `
function linked(p, file) {
  const stat = fs.lstatSync(p, { bigint: true });
  return stat.isFile() && stat.dev === file.dev && stat.ino === file.ino;
}
const dir = path.dirname(destination), note = path.join(dir, 'moved-for');
const done = () => process.stdout.write('archived:' + liveHash + ':' + archiveHash);
function move() {
verify(live, liveHash); verify(archived, archiveHash);
try { fs.mkdirSync(dir, {mode: 0o700}); } catch (e) { if (e.code !== 'EEXIST') throw e; }
directory(dir);
try { fs.linkSync(live, destination); } catch (e) { if (e.code !== 'EEXIST') throw e; }
const file = fs.lstatSync(destination, { bigint: true });
check(file.isFile() && linked(live, file));
verify(destination, liveHash);
// Never unlink the public live name. Capture whatever now occupies it privately.
const capture = fs.mkdtempSync(path.join(dir, '.capture-'));
const held = path.join(capture, 'runner-state.json');
fs.renameSync(live, held);
if (!linked(held, file) || !linked(destination, file)) {
  // An intervening writer keeps its bytes even if the name is already taken again.
  fs.linkSync(held, live);
  process.exit(1);
}
verify(held, liveHash);
check(linked(destination, file));
fs.unlinkSync(held);
fs.rmdirSync(capture);
verify(archived, archiveHash);
verify(destination, liveHash);
check(!fs.lstatSync(live, { throwIfNoEntry: false }));
fs.writeFileSync(note, start, { mode: 0o600 });
done();
}
// A sandbox can run one command twice and hand back the second answer. Only the start that made the move hears
// "done" again; to any other start an empty place is no answer.
if (fs.lstatSync(live, { throwIfNoEntry: false })) move();
else { check(read(note).toString() === start); verify(archived, archiveHash); verify(destination, liveHash); done(); }
`;

/** The sandbox showed less than the save and never showed the whole conversation afterwards. */
export class SavedHistoryOutOfSightError extends Error {
  constructor() { super("runner_saved_history_out_of_sight"); }
}

// A box that was just woken can show an older version of a file. The conversation in it must begin with all that the
// current save holds, or the next save would put the older one in the place of the newer.
const beginsWithSave = `
const fs = require('node:fs'), path = require('node:path'), crypto = require('node:crypto');
function less() { fs.writeSync(1, 'less'); process.exit(1); }
for (const saved of JSON.parse(process.argv[2])) {
  let file;
  try { file = fs.openSync(path.join(process.argv[1], saved.path), fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW); }
  catch (error) { if (error.code === 'ENOENT' || error.code === 'ENOTDIR') less(); throw error; }
  const stat = fs.fstatSync(file), hash = crypto.createHash('sha256'), part = Buffer.alloc(1048576);
  // The file only grows, and damage can take entries away, or all of them. So its length counts beside a damaged file, too.
  if (!stat.isFile() || stat.size < saved.bytes) less();
  if (saved.entries !== undefined) {
    const held = fs.readFileSync(file, 'utf8').split(/\\r?\\n/).filter(line => { try { return !!JSON.parse(line); } catch { return false; } }).length;
    if (held < saved.entries) less();
    continue;
  }
  for (let at = 0; at < saved.bytes;) {
    const read = fs.readSync(file, part, 0, Math.min(part.length, saved.bytes - at), at);
    if (!read) less();
    hash.update(part.subarray(0, read)); at += read;
  }
  if (hash.digest('hex') !== saved.sha256) less();
}
process.stdout.write('whole');
`;

/** Fork: give a waking sandbox ten seconds to show the whole conversation. Silence cannot undo an answer,
 * and an unreadable save tells us nothing about what the sandbox holds. */
export async function conversationHoldsSave({ runner, runnerDirectory, savedHistories }: {
  runner: Pick<CommandManagedRuntimeRunner, "execute">; runnerDirectory: string; savedHistories?: () => Promise<SavedFile[]>;
}): Promise<void> {
  const histories = await savedHistories?.().catch(() => null);
  if (!histories?.length) return;
  const deadline = Date.now() + 10_000;
  let sawLess = false;
  for (let remaining = 10_000; remaining > 0; remaining = deadline - Date.now()) {
    const seen = await runner.execute({ command: "node", args: ["-e", beginsWithSave, runnerDirectory, JSON.stringify(histories)],
      bypassSession: true, timeoutMs: remaining }).catch(() => null);
    if (seen && !seen.timedOut) {
      if (seen.exitCode === 0 && seen.stdout === "whole") return;
      if (seen.exitCode === 1 && seen.stdout === "less") sawLess = true;
    }
    const wait = Math.min(500, deadline - Date.now());
    if (wait > 0) await new Promise(done => setTimeout(done, wait));
  }
  if (sawLess) throw new SavedHistoryOutOfSightError();
}

/** How long each command of the move may take: as long as Pi may take to open the conversation. A slow disk is not a
 * refusal, and a cut move loses the conversation. A second try instead could meet the first one still at work. */
export const AUTHORITY_MOVE_LIMIT_MS = 48_000;

export async function resolveRunnerAuthorityCollision(input: {
  runner: Pick<CommandManagedRuntimeRunner, "execute">; sourcePath: string; archivedStatePath: string;
  archiveKey: string; priorIdentity: DurableRecoveryIdentity; current?: Run; limitMs?: number;
}): Promise<Record<string, unknown> | null> {
  const { runner, priorIdentity: prior, sourcePath, archivedStatePath } = input;
  if (authorityArchiveKey(prior) !== input.archiveKey) return null;
  const execute = async (script: string, ...args: string[]) => {
    const result = await runner.execute({ command: "node", args: ["-e", script, sourcePath, archivedStatePath, ...args],
      bypassSession: true, timeoutMs: input.limitMs ?? AUTHORITY_MOVE_LIMIT_MS });
    if (result.exitCode !== 0 || result.timedOut) throw new Error("runner_remote_authority_archive_failed");
    return result.stdout;
  };
  const pair = (await execute(readPair)).split("\n");
  if (pair.length !== 2) return null;
  const [live, archived] = pair.map(line => {
    const bytes = Buffer.from(line, "base64");
    const state: Record<string, unknown> = JSON.parse(bytes.toString("utf8"));
    if (bytes.toString("base64") !== line || state.schema !== "paperclip.runner.durable.state.v1" ||
        !LIFECYCLES.includes(String(state.lifecycle)) ||
        !Number.isSafeInteger(state.lastControllerCommandSeq) || Number(state.lastControllerCommandSeq) < 0) {
      throw new Error("runner_remote_authority_archive_failed");
    }
    return { state, hash: sha(bytes) };
  });
  if (!live || !archived || archived.state.lifecycle !== "suspended" || !matches(archived.state, prior) ||
      live.state.runId === prior.runId || !input.current) return null;
  // Fork: a Runner that lost its server is connecting again too. Only one that never got a command was stopped at sign-in.
  const session = posix.dirname(posix.dirname(sourcePath));
  const gone = (runId: string) => sandboxRunRunnerGone({ runner, runId, runnerInstanceId: prior.runnerInstanceId,
    runtimeRoot: posix.dirname(posix.dirname(session)), sessionDirectory: posix.basename(session) });
  const failed = live.state.lifecycle === "connecting" && live.state.lastControllerCommandSeq === 0
    ? await stoppedSignInIdentity(input.current, prior, live.state) ?? await neverListenedIdentity(input.current, prior, live.state, gone)
    : await failedAttachIdentity(input.current, prior, live.state, gone) ?? await stoppedStartIdentity(input.current, prior, live.state);
  if (!failed) return null;
  await conversationHoldsSave({ runner, runnerDirectory: posix.dirname(sourcePath), savedHistories: input.current.savedHistories });
  const destination = posix.join(posix.dirname(posix.dirname(archivedStatePath)), `epoch-${authorityArchiveKey(failed)}`, "runner-state.json");
  const answer = await execute(movePair, live.hash, archived.hash, destination, input.current.execution.binding.runId);
  return answer === `archived:${live.hash}:${archived.hash}` ? archived.state : null;
}

/** Fork: the good state lies in its archive, and its live place is empty: a server that has not put it aside itself reads it
 * there. The archive stays; the ordinary step takes the copy away again when it finds the two alike. */
export async function showArchivedState(runner: Pick<CommandManagedRuntimeRunner, "execute">, live: string, archived: string): Promise<void> {
  const shown = await runner.execute({ command: "sh", args: ["-c",
    'set -eu; umask 077; test -f "$2" && test ! -L "$2" && test ! -e "$1" && test ! -L "$1"; cp -- "$2" "$1.shown"; ln -- "$1.shown" "$1"; rm -f -- "$1.shown"',
    "paperclip-runner-archived-state-show", live, archived], bypassSession: true, timeoutMs: AUTHORITY_MOVE_LIMIT_MS });
  if (shown.exitCode !== 0 || shown.timedOut) throw new Error("runner_remote_authority_archive_failed");
}
