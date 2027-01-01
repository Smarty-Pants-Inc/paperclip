import { createHash } from "node:crypto";
import { posix } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { inspectDurablePrpCheckpointHeader, type DurableRecoveryIdentity, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { loadNativeRunnerCheckpoint, loadNativeRunnerCheckpointHeader } from "./native-runner-checkpoint.js";
import { retiredReusableLeasePredecessors } from "../environment-lease-handoff.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE, personsPiCrash, readKeptPiCrash, type KeptPiCrash } from "./native-terminal-hold.js";
import { inspectSandboxSessionRunner } from "./sandbox-runner-port-holders.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";

const sha = (data: Buffer | string) => createHash("sha256").update(data).digest("hex");
// Match authorityArchiveDirectory in the Runner transport, including identity member order.
export const authorityArchiveKey = (identity: DurableRecoveryIdentity) => sha(JSON.stringify(identity)).slice(0, 24);
const fields = ["runnerInstanceId", "environmentLeaseId", "runId", "normalizedSessionId", "turnId", "itemId"] as const;
const matches = (state: Record<string, unknown>, expected: DurableRecoveryIdentity) =>
  fields.every(key => typeof expected[key] === "string" && expected[key] && state[key] === expected[key]);

type Run = { db: Db; execution: NativeExecutionInput };

/** Every state a Runner writes for itself. */
const LIFECYCLES = ["connecting", "ready", "backpressure", "recoverable_failure", "unrecoverable", "suspended", "stopped", "revoked"];
/** The orders that end a Runner, in the order the controller gives them. */
const ENDING_ORDERS = ["runner.drain", "runner.suspend"];
/** What a Runner says of itself and of the provider's launch. Every other event can be a provider's work. */
const saidByRunner = (eventType: unknown) => typeof eventType === "string" && (eventType === "harness.diagnostic" || eventType.startsWith("runner."));

/** Fork: whether this run's Runner has ended. Its marker must be there and no process may carry its id. A computer that was just
 * woken can hide files or give no answer. That is asked again within the bound, and is never read as an end. */
async function runnerGone(runner: Pick<CommandManagedRuntimeRunner, "execute">, stateDirectory: string, runId: string, runnerInstanceId: string) {
  for (const deadline = Date.now() + 10_000; ;) {
    const box = await inspectSandboxSessionRunner({ runner: runner as CommandManagedRuntimeRunner, stateDirectory });
    if (box?.state?.runId === runId && box.state.runnerInstanceId === runnerInstanceId && box.markerRunnerIdMatchesState &&
        box.procfs && box.unreadableProcesses === 0 && !box.processes.some(process => process.carriesRunnerId && process.state !== "Z")) return true;
    if (Date.now() >= deadline) return false;
    await new Promise(done => setTimeout(done, 500));
  }
}

/** The delivered crash decision chooses B, never a filename or an incoming wake. The saved
 * provider session predates B; its presence isn't an accepted turn. Require B's own failed
 * attach and nothing but orders to end after it, on the same Runner, lease and session as A.
 * A Runner that ended in order shows it in its state; of any other the computer must say that
 * its process is gone (`gone`). */
async function failedAttachIdentity({ db, execution }: Run, prior: DurableRecoveryIdentity, live: Record<string, unknown>,
  gone: (runId: string) => Promise<boolean>, delivery?: KeptPiCrash) {
  if (execution.provider.kind !== "pi_rpc" || execution.session.normalizedSessionId !== prior.normalizedSessionId) return null;
  const kept = delivery ?? await readKeptPiCrash(db, execution.binding) ?? await personsPiCrash(db, execution.binding, live.runId);
  if (!kept || kept.nativeSessionId !== prior.normalizedSessionId || kept.sourceRunId === prior.runId ||
      kept.sourceRunId === kept.runId || live.runId !== kept.sourceRunId) return null;
  const { companyId, issueId, agentId, sourceRunId: runId } = kept;
  const [failed] = await db.select({ detail: nativeRunFinalizations.failureDetail }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId),
      eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.phase, "terminal_failure"),
      eq(nativeRunFinalizations.failureCode, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), isNull(nativeRunFinalizations.resultId),
      isNull(nativeRunFinalizations.leaseOwner)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.id, runId), eq(heartbeatRuns.nativeSessionId, kept.nativeSessionId), eq(heartbeatRuns.runnerInstanceId, prior.runnerInstanceId),
      eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.driverKind, "pi_rpc"), eq(heartbeatRuns.status, "failed"),
      eq(heartbeatRuns.errorCode, NATIVE_PROVIDER_CRASH_HOLD_CAUSE)));
  const crash = failed?.detail?.providerCrash as { failedStage?: unknown } | undefined;
  if (!["initialize", "thread_open"].includes(String(crash?.failedStage)) || failed?.detail?.providerEventsExist !== false) return null;
  // Includes both acceptance events and every progress event, in this company only.
  const [event] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES))).limit(1);
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.runId, runId))).limit(1);
  if (event || result) return null;
  const journal = await loadNativeRunnerCheckpoint(db, { companyId, issueId, runId });
  if (!journal || journal.predecessor || journal.workCommandIds.length !== 1) return null;
  const identity = inspectDurablePrpCheckpointHeader(journal.records.get("header") ?? "");
  if (!identity || !matches(live, identity) || identity.runId !== runId || identity.runnerInstanceId !== prior.runnerInstanceId ||
      identity.environmentLeaseId !== prior.environmentLeaseId || identity.normalizedSessionId !== kept.nativeSessionId) return null;
  const receipts = live.processedCommands as Record<string, Record<string, unknown>> | undefined;
  if (!receipts || live.compactedThroughControllerSeq !== 0 || live.warmTransition != null || !Array.isArray(live.outbox)) return null;
  // The journal holds every command before it is sent. After the failed attach only the orders to end may follow, once or
  // several times: a Runner that can't yet prove that the provider is gone refuses them, and is asked again.
  const sent = [...journal.records.keys()].filter(key => key.startsWith("command:")).length;
  const commands = Array.from({ length: sent }, (_, index) => JSON.parse(journal.records.get(`command:${index + 1}`) ?? "null"));
  const seen = Object.keys(receipts).length;
  if (seen < 1 || seen > sent || live.lastControllerCommandSeq !== seen) return null;
  for (const [index, command] of commands.entries()) {
    const receipt = receipts[command?.commandId], first = index === 0;
    if (!command || (first ? command.type !== "run.attach" || command.status !== "failed" : !ENDING_ORDERS.includes(command.type))) return null;
    if (!receipt ? index < seen : receipt.commandId !== command.commandId || receipt.commandType !== command.type ||
        receipt.controllerSeq !== index + 1 || (first && receipt.status !== command.status)) return null;
  }
  const ended = live.lifecycle === "suspended" && sent === 3 && seen === 3 && live.outbox.length === 0 &&
    live.pendingTerminalDelivery == null && live.pendingProviderCleanup == null && commands.every((command, index) =>
      command.type === ["run.attach", ...ENDING_ORDERS][index] && command.status === (index ? "completed" : "failed") &&
      receipts[command.commandId]!.status === command.status);
  if (ended) return identity;
  // Cut off while it ended: what it could not deliver or finish may only belong to those orders, never to a turn.
  const open = [live.pendingTerminalDelivery, live.pendingProviderCleanup].filter(value => value != null) as Record<string, unknown>[];
  const events = [...journal.records].filter(([part]) => part.startsWith("event:")).map(([, value]) => JSON.parse(value));
  if (open.some(value => !commands.some((command, index) => index > 0 && command.commandId === value.commandId)) ||
      ![...live.outbox, ...events].every(entry => saidByRunner(entry?.eventType))) return null;
  return await gone(runId) ? identity : null;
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

// Read on the same box and filesystem. Move only after the stock script refuses two different
// regular copies. No state bytes in argv; check the source again after the decision. A link
// that survived a lost reply is safe to finish only if it still names the same file.
const files = `
const fs = require('node:fs'), path = require('node:path'), crypto = require('node:crypto');
const [live, archived, liveHash, archiveHash, destination] = process.argv.slice(1);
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
verify(live, liveHash); verify(archived, archiveHash);
const dir = path.dirname(destination);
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
process.stdout.write('archived:' + liveHash + ':' + archiveHash);
`;

/** How long each command of the move may take: as long as Pi may take to open the conversation. A slow disk is not a
 * refusal, and a cut move loses the conversation. A second try instead could meet the first one still at work. */
export const AUTHORITY_MOVE_LIMIT_MS = 48_000;

type Collision = {
  runner: Pick<CommandManagedRuntimeRunner, "execute">; sourcePath: string; archivedStatePath: string;
  archiveKey: string; priorIdentity: DurableRecoveryIdentity; current?: Run; limitMs?: number;
};

async function inspectCollision(input: Collision, delivery?: KeptPiCrash) {
  const { runner, priorIdentity: prior, sourcePath, archivedStatePath } = input;
  if (authorityArchiveKey(prior) !== input.archiveKey) return null;
  const execute = async (script: string, ...args: string[]) => {
    const result = await runner.execute({ command: "node", args: ["-e", script, sourcePath, archivedStatePath, ...args],
      bypassSession: true, timeoutMs: input.limitMs ?? AUTHORITY_MOVE_LIMIT_MS });
    // A missing or unsafe file in the read-only check is no proof of a rotation.
    if (delivery && result.exitCode === 1 && !result.timedOut) return null;
    if (result.exitCode !== 0 || result.timedOut) throw new Error("runner_remote_authority_archive_failed");
    return result.stdout;
  };
  const pair = (await execute(readPair))?.split("\n");
  if (pair?.length !== 2) return null;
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
  const gone = (runId: string) => runnerGone(runner, posix.dirname(sourcePath), runId, prior.runnerInstanceId);
  const failed = !delivery && live.state.lifecycle === "connecting" && live.state.lastControllerCommandSeq === 0
    ? await stoppedSignInIdentity(input.current, prior, live.state)
    : await failedAttachIdentity(input.current, prior, live.state, gone, delivery);
  return failed ? { execute, live, archived, failed } : null;
}

/** A new controller has the writer's journal but not its rotation marker. Read both halves without
 * moving either: the later archive must prove them again, including any change while opening. */
export async function readFallenOpeningArchive(current: Run, runner: Collision["runner"], stateDirectory: string,
  priorIdentity: DurableRecoveryIdentity, state: Record<string, unknown>, delivery: KeptPiCrash) {
  if (state.runId !== delivery.sourceRunId) return null;
  const archiveKey = authorityArchiveKey(priorIdentity);
  const pair = await inspectCollision({ current, runner, priorIdentity, archiveKey,
    sourcePath: posix.join(stateDirectory, "runner-state.json"),
    archivedStatePath: posix.join(posix.dirname(stateDirectory), "authority-epochs", `epoch-${archiveKey}`, "runner-state.json"),
  }, delivery);
  return pair && isDeepStrictEqual(state, pair.live.state) ? { archiveKey, state: pair.archived.state } : null;
}

export async function resolveRunnerAuthorityCollision(input: Collision): Promise<Record<string, unknown> | null> {
  const pair = await inspectCollision(input);
  if (!pair) return null;
  const { execute, live, archived, failed } = pair;
  const destination = posix.join(posix.dirname(posix.dirname(input.archivedStatePath)), `epoch-${authorityArchiveKey(failed)}`, "runner-state.json");
  const answer = await execute(movePair, live.hash, archived.hash, destination);
  return answer === `archived:${live.hash}:${archived.hash}` ? archived.state : null;
}

/** Fork: the archived state goes back to its empty live place; the archive stays. The copy has a name of its own and only gets
 * the live name when it is whole and nothing has that name yet. An interrupted copy leaves nothing that is read or written again. */
export async function putBackArchivedState(runner: Pick<CommandManagedRuntimeRunner, "execute">, live: string, archived: string): Promise<void> {
  const put = await runner.execute({ command: "sh", args: ["-c",
    'set -eu; umask 077; if test -L "$2" || test ! -f "$2" || test -e "$1" || test -L "$1"; then exit 1; fi; ' +
    'copy=$(mktemp "$1.back.XXXXXXXX"); trap \'rm -f -- "$copy"\' EXIT; cat -- "$2" > "$copy"; ln -- "$copy" "$1"',
    "paperclip-runner-archived-state-back", live, archived], bypassSession: true, timeoutMs: AUTHORITY_MOVE_LIMIT_MS });
  if (put.exitCode !== 0 || put.timedOut) throw new Error("runner_remote_authority_archive_failed");
}
