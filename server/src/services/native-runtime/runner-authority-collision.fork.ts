import { createHash } from "node:crypto";
import { posix } from "node:path";
import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { inspectDurablePrpCheckpointHeader, type DurableRecoveryIdentity, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { loadNativeRunnerCheckpoint, loadNativeRunnerCheckpointHeader } from "./native-runner-checkpoint.js";
import { retiredReusableLeasePredecessors } from "../environment-lease-handoff.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-terminal-hold.js";
import { sandboxRunRunnerGone } from "./sandbox-runner-port-holders.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";

const sha = (data: Buffer | string) => createHash("sha256").update(data).digest("hex");
// Match authorityArchiveDirectory in the Runner transport, including identity member order.
const keyOf = (identity: DurableRecoveryIdentity) => sha(JSON.stringify(identity)).slice(0, 24);
const fields = ["runnerInstanceId", "environmentLeaseId", "runId", "normalizedSessionId", "turnId", "itemId"] as const;
const matches = (state: Record<string, unknown>, expected: DurableRecoveryIdentity) =>
  fields.every(key => typeof expected[key] === "string" && expected[key] && state[key] === expected[key]);

type Run = { db: Db; execution: NativeExecutionInput };
/** The orders that end a Runner, in the order the controller gives them. */
const ENDING = ["runner.drain", "runner.suspend"];
/** Every state a Runner writes for itself. */
const LIFECYCLES = ["connecting", "ready", "backpressure", "recoverable_failure", "unrecoverable", "suspended", "stopped", "revoked"];

/** A start that failed before any turn gives way to the next start of the same saved conversation, whoever begins it:
 * the server's own repeat, a Retry or a person's message. The live state only names the failed run B. B's own rows and
 * journal prove the failed attach, on the same Runner, workspace and session as A. A Runner that ended in order shows it
 * in its state; of any other the box must say that its process is gone (`gone`). */
async function failedAttachIdentity({ db, execution }: Run, prior: DurableRecoveryIdentity, live: Record<string, unknown>,
  gone: (runId: string) => Promise<boolean>) {
  const { companyId, issueId, agentId, runId: currentRunId } = execution.binding, runId = live.runId;
  if (execution.provider.kind !== "pi_rpc" || execution.session.normalizedSessionId !== prior.normalizedSessionId ||
      typeof runId !== "string" || !isUuidLike(runId) || runId === prior.runId || runId === currentRunId) return null;
  const own = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.agentId, agentId),
    eq(heartbeatRuns.nativeSessionId, prior.normalizedSessionId));
  const [current] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(own, eq(heartbeatRuns.id, currentRunId), eq(heartbeatRuns.status, "running")));
  const [failed] = await db.select({ detail: nativeRunFinalizations.failureDetail }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId),
      eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.phase, "terminal_failure"),
      eq(nativeRunFinalizations.failureCode, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), isNull(nativeRunFinalizations.resultId),
      isNull(nativeRunFinalizations.leaseOwner)))
    .where(and(own, eq(heartbeatRuns.id, runId), eq(heartbeatRuns.runnerInstanceId, prior.runnerInstanceId),
      eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.driverKind, "pi_rpc"), eq(heartbeatRuns.status, "failed"),
      eq(heartbeatRuns.errorCode, NATIVE_PROVIDER_CRASH_HOLD_CAUSE)));
  const crash = failed?.detail?.providerCrash as { failedStage?: unknown } | undefined;
  if (!current || crash?.failedStage !== "thread_open" || failed?.detail?.providerEventsExist !== false) return null;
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
      identity.environmentLeaseId !== prior.environmentLeaseId || identity.normalizedSessionId !== prior.normalizedSessionId) return null;
  const receipts = live.processedCommands as Record<string, Record<string, unknown>> | undefined;
  if (!receipts || live.compactedThroughControllerSeq !== 0 || live.warmTransition != null || !Array.isArray(live.outbox)) return null;
  // The journal holds every command before it is sent. After the failed attach only the orders to end may follow.
  const sent = [...journal.records.keys()].filter(key => key.startsWith("command:")).length;
  const commands = Array.from({ length: sent }, (_, index) => JSON.parse(journal.records.get(`command:${index + 1}`) ?? "null"));
  const seen = Object.keys(receipts).length;
  if (seen < 1 || seen > sent || live.lastControllerCommandSeq !== seen) return null;
  for (const [index, command] of commands.entries()) {
    const receipt = receipts[command?.commandId], first = index === 0;
    if (!command || (first ? command.type !== "run.attach" || command.status !== "failed" : !ENDING.includes(command.type))) return null;
    if (!receipt ? index < seen : receipt.commandId !== command.commandId || receipt.commandType !== command.type ||
        receipt.controllerSeq !== index + 1 || (first && receipt.status !== "failed")) return null;
  }
  const ended = live.lifecycle === "suspended" && sent === 3 && seen === 3 && live.outbox.length === 0 &&
    live.pendingTerminalDelivery == null && live.pendingProviderCleanup == null && commands.every((command, index) =>
      command.type === ["run.attach", ...ENDING][index] && command.status === (index ? "completed" : "failed") &&
      receipts[command.commandId]!.status === command.status);
  if (ended) return identity;
  // Cut off while it ended: what it could not deliver or finish may only belong to those orders, never to a turn.
  const open = [live.pendingTerminalDelivery, live.pendingProviderCleanup].filter(value => value != null) as Record<string, unknown>[];
  if (open.some(value => !commands.some((command, index) => index > 0 && command.commandId === value.commandId)) ||
      live.outbox.some(entry => typeof entry?.eventType !== "string" || PROVIDER_WORK_EVENT_TYPES.includes(entry.eventType))) return null;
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

export async function resolveRunnerAuthorityCollision(input: {
  runner: Pick<CommandManagedRuntimeRunner, "execute">; sourcePath: string; archivedStatePath: string;
  archiveKey: string; priorIdentity: DurableRecoveryIdentity; current?: Run;
}): Promise<Record<string, unknown> | null> {
  const { runner, priorIdentity: prior, sourcePath, archivedStatePath } = input;
  if (keyOf(prior) !== input.archiveKey) return null;
  const execute = async (script: string, ...args: string[]) => {
    const result = await runner.execute({ command: "node", args: ["-e", script, sourcePath, archivedStatePath, ...args],
      bypassSession: true, timeoutMs: 10_000 });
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
  const failed = live.state.lifecycle === "connecting" && live.state.lastControllerCommandSeq === 0
    ? await stoppedSignInIdentity(input.current, prior, live.state)
    : await failedAttachIdentity(input.current, prior, live.state, runId => sandboxRunRunnerGone({ runner, runId, runnerInstanceId: prior.runnerInstanceId,
      runtimeRoot: posix.dirname(posix.dirname(session)), sessionDirectory: posix.basename(session) }));
  if (!failed) return null;
  const destination = posix.join(posix.dirname(posix.dirname(archivedStatePath)), `epoch-${keyOf(failed)}`, "runner-state.json");
  const answer = await execute(movePair, live.hash, archived.hash, destination, input.current.execution.binding.runId);
  return answer === `archived:${live.hash}:${archived.hash}` ? archived.state : null;
}
