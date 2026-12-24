import { createHash, randomUUID } from "node:crypto";
import { posix } from "node:path";
import { and, desc, eq, inArray, isNull, ne, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { inspectDurablePrpCheckpointHeader, type DurableRecoveryIdentity, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { loadNativeRunnerCheckpoint, loadNativeRunnerCheckpointHeader } from "./native-runner-checkpoint.js";
import { retiredReusableLeasePredecessors } from "../environment-lease-handoff.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE, readKeptPiCrash } from "./native-terminal-hold.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";
import { startEndedByStop, startStoppedWithoutNote } from "./stopped-start-proof.fork.js";

const sha = (data: Buffer | string) => createHash("sha256").update(data).digest("hex");
// Match authorityArchiveDirectory in the Runner transport, including identity member order.
const keyOf = (identity: DurableRecoveryIdentity) => sha(JSON.stringify(identity)).slice(0, 24);
const fields = ["runnerInstanceId", "environmentLeaseId", "runId", "normalizedSessionId", "turnId", "itemId"] as const;
const matches = (state: Record<string, unknown>, expected: DurableRecoveryIdentity) =>
  fields.every(key => typeof expected[key] === "string" && expected[key] && state[key] === expected[key]);

type Run = { db: Db; execution: NativeExecutionInput };
/** What names a start, also before its input is written. */
type RunName = { db: Db; execution: { binding: Pick<NativeExecutionInput["binding"], "companyId" | "agentId" | "issueId" | "runId">;
  provider: Pick<NativeExecutionInput["provider"], "kind">; session: Pick<NativeExecutionInput["session"], "normalizedSessionId"> } };

/** The delivered crash decision chooses B, never a filename or an incoming wake. The saved
 * provider session predates B; its presence isn't an accepted turn. Require B's own failed
 * attach and settled maintenance commands, on the same Runner, lease and session as A. */
async function failedAttachIdentity({ db, execution }: Run, prior: DurableRecoveryIdentity, live: Record<string, unknown>) {
  if (execution.provider.kind !== "pi_rpc" || execution.session.normalizedSessionId !== prior.normalizedSessionId) return null;
  const kept = await readKeptPiCrash(db, execution.binding);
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
  if (crash?.failedStage !== "thread_open" || failed?.detail?.providerEventsExist !== false) return null;
  // Includes both acceptance events and every progress event, in this company only.
  const [event] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES))).limit(1);
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.runId, runId))).limit(1);
  if (event || result) return null;
  const journal = await loadNativeRunnerCheckpoint(db, { companyId, issueId, runId });
  if (!journal || journal.predecessor || journal.workCommandIds.length !== 1) return null;
  if ([...journal.records.keys()].filter(key => key.startsWith("command:")).length !== 3) return null;
  const identity = inspectDurablePrpCheckpointHeader(journal.records.get("header") ?? "");
  if (!identity || !matches(live, identity) || identity.runId !== runId || identity.runnerInstanceId !== prior.runnerInstanceId ||
      identity.environmentLeaseId !== prior.environmentLeaseId || identity.normalizedSessionId !== kept.nativeSessionId) return null;
  const commands = live.processedCommands as Record<string, Record<string, unknown>> | undefined;
  if (!commands || live.compactedThroughControllerSeq !== 0 || live.pendingTerminalDelivery != null || live.pendingProviderCleanup != null ||
      live.warmTransition != null || !Array.isArray(live.outbox) || live.outbox.length !== 0 ||
      live.lastControllerCommandSeq !== 3 || Object.keys(commands).length !== 3) return null;
  for (const [index, type] of ["run.attach", "runner.drain", "runner.suspend"].entries()) {
    const seq = index + 1;
    const command = JSON.parse(journal.records.get(`command:${seq}`) ?? "null");
    const receipt = commands[command?.commandId];
    if (!receipt || command.type !== type || command.status !== (index === 0 ? "failed" : "completed") ||
        receipt.commandId !== command.commandId || receipt.commandType !== type || receipt.controllerSeq !== seq || receipt.status !== command.status) return null;
  }
  return identity;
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
async function stoppedStartIdentity({ db, execution }: RunName, prior: DurableRecoveryIdentity, live: Record<string, unknown>, ended = startEndedByStop) {
  if (execution.provider.kind !== "pi_rpc" || execution.session.normalizedSessionId !== prior.normalizedSessionId || typeof live.runId !== "string") return null;
  const { companyId, agentId, issueId } = execution.binding, runId = live.runId;
  const [before] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.agentId, agentId),
      ne(heartbeatRuns.id, execution.binding.runId))).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (before?.id !== runId) return null;
  const stopped = await ended(db, { companyId, agentId, issueId, normalizedSessionId: prior.normalizedSessionId, runId });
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
  posix.join(posix.dirname(input.stateDirectory), "authority-epochs", `epoch-${keyOf(priorOf(input))}`, "runner-state.json");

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

/** Fork: the server let go of a stopped start while it launched its Runner, so it never noted how that one stopped. The Runner says it itself, by the state it
 * left in its place: this very start's, suspended, and nothing done but what a start and its end ask for. */
export const startSuspendedInOrder = async ({ live, prior, current }: Omit<StoppedStartLook, "runner" | "stateDirectory">): Promise<boolean> =>
  live.runId !== prior.runId && live.lifecycle === "suspended" && await stoppedStartIdentity(current, prior, live, startStoppedWithoutNote) !== null;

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
 * or the sandbox couldn't tell, or gave no answer. Nothing is written twice. */
export async function putBackStateSetAside(input: Omit<StoppedStartLook, "live" | "current">): Promise<"back" | "taken" | false> {
  const aside = await stateSetAside(input);
  if (!aside) return false;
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
  return result?.exitCode === 0 && !result.timedOut && (result.stdout === "back" || result.stdout === "taken") ? result.stdout : false;
}

// Only after the stock script refuses two different regular copies. Use the same box and
// filesystem. No state bytes in argv; check the source again after the decision. A link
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
        (state.lifecycle !== "suspended" && state.lifecycle !== "connecting") ||
        !Number.isSafeInteger(state.lastControllerCommandSeq) || Number(state.lastControllerCommandSeq) < 0) {
      throw new Error("runner_remote_authority_archive_failed");
    }
    return { state, hash: sha(bytes) };
  });
  if (!live || !archived || archived.state.lifecycle !== "suspended" || !matches(archived.state, prior) ||
      live.state.runId === prior.runId || !input.current) return null;
  const failed = live.state.lifecycle === "connecting" ? await stoppedSignInIdentity(input.current, prior, live.state)
    : await failedAttachIdentity(input.current, prior, live.state) ?? await stoppedStartIdentity(input.current, prior, live.state);
  if (!failed) return null;
  const destination = posix.join(posix.dirname(posix.dirname(archivedStatePath)), `epoch-${keyOf(failed)}`, "runner-state.json");
  const answer = await execute(movePair, live.hash, archived.hash, destination);
  return answer === `archived:${live.hash}:${archived.hash}` ? archived.state : null;
}
