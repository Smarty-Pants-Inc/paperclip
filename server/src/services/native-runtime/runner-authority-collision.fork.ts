import { createHash } from "node:crypto";
import { posix } from "node:path";
import { and, eq, inArray, isNull } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { inspectDurablePrpCheckpointHeader, type DurableRecoveryIdentity, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE, readKeptPiCrash } from "./native-terminal-hold.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";

const sha = (data: Buffer | string) => createHash("sha256").update(data).digest("hex");
// Match authorityArchiveDirectory in the Runner transport, including identity member order.
const keyOf = (identity: DurableRecoveryIdentity) => sha(JSON.stringify(identity)).slice(0, 24);
const fields = ["runnerInstanceId", "environmentLeaseId", "runId", "normalizedSessionId", "turnId", "itemId"] as const;
const matches = (state: Record<string, unknown>, expected: DurableRecoveryIdentity) =>
  fields.every(key => typeof expected[key] === "string" && expected[key] && state[key] === expected[key]);

type Run = { db: Db; execution: NativeExecutionInput };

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
    if (bytes.toString("base64") !== line || state.schema !== "paperclip.runner.durable.state.v1" || state.lifecycle !== "suspended" ||
        !Number.isSafeInteger(state.lastControllerCommandSeq) || Number(state.lastControllerCommandSeq) < 0) {
      throw new Error("runner_remote_authority_archive_failed");
    }
    return { state, hash: sha(bytes) };
  });
  if (!live || !archived || !matches(archived.state, prior) || live.state.runId === prior.runId || !input.current) return null;
  const failed = await failedAttachIdentity(input.current, prior, live.state);
  if (!failed) return null;
  const destination = posix.join(posix.dirname(posix.dirname(archivedStatePath)), `epoch-${keyOf(failed)}`, "runner-state.json");
  const answer = await execute(movePair, live.hash, archived.hash, destination);
  return answer === `archived:${live.hash}:${archived.hash}` ? archived.state : null;
}
