import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { and, desc, eq, gt, isNotNull, ne, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { inspectDurablePrpCheckpointHeader } from "../../vendor/paperclip-runner/index.js";
import { loadNativeRunnerCheckpoint, loadNativeRunnerCheckpointHeader } from "./native-runner-checkpoint.js";
import { remoteRunnerStateDirectory } from "./native-session-executor.js";
import { conversationBehindStoppedStart, putBackStateSetAside } from "./runner-authority-collision.fork.js";
import { personStoppedStart } from "./stopped-start.fork.js";
import { runBeforeStoppedStarts, startEndedByStop, startStoppedBeforeRunner } from "./stopped-start-proof.fork.js";

const LETS_GO_WITHIN_MS = 15_000, ASKS_AGAIN_AFTER_MS = 2_000;

/** Fork: a sandbox whose disk is still coming back, or a busy one, can leave a question without an answer (null). It is asked once more, a little later. */
async function askedTwice<T>(ask: () => Promise<T | null>): Promise<T | null> {
  const answer = await ask();
  if (answer !== null) return answer;
  await new Promise(done => setTimeout(done, ASKS_AGAIN_AFTER_MS));
  return ask();
}

/** Fork: for the task a stopped run is over a moment before the server that ran it lets go of it. Until then nothing about it is proved, so wait
 * for that. Not for a server that died: its hold runs out, and after 15 seconds the answer is the one without proof. */
async function letGo(db: Db, companyId: string, runId: string): Promise<void> {
  for (const until = Date.now() + LETS_GO_WITHIN_MS; Date.now() < until; await new Promise(done => setTimeout(done, 250))) {
    const [held] = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, companyId),
      eq(nativeRunFinalizations.runId, runId), isNotNull(nativeRunFinalizations.leaseOwner), gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`)));
    if (!held) return;
  }
}

/**
 * Fork: the run before this one is a start that a person's Stop ended, in this very sandbox. The conversation goes on only when it is on
 * record that this start did nothing, and the sandbox says so too. Either the Runner's state there is that start's own, settled, and the
 * conversation's lies put aside. Or it is still the conversation's. Or the Stop came between the two: nothing is in the place, and the
 * conversation's is put back there. Asked before the start chooses, so that a start that can't go on begins a new conversation at once and
 * doesn't fail first. A sandbox that stays silent, or a question that fails, is a no as well: without that proof the start would fail. Null: no
 * such start, or the start itself has all it needs to judge.
 */
export async function sandboxKeptConversation(db: Db, input: Input): Promise<boolean | null> {
  const { target, sessionId, createdAt, ...binding } = input, { companyId, issueId, runId } = binding;
  if (target?.kind !== "remote" || target.transport !== "sandbox" || target.runnerTask || !target.runner || target.sandboxLeaseAcquisition?.outcome !== "resumed"
    || !target.sandboxLeaseAcquisition.providerLeaseId) return null;
  const [before] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, nativeIssueId: heartbeatRuns.nativeIssueId, status: heartbeatRuns.status,
    resultJson: heartbeatRuns.resultJson, driverKind: heartbeatRuns.driverKind, sessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.agentId, binding.agentId), eq(heartbeatRuns.nativeIssueId, issueId), ne(heartbeatRuns.id, runId)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (before?.status !== "cancelled") return null;
  try { return await keptBehind(db, input, before); } catch (err) {
    if (before.driverKind !== "pi_rpc" || before.sessionId !== sessionId || !personStoppedStart(before)) throw err;
    logger.warn({ err, runId, stoppedRunId: before.id }, "could not tell whether the sandbox kept the conversation behind a stopped start; a new one begins");
    return false;
  }
}

type Input = { companyId: string; agentId: string; issueId: string; runId: string; sessionId: string; createdAt: Date; target: AdapterExecutionTarget | null | undefined };
type Before = Parameters<typeof personStoppedStart>[0] & Pick<typeof heartbeatRuns.$inferSelect, "id" | "driverKind"> & { sessionId: string | null };

async function keptBehind(db: Db, input: Input, before: Before): Promise<boolean | null> {
  const { target, sessionId, createdAt, ...binding } = input, { companyId, issueId, runId } = binding;
  if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner || !target.sandboxLeaseAcquisition?.providerLeaseId) return null;
  const silent = (question: string) => {
    logger.warn({ runId, stoppedRunId: before.id, question }, "the sandbox gave no answer behind a stopped start; a new conversation begins");
    return false;
  };
  if (before.driverKind === "pi_rpc" && before.sessionId === sessionId && personStoppedStart(before)) await letGo(db, companyId, before.id);
  const selection = { companyId, agentId: binding.agentId, issueId, normalizedSessionId: sessionId, currentRunId: runId, beforeCreatedAt: createdAt };
  const didNothing = async (from: Db, start: Parameters<typeof startEndedByStop>[1]) => await startEndedByStop(from, start) ?? await startStoppedBeforeRunner(from, start);
  const stopped = await didNothing(db, { ...selection, runId: before.id }), noted = stopped?.resultJson?.providerStartEndedByStop === true;
  if (!noted) {
    // Nothing says that its Runner stopped in order. When that was asked to open the conversation, nobody opens it from what is left there.
    if (before.driverKind !== "pi_rpc" || before.sessionId !== sessionId || !personStoppedStart(before)) return null;
    if ((await loadNativeRunnerCheckpoint(db, { companyId, issueId, runId: before.id }))?.workCommandIds.length) return false;
  }
  // Without an earlier run there is no conversation to go on with.
  const { run } = await runBeforeStoppedStarts(db, selection, didNothing);
  if (!run || run.id === before.id) return null;
  const [lease] = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
    eq(environmentLeases.heartbeatRunId, before.id), eq(environmentLeases.providerLeaseId, target.sandboxLeaseAcquisition.providerLeaseId)));
  const header = await loadNativeRunnerCheckpointHeader(db, { companyId, issueId, runId: run.id });
  const prior = header ? inspectDurablePrpCheckpointHeader(header) : null;
  const proved = stopped && prior?.runId === run.id ? prior : null;
  if (typeof lease?.metadata?.remoteCwd !== "string" || noted && !proved) return null;
  const stateDirectory = remoteRunnerStateDirectory(lease.metadata.remoteCwd, sessionId);
  const { runner } = target, look = () => runner.execute({ command: "node", args: ["-e", `
const fs = require('node:fs');
const stat = fs.lstatSync(process.argv[1], { throwIfNoEntry: false });
process.stdout.write(!stat ? 'none' : stat.isFile() && stat.size <= 16777216 ? fs.readFileSync(process.argv[1]).toString('base64') : '');
`, `${stateDirectory}/runner-state.json`], bypassSession: true, timeoutMs: 10_000 }).then(read => read.exitCode === 0 && !read.timedOut ? read.stdout : null).catch(() => null);
  let read = await askedTwice(look);
  if (read === null) return silent("the Runner's state");
  if (read === "none") {
    // The start itself can't go on from an empty place. It fails, and the message would not be heard.
    const put = proved ? await askedTwice(() => putBackStateSetAside({ runner, stateDirectory, prior: proved })) : false;
    if (put === null) return silent("the state put aside");
    if (put !== "taken") return put === "back";
    read = await askedTwice(look);
    if (read === null || read === "none") return false;
  }
  // Without the note a state in the place is for the start itself to judge.
  if (!noted || !proved) return null;
  let live: Record<string, unknown>;
  try { live = JSON.parse(Buffer.from(read, "base64").toString("utf8")) as Record<string, unknown>; } catch { return false; }
  if (live?.runId === proved.runId) return true;
  return await askedTwice(() => conversationBehindStoppedStart({ runner, stateDirectory, prior: proved, live: live ?? {},
    current: { db, execution: { binding, provider: { kind: "pi_rpc" }, session: { normalizedSessionId: sessionId } } } })) ?? silent("the state put aside");
}
