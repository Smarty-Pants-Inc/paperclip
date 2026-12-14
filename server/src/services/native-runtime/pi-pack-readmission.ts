import { createHash, randomUUID } from "node:crypto";
import { createReadStream } from "node:fs";
import { lstat, readFile } from "node:fs/promises";
import { join, posix } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { REMOTE_CONTROLLER_LEASE_MS } from "./native-runner-recovery-contract.js";
import { agents, agentWakeupRequests, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { and, eq, gt, inArray, isNotNull, isNull, ne, or, sql } from "drizzle-orm";
import { isTransientLockContention } from "../transient-lock-contention.js";
import { OWN_PROCESS_START_EVENT_TYPES } from "../native-process-start-events.js";
import { parkableRecoveryHoldCondition } from "../heartbeat/issue-monitor-deferral.js";
import { isAutomaticRecoverySuppressedByPauseHold } from "../recovery/pause-hold-guard.js";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { ProviderPackIdentity } from "./provider-pack-compatibility.js";
import type { resolveRemoteProviderPackAuthority } from "./remote-provider-pack-authority.js";

// The image sets this path even when no operator has selected a pack.
export function piPackSelected(path?: string | null) {
  const configured = path?.trim();
  return Boolean(process.env.PAPERCLIP_PI_PACK_READMISSION_EXCLUDE?.trim() && configured &&
    posix.resolve(configured) !== "/opt/paperclip-runner/provider-pack");
}

const digestPattern = /^sha256:[0-9a-f]{64}$/;
const command = "dist/cli/pi-rpc-command.sh";
export const piPackSlot = (digest: string) => {
  if (!digestPattern.test(digest)) throw Error("pi_pack_readmission_invalid_digest");
  return `provider-pack-${digest.slice(7)}`;
};

/** Publish only a complete, verified upload. A failed attempt owns exactly
 * its scratch basename; published slots may still back another checkpoint. */
export async function publishPiPack(runner: CommandManagedRuntimeRunner, cwd: string, digest: string,
  upload: (root: string) => Promise<void>) {
  if (!posix.isAbsolute(cwd) || posix.normalize(cwd) !== cwd || cwd === "/") throw Error("pi_pack_readmission_invalid_root");
  const parent = posix.join(cwd, ".paperclip-runtime/paperclip-runner");
  const slot = piPackSlot(digest);
  const pending = `${slot}.pending-${randomUUID()}`;
  const run = (script: string) => runner.execute({ command: "sh", args: ["-ec",
    `cd -P -- "$1" && test "$PWD" = "$1" && ${script}`, "pi-pack-publish", parent, pending, slot],
    cwd, bypassSession: true, timeoutMs: 10_000 });
  try {
    await upload(posix.join(parent, pending));
    const published = await run('test ! -e "$3" && test ! -L "$3" && mv -Tn -- "$2" "$3" && test ! -e "$2"');
    if (published.exitCode !== 0 || published.timedOut) throw Error("pi_pack_readmission_publish_failed");
  } catch (error) {
    // After a lost rename reply the private name is gone. Never remove the destination.
    await run('rm -rf -- "$2"').catch(() => undefined);
    throw error;
  }
}

/** The managed proxy rewrites paperclip/<id> to the connection's native provider. */
export function piPackModelSupported(manifest: ProviderPackIdentity, model: string | undefined, protocol?: string, effort = "medium") {
  const match = /^([^/\s]+)\/([^/\s]+)$/.exec(model ?? "");
  if (!match) return false;
  const [, name, id] = match;
  const provider = protocol === "responses" ? "openai" : protocol === "messages" ? "anthropic" : protocol ? undefined
    : name !== "paperclip" ? name : /^claude-/.test(id) ? "anthropic" : /^(gpt-|o\d)/.test(id) ? "openai" : undefined;
  const catalog = (manifest.payload.pi_rpc as { chatModels?: Record<string, Record<string, unknown>> } | undefined)?.chatModels;
  return !!provider && !!catalog && Object.hasOwn(catalog, provider) && Object.hasOwn(catalog[provider], id)
    && Array.isArray(catalog[provider][id]) && catalog[provider][id].includes(effort);
}

export type PiPackGrant = { previousCommand: string; previousDigest: string; digest: string; threadId: string; launcherSha256: string };

export type PiPackDeferred = "missing_exclusions" | "busy" | "held" | "operator_hold" | "disk_headroom" | "unsupported_model" | "unsupported_profile" | "unsettled" | "save_unproven" | "admission_failed";

// The triggering first run is already claimed. It cannot be a retry and is
// the only exception to the no-other-work rule, including unbound wakes.
type Binding = { companyId: string; agentId: string; issueId: string; runId: string; executionWorkspaceId: string };
type Source = { runId: string; normalizedSessionId: string; runnerInstanceId: string };
type PiSource = Source & { environmentLeaseId: string; turnId: string; itemId: string };
export async function piPackBlocker(db: Db, binding: Binding, source: Source,
  box: string | null | undefined, environment: string | null | undefined): Promise<PiPackDeferred | null> {
  const excluded = process.env.PAPERCLIP_PI_PACK_READMISSION_EXCLUDE?.trim();
  if (!excluded) return "missing_exclusions";
  const ids = [binding.issueId, binding.executionWorkspaceId, binding.agentId, source.runId, source.normalizedSessionId, box, environment];
  if (excluded.split(",").some(entry => !/^(?:bx_[a-z0-9]+|[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})$/.test(entry.trim()) || ids.includes(entry.trim()))) return "operator_hold";
  const [hold] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, binding.companyId), parkableRecoveryHoldCondition(),
    or(eq(issueRecoveryActions.sourceIssueId, binding.issueId), sql`exists (select 1 from ${environmentLeases}
      where ${environmentLeases.companyId} = ${binding.companyId} and ${environmentLeases.issueId} = ${issueRecoveryActions.sourceIssueId}
      and (${environmentLeases.executionWorkspaceId} = ${binding.executionWorkspaceId} or ${environmentLeases.providerLeaseId} = ${box ?? null})
      and ${environmentLeases.metadata} ? 'sandboxStopAndRetainReceipt')`))).limit(1);
  if (hold || await isAutomaticRecoverySuppressedByPauseHold(db, binding.companyId, binding.issueId)) return "held";
  const scope = and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.agentId, binding.agentId));
  const [prior] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).innerJoin(nativeRunFinalizations,
    and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, binding.companyId),
      eq(nativeRunFinalizations.issueId, binding.issueId))).where(and(scope, eq(heartbeatRuns.id, source.runId),
      eq(heartbeatRuns.nativeSessionId, source.normalizedSessionId), eq(heartbeatRuns.runnerInstanceId, source.runnerInstanceId),
      eq(heartbeatRuns.status, "succeeded"), isNotNull(heartbeatRuns.finishedAt), eq(nativeRunFinalizations.phase, "committed"),
      isNotNull(nativeRunFinalizations.resultId), isNull(nativeRunFinalizations.leaseOwner))).limit(1);
  if (!prior) return "unsettled";
  const runs = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, retry: heartbeatRuns.retryOfRunId,
    wake: heartbeatRuns.wakeupRequestId, result: heartbeatRuns.resultJson })
    .from(heartbeatRuns).where(and(scope, inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]))).limit(2);
  if (runs.length !== 1 || runs[0].id !== binding.runId || runs[0].status !== "running" || runs[0].retry) return "busy";
  const result = runs[0].result;
  if (result?.firstTurnDispatchCommitted || result?.personStop || result?.personStopHeld || result?.nativeCancellation) return "busy";
  const [started] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, binding.companyId), eq(heartbeatRunEvents.runId, binding.runId),
    inArray(heartbeatRunEvents.eventType, [...OWN_PROCESS_START_EVENT_TYPES]))).limit(1);
  if (started) return "busy";
  const [wake] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, binding.companyId), eq(agentWakeupRequests.agentId, binding.agentId),
    inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution", "claimed"]),
    runs[0].wake ? or(ne(agentWakeupRequests.status, "claimed"), ne(agentWakeupRequests.id, runs[0].wake),
      isNull(agentWakeupRequests.runId), ne(agentWakeupRequests.runId, binding.runId)) : undefined)).limit(1);
  return wake ? "busy" : null;
}

export type PiPackOwner = { bootId: string; generation: number; leaseOwner: string; attempt: number };
export type PiPackDecision = { schema: "paperclip.pi-pack-successor.v1"; source: PiSource;
  grant: PiPackGrant; owner: PiPackOwner; targetRun: string; bytes: number; sha256: string };

/** Resolve only the claim minted by this execution. Never borrow the current
 * owner's lease on a stale controller. Both writes fence this tuple again. */
export async function piPackOwner(db: Db, binding: Binding, bootId: string, epoch: string): Promise<PiPackOwner> {
  const [row] = await db.select({ generation: nativeRunFinalizations.controllerGeneration,
    leaseOwner: nativeRunFinalizations.leaseOwner, attempt: nativeRunFinalizations.attempt })
    .from(nativeRunFinalizations).innerJoin(heartbeatRuns, eq(heartbeatRuns.id, nativeRunFinalizations.runId)).where(and(
      eq(nativeRunFinalizations.companyId, binding.companyId), eq(nativeRunFinalizations.issueId, binding.issueId),
      eq(nativeRunFinalizations.controllerBootId, bootId), eq(heartbeatRuns.companyId, binding.companyId),
      eq(heartbeatRuns.agentId, binding.agentId), eq(heartbeatRuns.id, binding.runId),
      sql`${heartbeatRuns.runnerProfileJson} #>> '{nativeProviderPackAdmissionState,admissionEpoch}' = ${epoch}`));
  if (!row?.leaseOwner) throw Error("pi_pack_readmission_held:owner");
  return { ...row, bootId, leaseOwner: row.leaseOwner };
}

function pendingPiPack(binding: Binding, session: string) {
  return and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.agentId, binding.agentId),
    eq(heartbeatRuns.nativeSessionId, session),
    sql`${heartbeatRuns.runnerProfileJson} #>> '{nativePiPackReadmission,state}' = 'pending'`);
}

function endedPiPack(binding: Binding, session: string) {
  return and(pendingPiPack(binding, session), ne(heartbeatRuns.id, binding.runId),
    eq(heartbeatRuns.nativeIssueId, binding.issueId), eq(nativeRunFinalizations.companyId, binding.companyId),
    eq(nativeRunFinalizations.issueId, binding.issueId), eq(nativeRunFinalizations.phase, "terminal_failure"),
    isNull(nativeRunFinalizations.resultId), sql`not (coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ? 'firstTurnDispatchCommitted')`,
    inArray(heartbeatRuns.status, ["cancelled", "failed", "interrupted", "timed_out"]), isNotNull(heartbeatRuns.finishedAt),
    sql`${heartbeatRuns.runnerProfileJson} #>> '{nativePiPackReadmission,schema}' = 'paperclip.pi-pack-successor.v1'`,
    sql`${heartbeatRuns.runnerProfileJson} #>> '{nativePiPackReadmission,targetRun}' = ${heartbeatRuns.id}::text`,
    sql`${heartbeatRuns.runnerProfileJson} #>> '{nativePiPackReadmission,source,normalizedSessionId}' = ${session}`);
}

/** A terminal attempt can still own the last part of its lease. Keep this
 * input at preparation until that deadline, outside any transaction or native
 * claim. Never poll or extend the wait. A fresh locked read still decides. */
export async function waitForEndedPiPack(db: Db, binding: Binding, session: string, signal?: AbortSignal) {
  const [row] = await db.select({ ms: sql<number>`ceil(extract(epoch from
    (${nativeRunFinalizations.leaseExpiresAt} - clock_timestamp())) * 1000)` })
    .from(heartbeatRuns).innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
    .where(and(endedPiPack(binding, session), isNotNull(nativeRunFinalizations.leaseOwner),
      gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`))).limit(1);
  const ms = Number(row?.ms);
  if (ms > 0 && ms <= REMOTE_CONTROLLER_LEASE_MS) await delay(ms, undefined, { signal });
}

/** A reservation is single-run, not a second session lease. Once that run
 * failed and relinquished ownership its verification fence cannot commit.
 * Preserve the decision as interrupted; never infer success, replay its grant,
 * change the saved authority or bypass ordinary checkpoint/command checks. */
export async function assertNoPendingPiPack(db: Db, binding: Binding, session: string) {
  const pending = pendingPiPack(binding, session);
  const [candidate] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(pending).limit(1);
  if (!candidate) return;
  await db.transaction(async tx => {
    const stale = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id)).where(and(
        endedPiPack(binding, session),
        or(isNull(nativeRunFinalizations.leaseOwner), sql`${nativeRunFinalizations.leaseExpiresAt} <= clock_timestamp()`),
      )).for("update", { noWait: true });
    if (stale.length) await tx.update(heartbeatRuns).set({
      runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{nativePiPackReadmission,state}', '"interrupted"')`,
      updatedAt: new Date(),
    }).where(and(pending, inArray(heartbeatRuns.id, stale.map(row => row.id))));
    const [active] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(pending).limit(1);
    if (active) throw Error("pi_pack_readmission_held:pending");
  }).catch(error => {
    if (isTransientLockContention(error)) throw Error("pi_pack_readmission_held:contended");
    throw error;
  });
}

/** Reserve before the one process-start request. Re-fence at commit after the
 * exact thread resumes, before any provider input. No remote I/O under lock. */
export async function fencePiPack(db: Db, binding: Binding, decision: PiPackDecision,
  state: "pending" | "verified", box?: string | null, environment?: string | null) {
  const { owner, source } = decision;
  if (decision.targetRun !== binding.runId || binding.runId === source.runId) throw Error("pi_pack_readmission_held:identity");
  await db.transaction(async tx => {
    await tx.execute(sql`select set_config('lock_timeout','1000ms',true)`);
    const scope = and(eq(nativeRunFinalizations.companyId, binding.companyId), eq(nativeRunFinalizations.runId, binding.runId),
      eq(nativeRunFinalizations.issueId, binding.issueId), eq(nativeRunFinalizations.attempt, owner.attempt),
      eq(nativeRunFinalizations.controllerBootId, owner.bootId), eq(nativeRunFinalizations.controllerGeneration, owner.generation),
      eq(nativeRunFinalizations.leaseOwner, owner.leaseOwner), gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`),
      eq(nativeRunFinalizations.phase, "observed"), isNull(nativeRunFinalizations.resultId));
    const [claim] = await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(scope).for("update", { noWait: true });
    if (!claim) throw Error("pi_pack_readmission_held:owner");
    // The agent FK fences new wakes and run inserts; the run row fences Stop.
    const [agent] = await tx.select({ id: agents.id }).from(agents).where(and(eq(agents.id, binding.agentId),
      eq(agents.companyId, binding.companyId))).for("update", { noWait: true });
    const runScope = and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.agentId, binding.agentId),
      eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.nativeIssueId, binding.issueId),
      eq(heartbeatRuns.nativeSessionId, source.normalizedSessionId), eq(heartbeatRuns.status, "running"),
      eq(heartbeatRuns.runtimeMode, "native"));
    const [run] = await tx.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(runScope).for("update", { noWait: true });
    if (!agent || !run || run.result?.nativeCancellation || run.result?.personStop || run.result?.personStopHeld ||
        run.result?.firstTurnDispatchCommitted) throw Error("pi_pack_readmission_held:stop");
    if (state === "pending") {
      const locked = tx as unknown as Db;
      await assertNoPendingPiPack(locked, binding, source.normalizedSessionId);
      const reason = await piPackBlocker(locked, binding, source, box, environment);
      if (reason) throw Error(`pi_pack_readmission_held:${reason}`);
    }
    const patch = JSON.stringify({ nativePiPackReadmission: { ...decision, state } });
    const [written] = await tx.update(heartbeatRuns).set({
      runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${patch}::jsonb`, updatedAt: new Date(),
    }).where(and(runScope, sql`exists (select 1 from ${nativeRunFinalizations} where ${scope})`, state === "pending"
      ? sql`${heartbeatRuns.runnerProfileJson}->'nativePiPackReadmission' is null`
      : sql`${heartbeatRuns.runnerProfileJson}->'nativePiPackReadmission' = ${JSON.stringify({ ...decision, state: "pending" })}::jsonb`))
      .returning({ id: heartbeatRuns.id });
    if (!written) throw Error("pi_pack_readmission_held:fence");
  }).catch(error => {
    if (isTransientLockContention(error)) throw Error("pi_pack_readmission_held:contended");
    if (error instanceof Error && error.message.startsWith("pi_pack_readmission_held:")) throw error;
    // A lost result may be a committed reservation. Never repeat it or issue a turn.
    throw Error("pi_pack_readmission_held:unconfirmed", { cause: error });
  });
}

// Leave room for the transport layers, the expanded Pi tree and close/save.
// Never borrow the Runner's emergency disk reserve for an optional upgrade.
export async function piPackHasRoom(runner: CommandManagedRuntimeRunner, cwd: string) {
  const read = await runner.execute({ command: "sh", args: ["-ec",
    'df -Pk . | tail -1; df -Pi . | tail -1'], cwd, bypassSession: true, timeoutMs: 10_000 });
  const free = read.stdout.trim().split("\n").map(line => Number(line.trim().split(/\s+/)[3]));
  return read.exitCode === 0 && !read.timedOut && free.length === 2 && free[0] >= 1024 * 1024 && free[1] >= 50_000;
}

async function fileDigest(path: string) {
  const before = await lstat(path);
  if (!before.isFile() || !before.size) throw Error("pi_pack_save_missing");
  const hash = createHash("sha256");
  for await (const chunk of createReadStream(path)) hash.update(chunk);
  return hash.digest("hex");
}

/** The caller holds the execution claim. Compare the actual verified backup to
 * the suspended box, not a DB 'covered' bit. The Runner may not be running. */
export async function provePiPackCheckpoint(input: {
  savedRunner: string; remoteRunner: string; runner: CommandManagedRuntimeRunner;
  source: PiSource; threadId: string; model: string; cwd: string; previousDigest: string;
  settled: (runner: Record<string, unknown>, provider: Record<string, unknown>) => boolean;
}): Promise<{ previousCommand: string; bytes: number; sha256: string } | PiPackDeferred> {
  const dir = `pi-sessions/${createHash("sha256").update(input.source.normalizedSessionId).digest("hex")}`;
  const paths = ["runner-state.json", "codex-provider-state.json", `${dir}/identity.json`, `${dir}/session.jsonl`];
  const [r, p, identity] = await Promise.all(paths.slice(0, 3).map(async path => JSON.parse(await readFile(join(input.savedRunner, path), "utf8"))));
  if (r.lifecycle !== "suspended" || Object.entries(input.source).some(([k, v]) => !v || r[k] !== v) ||
      !input.settled(r, p) || p.startupAttempt != null || p.completedTurnAuthoritative !== true ||
      p.receiptLimitInterruptPending || p.goal?.workingNow || p.goal?.status === "active" || !input.threadId ||
      p.threadId !== input.threadId || p.providerSessionId !== p.threadId || identity.sessionId !== p.threadId) return "unsettled";
  const profile = p.config;
  const runtime = posix.join(input.cwd, ".paperclip-runtime/paperclip-runner");
  if (profile?.provider !== "pi_rpc" || profile.driver !== "pi_rpc" || profile.providerVersion !== "pi-rpc-v1" ||
      profile.model !== input.model || profile.cwd !== input.cwd || identity.cwd !== input.cwd || identity.layout !== undefined ||
      !Array.isArray(profile.args) || profile.args.length !== 0 ||
      !["/opt/paperclip-runner/provider-pack", posix.join(runtime, "provider-pack"), posix.join(runtime, piPackSlot(input.previousDigest))]
        .some(root => profile.command === posix.join(root, command))) return "unsupported_profile";
  const file = join(input.savedRunner, paths[3]);
  const bytes = (await lstat(file)).size;
  const expected = await Promise.all(paths.map(path => fileDigest(join(input.savedRunner, path))));
  const result = await input.runner.execute({ command: "sh", args: ["-ec",
    'for f do test -f "$f" && test ! -L "$f" || exit 1; sha256sum < "$f"; done; stat -c %s -- "$4"', "pi-save-check",
    ...paths.map(path => posix.join(input.remoteRunner, path))], cwd: input.cwd, bypassSession: true, timeoutMs: 30_000 });
  if (result.timedOut || result.exitCode !== 0 || result.stdout.trim() !== [...expected.map(d => `${d}  -`), bytes].join("\n")) return "save_unproven";
  const header = createReadStream(file, { start: 0, end: 65535, encoding: "utf8" });
  let first = "";
  for await (const chunk of header) { first += chunk; if (first.includes("\n")) break; }
  const session = JSON.parse(first.split("\n", 1)[0]);
  if (session.type !== "session" || session.id !== input.threadId) return "save_unproven";
  return { previousCommand: profile.command, bytes, sha256: expected[3] };
}

/** One cold run under a new authority, never a mutation of a retained admission.
 * Install into a different slot: no failed transfer may overwrite the old launcher. */
export async function admitPiPackSuccessor<T extends ProviderPackIdentity>(input: {
  prior: ReturnType<typeof resolveRemoteProviderPackAuthority<T>>; next: T;
  model: string; protocol?: string; effort?: string; threadId: string; cwd: string;
  blocker: () => Promise<PiPackDeferred | null>;
  checkpoint: () => ReturnType<typeof provePiPackCheckpoint>;
  prepare: () => Promise<{ root: string; manifest: T }>;
}) {
  const { prior, next } = input;
  if (next.digest === prior.manifest.digest) return "current" as const;
  if (!piPackModelSupported(next, input.model, input.protocol, input.effort)) return "unsupported_model" as const;
  const launcher = next.payload.artifacts.piRpcCommand;
  if (launcher?.path !== command || !digestPattern.test(launcher.sha256) || next.payload.pi_rpc?.resources.path !== "pi-resources") {
    return "unsupported_profile" as const;
  }
  const blocked = await input.blocker();
  if (blocked) return blocked;
  const checkpoint = await input.checkpoint();
  if (typeof checkpoint === "string") return checkpoint;
  const authority = prior.piSuccessor(next);
  const prepared = await input.prepare();
  if (prepared.manifest.digest !== next.digest || prepared.root !== posix.join(input.cwd, ".paperclip-runtime/paperclip-runner", piPackSlot(next.digest))) {
    return "admission_failed" as const;
  }
  const changed = await input.blocker();
  if (changed) return changed;
  const verified = await input.checkpoint();
  if (typeof verified === "string" || checkpoint.previousCommand !== verified.previousCommand ||
      checkpoint.bytes !== verified.bytes || checkpoint.sha256 !== verified.sha256) return "save_unproven" as const;
  return { authority, root: prepared.root, bytes: verified.bytes, sha256: verified.sha256, grant: { previousCommand: checkpoint.previousCommand,
    previousDigest: prior.manifest.digest, digest: next.digest, launcherSha256: launcher.sha256, threadId: input.threadId } satisfies PiPackGrant };
}
