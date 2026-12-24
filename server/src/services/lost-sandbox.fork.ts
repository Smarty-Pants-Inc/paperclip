// Fork: a sandbox with files of a stopped run that aren't saved, and the provider says that it no longer exists. It says so in three ways: it
// answers a resume with "expired", it answers a stop with "destroyed", and that answer then stands on the lease as a receipt. The first counted as
// a passing fault: five tries in some 17 minutes, and then a person. The other two were believed at once.
//
// One such answer can be wrong. With a wrong key a provider finds no sandbox at all, and a resume is also answered with "expired" when the
// sandbox stands and only its marker is another one. So it counts, whichever way it came, when
//  - it is given twice for the same sandbox, at least 60 seconds apart, with no other answer in between;
//  - the provider's own list, asked without starting anything, says "destroyed" as well;
//  - the same key sees another sandbox of the same environment, if there is one;
//  - no third sandbox was reported gone within ten minutes.
// Then the files count as not to be found, and the task goes on from its last save (workspace-recovery-fallback.ts). Otherwise the tries go
// on, and then a person decides. A receipt that the list contradicts is taken back, and the files are fetched. Nothing is deleted for any of
// it, and the sandbox's lease keeps its record. A provider whose list can't be asked is taken at its word as before.
import { createHash } from "node:crypto";
import { and, desc, eq, gt, inArray, ne, sql } from "drizzle-orm";
import { environmentLeases, executionWorkspaceSnapshots, heartbeatRuns, issueRecoveryActions, nativeHarnessBackups, type Db } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema, type Environment, type EnvironmentLease } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import type { EnvironmentRuntimeService } from "./environment-runtime.js";
import { SystemRecoveryFailure, type RecoveryFailureCause, type SystemRecoveryState } from "./system-recovery-state.js";

const LABEL = "sandbox_absent";
/** How long after the first answer the provider is asked again, at the earliest. A person's Retry starts with a first answer again. */
export const ABSENCE_ASKED_AGAIN_AFTER_MS = 60_000;
/** So many sandboxes gone within so long: that is the key or the provider, and none of them counts as gone. */
export const ABSENT_AT_ONCE = 3, ABSENT_AT_ONCE_WITHIN_MS = 10 * 60_000;
/** How many of the environment's other sandboxes are asked for, the last used first, until one stands. */
const OTHERS_ASKED = 3;

const fingerprint = (sandbox: string) => createHash("sha256").update(`${LABEL}:${sandbox}`).digest("hex");

export const lostWithTheirSandbox = (failure: SystemRecoveryState["failure"] | null | undefined) =>
  failure?.code === "source_unavailable" && failure.cause?.label === LABEL;

/** The saves a task goes on from when this run's sandbox is gone: its work folder's, and its conversation's. */
export async function savesBehindRun(db: Db, input: { companyId: string; runId: string }) {
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  const reference = remoteWorkspaceRunReferenceSchema.safeParse(run?.runnerProfileJson?.remoteWorkspace);
  const [folder] = reference.success && reference.data.snapshotId ? await db.select().from(executionWorkspaceSnapshots).where(and(
    eq(executionWorkspaceSnapshots.companyId, input.companyId), eq(executionWorkspaceSnapshots.id, reference.data.snapshotId),
    eq(executionWorkspaceSnapshots.executionWorkspaceId, reference.data.workspaceId), eq(executionWorkspaceSnapshots.status, "committed"))) : [];
  const [conversation] = run?.nativeIssueId && run.nativeSessionId ? await db.select({ backup: nativeHarnessBackups }).from(nativeHarnessBackups)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, nativeHarnessBackups.companyId), eq(heartbeatRuns.id, nativeHarnessBackups.runId)))
    .where(and(eq(nativeHarnessBackups.companyId, input.companyId), eq(nativeHarnessBackups.issueId, run.nativeIssueId),
      eq(nativeHarnessBackups.status, "current"), eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.nativeSessionId, run.nativeSessionId)))
    .orderBy(desc(nativeHarnessBackups.createdAt)).limit(1) : [];
  return { folder: folder ?? null, conversation: conversation?.backup ?? null };
}

type Asked = { environmentRuntime: EnvironmentRuntimeService; environment: Environment; lease: EnvironmentLease };

/** What the provider's list says of a sandbox, asked with the very key and settings that found the lost one gone. Starts nothing.
 * "never asked": the provider, or its plug-in here, has no such list. */
export async function listedSandbox(input: Asked, sandbox: string): Promise<"active" | "stopped" | "destroyed" | "unknown" | "never asked"> {
  const ask = input.environmentRuntime.inspectRunLeaseAllocation;
  if (!ask) return "never asked";
  try {
    const seen = await ask({ environment: input.environment, lease: { ...input.lease, providerLeaseId: sandbox } });
    return !seen ? "never asked" : seen.providerLeaseId === sandbox ? seen.state : "unknown";
  } catch (error) {
    logger.warn({ err: error, providerLeaseId: sandbox }, "Could not ask the provider whether a sandbox stands");
    return "unknown";
  }
}

/** The lease says "destroyed", and the provider's list has the sandbox: it is stopped once more, and its files are fetched. */
export async function takeBackDestroyedReceipt(db: Db, lease: typeof environmentLeases.$inferSelect) {
  const [back] = await db.update(environmentLeases).set({ failureReason: null, updatedAt: new Date(),
    metadata: sql`${environmentLeases.metadata} - 'remoteExecutionTermination' - 'sandboxStopAndRetainReceipt'` }).where(and(
    eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.status, "released"),
    eq(environmentLeases.providerLeaseId, lease.providerLeaseId!),
    sql`${environmentLeases.metadata}#>>'{remoteExecutionTermination,state}' = 'destroyed'`)).returning();
  if (back) logger.error({ leaseId: lease.id, providerLeaseId: lease.providerLeaseId }, "The provider had reported a sandbox destroyed that it lists again. Its files are fetched: check the provider and its key");
  return back ?? null;
}

/** Null: the environment has no other sandbox on record that could be asked for. One that was reported destroyed within a day isn't asked for,
 * but it isn't nothing either: with a wrong key every stop is answered so. */
async function sameKeySeesAnother(db: Db, input: Asked): Promise<boolean | null> {
  const { environment, lease } = input;
  const said = sql`${environmentLeases.metadata}->'remoteExecutionTermination'`;
  const others = await db.selectDistinctOn([environmentLeases.providerLeaseId], { id: environmentLeases.providerLeaseId, used: environmentLeases.lastUsedAt,
    destroyed: sql<boolean>`coalesce(${said}->>'state' = 'destroyed', false)` })
    .from(environmentLeases).where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.environmentId, environment.id),
      eq(environmentLeases.provider, lease.provider!), ne(environmentLeases.providerLeaseId, lease.providerLeaseId!),
      inArray(environmentLeases.status, ["active", "retained", "released"]), 
      sql`(${said}->>'state' is distinct from 'destroyed' or ${said}->>'confirmedAt' > ${new Date(Date.now() - 24 * 60 * 60_000).toISOString()})`))
    .orderBy(environmentLeases.providerLeaseId, desc(environmentLeases.lastUsedAt));
  for (const { id } of others.filter(other => !other.destroyed).sort((a, b) => b.used.getTime() - a.used.getTime()).slice(0, OTHERS_ASKED)) {
    if (id && ["active", "stopped"].includes(await listedSandbox(input, id))) return true;
  }
  return others.length ? false : null;
}

/** How many other sandboxes of the company the provider has reported gone just now. */
async function othersAbsentJustNow(db: Db, companyId: string, mine: string, now: number) {
  const found = sql<string>`${issueRecoveryActions.evidence}#>>'{systemRecovery,failure,evidenceFingerprint}'`;
  return (await db.selectDistinct({ found }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
    gt(issueRecoveryActions.updatedAt, new Date(now - ABSENT_AT_ONCE_WITHIN_MS)),
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,failure,cause,label}' = ${LABEL}`, sql`${found} <> ${mine}`))).length;
}

/** How this try ends when the provider has said that the sandbox no longer exists. The first answer is a passing fault, as before. The second
 * is the last word, unless something speaks against it: then the cause names what. */
export async function judgeSandboxAbsence(db: Db, input: { companyId: string; runId: string; tried: SystemRecoveryState["failure"];
  environmentRuntime: EnvironmentRuntimeService; environment: Environment; lease: EnvironmentLease }, now = Date.now()): Promise<{ failure: SystemRecoveryFailure; evidenceFingerprint: string;
  cause: RecoveryFailureCause; retryAfterAt?: number }> {
  const evidenceFingerprint = fingerprint(input.lease.providerLeaseId!);
  const waits = (code: string | null) => ({ failure: new SystemRecoveryFailure("provider_unavailable", "retry_transient"), evidenceFingerprint,
    cause: { label: LABEL, code, status: null }, retryAfterAt: now + ABSENCE_ASKED_AGAIN_AFTER_MS });
  if (input.tried?.cause?.label !== LABEL || input.tried.evidenceFingerprint !== evidenceFingerprint) return waits(null);
  const facts = { runId: input.runId, environmentId: input.environment.id, providerLeaseId: input.lease.providerLeaseId };
  const others = await othersAbsentJustNow(db, input.companyId, evidenceFingerprint, now);
  if (others + 1 >= ABSENT_AT_ONCE) {
    logger.error({ ...facts, sandboxes: others + 1 }, "The provider reports several sandboxes gone at once. None of them is given up: check the provider and its key");
    return waits("SEVERAL_AT_ONCE");
  }
  const listed = await listedSandbox(input, input.lease.providerLeaseId!);
  if (listed !== "destroyed") return waits(listed === "active" || listed === "stopped" ? "STILL_LISTED" : "LIST_GAVE_NO_ANSWER");
  if (await sameKeySeesAnother(db, input) === false) {
    logger.error(facts, "The provider reports a sandbox gone, and its key sees no other sandbox either. It is not given up: check the provider and its key");
    return waits("KEY_SEES_NO_OTHER");
  }
  logger.warn(facts, "The provider reports a sandbox gone for the second time. The task goes on from its last save");
  return { failure: new SystemRecoveryFailure("source_unavailable", "use_alternative_strategy"), evidenceFingerprint,
    cause: { label: LABEL, code: null, status: null } };
}
