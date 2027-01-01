import { and, count, eq, is, sql } from "drizzle-orm";
import { PgTransaction } from "drizzle-orm/pg-core";
import type { Db } from "@paperclipai/db";
import { activityLog, agents, companies, heartbeatRuns, issues } from "@paperclipai/db";
import { CROSS_ISSUE_INFLUENCE_SUBTREE_WALK_LIMIT, isUuidLike, issueWriteDenialResponse } from "@paperclipai/shared";
import { forbidden, tooManyRequests } from "../errors.js";
import { logger } from "../middleware/logger.js";
import { heartbeatRunJsonKeys } from "./heartbeat/run-json-keys.js";
import { agentPermissionsAreLowTrust } from "./trust-preset-resolver.js";
import { retryDeadlockVictim } from "./transient-lock-contention.js";

/**
 * How many counted writes to other agents' tasks one run of an ordinary agent
 * may make. The cap is a brake on a run gone wrong (a loop, a spray, or
 * injected instructions touching many other agents' tasks), so it counts only
 * acts on others' work, once per act. This is the one place the number lives.
 */
export const CROSS_ISSUE_INFLUENCE_ORDINARY_AGENT_LIMIT = 60;
/** The cap for a low-trust (`low_trust_review`) agent; the env setting can only lower it. */
export const CROSS_ISSUE_INFLUENCE_LOW_TRUST_AGENT_LIMIT = 20;
/** The built-in default cap: the ordinary agent's number. */
export const CROSS_ISSUE_INFLUENCE_LIMIT = CROSS_ISSUE_INFLUENCE_ORDINARY_AGENT_LIMIT;
export const CROSS_ISSUE_INFLUENCE_LIMIT_ENV = "PAPERCLIP_CROSS_ISSUE_INFLUENCE_LIMIT";

function configuredCrossIssueInfluenceLimit(env: NodeJS.ProcessEnv): number | null {
  const raw = env[CROSS_ISSUE_INFLUENCE_LIMIT_ENV]?.trim();
  if (!raw || !/^\d+$/.test(raw)) return null;
  const value = Number(raw);
  return Number.isSafeInteger(value) && value > 0 ? value : null;
}

/**
 * Operators can raise or lower the per-run cap with a positive integer in
 * `PAPERCLIP_CROSS_ISSUE_INFLUENCE_LIMIT`. A missing, empty, or invalid value
 * keeps the default, so the backstop cannot be disabled by a bad setting.
 */
export function resolveCrossIssueInfluenceLimit(env: NodeJS.ProcessEnv = process.env): number {
  return configuredCrossIssueInfluenceLimit(env) ?? CROSS_ISSUE_INFLUENCE_LIMIT;
}

/**
 * The cap for one agent, by trust. An ordinary agent gets the configured number
 * or the ordinary default. A low-trust agent gets the low-trust number, or the
 * configured number when that is lower: the setting never raises it.
 */
export function resolveCrossIssueInfluenceLimitForAgent(
  agent: { lowTrust: boolean },
  env: NodeJS.ProcessEnv = process.env,
): number {
  if (!agent.lowTrust) return resolveCrossIssueInfluenceLimit(env);
  return Math.min(
    configuredCrossIssueInfluenceLimit(env) ?? CROSS_ISSUE_INFLUENCE_LOW_TRUST_AGENT_LIMIT,
    CROSS_ISSUE_INFLUENCE_LOW_TRUST_AGENT_LIMIT,
  );
}
export const CROSS_ISSUE_INFLUENCE_ENFORCE_AT = new Date("2026-08-11T00:00:00.000Z");

const CROSS_ISSUE_INFLUENCE_ACTIVITY = "issue.cross_issue_influence_observed";
const CROSS_ISSUE_INFLUENCE_REJECTED_ACTIVITY = "issue.cross_issue_influence_cap_rejected";

/**
 * Every kind shares one per-run counter. `interaction_resolution` covers the
 * issue-thread accept/reject/respond/verdict routes: an open `anyone` resolver
 * audience is not a licence to resolve, wake, and spawn suggested tasks across
 * the whole company from one run.
 */
export type CrossIssueInfluenceKind = "comment" | "update" | "interaction_resolution";

type CrossIssueInfluenceTx = Parameters<Parameters<Db["transaction"]>[0]>[0];

function matchesSourceIssue(sourceIssueId: string, issue: { id: string; identifier?: string | null }) {
  return (
    issue.id === sourceIssueId ||
    Boolean(issue.identifier && issue.identifier.toUpperCase() === sourceIssueId.toUpperCase())
  );
}

/**
 * Whether the target is the acting agent's own work: a task assigned to the
 * agent itself, or a task that nobody holds under the run's source task. Read
 * inside the counter transaction, before the write. A task held by another
 * agent or a person is their work and still counts, wherever it sits: a write
 * there may wake them. So does a chat: a message there reaches a person, like
 * a chat delivery. A write that is more than a plain note or edit never asks.
 */
async function isActingAgentsOwnWork(
  tx: CrossIssueInfluenceTx,
  input: { companyId: string; agentId: string; targetIssueId: string; sourceIssueId: string | null },
) {
  const target = await tx
    .select({
      assigneeAgentId: issues.assigneeAgentId,
      assigneeUserId: issues.assigneeUserId,
      parentId: issues.parentId,
      conversationAgentId: issues.conversationAgentId,
    })
    .from(issues)
    .where(and(eq(issues.id, input.targetIssueId), eq(issues.companyId, input.companyId)))
    .then((rows) => rows[0] ?? null);
  if (!target || target.conversationAgentId) return false;
  if (target.assigneeAgentId === input.agentId) return true;
  // Under the source task only work that nobody holds is free: a peer's or a
  // person's task there is theirs, and a write to it may wake them.
  if (target.assigneeAgentId || target.assigneeUserId) return false;
  // A run with no source task (a timer run) has no subtree of its own.
  if (input.sourceIssueId === null) return false;
  let ancestorId = target.parentId;
  for (let link = 1; ancestorId && link <= CROSS_ISSUE_INFLUENCE_SUBTREE_WALK_LIMIT; link += 1) {
    const ancestor = await tx
      .select({ id: issues.id, identifier: issues.identifier, parentId: issues.parentId })
      .from(issues)
      .where(and(eq(issues.id, ancestorId), eq(issues.companyId, input.companyId)))
      .then((rows) => rows[0] ?? null);
    if (!ancestor) return false;
    if (matchesSourceIssue(input.sourceIssueId, ancestor)) return true;
    ancestorId = ancestor.parentId;
  }
  return false;
}

export type CrossIssueInfluenceDecision = {
  allowed: boolean;
  mode: "log_only" | "enforce";
  count: number;
  cap: number;
  enforceAt: string;
};

export function crossIssueInfluenceRunContextError() {
  // Copy comes from the shared issue-write denial contract (the open cross-task write design (failure UX))
  // so the agent reading this 403 is told the fix, not just the refusal.
  const { body } = issueWriteDenialResponse("cross_issue_influence_run_context_required");
  return forbidden(body.error, body.details);
}

function issueWriteRunContextUnavailableError() {
  const { body } = issueWriteDenialResponse("issue_write_run_context_unavailable");
  return forbidden(body.error, body.details);
}

function readRunSourceIssueId(contextSnapshot: unknown) {
  if (!contextSnapshot || typeof contextSnapshot !== "object" || Array.isArray(contextSnapshot)) return null;
  const context = contextSnapshot as Record<string, unknown>;
  for (const candidate of [context.issueId, context.taskId]) {
    if (typeof candidate === "string" && candidate.trim()) return candidate.trim();
  }
  return null;
}

export function evaluateCrossIssueInfluenceLimit(input: {
  priorCount: number;
  now?: Date;
  limit?: number;
}): CrossIssueInfluenceDecision {
  const limit = input.limit ?? resolveCrossIssueInfluenceLimit();
  const now = input.now ?? new Date();
  const mode = now >= CROSS_ISSUE_INFLUENCE_ENFORCE_AT ? "enforce" : "log_only";
  const nextCount = input.priorCount + 1;
  return {
    allowed: mode === "log_only" || nextCount <= limit,
    mode,
    count: nextCount,
    cap: limit,
    enforceAt: CROSS_ISSUE_INFLUENCE_ENFORCE_AT.toISOString(),
  };
}

class ChatCapRejection extends Error {
  constructor(
    readonly row: typeof activityLog.$inferInsert & { runId: string },
    readonly requestKey: string,
    readonly denial: ReturnType<typeof crossIssueInfluenceLimitError>,
  ) {
    super(denial.error);
  }
}

/**
 * Both chat paths may have opened a conversation before checking the cap.
 * Roll back that savepoint on refusal, then commit just the rejection before
 * returning the 429. The existing company lock serializes same-key replays
 * even when rolling back the chat releases its locks and discards its id.
 */
export async function chatDeliveryTransaction<T>(db: Db, companyId: string, deliver: (tx: Db) => Promise<T>): Promise<T> {
  const result = await db.transaction(async tx => {
    await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("no key update");
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`issue-privacy-tree:${companyId}`}, 0))`);
    try {
      return await tx.transaction(inner => deliver(inner as unknown as Db));
    } catch (error) {
      if (!(error instanceof ChatCapRejection)) throw error;
      const { row, requestKey } = error;
      const [prior] = await tx.select({ id: activityLog.id }).from(activityLog).where(and(
        eq(activityLog.companyId, companyId), eq(activityLog.runId, row.runId),
        eq(activityLog.action, CROSS_ISSUE_INFLUENCE_REJECTED_ACTIVITY),
        sql`${activityLog.details}->>'chatRequestKey' = ${requestKey}`,
      )).limit(1);
      if (!prior) await tx.insert(activityLog).values({ ...row, details: { ...row.details, chatRequestKey: requestKey } });
      return error;
    }
  });
  if (result instanceof ChatCapRejection) throw tooManyRequests(result.denial.error, result.denial.details);
  return result;
}

/**
 * Atomically observes one cross-issue influence attempt for a heartbeat run.
 *
 * Locking the run row serializes concurrent attempts from the same run. The
 * lock is FOR NO KEY UPDATE: it still excludes the run's other observers, but
 * not the FOR KEY SHARE that every insert referencing the run holds, so a
 * caller already holding company or issue locks does not deadlock with them.
 * The observation is intentionally recorded before the route mutation: once the
 * rollout reaches enforcement, failures cannot be used to race or probe past
 * the fail-closed backstop.
 */
export async function observeCrossIssueInfluence(
  db: Db,
  input: {
    companyId: string;
    runId: string;
    agentId: string;
    responsibleUserId?: string | null;
    targetIssueId: string;
    targetIssueIdentifier?: string | null;
    kind: CrossIssueInfluenceKind;
    /** Inside chatDeliveryTransaction only. The key identifies a delivery without including the message. */
    chat?: { requestKey: string; labels?: Parameters<typeof crossIssueInfluenceLimitError>[1] };
    /** An update that also carries a comment: one act, one slot, recorded on the update. */
    withComment?: boolean;
    /**
     * Leave this write uncounted when it lands on the agent's own work: a task
     * assigned to the agent, or a task that nobody holds under the run's source
     * task. Callers pass it only for a plain note or a plain edit, which cannot
     * reach anyone else; every other write counts wherever it lands.
     */
    exemptOwnWork?: boolean;
    now?: Date;
  },
): Promise<CrossIssueInfluenceDecision | null> {
  // API-key callers control the run header. Reject malformed UUIDs before the
  // database can turn an untrusted identifier into a PostgreSQL cast error.
  if (!isUuidLike(input.runId)) throw crossIssueInfluenceRunContextError();

  const observe = () => db.transaction(async (tx) => {
    const run = await tx
      .select({
        id: heartbeatRuns.id,
        companyId: heartbeatRuns.companyId,
        agentId: heartbeatRuns.agentId,
        responsibleUserId: heartbeatRuns.responsibleUserId,
        // Every key readRunSourceIssueId reads.
        contextSnapshot: heartbeatRunJsonKeys(heartbeatRuns.contextSnapshot, ["issueId", "taskId"]),
        // The run's own agent, read under the same lock: its trust sizes the cap.
        agentPermissions: sql<unknown>`(select ${agents.permissions} from ${agents} where ${agents.id} = ${heartbeatRuns.agentId} and ${agents.companyId} = ${heartbeatRuns.companyId})`.mapWith(agents.permissions),
      })
      .from(heartbeatRuns)
      .where(and(
        eq(heartbeatRuns.id, input.runId),
        eq(heartbeatRuns.companyId, input.companyId),
        eq(heartbeatRuns.agentId, input.agentId),
      ))
      .for("no key update")
      .then((rows) => rows[0] ?? null);
    if (
      !run ||
      run.companyId !== input.companyId ||
      run.agentId !== input.agentId
    ) {
      throw issueWriteRunContextUnavailableError();
    }

    // An unscoped run (timer heartbeat with no checked-out issue) has no source
    // issue, so every issue write it makes is cross-issue by definition and
    // spends the cap. The locked run row above is the attribution anchor;
    // rejecting these writes as run-less left live heartbeat runs unable to
    // comment or update any task at all.
    const sourceIssueId = readRunSourceIssueId(run.contextSnapshot);
    if (
      sourceIssueId !== null &&
      (sourceIssueId === input.targetIssueId ||
        (input.targetIssueIdentifier && sourceIssueId.toUpperCase() === input.targetIssueIdentifier.toUpperCase()))
    ) {
      return null;
    }
    if (
      input.exemptOwnWork &&
      (await isActingAgentsOwnWork(tx, {
        companyId: input.companyId,
        agentId: input.agentId,
        targetIssueId: input.targetIssueId,
        sourceIssueId,
      }))
    ) {
      return null;
    }

    const priorCount = await tx
      .select({ count: count() })
      .from(activityLog)
      .where(and(
        eq(activityLog.companyId, input.companyId),
        eq(activityLog.runId, input.runId),
        eq(activityLog.action, CROSS_ISSUE_INFLUENCE_ACTIVITY),
      ))
      .then((rows) => Number(rows[0]?.count ?? 0));
    const decision = evaluateCrossIssueInfluenceLimit({
      priorCount,
      now: input.now,
      limit: resolveCrossIssueInfluenceLimitForAgent({
        lowTrust: agentPermissionsAreLowTrust(input.companyId, run.agentPermissions),
      }),
    });

    const row = {
      companyId: input.companyId,
      actorType: "agent",
      actorId: input.agentId,
      agentId: input.agentId,
      runId: input.runId,
      responsibleUserId: input.responsibleUserId ?? run.responsibleUserId ?? null,
      action: decision.allowed
        ? CROSS_ISSUE_INFLUENCE_ACTIVITY
        : CROSS_ISSUE_INFLUENCE_REJECTED_ACTIVITY,
      entityType: "issue",
      entityId: input.targetIssueId,
      details: {
        kind: input.kind,
        ...(input.withComment ? { withComment: true } : {}),
        sourceIssueId,
        targetIssueId: input.targetIssueId,
        targetIssueIdentifier: input.targetIssueIdentifier ?? null,
        count: decision.count,
        cap: decision.cap,
        mode: decision.mode,
        enforceAt: decision.enforceAt,
        allowed: decision.allowed,
      },
    };

    const logContext = {
      event: "cross_issue_influence_cap",
      companyId: input.companyId,
      runId: input.runId,
      agentId: input.agentId,
      sourceIssueId,
      targetIssueId: input.targetIssueId,
      kind: input.kind,
      withComment: input.withComment === true,
      count: decision.count,
      cap: decision.cap,
      mode: decision.mode,
      enforceAt: decision.enforceAt,
      allowed: decision.allowed,
    };
    if (!decision.allowed && input.chat) {
      logger.warn(logContext, "cross-issue influence cap exceeded");
      throw new ChatCapRejection(row, input.chat.requestKey, crossIssueInfluenceLimitError(decision, input.chat.labels));
    }
    await tx.insert(activityLog).values(row);
    if (decision.allowed) logger.info(logContext, "cross-issue influence observed");
    else logger.warn(logContext, "cross-issue influence cap exceeded");
    return decision;
  });
  if (is(db, PgTransaction)) return observe();
  return retryDeadlockVictim(observe);
}

/**
 * Whether the server refused this run a write for the cap. When such a run
 * ends with its task unfinished, Paperclip continues the task in a new run,
 * which starts with a new count (native-tool-call-limit.ts).
 */
export async function runReachedCrossIssueInfluenceCap(db: Db, input: { companyId: string; runId: string }) {
  const [refused] = await db
    .select({ id: activityLog.id })
    .from(activityLog)
    .where(and(
      eq(activityLog.companyId, input.companyId),
      eq(activityLog.runId, input.runId),
      eq(activityLog.action, CROSS_ISSUE_INFLUENCE_REJECTED_ACTIVITY),
    ))
    .limit(1);
  return Boolean(refused);
}

export function crossIssueInfluenceLimitError(
  decision: CrossIssueInfluenceDecision,
  context: { actorLabel?: string | null; assigneeLabel?: string | null; issueIdentifier?: string | null } = {},
) {
  // The cap is a rate backstop, not a permission decision — the shared copy
  // contract says so explicitly, and names the next run as the way forward.
  const { body } = issueWriteDenialResponse("cross_issue_influence_cap_exceeded", {
    ...context,
    cap: decision.cap,
    count: decision.count,
    enforceAt: decision.enforceAt,
  });
  return {
    error: body.error,
    details: {
      ...body.details,
      cap: decision.cap,
      count: decision.count,
      mode: decision.mode,
      enforceAt: decision.enforceAt,
    },
  };
}
