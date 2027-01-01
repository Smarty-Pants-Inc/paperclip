import { logActivityAfterCommit } from "./activity-log.js";
import { notifyAttentionRetentionWork } from "./retention-work-notifications.js";
import { notifyIssueGraphRecovery } from "./issue-recovery-notifications.js";
import { notifyNativeRecoveryNotices } from "./native-recovery-notice-notifications.js";
import { notifyUnsafeWorkspaceExportRecovery } from "./unsafe-workspace-export-notifications.js";
import { writeExecutionControl } from "./execution-control-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { and, desc, eq, inArray, isNull, isNotNull, or, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { companyMemberships, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import type {
  IssueRecoveryAction,
  IssueRecoveryActionKind,
  IssueRecoveryActionOwnerType,
  IssueRecoveryActionOutcome,
  IssueRecoveryActionStatus,
} from "@paperclipai/shared";

import { isNativeWorkspaceFinalizationOperationActive } from "./workspace-operations.js";
import { exhaustedSystemRecoveryAction, readSystemRecovery } from "./system-recovery-state.js";

const ACTIVE_RECOVERY_ACTION_STATUSES = ["active", "escalated"] as const satisfies readonly IssueRecoveryActionStatus[];
const MAX_UPSERT_RETRIES = 3;

type IssueRecoveryActionRow = typeof issueRecoveryActions.$inferSelect;
type DbTransaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
type DbOrTransaction = Db | DbTransaction;

function asDatabaseDate(value: string | Date | null) {
  return typeof value === "string" ? new Date(value) : value;
}

function isRecoveryBudgetExhausted(evidence: Record<string, unknown>) {
  const budget = evidence.recoveryBudget;
  return Boolean(
    budget &&
      typeof budget === "object" &&
      !Array.isArray(budget) &&
      (budget as Record<string, unknown>).state === "exhausted",
  );
}

export type UpsertIssueRecoveryActionInput = {
  companyId: string;
  sourceIssueId: string;
  recoveryIssueId?: string | null;
  kind: IssueRecoveryActionKind;
  ownerType?: IssueRecoveryActionOwnerType;
  ownerAgentId?: string | null;
  ownerUserId?: string | null;
  previousOwnerAgentId?: string | null;
  returnOwnerAgentId?: string | null;
  cause: string;
  fingerprint: string;
  evidence?: Record<string, unknown>;
  /** Evidence written only when this upsert creates a new action row. */
  evidenceOnCreate?: Record<string, unknown>;
  nextAction: string;
  wakePolicy?: Record<string, unknown> | null;
  monitorPolicy?: Record<string, unknown> | null;
  maxAttempts?: number | null;
  timeoutAt?: Date | null;
  lastAttemptAt?: Date | null;
  attemptCount?: number;
  // When true, a change of (cause, fingerprint) does not overwrite the active
  // action in place. The service resolves the prior action and inserts a new
  // one. The new failure then gets a distinct recovery identity and a fresh
  // operator notice, and the prior identity stays as a resolved record.
  supersedeOnIdentityChange?: boolean;
  /** Fork: the active action, as the caller read it, whose words no longer fit. For the same failure it gets the new ones; for another one it
   * makes room for a new action. Its tries stay used either way. One that somebody has taken over since then keeps its words and its owner. */
  makesRoom?: Pick<IssueRecoveryAction, "id" | "ownerType" | "ownerAgentId" | "ownerUserId" | "evidence">;
  // When true, an existing active action is returned unchanged. A concurrent
  // writer that wins the insert keeps its owner, cause, and evidence.
  createOnly?: boolean;
  // Rollout compatibility for active pre-policy actions. Refresh their
  // evidence/attempt metadata without silently changing the recorded owner or
  // the wake/monitor contract that made that owner authoritative.
  preserveExistingOwner?: boolean;
};

export type ResolveIssueRecoveryActionInput = {
  companyId: string;
  sourceIssueId: string;
  actionId?: string | null;
  kind?: IssueRecoveryActionKind | null;
  cause?: string | null;
  fingerprint?: string | null;
  status: Extract<IssueRecoveryActionStatus, "resolved" | "cancelled">;
  outcome: IssueRecoveryActionOutcome;
  resolutionNote?: string | null;
  sourceTerminal?: boolean;
};

export const SOURCE_TERMINAL_RESOLUTION = "source_terminal";

/** A spent saved-work recovery is described from its current state. Text saved
 * by an older release could ask a person to inspect the run's environment. */
function readModelNextAction(row: IssueRecoveryActionRow): string {
  const system = readSystemRecovery(row.evidence);
  return system?.state === "exhausted" && row.evidence?.workspaceRecovery
    ? exhaustedSystemRecoveryAction(system, row.evidence) : row.nextAction;
}

function toReadModel(row: IssueRecoveryActionRow): IssueRecoveryAction {
  return {
    id: row.id,
    companyId: row.companyId,
    sourceIssueId: row.sourceIssueId,
    recoveryIssueId: row.recoveryIssueId,
    kind: row.kind as IssueRecoveryAction["kind"],
    status: row.status as IssueRecoveryAction["status"],
    ownerType: row.ownerType as IssueRecoveryAction["ownerType"],
    ownerAgentId: row.ownerAgentId,
    ownerUserId: row.ownerUserId,
    previousOwnerAgentId: row.previousOwnerAgentId,
    returnOwnerAgentId: row.returnOwnerAgentId,
    cause: row.cause,
    fingerprint: row.fingerprint,
    evidence: row.evidence,
    nextAction: readModelNextAction(row),
    wakePolicy: row.wakePolicy,
    monitorPolicy: row.monitorPolicy,
    attemptCount: row.attemptCount,
    maxAttempts: row.maxAttempts,
    timeoutAt: row.timeoutAt,
    lastAttemptAt: row.lastAttemptAt,
    outcome: row.outcome as IssueRecoveryAction["outcome"],
    resolutionNote: row.resolutionNote,
    resolvedAt: row.resolvedAt,
    createdAt: row.createdAt,
    updatedAt: row.updatedAt,
  };
}

function isUniqueRecoveryActionConflict(error: unknown) {
  const seen = new Set<unknown>();
  let candidate = error;
  // Drizzle wraps the driver error in cause. Only this specific uniqueness
  // conflict can reuse the existing bounded source-scoped upsert retry.
  for (let depth = 0; depth < 8 && candidate && typeof candidate === "object"; depth++) {
    if (seen.has(candidate)) break;
    seen.add(candidate);
    const maybe = candidate as { code?: string; constraint?: string; constraint_name?: string; message?: string; cause?: unknown };
    if (maybe.code === "23505" && (
        maybe.constraint === "issue_recovery_actions_active_source_uq" ||
        maybe.constraint === "issue_recovery_actions_active_fingerprint_uq" ||
        maybe.constraint_name === "issue_recovery_actions_active_source_uq" ||
        maybe.constraint_name === "issue_recovery_actions_active_fingerprint_uq" ||
        typeof maybe.message === "string" && (
          maybe.message.includes("issue_recovery_actions_active_source_uq") ||
          maybe.message.includes("issue_recovery_actions_active_fingerprint_uq")
        )
      )) return true;
    candidate = maybe.cause;
  }
  return false;
}

type RecoveryOwner = Pick<IssueRecoveryActionRow, "ownerType" | "ownerUserId">;

// The read that planned the upsert can precede a competing handoff. Retry from
// the new owner rather than announcing the same transfer twice (or missing one).
function ownerUnchanged(owner: RecoveryOwner) {
  return and(eq(issueRecoveryActions.ownerType, owner.ownerType),
    sql`${issueRecoveryActions.ownerUserId} is not distinct from ${owner.ownerUserId}`);
}

/** Fork: who an action belongs to and which runs it is about. The caller of `makesRoom` decided by these. */
type SeenCard = NonNullable<UpsertIssueRecoveryActionInput["makesRoom"]>;
const runOf = (card: Pick<SeenCard, "evidence">, key: "runId" | "latestRunId") => typeof card.evidence?.[key] === "string" ? card.evidence[key] : null;
const sameCard = (one: SeenCard, other: SeenCard) => one.id === other.id && one.ownerType === other.ownerType && one.ownerAgentId === other.ownerAgentId
  && one.ownerUserId === other.ownerUserId && runOf(one, "runId") === runOf(other, "runId") && runOf(one, "latestRunId") === runOf(other, "latestRunId");
/** Fork: the same question to the locked row. */
function cardUnchanged(card: SeenCard) {
  const { evidence, ownerAgentId } = issueRecoveryActions;
  return and(ownerUnchanged(card), sql`${ownerAgentId} is not distinct from ${card.ownerAgentId} and ${evidence}->>'runId' is not distinct from ${runOf(card, "runId")}
    and ${evidence}->>'latestRunId' is not distinct from ${runOf(card, "latestRunId")}`);
}

/** Fork: what an action takes over from the one whose place it takes: the count and the limit, and the person who has it. */
function takenOver(prior: IssueRecoveryActionRow, input: UpsertIssueRecoveryActionInput, now: Date) {
  const { maxAttempts } = prior, spent = isRecoveryBudgetExhausted(prior.evidence ?? {});
  const attemptCount = spent ? prior.attemptCount : prior.attemptCount + 1;
  const person = prior.ownerType === "user" ? { ownerType: "user" as const, ownerAgentId: null, ownerUserId: prior.ownerUserId } : {};
  if (!spent && (maxAttempts === null || attemptCount < maxAttempts)) return { attemptCount, maxAttempts, ...person };
  // One whose last try is this one goes to the board, as in place.
  return { ...(spent ? person : {}), attemptCount, maxAttempts, status: "escalated" as const, outcome: "escalated" as const, wakePolicy: null, monitorPolicy: null, timeoutAt: null,
    evidence: { ...(input.evidence ?? {}), ...(input.evidenceOnCreate ?? {}), recoveryBudget: { state: "exhausted", attemptsUsed: attemptCount, maxAttempts,
      exhaustedAt: now.toISOString(), ...(spent ? prior.evidence.recoveryBudget as Record<string, unknown> : {}), cause: input.cause, fingerprint: input.fingerprint } } };
}

export async function logRecoveryAssignment(
  tx: DbOrTransaction,
  action: RecoveryOwner & Pick<IssueRecoveryActionRow, "id" | "companyId" | "sourceIssueId" | "cause" | "kind">,
  previous?: RecoveryOwner,
  reason?: string,
) {
  if (action.ownerType !== "board" && action.ownerType !== "user") return;
  if (previous?.ownerType === action.ownerType &&
      (action.ownerType === "board" || previous.ownerUserId === action.ownerUserId)) return;
  await logActivityAfterCommit(tx, {
    companyId: action.companyId, actorType: "system", actorId: "execution-recovery",
    action: previous ? "issue.execution_recovery_handed_off" : "issue.recovery_action_created",
    entityType: "issue", entityId: action.sourceIssueId,
    details: { recoveryActionId: action.id, kind: action.kind, cause: action.cause, ownerType: action.ownerType,
      ...(action.ownerType === "user" ? { ownerUserId: action.ownerUserId } : {}), ...(reason ? { reason } : {}) },
  });
}

export function issueRecoveryActionService(db: DbOrTransaction) {
  const upsertQueues = new Map<string, Promise<void>>();

  async function runExclusiveUpsert<T>(
    input: UpsertIssueRecoveryActionInput,
    task: () => Promise<T>,
  ): Promise<T> {
    const key = `${input.companyId}:${input.sourceIssueId}`;
    const previous = upsertQueues.get(key) ?? Promise.resolve();
    let release: () => void = () => {};
    const current = new Promise<void>((resolve) => {
      release = resolve;
    });
    const next = previous.catch(() => undefined).then(() => current);
    upsertQueues.set(key, next);

    await previous.catch(() => undefined);
    try {
      return await task();
    } finally {
      release();
      if (upsertQueues.get(key) === next) {
        upsertQueues.delete(key);
      }
    }
  }

  // Coordinator retries reuse the original native run. They are not legacy
  // scheduled retries, and workspace export can run while the heartbeat still
  // records its earlier failure. Project their actual activity for every reader.
  async function projectNativeRunActivity(
    companyId: string,
    actions: IssueRecoveryAction[],
    dbOrTx: DbOrTransaction,
  ) {
    const nativeActions = actions.filter((action) => action.wakePolicy?.kind === "resume_native_run");
    for (const action of nativeActions) action.nativeRunActivity = null;
    const runIds = [...new Set(nativeActions.flatMap((action) => {
      const runId = action.wakePolicy?.runId;
      return typeof runId === "string" && isUuidLike(runId) ? [runId] : [];
    }))];
    if (runIds.length === 0) return;
    const activity = await dbOrTx.select({
      runId: heartbeatRuns.id,
      issueId: heartbeatRuns.nativeIssueId,
      status: heartbeatRuns.status,
      finishedAt: heartbeatRuns.finishedAt,
      workspaceOperationId: workspaceOperations.id,
    }).from(heartbeatRuns).leftJoin(workspaceOperations, and(
      eq(workspaceOperations.companyId, heartbeatRuns.companyId),
      eq(workspaceOperations.heartbeatRunId, heartbeatRuns.id),
      eq(workspaceOperations.issueId, heartbeatRuns.nativeIssueId),
      eq(workspaceOperations.phase, "workspace_finalize"),
      eq(workspaceOperations.status, "running"),
      isNull(workspaceOperations.finishedAt),
      sql`${workspaceOperations.metadata}->>'owningService' = 'native_workspace_finalizer'`,
    )).where(and(
      eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.runtimeMode, "native"),
      inArray(heartbeatRuns.id, runIds),
      or(
        and(inArray(heartbeatRuns.status, ["queued", "running"]), isNull(heartbeatRuns.finishedAt)),
        isNotNull(workspaceOperations.id),
      ),
    )).orderBy(desc(workspaceOperations.startedAt));
    const activityByRun = new Map<string, (typeof activity)[number]>();
    for (const row of activity) {
      const liveOperation = row.workspaceOperationId && row.issueId
        && isNativeWorkspaceFinalizationOperationActive({
          operationId: row.workspaceOperationId, companyId, runId: row.runId, issueId: row.issueId,
        });
      const liveHeartbeat = ["queued", "running"].includes(row.status) && row.finishedAt === null;
      if (!liveHeartbeat && !liveOperation) continue;
      const projected = { ...row, workspaceOperationId: liveOperation ? row.workspaceOperationId : null };
      if (!activityByRun.has(row.runId) || (!activityByRun.get(row.runId)?.workspaceOperationId && liveOperation)) {
        activityByRun.set(row.runId, projected);
      }
    }
    for (const action of nativeActions) {
      const row = activityByRun.get(String(action.wakePolicy?.runId).toLowerCase());
      if (!row || row.issueId !== action.sourceIssueId) continue;
      action.nativeRunActivity = {
        runId: row.runId,
        status: row.workspaceOperationId || row.status === "running" ? "running" : "queued",
        workspaceOperationId: row.workspaceOperationId,
      };
    }
  }

  async function getActiveForIssue(
    companyId: string,
    sourceIssueId: string,
    dbOrTx: DbOrTransaction = db,
  ): Promise<IssueRecoveryAction | null> {
    const row = await dbOrTx
      .select()
      .from(issueRecoveryActions)
      .where(
        and(
          eq(issueRecoveryActions.companyId, companyId),
          eq(issueRecoveryActions.sourceIssueId, sourceIssueId),
          sql`${issueRecoveryActions.status} in ('active', 'escalated')`,
        ),
      )
      .orderBy(desc(issueRecoveryActions.updatedAt))
      .limit(1)
      .then((rows) => rows[0] ?? null);
    if (!row) return null;
    const action = toReadModel(row);
    await projectNativeRunActivity(companyId, [action], dbOrTx);
    return action;
  }

  async function listActiveForIssues(companyId: string, sourceIssueIds: string[]) {
    if (sourceIssueIds.length === 0) return new Map<string, IssueRecoveryAction>();
    const rows = await db
      .select()
      .from(issueRecoveryActions)
      .where(
        and(
          eq(issueRecoveryActions.companyId, companyId),
          inArray(issueRecoveryActions.sourceIssueId, [...new Set(sourceIssueIds)]),
          sql`${issueRecoveryActions.status} in ('active', 'escalated')`,
        ),
      )
      .orderBy(desc(issueRecoveryActions.updatedAt));
    const result = new Map<string, IssueRecoveryAction>();
    for (const row of rows) {
      if (!result.has(row.sourceIssueId)) result.set(row.sourceIssueId, toReadModel(row));
    }
    await projectNativeRunActivity(companyId, [...result.values()], db);
    return result;
  }

  async function retryUpsertSourceScoped(
    input: UpsertIssueRecoveryActionInput,
    retryCount: number,
    error?: unknown,
  ): Promise<IssueRecoveryAction> {
    if (retryCount >= MAX_UPSERT_RETRIES) {
      if (error) throw error;
      throw new Error(
        `Failed to upsert active recovery action for issue ${input.sourceIssueId} after ${MAX_UPSERT_RETRIES} retries`,
      );
    }
    return upsertSourceScopedUnlocked(input, retryCount + 1);
  }

  function buildInsertValues(
    input: UpsertIssueRecoveryActionInput,
    ownerType: IssueRecoveryActionOwnerType,
    ownerUserId: string | null,
    now: Date,
  ) {
    return {
      companyId: input.companyId,
      sourceIssueId: input.sourceIssueId,
      recoveryIssueId: input.recoveryIssueId ?? null,
      kind: input.kind,
      status: "active" as const,
      ownerType,
      ownerAgentId: input.ownerAgentId ?? null,
      ownerUserId,
      previousOwnerAgentId: input.previousOwnerAgentId ?? null,
      returnOwnerAgentId: input.returnOwnerAgentId ?? null,
      cause: input.cause,
      fingerprint: input.fingerprint,
      evidence: {
        ...(input.evidence ?? {}),
        ...(input.evidenceOnCreate ?? {}),
      },
      nextAction: input.nextAction,
      wakePolicy: input.wakePolicy ?? null,
      monitorPolicy: input.monitorPolicy ?? null,
      attemptCount: input.attemptCount ?? 1,
      maxAttempts: input.maxAttempts ?? null,
      timeoutAt: input.timeoutAt ?? null,
      lastAttemptAt: input.lastAttemptAt ?? now,
    };
  }

  // Resolve the prior active action, then insert a new one in one transaction.
  // The prior identity stays as a cancelled record and the new failure gets a
  // fresh action row with its own id. The partial unique index on the active
  // status stays satisfied because only the new row is active at commit.
  async function supersedePriorAndInsert(
    input: UpsertIssueRecoveryActionInput,
    priorActionId: string,
    ownerType: IssueRecoveryActionOwnerType,
    ownerUserId: string | null,
    now: Date,
    retryCount: number,
    seen?: SeenCard,
  ): Promise<IssueRecoveryAction> {
    try {
      const created = await db.transaction(async (tx) => {
        await notifyAttentionRetentionWork(tx, { companyId: input.companyId });
        await notifyIssueGraphRecovery(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
        await notifyNativeRecoveryNotices(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionDisposition);
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionContinuation);
        await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
        const [superseded] = await tx
          .update(issueRecoveryActions)
          .set({
            status: "cancelled",
            outcome: "cancelled",
            resolutionNote: "A new failure with a different identity superseded this recovery action.",
            resolvedAt: now,
            updatedAt: now,
          })
          .where(
            and(
              eq(issueRecoveryActions.id, priorActionId),
              inArray(issueRecoveryActions.status, [...ACTIVE_RECOVERY_ACTION_STATUSES]),
              seen && cardUnchanged(seen),
            ),
          )
          .returning();
        // Another writer resolved the prior action first. Abort and retry the
        // whole upsert so the retry reads the current active state.
        if (!superseded) return null;
        const [row] = await tx
          .insert(issueRecoveryActions)
          .values({ ...buildInsertValues(input, ownerType, ownerUserId, now), ...(seen ? takenOver(superseded, input, now) : {}) })
          .returning();
        if (row) await logRecoveryAssignment(tx, row);
        return row ?? null;
      });
      if (!created) return retryUpsertSourceScoped(input, retryCount);
      return toReadModel(created);
    } catch (error) {
      if (!isUniqueRecoveryActionConflict(error)) throw error;
      return retryUpsertSourceScoped(input, retryCount, error);
    }
  }

  async function upsertSourceScopedUnlocked(
    input: UpsertIssueRecoveryActionInput,
    retryCount = 0,
  ): Promise<IssueRecoveryAction> {
    const existing = await getActiveForIssue(input.companyId, input.sourceIssueId);
    const now = new Date();
    if (existing && input.createOnly) return existing;
    const [source] = await db.select({
      status: issues.status,
      conversationAgentId: issues.conversationAgentId,
      conversationUserId: issues.conversationUserId,
    }).from(issues)
      .where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.sourceIssueId))).limit(1);
    if (!existing) {
      if (source && (source.status === "done" || source.status === "cancelled")) {
        const [settled] = await db.select().from(issueRecoveryActions).where(and(
          eq(issueRecoveryActions.companyId, input.companyId),
          eq(issueRecoveryActions.sourceIssueId, input.sourceIssueId),
          eq(issueRecoveryActions.status, "resolved"),
          eq(issueRecoveryActions.cause, input.cause),
          eq(issueRecoveryActions.fingerprint, input.fingerprint),
          eq(issueRecoveryActions.resolutionNote, SOURCE_TERMINAL_RESOLUTION),
        )).limit(1);
        if (settled) return toReadModel(settled);
      }
    }
    // On a chat task, a person-owned hold must name an active member. An
    // archived member's explicit hold falls back to the board instead of
    // creating a card in a dead inbox. Board holds always stay board-owned.
    const resolveWriteOwner = async (
      requestedType: IssueRecoveryActionOwnerType,
      requestedUserId: string | null,
    ): Promise<{ ownerType: IssueRecoveryActionOwnerType; ownerUserId: string | null }> => {
      if (requestedType !== "user" || source?.conversationAgentId == null || !requestedUserId) {
        return { ownerType: requestedType, ownerUserId: requestedType === "user" ? requestedUserId : null };
      }
      const [membership] = await db.select({ status: companyMemberships.status }).from(companyMemberships)
        .where(and(
          eq(companyMemberships.companyId, input.companyId),
          eq(companyMemberships.principalType, "user"),
          eq(companyMemberships.principalId, requestedUserId),
        )).limit(1);
      if (membership && membership.status !== "active") {
        return { ownerType: "board", ownerUserId: null };
      }
      return { ownerType: "user", ownerUserId: requestedUserId };
    };
    const writeOwner = await resolveWriteOwner(
      input.ownerType ?? (input.ownerAgentId ? "agent" : "board"),
      input.ownerUserId ?? null,
    );
    const ownerType = writeOwner.ownerType;
    const ownerUserId = writeOwner.ownerUserId;
    if (existing) {
      // A distinct failure identity must not overwrite the active action of a
      // prior identity. Resolve the prior action and insert a new one, so the
      // operator gets a new notice for the new failure.
      const otherFailure = existing.cause !== input.cause || existing.fingerprint !== input.fingerprint;
      const seen = input.makesRoom && sameCard(existing, input.makesRoom) ? input.makesRoom : undefined; // Fork
      if ((seen || input.supersedeOnIdentityChange) && otherFailure) {
        return supersedePriorAndInsert(input, existing.id, ownerType, ownerUserId, now, retryCount, seen);
      }
      // `maxAttempts` is an execution budget, not display metadata. Once the
      // same recovery identity consumes it, retain one inspectable board-owned
      // action but remove every automatic wake/monitor path. Repeated sweep or
      // finalizer writes then become idempotent instead of silently advancing
      // beyond the advertised cap. A distinct identity can still supersede the
      // exhausted action through the branch above.
      if (isRecoveryBudgetExhausted(existing.evidence ?? {})) {
        // Fork: new words change nothing else. The action stays exhausted, with its count, its limit and its owner.
        if (seen) {
          const [advised] = await writeExecutionControl(db, [DELIVERY_QUEUES.executionDisposition, DELIVERY_QUEUES.executionContinuation], tx =>
            tx.update(issueRecoveryActions).set({ nextAction: input.nextAction, updatedAt: now,
              evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify(input.evidence ?? {})}::jsonb` }).where(and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, existing.id),
              inArray(issueRecoveryActions.status, [...ACTIVE_RECOVERY_ACTION_STATUSES]), cardUnchanged(seen))).returning(),
          { companyId: input.companyId, issueId: input.sourceIssueId });
          return advised ? toReadModel(advised) : retryUpsertSourceScoped(input, retryCount);
        }
        // Older sweeps replaced this operator-only hold with instructions to
        // start another run. Restore the exact copyback recovery instructions
        // without reopening its budget or erasing a recorded stop confirmation.
        if (existing.cause === "native_workspace_finalization_owner_unverified"
          && input.cause === existing.cause && input.fingerprint === existing.fingerprint
          && !existing.evidence?.workspaceOwnerStop && existing.nextAction !== input.nextAction) {
          const [updated] = await writeExecutionControl(db, [DELIVERY_QUEUES.executionDisposition, DELIVERY_QUEUES.executionContinuation], async tx => {
            const [monitored] = await tx.select({ id: issues.id }).from(issues).where(and(
              eq(issues.companyId, input.companyId),
              eq(issues.id, input.sourceIssueId),
              isNotNull(issues.monitorNextCheckAt),
            )).limit(1);
            if (monitored) await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
            return tx.update(issueRecoveryActions).set({ nextAction: input.nextAction, updatedAt: now })
              .where(and(eq(issueRecoveryActions.id, existing.id),
                inArray(issueRecoveryActions.status, [...ACTIVE_RECOVERY_ACTION_STATUSES]),
                sql`${issueRecoveryActions.evidence}->'workspaceOwnerStop' is null`)).returning();
          }, { companyId: input.companyId, issueId: input.sourceIssueId });
          if (updated) return toReadModel(updated);
        }
        return existing;
      }
      const nextAttemptCount =
        input.attemptCount ?? existing.attemptCount + 1;
      const effectiveMaxAttempts = input.preserveExistingOwner
        ? existing.maxAttempts
        : input.maxAttempts === undefined
          ? existing.maxAttempts
          : input.maxAttempts;
      if (
        effectiveMaxAttempts !== null &&
        nextAttemptCount >= effectiveMaxAttempts
      ) {
        const attemptsUsed = Math.max(
          existing.attemptCount,
          Math.min(nextAttemptCount, effectiveMaxAttempts),
        );
        const [exhausted] = await writeExecutionControl(db, [DELIVERY_QUEUES.executionDisposition, DELIVERY_QUEUES.executionContinuation], async tx => {
          await notifyIssueGraphRecovery(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
          await notifyNativeRecoveryNotices(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
          if ((!input.preserveExistingOwner && existing.cause !== input.cause)
            || (input.evidence?.runId !== undefined && input.evidence.runId !== existing.evidence?.runId)) {
            await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
          }
          const rows = await tx
            .update(issueRecoveryActions)
            .set({
              status: "escalated",
              ownerType: existing.ownerType === "system" || input.ownerType === "system" ? "system" : "board",
              ownerAgentId: null,
              ownerUserId: null,
              previousOwnerAgentId:
                existing.ownerAgentId ?? existing.previousOwnerAgentId,
              returnOwnerAgentId:
                input.returnOwnerAgentId ??
                existing.returnOwnerAgentId ??
                existing.ownerAgentId,
              evidence: {
                ...(existing.evidence ?? {}),
                ...(input.evidence ?? {}),
                recoveryBudget: {
                  state: "exhausted",
                  attemptsUsed,
                  maxAttempts: effectiveMaxAttempts,
                  exhaustedAt: now.toISOString(),
                  cause: existing.cause,
                  fingerprint: existing.fingerprint,
                },
              },
              nextAction: seen || existing.cause === "native_workspace_finalization_owner_unverified"
                ? input.nextAction
                : `Automatic recovery exhausted after ${attemptsUsed}/${effectiveMaxAttempts} attempts. ` +
                "Review the infrastructure failure and explicitly choose a replacement run or provider configuration.",
              wakePolicy: null,
              monitorPolicy: null,
              attemptCount: attemptsUsed,
              maxAttempts: effectiveMaxAttempts,
              timeoutAt: null,
              lastAttemptAt: input.lastAttemptAt ?? now,
              outcome: "escalated",
              resolutionNote: null,
              resolvedAt: null,
              updatedAt: now,
            })
            .where(
              and(
                eq(issueRecoveryActions.id, existing.id),
                seen ? cardUnchanged(seen) : ownerUnchanged(existing),
                inArray(issueRecoveryActions.status, [
                  ...ACTIVE_RECOVERY_ACTION_STATUSES,
                ]),
              ),
            )
            .returning();
          if (rows[0]) await logRecoveryAssignment(tx, rows[0], existing);
          return rows;
        }, { companyId: input.companyId, issueId: input.sourceIssueId });
        if (!exhausted) {
          return retryUpsertSourceScoped(input, retryCount);
        }
        return toReadModel(exhausted);
      }
      const [updated] = await writeExecutionControl(db, [DELIVERY_QUEUES.executionDisposition, DELIVERY_QUEUES.executionContinuation], async tx => {
        await notifyIssueGraphRecovery(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
        await notifyNativeRecoveryNotices(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
        if ((!input.preserveExistingOwner && existing.cause !== input.cause)
          || (input.evidence?.runId !== undefined && input.evidence.runId !== existing.evidence?.runId)) {
          await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
        }
        const rows = await tx
          .update(issueRecoveryActions)
          .set({
            recoveryIssueId: input.preserveExistingOwner
              ? existing.recoveryIssueId
              : input.recoveryIssueId ?? null,
            kind: input.preserveExistingOwner ? existing.kind : input.kind,
            status: input.preserveExistingOwner ? existing.status : "active",
            ownerType: input.preserveExistingOwner ? existing.ownerType : ownerType,
            ownerAgentId: input.preserveExistingOwner
              ? existing.ownerAgentId
              : input.ownerAgentId ?? null,
            ownerUserId: input.preserveExistingOwner
              ? existing.ownerUserId
              : ownerUserId,
            previousOwnerAgentId: input.preserveExistingOwner
              ? existing.previousOwnerAgentId
              : input.previousOwnerAgentId ?? existing.previousOwnerAgentId,
            returnOwnerAgentId: input.preserveExistingOwner
              ? existing.returnOwnerAgentId
              : input.returnOwnerAgentId ?? existing.returnOwnerAgentId,
            cause: input.preserveExistingOwner ? existing.cause : input.cause,
            fingerprint: input.preserveExistingOwner ? existing.fingerprint : input.fingerprint,
            evidence: input.preserveExistingOwner
              ? {
                ...(existing.evidence ?? {}),
                ...(input.evidence ?? {}),
              }
              : input.evidence ?? existing.evidence,
            nextAction: input.preserveExistingOwner && !seen ? existing.nextAction : input.nextAction,
            wakePolicy: input.preserveExistingOwner
              ? existing.wakePolicy
              : input.wakePolicy ?? null,
            monitorPolicy: input.preserveExistingOwner
              ? existing.monitorPolicy
              : input.monitorPolicy ?? null,
            attemptCount: nextAttemptCount,
            maxAttempts: input.preserveExistingOwner
              ? existing.maxAttempts
              : input.maxAttempts === undefined
                ? existing.maxAttempts
                : input.maxAttempts,
            timeoutAt: input.preserveExistingOwner
              ? asDatabaseDate(existing.timeoutAt)
              : input.timeoutAt ?? null,
            lastAttemptAt: input.preserveExistingOwner
              ? asDatabaseDate(existing.lastAttemptAt)
              : input.lastAttemptAt ?? now,
            outcome: input.preserveExistingOwner ? existing.outcome : null,
            resolutionNote: input.preserveExistingOwner ? existing.resolutionNote : null,
            resolvedAt: null,
            updatedAt: now,
          })
          .where(
            and(
              eq(issueRecoveryActions.id, existing.id),
              seen ? cardUnchanged(seen) : ownerUnchanged(existing),
              inArray(issueRecoveryActions.status, [...ACTIVE_RECOVERY_ACTION_STATUSES]),
            ),
          )
          .returning();
        if (rows[0]) await logRecoveryAssignment(tx, rows[0], existing);
        return rows;
      }, { companyId: input.companyId, issueId: input.sourceIssueId });
      if (!updated) {
        return retryUpsertSourceScoped(input, retryCount);
      }
      return toReadModel(updated!);
    }

    try {
      const [created] = await writeExecutionControl(db, [DELIVERY_QUEUES.executionDisposition, DELIVERY_QUEUES.executionContinuation], async tx => {
        await notifyIssueGraphRecovery(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
        await notifyNativeRecoveryNotices(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
        await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
        const values = buildInsertValues(input, ownerType, ownerUserId, now);
        // Match the continuation's lock order (task before action). A writer that
        // saw no active watchdog may have been waiting for its twin to settle.
        const runId = values.evidence.runId;
        const [issue] = ownerType === "system" && input.kind === "active_run_watchdog"
          && input.cause === "native_continuation_requires_reconciliation" && typeof runId === "string"
          && isUuidLike(runId) && input.fingerprint === `native-continuation:${runId}`
          ? await tx.select().from(issues).where(and(eq(issues.companyId, input.companyId),
            eq(issues.id, input.sourceIssueId))).for("update") : [];
        const rows = await tx.insert(issueRecoveryActions).values(values).returning();
        const [row] = rows;
        if (issue && row) {
          const { settleLateWatchdogTwin } = await import("./fresh-continuation-fallback.js");
          const settled = await settleLateWatchdogTwin(tx, issue, row);
          if (settled) return [settled];
        }
        if (row) await logRecoveryAssignment(tx, row);
        return rows;
      }, { companyId: input.companyId, issueId: input.sourceIssueId });
      return toReadModel(created!);
    } catch (error) {
      if (!isUniqueRecoveryActionConflict(error)) throw error;
      return retryUpsertSourceScoped(input, retryCount, error);
    }
  }

  async function upsertSourceScoped(
    input: UpsertIssueRecoveryActionInput,
  ): Promise<IssueRecoveryAction> {
    return runExclusiveUpsert(input, () => upsertSourceScopedUnlocked(input));
  }

  async function resolveActiveForIssue(
    input: ResolveIssueRecoveryActionInput,
    dbOrTx: DbOrTransaction = db,
  ): Promise<IssueRecoveryAction | null> {
    const now = new Date();
    const predicates = [
      eq(issueRecoveryActions.companyId, input.companyId),
      eq(issueRecoveryActions.sourceIssueId, input.sourceIssueId),
      inArray(issueRecoveryActions.status, [...ACTIVE_RECOVERY_ACTION_STATUSES]),
    ];
    if (input.actionId) {
      predicates.push(eq(issueRecoveryActions.id, input.actionId));
    }
    if (input.kind) {
      predicates.push(eq(issueRecoveryActions.kind, input.kind));
    }
    if (input.cause) {
      predicates.push(eq(issueRecoveryActions.cause, input.cause));
    }
    if (input.fingerprint) {
      predicates.push(eq(issueRecoveryActions.fingerprint, input.fingerprint));
    }

    const [candidate] = await dbOrTx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
      .where(and(...predicates)).limit(1);
    if (!candidate) return null;

    const releaseWaiter = async (tx: DbOrTransaction) => {
      const [waiter] = await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
        .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, nativeRunFinalizations.runId)).where(and(
          eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.issueId, input.sourceIssueId),
          eq(nativeRunFinalizations.phase, "observed"), isNull(nativeRunFinalizations.resultId),
          isNotNull(nativeRunFinalizations.leaseOwner), inArray(heartbeatRuns.status, ["failed", "timed_out", "interrupted"]),
        )).limit(1);
      if (waiter) await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionFinalization);
    };

    const releaseParkedMonitor = async (tx: DbOrTransaction) => {
      const [monitored] = await tx.select({ id: issues.id }).from(issues).where(and(
        eq(issues.companyId, input.companyId),
        eq(issues.id, input.sourceIssueId),
        isNotNull(issues.monitorNextCheckAt),
      )).limit(1);
      if (monitored) await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
    };

    if (input.sourceTerminal) {
      const [settled] = await dbOrTx.transaction(async tx => {
        await releaseWaiter(tx as unknown as DbOrTransaction);
        await notifyNativeRecoveryNotices(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
        await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
        return tx.update(issueRecoveryActions)
          .set({ status: input.status, outcome: input.outcome, resolutionNote: input.resolutionNote ?? null, resolvedAt: now, updatedAt: now })
          .where(and(...predicates, sql`exists (select 1 from ${issues} where ${issues.id} = ${issueRecoveryActions.sourceIssueId}
            and ${issues.companyId} = ${issueRecoveryActions.companyId} and ${issues.status} in ('done', 'cancelled'))`))
          .returning();
      });
      return settled ? toReadModel(settled) : null;
    }

    const [updated] = await writeExecutionControl(dbOrTx, [DELIVERY_QUEUES.executionDisposition, DELIVERY_QUEUES.executionContinuation], async tx => {
      const pending = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
        .where(and(...predicates)).limit(1);
      if (!pending.length) return [];
      // Resolving another attention releases this issue's preserved Native
      // waiter to one normal inspection. No recurring monitor or new turn.
      await releaseWaiter(tx as unknown as DbOrTransaction);
      await releaseParkedMonitor(tx as unknown as DbOrTransaction);
      await notifyIssueGraphRecovery(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
      await notifyNativeRecoveryNotices(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
      await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: input.companyId, issueId: input.sourceIssueId });
      return tx
        .update(issueRecoveryActions)
        .set({
          status: input.status,
          outcome: input.outcome,
          resolutionNote: input.resolutionNote ?? null,
          resolvedAt: now,
          updatedAt: now,
        })
        .where(and(...predicates))
        .returning();
    }, { companyId: input.companyId, issueId: input.sourceIssueId });

    return updated ? toReadModel(updated) : null;
  }

  return {
    getActiveForIssue,
    listActiveForIssues,
    resolveActiveForIssue,
    upsertSourceScoped,
  };
}

export { toReadModel as issueRecoveryActionReadModel };
