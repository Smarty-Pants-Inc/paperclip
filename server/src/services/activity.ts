import { ISSUE_RUN_PREVIEW_LIMIT, queryWorkPreviewsForRuns, type WorkMark } from "./heartbeat/run-work-preview.js";
import { dashboardActivityCondition, dashboardAuditConversationCondition, isDashboardActivity } from "./responsibility-privacy.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { isReadableEventHint } from "./public-mcp/event-hints.js";
import { skillAccessService } from "./skill-access.js";
import { executionProjectionsForRuns, type ExecutionProjectionRunInput } from "./execution-projection.js";
import {
  activityRunProjectionRestColumns,
  buildPreloadedExecutionRunFromProjected,
  type ProjectedActivityRunRow,
} from "./activity-run-projection.js";
import {
  buildMatchedRunsForIssuesSubquery,
  buildRankedActivityForIssuesSubquery,
  queryActivityEnvironmentLeasesForRuns,
  queryActivityInputFactsForIssues,
  queryActivityLivenessEventStatsForRuns,
  queryActivityRetryExhaustionForRuns,
} from "./activity-issue-queries.js";
import { queryIssuesForRun, type KnownRunForIssues } from "./activity-run-issues.js";
import { and, asc, desc, eq, inArray, isNull, sql, type SQL } from "drizzle-orm";
import { unionAll } from "drizzle-orm/pg-core";
import type { Db } from "@paperclipai/db";
import {
  activityLog,
  agentWakeupRequests,
  agents,
  authUsers,
  documentRevisions,
  documents,
  environmentLeases,
  environments,
  heartbeatRuns,
  issueComments,
  issueDocuments,
  issues,
  issueWorkProducts,
  workspaceOperations,
} from "@paperclipai/db";
import { hasWorkspaceRestoreFailure, safeWorkspaceRestorePath, ISSUE_CONTINUATION_SUMMARY_DOCUMENT_KEY, normalizeRunFailureCause } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { readTaskRetryPresser, type TaskRetryPresser } from "./task-retry-presser.js";
import { declinedTaskRetry } from "./task-interruption-presentation.js";
import { inUuidArray, sqlPositiveIntLiteral, textAsUuid } from "../database-id-filter.js";
import { retryIdempotentDatabaseOperation } from "../database-retry.js";
import { visibleIssueCondition } from "./issue-visibility.js";
import { scheduledActivityVisibility } from "./scheduled-activity-visibility.js";
import { classifyRunLiveness } from "./run-liveness.js";
import { missingRunLivenessCandidatesQuery } from "./run-liveness-backfill-query.js";
import { decodeNativeAnswerCompletions } from "./heartbeat/run-answer-completions.js";

export interface ActivityFilters {
  companyId: string;
  agentId?: string;
  entityType?: string;
  entityId?: string;
  limit?: number;
  readCondition?: SQL<boolean>;
  skillCondition?: SQL;
  dashboardUserId?: string | null;
}

const DEFAULT_ACTIVITY_LIMIT = 100;
const MAX_ACTIVITY_LIMIT = 500;

export function normalizeActivityLimit(limit: number | undefined) {
  if (!Number.isFinite(limit)) return DEFAULT_ACTIVITY_LIMIT;
  return Math.max(1, Math.min(MAX_ACTIVITY_LIMIT, Math.floor(limit ?? DEFAULT_ACTIVITY_LIMIT)));
}

const RUN_LIVENESS_BACKFILL_BATCH = 20;
// Runs finalize with a liveness classification. The backfill only repairs rows
// that missed it (older rows or a failed finalization), so a delay is safe.
const RUN_LIVENESS_CLEAN_TTL_MS = 10 * 60_000;
const RUN_LIVENESS_CLEAN_MAX_ENTRIES = 10_000;

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const normalizeAgentActorUuid = (actorId: string) => (UUID_PATTERN.test(actorId) ? actorId.toLowerCase() : null);

function resolveActivityActorName(
  row: { actorType: string; actorId: string },
  agentName: string | null | undefined,
  userName: string | null | undefined,
): string {
  if (row.actorType === "agent") return agentName ?? activityActorFallbackName(row.actorType, row.actorId);
  if (row.actorType === "user" && row.actorId !== "local-board" && userName?.trim()) return userName.trim();
  return activityActorFallbackName(row.actorType, row.actorId);
}

/** A person-facing name for an activity actor, so readers never see a raw id such as local-board. */
export function activityActorFallbackName(actorType: string, actorId: string) {
  if (actorType === "user") return actorId === "local-board" ? "Board" : "A board member";
  if (actorType === "agent") return "An agent";
  if (actorType === "plugin") return "A plugin";
  return "Paperclip";
}

/** Wake reasons recorded when a person presses Retry on a failed run or task. */
const PERSON_RETRY_WAKE_REASONS = new Set(["retry_failed_run", "task_retry"]);

export type RunRetriedBy =
  | { kind: "person"; personName: string; summary: string }
  | { kind: "agent"; agentName: string; personName: string; summary: string }
  | { kind: "unknown"; personName: string; summary: string }
  | { kind: "earlier_in_chain"; summary: string }
  | { kind: "automatic"; summary: string };

/** The Retry receipt a run's own dispatch wake names, with who pressed it. */
export type RunRetryReceipt = {
  presser: TaskRetryPresser | null; automatic: boolean; requestedByActorId: string | null; consistent: boolean;
};

/**
 * Who started a retry run, in plain words. A run's own invocation fields do
 * not say this: a person's Retry is an on-demand run whose responsible user
 * may also own automatic retries. Only the run's own initiating wake says it:
 * a Task Retry's run starts from its dispatch wake (`task-retry-dispatch:<receipt
 * id>`), or from a connected chat's own wake that names the receipt, and that
 * receipt records who pressed it (a person, or an agent for a person). A receipt from before the presser was recorded says only for whom
 * Retry was pressed. A run that a Retry did not start itself, though its
 * context names an earlier Retry, is not that Retry's run. Automatic recovery
 * creates an automation run. Returns null for a run that is not a retry or
 * whose starter is not recorded, rather than guessing.
 */
export function describeRunRetry(
  run: { retryOfRunId: string | null; taskRetryRequestId?: string | null; invocationSource: string | null },
  wake: { reason: string | null; requestedByActorType: string | null; idempotencyKey?: string | null; boundToRun?: boolean;
    /** A connected chat's own wake that names a Retry receipt in its payload. */ chatRetry?: boolean } | null,
  personName: string | null,
  retry?: { receipt: RunRetryReceipt | null; agentName: string | null },
): RunRetriedBy | null {
  if (!run.retryOfRunId && !run.taskRetryRequestId) return null;
  // The run's own start decides first: automatic recovery after a person's
  // Task Retry inherits that Retry's request, but the person did not start it.
  if (run.invocationSource === "automation") {
    return { kind: "automatic", summary: "Paperclip retried the failed run automatically; no person pressed Retry." };
  }
  const name = personName?.trim() || "A board member";
  const dispatch = Boolean((wake?.idempotencyKey?.startsWith("task-retry-dispatch:") || wake?.chatRetry) && wake.boundToRun !== false);
  if (retry !== undefined && run.taskRetryRequestId && !dispatch && wake?.reason !== "retry_failed_run") {
    return { kind: "earlier_in_chain", summary: "A Retry pressed earlier in this chain led to this run; this run was not started by a Retry press." };
  }
  if (dispatch && retry !== undefined) {
    const receipt = retry.receipt;
    if (receipt?.automatic) {
      return { kind: "automatic", summary: "Paperclip retried the failed run automatically; no person pressed Retry." };
    }
    const presser = receipt?.consistent ? receipt.presser : null;
    if (presser?.kind === "agent") {
      const agentName = retry.agentName?.trim() || "An agent";
      return { kind: "agent", agentName, personName: name,
        summary: `${agentName} pressed Retry on the failed run, for ${name}. Paperclip did not retry it automatically.` };
    }
    if (presser?.kind !== "person") {
      return { kind: "unknown", personName: name,
        summary: `Retry was pressed for ${name}. The record does not show who pressed it.` };
    }
    // A connected chat's wake carries the author of the message, a guest too: the receipt says who pressed.
    return { kind: "person", personName: name, summary: `${name} pressed Retry on the failed run. Paperclip did not retry it automatically.` };
  }
  if (wake?.requestedByActorType === "user" && wake.reason && PERSON_RETRY_WAKE_REASONS.has(wake.reason)) {
    return { kind: "person", personName: name, summary: `${name} pressed Retry on the failed run. Paperclip did not retry it automatically.` };
  }
  return null;
}

/** A Retry pressed on this run that has started no run: it is accepted and waits, or it was declined and starts nothing any more. */
export type RunPendingRetry = { kind: "accepted_not_started" | "declined"; summary: string };

export function describePendingRetry(presser: TaskRetryPresser | null, names: { personName: string | null; agentName: string | null },
  consistent: boolean, declined: { message: string } | null = null): RunPendingRetry {
  const person = names.personName?.trim() || "a board member";
  const who = !consistent || !presser ? `Retry was pressed for ${person} (the record does not show who pressed it)`
    : presser.kind === "agent" ? `${names.agentName?.trim() || "An agent"} pressed Retry for ${person}`
      : `${person} pressed Retry`;
  return declined ? { kind: "declined", summary: `${who}. It was declined and started nothing. ${declined.message}` }
    : { kind: "accepted_not_started", summary: `${who}. It is accepted, not started yet.` };
}

export function activityService(db: Db) {
  const scheduledLivenessBackfills = new Set<string>();
  // Issues whose last backfill pass left no missing liveness, keyed like
  // `scheduledLivenessBackfills`. Values are the time the skip window ends.
  // The map keeps insertion order, so the first entry is the oldest.
  const livenessCleanUntil = new Map<string, number>();
  function rememberLivenessClean(key: string) {
    livenessCleanUntil.delete(key);
    livenessCleanUntil.set(key, Date.now() + RUN_LIVENESS_CLEAN_TTL_MS);
    while (livenessCleanUntil.size > RUN_LIVENESS_CLEAN_MAX_ENTRIES) {
      const oldest = livenessCleanUntil.keys().next().value;
      if (oldest === undefined) break;
      livenessCleanUntil.delete(oldest);
    }
  }
  const issueEntityUuid = sql<string | null>`case when ${activityLog.entityType} = 'issue' then ${textAsUuid(activityLog.entityId)} else null end`;

  function countValue(value: unknown) {
    const parsed = Number(value ?? 0);
    return Number.isFinite(parsed) ? Math.max(0, Math.floor(parsed)) : 0;
  }

  function dateValue(value: unknown) {
    if (value instanceof Date) return Number.isNaN(value.getTime()) ? null : value;
    if (typeof value === "string" || typeof value === "number") {
      const parsed = new Date(value);
      return Number.isNaN(parsed.getTime()) ? null : parsed;
    }
    return null;
  }

  function latestDate(...values: unknown[]) {
    let latest: Date | null = null;
    for (const value of values) {
      const parsed = dateValue(value);
      if (!parsed) continue;
      if (!latest || parsed.getTime() > latest.getTime()) latest = parsed;
    }
    return latest;
  }

  function asRecord(value: unknown): Record<string, unknown> | null {
    if (!value || typeof value !== "object" || Array.isArray(value)) return null;
    return value as Record<string, unknown>;
  }

  function readNumber(value: unknown) {
    return typeof value === "number" && Number.isFinite(value) ? value : null;
  }

  async function backfillMissingRunLivenessForIssue(companyId: string, issueId: string) {
    const runs = await missingRunLivenessCandidatesQuery(db, companyId, issueId, RUN_LIVENESS_BACKFILL_BATCH);

    if (runs.length === 0) return 0;

    const issue = await db
      .select({
        status: issues.status,
        title: issues.title,
        description: issues.description,
        workMode: issues.workMode,
      })
      .from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)))
      .then((rows) => rows[0] ?? null);

    const eventStatsByRunId = await queryActivityLivenessEventStatsForRuns(
      db,
      companyId,
      runs.map((run) => run.id),
    );

    for (const run of runs) {
      const context = asRecord(run.contextSnapshot);
      const continuationAttempt =
        readNumber(context?.continuationAttempt) ??
        readNumber(context?.livenessContinuationAttempt) ??
        run.continuationAttempt ??
        0;

      const [commentStats] = await db
        .select({
          count: sql<number>`count(*)::int`,
          latestAt: sql<Date | null>`max(${issueComments.createdAt})`,
        })
        .from(issueComments)
        .where(
          and(
            eq(issueComments.companyId, companyId),
            eq(issueComments.issueId, issueId),
            eq(issueComments.createdByRunId, run.id),
          ),
        );

      const [documentStats] = await db
        .select({
          count: sql<number>`count(*)::int`,
          planCount: sql<number>`count(*) filter (where ${issueDocuments.key} = 'plan')::int`,
          latestAt: sql<Date | null>`max(${documentRevisions.createdAt})`,
        })
        .from(documentRevisions)
        .innerJoin(issueDocuments, eq(documentRevisions.documentId, issueDocuments.documentId))
        .where(
          and(
            eq(documentRevisions.companyId, companyId),
            eq(documentRevisions.createdByRunId, run.id),
            eq(issueDocuments.companyId, companyId),
            eq(issueDocuments.issueId, issueId),
            sql`${issueDocuments.key} != ${ISSUE_CONTINUATION_SUMMARY_DOCUMENT_KEY}`,
          ),
        );

      const [workProductStats] = await db
        .select({
          count: sql<number>`count(*)::int`,
          latestAt: sql<Date | null>`max(${issueWorkProducts.createdAt})`,
        })
        .from(issueWorkProducts)
        .where(
          and(
            eq(issueWorkProducts.companyId, companyId),
            eq(issueWorkProducts.issueId, issueId),
            eq(issueWorkProducts.createdByRunId, run.id),
          ),
        );

      const [workspaceOperationStats] = await db
        .select({
          count: sql<number>`count(*)::int`,
          latestAt: sql<Date | null>`max(${workspaceOperations.startedAt})`,
        })
        .from(workspaceOperations)
        .where(and(eq(workspaceOperations.companyId, companyId), eq(workspaceOperations.heartbeatRunId, run.id)));

      const [activityStats] = await db
        .select({
          count: sql<number>`count(*)::int`,
          latestAt: sql<Date | null>`max(${activityLog.createdAt})`,
        })
        .from(activityLog)
        .where(and(eq(activityLog.companyId, companyId), eq(activityLog.runId, run.id)));

      const eventStats = eventStatsByRunId.get(run.id);

      const classification = classifyRunLiveness({
        runStatus: run.status,
        issue,
        resultJson: asRecord(run.resultJson),
        stdoutExcerpt: run.stdoutExcerpt,
        stderrExcerpt: run.stderrExcerpt,
        error: run.error,
        errorCode: run.errorCode,
        continuationAttempt,
        evidence: {
          issueCommentsCreated: countValue(commentStats?.count),
          documentRevisionsCreated: countValue(documentStats?.count),
          planDocumentRevisionsCreated: countValue(documentStats?.planCount),
          workProductsCreated: countValue(workProductStats?.count),
          workspaceOperationsCreated: countValue(workspaceOperationStats?.count),
          activityEventsCreated: countValue(activityStats?.count),
          toolOrActionEventsCreated: countValue(eventStats?.count),
          latestEvidenceAt: latestDate(
            commentStats?.latestAt,
            documentStats?.latestAt,
            workProductStats?.latestAt,
            workspaceOperationStats?.latestAt,
            activityStats?.latestAt,
            eventStats?.latestAt,
          ),
        },
      });

      await db
        .update(heartbeatRuns)
        .set({
          livenessState: classification.livenessState,
          livenessReason: classification.livenessReason,
          continuationAttempt: classification.continuationAttempt,
          lastUsefulActionAt: classification.lastUsefulActionAt,
          nextAction: classification.nextAction,
          updatedAt: new Date(),
        })
        .where(and(
          eq(heartbeatRuns.id, run.id),
          eq(heartbeatRuns.companyId, companyId),
          isNull(heartbeatRuns.livenessState),
        ));
    }
    return runs.length;
  }

  function scheduleRunLivenessBackfill(companyId: string, issueId: string) {
    const key = `${companyId}:${issueId}`;
    if (scheduledLivenessBackfills.has(key)) return;
    const cleanUntil = livenessCleanUntil.get(key);
    if (cleanUntil !== undefined) {
      if (cleanUntil > Date.now()) return;
      livenessCleanUntil.delete(key);
    }
    scheduledLivenessBackfills.add(key);
    void backfillMissingRunLivenessForIssue(companyId, issueId)
      .then((found) => {
        // A partial batch means this pass classified every remaining candidate.
        // Skip this issue for a while, so page reads do not repeat the lookup.
        if (found < RUN_LIVENESS_BACKFILL_BATCH) rememberLivenessClean(key);
      })
      .catch((err: unknown) => {
        logger.warn({ err, companyId, issueId }, "run liveness backfill failed");
      })
      .finally(() => {
        scheduledLivenessBackfills.delete(key);
      });
  }

  type PrecomputedExecutionProjections = Promise<
    ReadonlyMap<string, Awaited<ReturnType<typeof executionProjectionsForRuns>> extends Map<string, infer V> ? V : never>
  >;

  const runProjectionRestColumns = activityRunProjectionRestColumns;
  type ProjectedRunRow = ProjectedActivityRunRow;

  function queryEnvironmentLeasesForRuns(companyId: string, runIds: string[]) {
    return queryActivityEnvironmentLeasesForRuns(db, companyId, runIds);
  }

  type PrecomputedLeaseRows = ReturnType<typeof queryEnvironmentLeasesForRuns>;

  async function enrichRunsForIssues(
    companyId: string,
    runsByIssue: ReadonlyMap<string, ProjectedRunRow[]>,
    precomputedExecutionProjections?: PrecomputedExecutionProjections,
    precomputedLeaseRows?: PrecomputedLeaseRows,
    precomputedExecutionProjectionsLiveOnly = false,
    recentPreviewsOnly = false,
  ) {
    const allRuns = [...runsByIssue.values()].flat();
    const runIds = [...new Set(allRuns.map((run) => run.runId))];
    if (runIds.length === 0) {
      return new Map([...runsByIssue.keys()].map((id) => [id, [] as Array<ReturnType<typeof formatRun>>]));
    }
    const preloadedByRunId = new Map<string, ExecutionProjectionRunInput>();
    for (const run of allRuns) {
      if (!preloadedByRunId.has(run.runId)) {
        preloadedByRunId.set(run.runId, buildPreloadedExecutionRunFromProjected(companyId, run));
      }
    }
    const exhaustionCandidateRunIds = [...new Set(
      allRuns
        .filter((run) =>
          run.status === "failed"
          || run.status === "timed_out"
          || run.status === "interrupted"
          || run.status === "cancelled",
        )
        .map((run) => run.runId),
    )];
    const exhaustionRowsQuery = exhaustionCandidateRunIds.length
      ? queryActivityRetryExhaustionForRuns(db, companyId, exhaustionCandidateRunIds)
      : Promise.resolve([]);

    const nativeRunIds = [...new Set(
      (recentPreviewsOnly ? allRuns.slice(0, ISSUE_RUN_PREVIEW_LIMIT) : allRuns)
        .filter((run) => run.runtimeMode === "native").map((run) => run.runId),
    )];
    const workPreviewsQuery = nativeRunIds.length
      ? queryWorkPreviewsForRuns(db, companyId, nativeRunIds)
      : Promise.resolve(new Map<string, WorkMark[]>());

    const leaseRowsQuery = precomputedLeaseRows ?? queryEnvironmentLeasesForRuns(companyId, runIds);

    const restoreFailureIssueIds = [...runsByIssue.entries()]
      .filter(([issueId, issueRuns]) => UUID_PATTERN.test(issueId) && issueRuns.some((run) => hasWorkspaceRestoreFailure(run._resultBundle?.resultJson ?? null)))
      .map(([issueId]) => issueId);
    const savedPlansQuery = restoreFailureIssueIds.length
      ? db.select({ issueId: issueDocuments.issueId, revisionId: documentRevisions.id, runId: documentRevisions.createdByRunId })
          .from(issueDocuments)
          .innerJoin(documents, and(eq(documents.id, issueDocuments.documentId), eq(documents.companyId, companyId)))
          .innerJoin(documentRevisions, and(eq(documentRevisions.id, documents.latestRevisionId),
            eq(documentRevisions.documentId, documents.id), eq(documentRevisions.companyId, companyId)))
          .where(and(eq(issueDocuments.companyId, companyId), inUuidArray(issueDocuments.issueId, restoreFailureIssueIds), eq(issueDocuments.key, "plan")))
      : Promise.resolve([]);

    // Who pressed a Retry is read from the run's own initiating wake only: a Task
    // Retry's run starts from its dispatch wake, which names the receipt.
    const retryWakeId = (run: ProjectedRunRow) => {
      const taskRetryRequestId = run._ctxBundle?.taskRetryRequestId ?? null;
      return (taskRetryRequestId && UUID_PATTERN.test(taskRetryRequestId)) || run.retryOfRunId
        ? run.wakeupRequestId ?? null
        : null;
    };
    const retryWakeIds = [...new Set(allRuns.flatMap((run) => { const id = retryWakeId(run); return id ? [id] : []; }))];
    const retryWakesQuery = retryWakeIds.length
      ? db.select({
          id: agentWakeupRequests.id,
          reason: agentWakeupRequests.reason,
          requestedByActorType: agentWakeupRequests.requestedByActorType,
          requestedByActorId: agentWakeupRequests.requestedByActorId,
          requestedByUserName: authUsers.name,
          idempotencyKey: agentWakeupRequests.idempotencyKey,
          chatRetryReceiptId: sql<string | null>`case when ${agentWakeupRequests.idempotencyKey} like 'chat-inbound:%'
            then ${agentWakeupRequests.payload}->>'taskRetryRequestId' end`,
          runId: agentWakeupRequests.runId,
        }).from(agentWakeupRequests)
          .leftJoin(
            authUsers,
            and(
              eq(agentWakeupRequests.requestedByActorType, "user"),
              sql`${agentWakeupRequests.requestedByActorId} <> 'local-board'`,
              eq(authUsers.id, agentWakeupRequests.requestedByActorId),
            ),
          )
          .where(and(eq(agentWakeupRequests.companyId, companyId), inUuidArray(agentWakeupRequests.id, retryWakeIds)))
      : Promise.resolve([]);

    const hasLiveRuns = allRuns.some((run) => run.status === "queued" || run.status === "running");
    const usePrecomputedProjections = Boolean(
      precomputedExecutionProjections && (!precomputedExecutionProjectionsLiveOnly || hasLiveRuns),
    );
    // When skipping a caller-provided live-only promise for settled runs, attach
    // a rejection handler immediately so a concurrent presence failure cannot
    // surface as an unhandled rejection.
    if (precomputedExecutionProjections && !usePrecomputedProjections) {
      void precomputedExecutionProjections.catch(() => {});
    }
    const executionProjectionsPromise = usePrecomputedProjections
      ? precomputedExecutionProjections!.then(async (precomputed) => {
          const missingRunIds = runIds.filter((id) => !precomputed.has(id));
          if (missingRunIds.length === 0) return precomputed;
          const fetched = await executionProjectionsForRuns(db, companyId, missingRunIds, new Date(), {
            retryDatabaseReads: true,
            preloadedRuns: missingRunIds.map((id) => preloadedByRunId.get(id)!),
          });
          const merged = new Map(precomputed);
          for (const [id, value] of fetched) merged.set(id, value);
          return merged;
        })
      : executionProjectionsForRuns(db, companyId, runIds, new Date(), {
          retryDatabaseReads: true,
          preloadedRuns: runIds.map((id) => preloadedByRunId.get(id)!),
        });

    const [exhaustionRows, leaseRows, executionByRunId, savedPlans, retryWakes, workPreviewsByRunId] = await Promise.all([
      exhaustionRowsQuery, leaseRowsQuery, executionProjectionsPromise, savedPlansQuery, retryWakesQuery, workPreviewsQuery,
    ]);
    const savedPlanByIssueId = new Map(savedPlans.map((plan) => [plan.issueId, plan]));
    const retryWakeById = new Map(retryWakes.map((wake) => [wake.id, wake]));
    const dispatchReceiptId = (wake: (typeof retryWakes)[number] | undefined | null) => {
      const id = wake?.idempotencyKey?.match(/^task-retry-dispatch:([0-9a-f-]{36})$/i)?.[1] ?? wake?.chatRetryReceiptId;
      return id && UUID_PATTERN.test(id) ? id : null;
    };
    // Receipts named by the runs' own dispatch wakes, and those a run's context copied (history, verified to exist).
    const copiedIds = allRuns.flatMap((run) => {
      const id = run._ctxBundle?.taskRetryRequestId ?? null;
      return id && UUID_PATTERN.test(id) ? [id] : [];
    });
    const receiptIds = [...new Set([...retryWakes.flatMap((wake) => { const id = dispatchReceiptId(wake); return id ? [id] : []; }),
      ...copiedIds])];
    // Receipts of the dispatched Retries, and Retries pressed on these runs that are accepted and not started.
    const retryReceiptColumns = {
      id: agentWakeupRequests.id,
      requestedByActorType: agentWakeupRequests.requestedByActorType,
      requestedByActorId: agentWakeupRequests.requestedByActorId,
      payload: agentWakeupRequests.payload,
      requestedByUserName: authUsers.name,
      presserAgentName: agents.name,
    };
    // A legacy run that ended well is offered no Retry; a native one can wait for its saved result to be applied again.
    const retryableRunIds = allRuns.flatMap((run) => run.status === "succeeded" && run.runtimeMode === "legacy" ? [] : [run.runId]);
    const retryReceiptRows = (where: SQL) => db.select(retryReceiptColumns).from(agentWakeupRequests)
      .leftJoin(authUsers, and(eq(agentWakeupRequests.requestedByActorType, "user"),
        sql`${agentWakeupRequests.requestedByActorId} <> 'local-board'`, eq(authUsers.id, agentWakeupRequests.requestedByActorId)))
      .leftJoin(agents, and(eq(agents.companyId, companyId),
        sql`${agents.id} = ${textAsUuid(sql`(${agentWakeupRequests.payload}#>>'{taskRetry,pressedBy,agentId}')`)}`))
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "task_retry"), where));
    const [retryReceipts, pendingRetries] = await Promise.all([
      receiptIds.length ? retryReceiptRows(inUuidArray(agentWakeupRequests.id, receiptIds)) : Promise.resolve([]),
      retryableRunIds.length ? retryReceiptRows(and(isNull(agentWakeupRequests.runId),
        inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued", "claimed"]),
        sql`${agentWakeupRequests.payload}#>>'{taskRetry,sourceRunId}' = any(${sql.param(retryableRunIds)}::text[])`,
        sql`${agentWakeupRequests.payload}#>'{taskRetry,canonicalIntentId}' is null`)!) : Promise.resolve([]),
    ]);
    const receiptView = (row: (typeof retryReceipts)[number]) => {
      const intent = (row.payload?.taskRetry ?? null) as Record<string, unknown> | null;
      const presser = readTaskRetryPresser(intent?.pressedBy);
      const personName = row.requestedByActorType === "user" && row.requestedByActorId
        ? (row.requestedByUserName?.trim() || activityActorFallbackName("user", row.requestedByActorId)) : null;
      // The canonical receipt of its request (not a joiner's row), with a presser consistent with its requester.
      const consistent = Boolean(presser && row.requestedByActorType === "user" && intent?.actorId === row.requestedByActorId
        && presser.forUserId === intent?.actorId && intent?.generationId === row.id && !intent?.canonicalIntentId);
      return { receipt: { presser, automatic: Boolean(intent?.initiatedBy || intent?.automaticOrigin),
        requestedByActorId: row.requestedByActorId, consistent },
        chatActionId: intent?.chatActionId ?? null, personName, agentName: row.presserAgentName ?? null };
    };
    const retryReceiptById = new Map(retryReceipts.map((row) => [row.id, receiptView(row)]));
    const pendingRetryByRunId = new Map<string, RunPendingRetry>();
    for (const row of pendingRetries) {
      const sourceRunId = (row.payload?.taskRetry as Record<string, unknown> | undefined)?.sourceRunId;
      const view = receiptView(row);
      if (typeof sourceRunId !== "string" || view.receipt.automatic || pendingRetryByRunId.has(sourceRunId)) continue;
      pendingRetryByRunId.set(sourceRunId, describePendingRetry(view.receipt.presser,
        { personName: view.personName, agentName: view.agentName }, view.receipt.consistent,
        declinedTaskRetry((row.payload?.executionWait as { reason?: string } | null | undefined)?.reason)));
    }
    const retriedBy = (run: ProjectedRunRow) => {
      const wakeId = retryWakeId(run);
      const wake = wakeId ? retryWakeById.get(wakeId) ?? null : null;
      const receiptId = dispatchReceiptId(wake);
      const found = receiptId && wake?.runId === run.runId ? retryReceiptById.get(receiptId) ?? null : null;
      // The dispatch that started the run names this receipt for the same requester. A connected chat's wake has the author
      // of the message as its requester; there the receipt names the wake.
      const chatRetry = Boolean(wake?.chatRetryReceiptId);
      const receipt = found && (chatRetry ? found.chatActionId === wake?.id : found.receipt.requestedByActorId === wake?.requestedByActorId)
        ? found : null;
      const actorId = wake?.requestedByActorId ?? null;
      const personName = receipt?.personName ?? (wake?.requestedByActorType === "user" && actorId && !chatRetry
        ? (wake.requestedByUserName?.trim() || activityActorFallbackName("user", actorId))
        : null);
      // An earlier Retry is named only when the receipt the context copied exists (verified history).
      const copied = run._ctxBundle?.taskRetryRequestId ?? null;
      const history = Boolean(copied && retryReceiptById.has(copied));
      return describeRunRetry(
        {
          retryOfRunId: run.retryOfRunId,
          taskRetryRequestId: receiptId || history ? copied : null,
          invocationSource: run.invocationSource,
        },
        wake ? { ...wake, boundToRun: wake.runId === run.runId, chatRetry } : null,
        personName,
        { receipt: receipt?.receipt ?? null, agentName: receipt?.agentName ?? null },
      );
    };
    const retryExhaustedReasonByRunId = new Map<string, string>();
    for (const row of exhaustionRows) {
      if (!row.message || retryExhaustedReasonByRunId.has(row.runId)) continue;
      retryExhaustedReasonByRunId.set(row.runId, row.message);
    }
    const leaseByRunId = new Map<string, (typeof leaseRows)[number]>();
    for (const row of leaseRows) {
      if (row.lease.heartbeatRunId && !leaseByRunId.has(row.lease.heartbeatRunId)) {
        leaseByRunId.set(row.lease.heartbeatRunId, row);
      }
    }
    function formatRun(issueId: string, run: ProjectedRunRow) {
      const savedPlan = savedPlanByIssueId.get(issueId);
      const leaseRow = leaseByRunId.get(run.runId);
      const workspacePath = leaseRow?.lease.workspacePath ?? null;
      const {
        _resultBundle,
        _ctxBundle,
        _automaticSuccessorRunId: _asr,
        _driverKind: _dk,
        _executionControlDeadlineAt: _ecda,
        _lastOutputAt: _loa,
        _nativeIssueId: _nid,
        _processPid: _pp,
        ...publicRun
      } = run;
      const rawResultJson = _resultBundle?.resultJson ?? null;
      const rawFailureCause = _resultBundle?.failureCause ?? null;
      return {
        ...publicRun,
        wakeCommentIds: _ctxBundle?.wakeCommentIds ?? null,
        firstTurnCommentIds: _ctxBundle?.firstTurnCommentIds ?? null,
        queuedCommentSourceWakeIds: _ctxBundle?.queuedCommentSourceWakeIds ?? null,
        triggeringChatInputId: _ctxBundle?.triggeringChatInputId ?? null,
        wakeCommentId: _ctxBundle?.wakeCommentId ?? null,
        contextCommentId: _ctxBundle?.contextCommentId ?? null,
        contextIssueId: _ctxBundle?.contextIssueId ?? null,
        taskRetryRequestId: _ctxBundle?.taskRetryRequestId ?? null,
        workPreview: run.runtimeMode === "native" ? (workPreviewsByRunId.get(run.runId) ?? []) : [],
        nativeAnswerCompletions: decodeNativeAnswerCompletions(_resultBundle?.nativeAnswerCompletions),
        failureCause: normalizeRunFailureCause(rawFailureCause),
        resultJson: rawResultJson ? {
          ...rawResultJson,
          ...(Object.hasOwn(rawResultJson, "workspaceRestorePath") ? { workspaceRestorePath: safeWorkspaceRestorePath(rawResultJson.workspaceRestorePath) } : {}),
          ...(hasWorkspaceRestoreFailure(rawResultJson) && savedPlan?.runId === run.runId ? { savedPlanRevisionId: savedPlan.revisionId } : {}),
        } : null,
        execution: executionByRunId.get(run.runId) ?? null,
        environment: leaseRow ? { id: leaseRow.environment.id, name: leaseRow.environment.name, driver: leaseRow.environment.driver } : null,
        environmentLease: leaseRow ? {
          id: leaseRow.lease.id, status: leaseRow.lease.status, leasePolicy: leaseRow.lease.leasePolicy,
          provider: leaseRow.lease.provider, providerLeaseId: leaseRow.lease.providerLeaseId,
          executionWorkspaceId: leaseRow.lease.executionWorkspaceId, workspacePath,
          failureReason: leaseRow.lease.failureReason, cleanupStatus: leaseRow.lease.cleanupStatus,
          acquiredAt: leaseRow.lease.acquiredAt, releasedAt: leaseRow.lease.releasedAt,
        } : null,
        retryExhaustedReason: retryExhaustedReasonByRunId.get(run.runId) ?? null,
        retriedBy: retriedBy(run),
        pendingRetry: pendingRetryByRunId.get(run.runId) ?? null,
      };
    }
    return new Map([...runsByIssue.entries()].map(([issueId, issueRuns]) => [issueId, issueRuns.map((run) => formatRun(issueId, run))]));
  }

  async function buildMatchedActivitySubquery(filters: ActivityFilters) {
    const limit = normalizeActivityLimit(filters.limit);
    const limitLiteral = sqlPositiveIntLiteral(limit);
    const joinsIssues = !filters.entityType || filters.entityType === "issue";
    const needsDashboardActivityFilter = !filters.entityType || isDashboardActivity(filters.entityType);
    const needsConversationFilter = !filters.entityType
      || ["issue", "issue_comment", "issue_document"].includes(filters.entityType);
    const skillCondition = filters.skillCondition
      ?? await skillAccessService(db).activityCondition(filters.companyId, filters.entityType);
    const conditions: SQL[] = [
      eq(activityLog.companyId, filters.companyId),
      skillCondition,
      ...(needsDashboardActivityFilter ? [dashboardActivityCondition(filters.dashboardUserId)] : []),
      ...(needsConversationFilter ? [dashboardAuditConversationCondition(filters.dashboardUserId, { joinedIssues: joinsIssues })] : []),
      // Connection content deletion case rows (content-deletion-case.ts) carry a connection's full id and its case
      // task; like case rows, they are not company activity.
      ...(!filters.entityType ? [sql<boolean>`${activityLog.entityType} not in ('case', 'connection_content_deletion_case')`] : []),
    ];
    // Fork: one press of Stop is one line. What became of the press says more than the press.
    if (!filters.entityType || ["heartbeat_run", "chat_action"].includes(filters.entityType)) {
      conditions.push(sql<boolean>`case when ${activityLog.action} in ('heartbeat.stop_requested', 'chat.stop_requested') then not exists (
        select 1 from activity_log outcome where outcome.company_id = ${activityLog.companyId}
          and outcome.entity_type = ${activityLog.entityType} and outcome.entity_id = ${activityLog.entityId}
          and outcome.action in ('heartbeat.cancelled', 'chat.slack_session_stopped', 'chat.slack_session_stop_filtered')
          and outcome.actor_type = ${activityLog.actorType} and outcome.actor_id = ${activityLog.actorId}
          and outcome.created_at >= ${activityLog.createdAt}) else true end`);
    }
    if (filters.agentId) conditions.push(eq(activityLog.agentId, filters.agentId));
    if (filters.entityType) conditions.push(eq(activityLog.entityType, filters.entityType));
    if (filters.entityId) conditions.push(eq(activityLog.entityId, filters.entityId));
    if (!filters.entityType || filters.entityType === "scheduled_board_post") {
      conditions.push(sql<boolean>`case when ${activityLog.entityType} = 'scheduled_board_post'
        then ${scheduledActivityVisibility(filters.readCondition)} else true end`);
    }
    if (joinsIssues) {
      conditions.push(sql<boolean>`(${activityLog.entityType} != 'issue' or ${filters.readCondition
        ? sql`${issues}.feed_readable`
        : sql`coalesce(${issues}.feed_readable, true)`})`);
    }

    // `offset 0` keeps this lookup per row. Joined plainly, PostgreSQL misjudges the read rule's cost and joins, checks
    // and sorts every task row of the company to keep one page. Reading the rule inside lets it remember each task's answer.
    const optionalIssuesJoinSql = joinsIssues
      ? sql`left join lateral (
          select ${issues.id}, ${issues.originKind}, ${issues.originId}, ${issues.responsibleUserId},
            ${and(visibleIssueCondition(), filters.readCondition)} as feed_readable
          from ${issues}
          where ${issues.companyId} = ${activityLog.companyId} and ${issues.id} = ${issueEntityUuid}
          offset 0
        ) ${issues} on ${activityLog.entityType} = 'issue'`
      : sql``;
    return sql`(
      select inner_matched.matched_id,
        row_number() over (order by inner_matched.matched_created_at desc, inner_matched.matched_id desc) as ord
      from (
        select ${activityLog.id} as matched_id, ${activityLog.createdAt} as matched_created_at
        from ${activityLog}
        ${optionalIssuesJoinSql}
        where ${and(...conditions)}
        order by ${activityLog.createdAt} desc
        limit ${limitLiteral}
      ) inner_matched
    ) as matched`;
  }

  return {
    list: async (filters: ActivityFilters) => {
      if (filters.entityType === "case" || filters.entityType === "connection_content_deletion_case") return [];
      const matchedSubquery = await buildMatchedActivitySubquery(filters);
      return db.select({ activityLog }).from(activityLog)
        .innerJoin(matchedSubquery, sql`${activityLog.id} = matched.matched_id`)
        .where(eq(activityLog.companyId, filters.companyId))
        .orderBy(sql`matched.ord asc`)
        .then((rows) => rows.map((r) => r.activityLog));
    },

    listWithActorNames: async (filters: ActivityFilters) => {
      if (filters.entityType === "case" || filters.entityType === "connection_content_deletion_case") return [];
      const matchedSubquery = await buildMatchedActivitySubquery(filters);
      const actorAgentUuid = sql<string | null>`case when ${activityLog.actorType} = 'agent' then ${textAsUuid(sql`lower(${activityLog.actorId})`)} else null end`;
      return db.select({ activityLog, agentName: agents.name, userName: authUsers.name })
        .from(activityLog)
        .innerJoin(matchedSubquery, sql`${activityLog.id} = matched.matched_id`)
        .leftJoin(agents, and(eq(activityLog.actorType, "agent"), eq(agents.companyId, activityLog.companyId), sql`${agents.id} = ${actorAgentUuid}`))
        .leftJoin(authUsers, and(eq(activityLog.actorType, "user"), sql`${activityLog.actorId} <> 'local-board'`, eq(authUsers.id, activityLog.actorId)))
        .where(eq(activityLog.companyId, filters.companyId))
        .orderBy(sql`matched.ord asc`)
        .then((rows) => rows.map((row) => ({ ...row.activityLog, actorName: resolveActivityActorName(row.activityLog, row.agentName, row.userName) })));
    },

    inputFactsForIssue: async (companyId: string, issueId: string, commentIds: string[]) => {
      if (!commentIds.length) return [];
      const commentId = sql<string>`case when ${activityLog.action} = 'issue.conversation_session_started'
        then ${activityLog.details}->>'boundaryCommentId'
        else ${activityLog.details}->>'commentId' end`;
      return db.selectDistinctOn([commentId, activityLog.action])
        .from(activityLog)
        .where(and(
          eq(activityLog.companyId, companyId),
          eq(activityLog.entityType, "issue"),
          eq(activityLog.entityId, issueId),
          inArray(commentId, commentIds),
          inArray(activityLog.action, ["issue.queued_comment_steered", "issue.comment_added", "issue.conversation_session_started"]),
          sql`${activityLog.details}->>'duplicate' is distinct from 'true'`,
        ))
        .orderBy(commentId, activityLog.action, asc(activityLog.createdAt), asc(activityLog.id));
    },

    inputFactsForIssues: (
      companyId: string,
      commentIdsByIssue: ReadonlyMap<string, readonly string[]>,
      options: {
        minCreatedAt?: Date | null;
        minCreatedAtByIssue?: ReadonlyMap<string, Date>;
      } = {},
    ) => queryActivityInputFactsForIssues(db, companyId, commentIdsByIssue, options),

    /** Adds actorName to each row; agents and API readers name the actor without its raw id. */
    withActorNames: async <T extends { actorType: string; actorId: string; companyId: string }>(rows: T[]): Promise<Array<T & { actorName: string }>> => {
      const agentIds = [...new Set(rows.filter(row => row.actorType === "agent").map(row => normalizeAgentActorUuid(row.actorId)).filter((id): id is string => id !== null))];
      const userIds = [...new Set(rows.filter(row => row.actorType === "user" && row.actorId !== "local-board").map(row => row.actorId))];
      const [agentRows, userRows] = await Promise.all([
        agentIds.length ? db.select({ id: agents.id, companyId: agents.companyId, name: agents.name }).from(agents).where(inUuidArray(agents.id, agentIds)) : [],
        userIds.length ? db.select({ id: authUsers.id, name: authUsers.name }).from(authUsers).where(sql`${authUsers.id} = any(${sql.param(userIds)}::text[])`) : [],
      ]);
      const agentNames = new Map(agentRows.map(row => [`${row.companyId}:${row.id.toLowerCase()}`, row.name]));
      const userNames = new Map(userRows.map(row => [row.id, row.name]));
      return rows.map((row) => {
        const normalizedAgentId = row.actorType === "agent" ? normalizeAgentActorUuid(row.actorId) : null;
        return {
          ...row,
          actorName: resolveActivityActorName(row, normalizedAgentId ? agentNames.get(`${row.companyId}:${normalizedAgentId}`) : undefined, row.actorType === "user" ? userNames.get(row.actorId) : undefined),
        };
      });
    },

    forIssue: (issueId: string, limit?: number, companyId?: string) => {
      const companyPredicate = companyId
        ? eq(activityLog.companyId, companyId)
        : sql`${activityLog.companyId} = (select company_id from issues where id = ${issueId})`;
      const orderCols = [desc(activityLog.createdAt), desc(activityLog.id)] as const;
      const issueBranchBase = db
        .select()
        .from(activityLog)
        .where(
          and(
            ...(companyId ? [eq(activityLog.companyId, companyId)] : []),
            eq(activityLog.entityType, "issue"),
            eq(activityLog.entityId, issueId),
          ),
        );
      const projectBranchBase = db
        .select()
        .from(activityLog)
        .where(
          and(
            companyPredicate,
            eq(activityLog.entityType, "project"),
            eq(activityLog.action, "project.created"),
            sql`${activityLog.details}->>'sourceIssueId' = ${issueId}`,
          ),
        );
      const skillBranchBase = db
        .select()
        .from(activityLog)
        .where(
          and(
            companyPredicate,
            eq(activityLog.entityType, "company_skill"),
            eq(activityLog.action, "company.skill_created"),
            sql`${activityLog.details}->>'sourceIssueId' = ${issueId}`,
          ),
        );
      const recordBranchBase = db
        .select()
        .from(activityLog)
        .where(
          and(
            companyPredicate,
            eq(activityLog.entityType, "record"),
            inArray(activityLog.action, [
              "record.created",
              "record.upserted",
              "record.updated",
              "record.document_updated",
              "record.attachment_uploaded",
              "record.relations_linked",
              "record.relations_unlinked",
            ]),
            sql`${activityLog.details}->>'sourceIssueId' = ${issueId}`,
          ),
        );
      const routineBranchBase = db
        .select()
        .from(activityLog)
        .where(
          and(
            companyPredicate,
            eq(activityLog.entityType, "routine"),
            inArray(activityLog.action, [
              "routine.revision_created",
              "routine.revision_restored",
            ]),
            sql`${activityLog.details}->>'sourceIssueId' = ${issueId}`,
          ),
        );
      const combined = limit === undefined
        ? unionAll(issueBranchBase, projectBranchBase, skillBranchBase, recordBranchBase, routineBranchBase)
          .orderBy(...orderCols)
        : unionAll(
            issueBranchBase.orderBy(...orderCols).limit(limit),
            projectBranchBase.orderBy(...orderCols).limit(limit),
            skillBranchBase.orderBy(...orderCols).limit(limit),
            recordBranchBase.orderBy(...orderCols).limit(limit),
            routineBranchBase.orderBy(...orderCols).limit(limit),
          )
          .orderBy(...orderCols)
          .limit(limit);
      return combined;
    },

    forIssues: async (companyId: string, issueIds: readonly string[], limitPerIssue = 50) => {
      const uniqueIssueIds = [...new Set(issueIds.filter(Boolean))];
      const result = new Map<string, Array<typeof activityLog.$inferSelect>>(uniqueIssueIds.map((id) => [id, []]));
      if (uniqueIssueIds.length === 0) return result;
      const rankedSubquery = buildRankedActivityForIssuesSubquery(companyId, uniqueIssueIds, limitPerIssue);
      const rows = await db
        .select({ targetIssueId: sql<string>`ranked.target_issue_id`, activity: activityLog })
        .from(activityLog)
        .innerJoin(rankedSubquery, sql`${activityLog.id} = ranked.activity_id`)
        .where(eq(activityLog.companyId, companyId))
        .orderBy(sql`ranked.target_issue_id asc`, desc(activityLog.createdAt), desc(activityLog.id));
      for (const row of rows) {
        result.get(row.targetIssueId)?.push(row.activity);
      }
      return result;
    },

    forIssueWithActorNames: async (companyId: string, issueId: string, limit = 50) => {
      if (!issueId) return [] as Array<typeof activityLog.$inferSelect & { actorName: string }>;
      const rankedSubquery = buildRankedActivityForIssuesSubquery(companyId, [issueId], limit);
      const actorAgentUuid = sql<string | null>`case when ${activityLog.actorType} = 'agent' then ${textAsUuid(sql`lower(${activityLog.actorId})`)} else null end`;
      const rows = await db
        .select({ activity: activityLog, agentName: agents.name, userName: authUsers.name })
        .from(activityLog)
        .innerJoin(rankedSubquery, sql`${activityLog.id} = ranked.activity_id`)
        .leftJoin(
          agents,
          and(
            eq(activityLog.actorType, "agent"),
            eq(agents.companyId, activityLog.companyId),
            sql`${agents.id} = ${actorAgentUuid}`,
          ),
        )
        .leftJoin(
          authUsers,
          and(
            eq(activityLog.actorType, "user"),
            sql`${activityLog.actorId} <> 'local-board'`,
            eq(authUsers.id, activityLog.actorId),
          ),
        )
        .where(eq(activityLog.companyId, companyId))
        .orderBy(desc(activityLog.createdAt), desc(activityLog.id));
      return rows.map((row) => ({
        ...row.activity,
        actorName: resolveActivityActorName(row.activity, row.agentName, row.userName),
      }));
    },

    runsForIssue: async (
      companyId: string,
      issueId: string,
      viewerUserId: string | null = null,
      limit?: number,
      selectedRunIds?: string[],
      // Read-only callers (the chat bootstrap) skip the background liveness
      // backfill: it writes to runs and outlives the request's own limits.
      // The task page's own `/runs` read still schedules it.
      options: {
        skipLivenessBackfill?: boolean;
        precomputedExecutionProjections?: PrecomputedExecutionProjections;
        /** Only the runs that these comments started (the run's wake or context comment). */
        requestCommentIds?: string[];
        precomputedExecutionProjectionsLiveOnly?: boolean;
        conversationIssueIds?: ReadonlySet<string>;
      } = {},
    ) => {
      if (options.precomputedExecutionProjections && options.precomputedExecutionProjectionsLiveOnly) {
        void options.precomputedExecutionProjections.catch(() => {});
      }
      if (selectedRunIds && !selectedRunIds.length) return [];
      const requestCommentIds = options.requestCommentIds;
      if (requestCommentIds && !requestCommentIds.length) return [];
      // One array bind, whatever the number of comments (as inUuidArray does for run ids).
      const requestIds = requestCommentIds ? sql`${sql.param(requestCommentIds)}::text[]` : null;
      if (!UUID_PATTERN.test(issueId)) return [];
      if (!options.skipLivenessBackfill) scheduleRunLivenessBackfill(companyId, issueId);
      const uniqueSelectedRunIds = selectedRunIds ? [...new Set(selectedRunIds)] : undefined;
      const localExecutionProjections =
        !options.precomputedExecutionProjections && uniqueSelectedRunIds
          ? executionProjectionsForRuns(db, companyId, uniqueSelectedRunIds, new Date(), { retryDatabaseReads: true })
          : undefined;
      if (localExecutionProjections) void localExecutionProjections.catch(() => {});
      const precomputedExecutionProjections = options.precomputedExecutionProjections ?? localExecutionProjections;
      const precomputedLeaseRows = uniqueSelectedRunIds
        ? queryEnvironmentLeasesForRuns(companyId, uniqueSelectedRunIds)
        : undefined;
      if (precomputedLeaseRows) void precomputedLeaseRows.catch(() => {});
      // A run whose own task is another task is not one of this task's runs, even when it wrote this
      // task's activity (a parent's run that created this child). An older task run with no own task
      // is still found through the task's activity; a chat's runs must always be its own.
      const runIssueId = sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text,
        ${heartbeatRuns.contextSnapshot} ->> 'issueId', ${heartbeatRuns.contextSnapshot} ->> 'taskId')`;
      const ownRun = options.conversationIssueIds?.has(issueId)
        ? sql<boolean>`${runIssueId} = ${issueId}`
        : sql<boolean>`(${runIssueId} = ${issueId} or (${runIssueId} is null
            and not exists (select 1 from ${issues} where ${issues.id} = ${issueId}
              and ${issues.companyId} = ${companyId} and ${issues.conversationAgentId} is not null)))`;
      const readRuns = (limitPerIssue: number | undefined) => {
        const matchedRunsSubquery = buildMatchedRunsForIssuesSubquery({
          companyId,
          validIssueIds: [issueId],
          limitPerIssue,
          selectedRunIds: uniqueSelectedRunIds,
          conversationIssueIds: options.conversationIssueIds,
        });
        const query = db
          .select({
            runId: heartbeatRuns.id,
            ...runProjectionRestColumns(viewerUserId),
            ownRun,
          })
          .from(heartbeatRuns)
          .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
          .where(and(
            eq(heartbeatRuns.companyId, companyId),
            // Match the single task's distinct IDs once. A reorderable join can apply
            // the comment filter to every agent's history even after the activity lookup is bounded.
            sql`${heartbeatRuns.id} = any(array(select matched_runs.run_id from ${matchedRunsSubquery}))`,
            // With no inner limit the own-run rule filters here; with one it is read per row below.
            ...(limitPerIssue === undefined ? [ownRun] : []),
            ...(requestIds ? [sql`(${heartbeatRuns.contextSnapshot} ->> 'wakeCommentId' = any(${requestIds})
              or ${heartbeatRuns.contextSnapshot} ->> 'commentId' = any(${requestIds})
              or jsonb_exists_any(case when jsonb_typeof(${heartbeatRuns.contextSnapshot} -> 'wakeCommentIds') = 'array'
                then ${heartbeatRuns.contextSnapshot} -> 'wakeCommentIds' else '[]'::jsonb end, ${requestIds}))`] : []),
          ))
          .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id));
        return limit === undefined ? query : query.limit(limit);
      };
      // The matched-runs subquery takes the newest `limit` runs before the own-run rule. Read that first;
      // only when it was full and the rule dropped one, read again without the inner limit.
      const innerLimit = requestIds ? undefined : limit;
      // A read-only SELECT on the pooled Db, outside any transaction. Each await
      // of the built query sends it again, so a dropped connection is replayed.
      let rows = await retryIdempotentDatabaseOperation(() => readRuns(innerLimit));
      // Without an inner limit the own-run rule is already in the WHERE; only a limited read filters here.
      let ownRunInWhere = innerLimit === undefined;
      if (innerLimit !== undefined && rows.length >= innerLimit && rows.some((row) => !row.ownRun)) {
        rows = await retryIdempotentDatabaseOperation(() => readRuns(undefined));
        ownRunInWhere = true;
      }
      const runs = (ownRunInWhere ? rows : rows.filter((row) => row.ownRun))
        .map(({ ownRun: _ownRun, ...run }) => run);
      if (runs.length === 0) return [];
      const enriched = await enrichRunsForIssues(
        companyId,
        new Map([[issueId, runs]]),
        precomputedExecutionProjections,
        precomputedLeaseRows,
        Boolean(options.precomputedExecutionProjections && options.precomputedExecutionProjectionsLiveOnly),
        limit === undefined && !selectedRunIds && !requestIds,
      );
      return enriched.get(issueId) ?? [];
    },

    runsForIssues: async (
      companyId: string,
      issueIds: readonly string[],
      viewerUserId: string | null = null,
      limitPerIssue = 2,
      options: {
        skipLivenessBackfill?: boolean;
        precomputedExecutionProjections?: PrecomputedExecutionProjections;
        precomputedExecutionProjectionsLiveOnly?: boolean;
        conversationIssueIds?: ReadonlySet<string>;
      } = {},
    ) => {
      if (options.precomputedExecutionProjections && options.precomputedExecutionProjectionsLiveOnly) {
        void options.precomputedExecutionProjections.catch(() => {});
      }
      const uniqueIssueIds = [...new Set(issueIds.filter(Boolean))];
      const validIssueIds = uniqueIssueIds.filter((id) => UUID_PATTERN.test(id));
      if (!options.skipLivenessBackfill) {
        for (const issueId of validIssueIds) scheduleRunLivenessBackfill(companyId, issueId);
      }
      const runsByIssue = new Map<string, ProjectedRunRow[]>(uniqueIssueIds.map((id) => [id, []]));
      if (validIssueIds.length === 0) return enrichRunsForIssues(companyId, runsByIssue);
      const matchedRunsSubquery = buildMatchedRunsForIssuesSubquery({
        companyId,
        validIssueIds,
        limitPerIssue,
        conversationIssueIds: options.conversationIssueIds,
      });
      const projectedRows = await db
        .select({
          runId: heartbeatRuns.id,
          ...runProjectionRestColumns(viewerUserId),
          targetIssueId: sql<string>`matched_runs.target_issue_id`.as("target_issue_id"),
        })
        .from(heartbeatRuns)
        .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
        .innerJoin(matchedRunsSubquery, sql`${heartbeatRuns.id} = matched_runs.run_id`)
        .where(eq(heartbeatRuns.companyId, companyId))
        .orderBy(sql`matched_runs.target_issue_id asc`, desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id));
      for (const row of projectedRows) {
        const { targetIssueId, ...run } = row;
        runsByIssue.get(targetIssueId)?.push(run);
      }
      return enrichRunsForIssues(
        companyId,
        runsByIssue,
        options.precomputedExecutionProjections,
        undefined,
        Boolean(options.precomputedExecutionProjections && options.precomputedExecutionProjectionsLiveOnly),
      );
    },

    issuesForRun: async (runId: string, readCondition: SQL<boolean>, knownRun?: KnownRunForIssues) => {
      const run = knownRun
        ? knownRun
        : await db
            .select({
              companyId: heartbeatRuns.companyId,
              issueId: heartbeatRuns.issueId,
            })
            .from(heartbeatRuns)
            .where(eq(heartbeatRuns.id, runId))
            .then((rows) => rows[0] ?? null);
      if (!run) return [];
      return queryIssuesForRun(db, runId, readCondition, run);
    },

    create: (data: typeof activityLog.$inferInsert) => db.transaction(async tx => {
      const hint = `task:${data.entityId}`; // Fork: the caller chooses the id; see isReadableEventHint.
      if (data.entityType === "issue" && isReadableEventHint(hint)) await notifyDeliveryWork(tx, DELIVERY_QUEUES.mcpEvents, hint);
      const [row] = await tx.insert(activityLog).values(data).returning();
      return row;
    }),
  };
}
