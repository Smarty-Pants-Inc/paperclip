import { agents, companies, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { AGENT_STATUSES, isAgentStatusInvokable } from "@paperclipai/shared";
import { and, asc, desc, eq, gte, inArray, sql } from "drizzle-orm";
import {
  OLDEST_DISPATCH_SHARE,
  RECOVERY_DISPATCH_SHARE,
  dispatchCountersFromStarts,
  dispatchHistoryStart,
  type QueuedRunDispatchFacts,
  type QueuedRunDispatchInput,
} from "./queued-run-dispatch-order.js";
import { queuedRunDispatchFacts, queuedRunStartsWithProvenance } from "./queued-run-line.js";
import { QUEUED_RUN_ORDER_CONTEXT_KEYS } from "./queued-run-provenance.js";
import { maxConcurrentRunsSql } from "./timer-policy.js";

/** Same thin row as queue.ts's QueuedRunCandidate; hydrate only before claim. */
export type ServerQueuedRunCandidate = Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "agentId" | "status" | "invocationSource" | "createdAt" | "startedAt" | "wakeupRequestId"
  | "retryOfRunId" | "scheduledRetryAt" | "scheduledRetryAttempt" | "scheduledRetryReason" | "contextSnapshot"
> & { configurationSupersessionReady?: boolean };

type ServerQueuedRunDispatchFact = QueuedRunDispatchFacts & { run: ServerQueuedRunCandidate };
const INVOKABLE_STATUSES = AGENT_STATUSES.filter(isAgentStatusInvokable);
const ISSUE_ID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const START_LIMIT = Math.max(RECOVERY_DISPATCH_SHARE, OLDEST_DISPATCH_SHARE);

function byCompany<T extends { companyId: string }>(rows: readonly T[]) {
  const groups = new Map<string, T[]>();
  for (const row of rows) {
    const existing = groups.get(row.companyId);
    if (existing) existing.push(row);
    else groups.set(row.companyId, [row]);
  }
  return groups;
}

async function listServerQueuedRunCandidates(db: Db, cutoff: Date | null): Promise<ServerQueuedRunCandidate[]> {
  const running = db.select({
    companyId: heartbeatRuns.companyId,
    agentId: heartbeatRuns.agentId,
    count: sql<number>`count(*)`.as("running_count"),
  }).from(heartbeatRuns)
    .where(sql`${heartbeatRuns.status} = 'running'`)
    .groupBy(heartbeatRuns.companyId, heartbeatRuns.agentId).as("agent_running_runs");
  const contextText = (key: string) => sql<string | null>`case when jsonb_typeof(${heartbeatRuns.contextSnapshot}->${key}) = 'string'
    then ${heartbeatRuns.contextSnapshot}->>${key} end`;
  const rows = await db.select({
    id: heartbeatRuns.id,
    companyId: heartbeatRuns.companyId,
    agentId: heartbeatRuns.agentId,
    status: heartbeatRuns.status,
    invocationSource: heartbeatRuns.invocationSource,
    createdAt: heartbeatRuns.createdAt,
    startedAt: heartbeatRuns.startedAt,
    wakeupRequestId: heartbeatRuns.wakeupRequestId,
    retryOfRunId: heartbeatRuns.retryOfRunId,
    scheduledRetryAt: heartbeatRuns.scheduledRetryAt,
    scheduledRetryAttempt: heartbeatRuns.scheduledRetryAttempt,
    scheduledRetryReason: heartbeatRuns.scheduledRetryReason,
    configurationSupersessionReady: sql<boolean>`coalesce(${heartbeatRuns.resultJson}#>>'{configurationSupersession,state}' = 'ready', false)`,
    orderContext: sql<Record<string, string | null>>`jsonb_build_object(${sql.join(QUEUED_RUN_ORDER_CONTEXT_KEYS.map(key =>
      sql`${key}::text, ${contextText(key)}`), sql`, `)})`,
  }).from(heartbeatRuns)
    .innerJoin(companies, eq(companies.id, heartbeatRuns.companyId))
    .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
    .leftJoin(running, and(eq(running.companyId, heartbeatRuns.companyId), eq(running.agentId, heartbeatRuns.agentId)))
    .where(and(
      sql`${heartbeatRuns.status} = 'queued'`,
      eq(companies.status, "active"),
      eq(agents.lifecycleState, "ready"),
      inArray(agents.status, INVOKABLE_STATUSES),
      sql`coalesce(${running.count}, 0) < ${maxConcurrentRunsSql()}`,
      cutoff ? gte(heartbeatRuns.createdAt, cutoff) : undefined,
    ));
  return rows.map(({ orderContext, ...run }) => ({
    ...run,
    contextSnapshot: Object.fromEntries(Object.entries(orderContext ?? {}).filter(([, value]) => value !== null)),
  }));
}

async function readServerQueuedRunStarts(db: Db, since: Date) {
  // Probe the (company_id, agent_id, started_at) index. No agent/company is
  // excluded for lacking current backlog, being full or no longer invokable.
  const agentStarts = db.select({ id: heartbeatRuns.id, startedAt: heartbeatRuns.startedAt, createdAt: heartbeatRuns.createdAt })
    .from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, agents.companyId), eq(heartbeatRuns.agentId, agents.id),
      gte(heartbeatRuns.startedAt, since)))
    .orderBy(desc(heartbeatRuns.startedAt), asc(heartbeatRuns.createdAt), asc(heartbeatRuns.id))
    .limit(START_LIMIT).as("agent_starts");
  const newestIds = db.select({ id: agentStarts.id, startedAt: agentStarts.startedAt, createdAt: agentStarts.createdAt })
    .from(agents).crossJoinLateral(agentStarts)
    .orderBy(desc(agentStarts.startedAt), asc(agentStarts.createdAt), asc(agentStarts.id))
    .limit(START_LIMIT).as("newest_starts");
  const rows = await db.select({
    id: newestIds.id,
    companyId: heartbeatRuns.companyId,
    startedAt: newestIds.startedAt,
    createdAt: newestIds.createdAt,
    wakeReason: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'wakeReason'`,
    issueId: sql<string | null>`lower(${heartbeatRuns.contextSnapshot}->>'issueId')`,
  }).from(newestIds).innerJoin(heartbeatRuns, eq(heartbeatRuns.id, newestIds.id))
    .orderBy(desc(newestIds.startedAt), asc(newestIds.createdAt), asc(newestIds.id));
  const annotated = await Promise.all([...byCompany(rows)].map(([companyId, starts]) =>
    queuedRunStartsWithProvenance(db, companyId, starts)));
  const byId = new Map(annotated.flat().map(row => [row.id, row]));
  return rows.map(row => byId.get(row.id)!);
}

/**
 * Private, read-only offer snapshot for the dispatcher and any authorized
 * rank projection. Do not serialize these cross-company rows to callers.
 * Dependency readiness ranks work; it does not exclude dependency or overlap
 * exceptions. Admission, setup/cleanup and other gates still run at claim.
 * Use the root DB here, not a claim transaction: the read and claim each
 * have their own transaction boundary.
 */
export async function readServerQueuedRunDispatch(
  db: Db,
  { cutoff, now = new Date() }: { cutoff: Date | null; now?: Date },
): Promise<{ facts: ServerQueuedRunDispatchFact[]; dispatchInput: QueuedRunDispatchInput }> {
  // Lazy: issues imports the execution projection, another consumer of the line.
  const { listIssueDependencyReadinessMap } = await import("../issues.js");
  return db.transaction(async tx => {
    const snapshot = tx as unknown as Db;
    const candidates = await listServerQueuedRunCandidates(snapshot, cutoff);
    const batches = await Promise.all([...byCompany(candidates)].map(async ([companyId, queuedRuns]) => {
      const issueIds = [...new Set(queuedRuns.flatMap(run => {
        const id = run.contextSnapshot?.issueId;
        // A malformed legacy context stays offerable without breaking other
        // companies' issue lookups (or rewriting the candidate's context).
        return typeof id === "string" && ISSUE_ID_PATTERN.test(id) ? [id.toLowerCase()] : [];
      }))];
      const [dependencyReadiness, issueRows] = await Promise.all([
        listIssueDependencyReadinessMap(snapshot, companyId, issueIds),
        issueIds.length ? snapshot.select({ id: issues.id, status: issues.status, priority: issues.priority,
          createdByUserId: issues.createdByUserId }).from(issues)
          .where(and(eq(issues.companyId, companyId), inArray(issues.id, issueIds))) : [],
      ]);
      const { facts } = await queuedRunDispatchFacts(snapshot, {
        companyId, forcePersonOrigin: true, queuedRuns, dependencyReadiness,
        issueById: new Map(issueRows.map(row => [row.id, row])), now,
      });
      return facts;
    }));
    const facts = batches.flat();
    const since = dispatchHistoryStart(facts, now, true);
    const starts = since ? await readServerQueuedRunStarts(snapshot, since) : [];
    const counters = dispatchCountersFromStarts(facts, starts, now, true);
    return { facts, dispatchInput: { now, serverWide: true, ...counters } };
  }, { isolationLevel: "repeatable read", accessMode: "read only" });
}
