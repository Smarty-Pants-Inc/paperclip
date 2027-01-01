import { and, asc, eq, inArray, ne, sql, type SQL } from "drizzle-orm";
import {
  activityLog,
  agents,
  chatConversations,
  chatDeliveries,
  chatEndpointResources,
  chatEndpoints,
  chatGitHubConfigurations,
  issues,
  routineRuns,
  routines,
  routineTriggers,
  type Db,
} from "@paperclipai/db";
import {
  ROUTINE_START_DAYS,
  ROUTINE_START_RESULTS,
  type GitHubChatConfiguration,
  type RoutineStart,
  type RoutineStartActivity,
  type RoutineStartActivityItem,
  type RoutineStartList,
  type RoutineStartResult,
  type RoutineStartRow,
} from "@paperclipai/shared";
import { badRequest, notFound } from "../errors.js";
import { effectiveGitHubReviewPolicy } from "./chat-github-review-policy.js";

/** What the reader may see and change. The route decides it; nothing here widens it. */
export interface RoutineStartsReader {
  /** The caller's own condition on `issues`. An event whose task it hides leaves no trace: no item, no count, no last result. */
  issueReadCondition: SQL<boolean>;
  seesConnections: boolean;
  changesConnections: boolean;
  /** Of these agents, those whose routines this person may switch. */
  changesRoutinesOf: (agentIds: string[]) => Promise<ReadonlySet<string>>;
  /** Whether this person may change routines at all, also one without an agent. */
  changesRoutines: boolean;
}

/** The kinds of trigger that start work by themselves. An `api` trigger needs a caller, and a standing check starts nothing. */
const SELF_STARTING_KINDS = ["schedule", "webhook"];
/** Pull request events that start a review with no request from a person. A mention or a comment is such a request. */
const AUTOMATIC_REVIEW_EVENTS = ["opened", "synchronize", "reopened", "ready_for_review"] as const;
/** GitHub events that this connection's rules never take. They are no skipped starts: nothing was meant to start. */
const NOT_A_START = ["mentions_only", "event_disabled"];
const LIVE_ENDPOINT_STATUSES = ["active", "verifying"];
const DEFAULT_PAGE = 50;
export const ROUTINE_START_MAX_PAGE = 200;

const utc = (column: SQL | typeof routineRuns.triggeredAt) => sql<string>`to_char(${column} at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`;
const ids = (values: string[]) => sql.join(values.map((value) => sql`${value}`), sql`, `);
const uuids = (values: string[]) => sql.join(values.map((value) => sql`${value}::uuid`), sql`, `);

export function isKnownTimeZone(value: string): boolean {
  try {
    new Intl.DateTimeFormat("en-US", { timeZone: value });
    return true;
  } catch {
    return false;
  }
}

/** The calendar day of a moment in a time zone, `YYYY-MM-DD`. */
function dayOf(at: Date, timeZone: string): string {
  const parts = new Intl.DateTimeFormat("en-US", { timeZone, year: "numeric", month: "2-digit", day: "2-digit" }).formatToParts(at);
  const part = (type: string) => parts.find((item) => item.type === type)!.value;
  return `${part("year")}-${part("month")}-${part("day")}`;
}

export function lastDays(timeZone: string, now = new Date()): string[] {
  const today = Date.parse(`${dayOf(now, timeZone)}T00:00:00Z`);
  return Array.from({ length: ROUTINE_START_DAYS }, (_, index) =>
    new Date(today - (ROUTINE_START_DAYS - 1 - index) * 86_400_000).toISOString().slice(0, 10));
}

/** The moment a calendar day begins in a time zone. */
const startOfDay = (day: string, timeZone: string) => sql`(${day}::date::timestamp at time zone ${timeZone}::text)`;
const startOfNextDay = (day: string, timeZone: string) => sql`((${day}::date + 1)::timestamp at time zone ${timeZone}::text)`;

const runResult = sql<RoutineStartResult>`case
  when ${routineRuns.status} = 'coalesced' then 'added'
  when ${routineRuns.status} = 'skipped' then 'skipped'
  when ${routineRuns.status} = 'failed' and ${routineRuns.linkedIssueId} is null then 'could_not_start'
  else 'new_task' end`;

/**
 * A run with a task shows only to somebody who can open that task. Without one
 * it shows when no task was ever made. A run whose task has been deleted shows
 * to nobody: whom that task was hidden from can't be asked any more.
 */
const visibleRun = (reader: RoutineStartsReader) => sql`(case when ${routineRuns.linkedIssueId} is null
  then ${routineRuns.status} in ('skipped', 'failed') and coalesce(${routineRuns.failureReason}, '') not like 'Execution issue moved to %'
  else ${issues.id} is not null and ${issues.hiddenAt} is null and ${reader.issueReadCondition} end)`;

const runsWithTasks = sql`${routineRuns} left join ${issues}
  on ${issues.id} = ${routineRuns.linkedIssueId} and ${issues.companyId} = ${routineRuns.companyId}`;

/** What became of a GitHub delivery. The first one in a conversation made its task; a later one joins it. */
const deliveryResult = sql<RoutineStartResult>`case
  when ${chatDeliveries.state} = 'filtered' then 'skipped'
  when ${chatDeliveries.state} = 'failed' then 'could_not_start'
  when exists (select 1 from ${chatDeliveries} earlier
    where earlier.company_id = ${chatDeliveries.companyId} and earlier.conversation_id = ${chatDeliveries.conversationId}
      and (earlier.created_at, earlier.id) < (${chatDeliveries.createdAt}, ${chatDeliveries.id})) then 'added'
  else 'new_task' end`;

const deliveriesWithTasks = sql`${chatDeliveries}
  left join ${chatConversations} on ${chatConversations.id} = ${chatDeliveries.conversationId} and ${chatConversations.companyId} = ${chatDeliveries.companyId}
  left join ${issues} on ${issues.id} = ${chatConversations.issueId} and ${issues.companyId} = ${chatDeliveries.companyId}`;

const skipReason = sql<string | null>`${chatDeliveries.normalizedEvent}->'filtering'->>'reason'`;

/** The deliveries that start work by themselves, decided already, and open to this reader. */
const visibleDelivery = (reader: RoutineStartsReader) => sql`(
    (${chatDeliveries.state} = 'filtered' and starts_with(${chatDeliveries.providerEventId}, 'github:policy_ingress:')
      and coalesce(${skipReason}, '') not in (${ids(NOT_A_START)}))
    or ${chatDeliveries.normalizedEvent} ?| array['githubAutomatic', 'githubIssue'])
  and case when ${chatDeliveries.conversationId} is null then ${chatDeliveries.state} in ('filtered', 'failed')
    else ${issues.id} is not null and ${issues.hiddenAt} is null and ${reader.issueReadCondition} end`;

/** What a webhook's mode says about its sender, when its label names nobody. */
const senderOfMode: Record<string, string> = { github_hmac: "GitHub", fireflies_hmac: "Fireflies" };

type Counts = Map<string, Map<string, Partial<Record<RoutineStartResult, number>>>>;
type Last = { at: string; result: RoutineStartResult };

/**
 * One list of everything that starts by itself, for a page. It only reads what
 * routines, webhooks and GitHub connections already record: there is no table,
 * receiver or schedule behind it.
 */
export function routineStartsService(db: Db) {
  const execute = async <T extends Record<string, unknown>>(query: SQL) => Array.from(await db.execute<T>(query));

  async function githubConnections(companyId: string) {
    const rows = await db.select({
      id: chatEndpoints.id, status: chatEndpoints.status, createdAt: chatEndpoints.createdAt, activatedAt: chatEndpoints.activatedAt,
      name: chatEndpoints.botDisplayName, account: chatEndpoints.providerAccountLabel, username: chatEndpoints.botUsername,
      agentId: agents.id, agentName: agents.name, configuration: chatGitHubConfigurations.configuration,
    }).from(chatEndpoints)
      .innerJoin(chatGitHubConfigurations, and(eq(chatGitHubConfigurations.endpointId, chatEndpoints.id), eq(chatGitHubConfigurations.companyId, chatEndpoints.companyId)))
      .leftJoin(agents, and(eq(agents.id, chatEndpoints.assignedAgentId), eq(agents.companyId, chatEndpoints.companyId)))
      // Both ways GitHub reaches a connection count: straight to this server, and through a relay.
      .where(and(eq(chatEndpoints.companyId, companyId), eq(chatEndpoints.provider, "github"),
        inArray(chatEndpoints.status, ["verifying", "active", "paused", "attention"])))
      .orderBy(asc(chatEndpoints.createdAt), asc(chatEndpoints.id));
    if (!rows.length) return [];
    const repositories = await db.select({ endpointId: chatEndpointResources.endpointId, repository: chatEndpointResources.providerResourceId,
      repositoryId: sql<string>`coalesce(${chatEndpointResources.metadata}->>'providerRepositoryId', '')` })
      .from(chatEndpointResources).where(and(eq(chatEndpointResources.companyId, companyId), inArray(chatEndpointResources.endpointId, rows.map((row) => row.id)),
        eq(chatEndpointResources.enabled, true), eq(chatEndpointResources.availability, "available")))
      .orderBy(asc(chatEndpointResources.providerResourceId));
    return rows.flatMap((row) => {
      const starts = repositories.filter((item) => item.endpointId === row.id).flatMap((item) => {
        const policy = effectiveGitHubReviewPolicy(row.configuration, item.repositoryId);
        const events = policy.invocation === "mentions_only" ? [] : [
          ...AUTOMATIC_REVIEW_EVENTS.filter((event) => policy.events.includes(event)), ...(policy.issueOpened === true ? ["issue_opened"] : [])];
        return events.length ? [{ repository: item.repository, events }] : [];
      });
      // A connection that only answers mentions starts nothing by itself.
      return starts.length ? [{ ...row, repositories: starts.map((item) => item.repository), events: [...new Set(starts.flatMap((item) => item.events))] }] : [];
    });
  }

  /** On when a new pull request starts a review now. The pause is its own mark in the saved review settings. */
  const githubEnabled = (row: { status: string; configuration: GitHubChatConfiguration & { reviewsPausedAt?: string } }) =>
    LIVE_ENDPOINT_STATUSES.includes(row.status) && row.configuration.toolsEnabled && !row.configuration.reviewsPausedAt;

  function collect(rows: Array<{ startId: string; day: string; result: RoutineStartResult; count: number }>, into: Counts) {
    for (const row of rows) {
      const days = into.get(row.startId) ?? new Map();
      days.set(row.day, { ...days.get(row.day), [row.result]: Number(row.count) });
      into.set(row.startId, days);
    }
  }

  const daysFor = (startId: string, setUpAt: Date, days: string[], timeZone: string, counts: Counts): RoutineStart["days"] => {
    const setUpDay = dayOf(setUpAt, timeZone);
    return days.map((day) => ({ day, counts: day < setUpDay ? null
      : Object.fromEntries(ROUTINE_START_RESULTS.map((result) => [result, counts.get(startId)?.get(day)?.[result] ?? 0])) as Record<RoutineStartResult, number> }));
  };

  async function list(companyId: string, reader: RoutineStartsReader, timeZone: string): Promise<RoutineStartList> {
    const days = lastDays(timeZone);
    const from = startOfDay(days[0]!, timeZone);
    const localDay = (column: SQL | typeof routineRuns.triggeredAt) => sql<string>`to_char(${column} at time zone ${timeZone}::text, 'YYYY-MM-DD')`;
    const [routineRows, triggerRows, connections] = await Promise.all([
      db.select({ id: routines.id, title: routines.title, status: routines.status, agentId: agents.id, agentName: agents.name })
        .from(routines).leftJoin(agents, and(eq(agents.id, routines.assigneeAgentId), eq(agents.companyId, routines.companyId)))
        .where(and(eq(routines.companyId, companyId), ne(routines.status, "archived")))
        .orderBy(asc(routines.title), asc(routines.id)),
      db.select({ id: routineTriggers.id, routineId: routineTriggers.routineId, kind: routineTriggers.kind, label: routineTriggers.label, enabled: routineTriggers.enabled,
        setupPending: routineTriggers.setupPending, cronExpression: routineTriggers.cronExpression, timezone: routineTriggers.timezone, nextRunAt: routineTriggers.nextRunAt,
        signingMode: routineTriggers.signingMode, lastWebhookDelivery: routineTriggers.lastWebhookDelivery, createdAt: routineTriggers.createdAt })
        .from(routineTriggers).innerJoin(routines, and(eq(routines.id, routineTriggers.routineId), ne(routines.status, "archived")))
        .where(and(eq(routineTriggers.companyId, companyId), eq(routineTriggers.archived, false), inArray(routineTriggers.kind, SELF_STARTING_KINDS)))
        .orderBy(asc(routineTriggers.createdAt), asc(routineTriggers.id)),
      reader.seesConnections ? githubConnections(companyId) : [],
    ]);
    const triggerIds = triggerRows.map((row) => row.id);
    const webhookRoutines = [...new Set(triggerRows.filter((row) => row.kind === "webhook").map((row) => row.routineId))];
    const endpointIds = connections.map((row) => row.id);
    type Count = { startId: string; day: string; result: RoutineStartResult; count: number };
    const [runCounts, lastRuns, rejections, deliveries, changeable] = await Promise.all([
      triggerIds.length ? execute<Count>(sql`select ${routineRuns.triggerId} as "startId", ${localDay(routineRuns.triggeredAt)} as day, ${runResult} as result, count(*)::int as count
        from ${runsWithTasks}
        where ${routineRuns.companyId} = ${companyId} and ${routineRuns.triggerId} in (${uuids(triggerIds)}) and ${routineRuns.source} in ('schedule', 'webhook')
          and ${routineRuns.createdAt} >= ${from} and ${visibleRun(reader)}
        group by 1, 2, 3`) : [],
      triggerIds.length ? execute<{ startId: string } & Last>(sql`select start.id as "startId", latest.at, latest.result
        from unnest(array[${uuids(triggerIds)}]) as start(id) cross join lateral (
          select ${utc(routineRuns.triggeredAt)} as at, ${runResult} as result from ${runsWithTasks}
          where ${routineRuns.companyId} = ${companyId} and ${routineRuns.triggerId} = start.id and ${routineRuns.source} in ('schedule', 'webhook') and ${visibleRun(reader)}
          order by ${routineRuns.createdAt} desc limit 1) latest`) : [],
      webhookRoutines.length ? execute<Count>(sql`select ${activityLog.details}->>'triggerId' as "startId", ${localDay(sql`${activityLog.createdAt}`)} as day, 'rejected' as result, count(*)::int as count
        from ${activityLog}
        where ${activityLog.companyId} = ${companyId} and ${activityLog.entityType} = 'routine' and ${activityLog.entityId} in (${ids(webhookRoutines)})
          and ${activityLog.action} = 'routine.webhook_rejected' and ${activityLog.createdAt} >= ${from}
        group by 1, 2`) : [],
      endpointIds.length ? execute<Count & { at: string }>(sql`select "startId", day, result, count(*)::int as count, max(at) as at from (
          select ${chatDeliveries.endpointId} as "startId", ${localDay(sql`${chatDeliveries.createdAt}`)} as day, ${deliveryResult} as result, ${utc(sql`${chatDeliveries.createdAt}`)} as at
          from ${deliveriesWithTasks}
          where ${chatDeliveries.companyId} = ${companyId} and ${chatDeliveries.endpointId} in (${uuids(endpointIds)})
            and ${chatDeliveries.createdAt} >= ${from} and ${visibleDelivery(reader)}) delivery
        group by 1, 2, 3`) : [],
      reader.changesRoutinesOf([...new Set(routineRows.flatMap((row) => row.agentId ? [row.agentId] : []))]),
    ]);
    const counts: Counts = new Map();
    collect(runCounts, counts);
    collect(rejections, counts);
    collect(deliveries, counts);
    const last = new Map<string, Last>(lastRuns.map(({ startId, at, result }) => [startId, { at, result }]));
    for (const { startId, at, result } of deliveries) if (at > (last.get(startId)?.at ?? "")) last.set(startId, { at, result });
    for (const { id, lastWebhookDelivery } of triggerRows) {
      // During a test, the last real delivery stands behind the test's.
      const real = lastWebhookDelivery?.test ? lastWebhookDelivery.previous : lastWebhookDelivery;
      if (real?.status === "rejected" && real.receivedAt > (last.get(id)?.at ?? "")) last.set(id, { at: real.receivedAt, result: "rejected" });
    }
    const startsOf = new Map<string, typeof triggerRows>();
    for (const row of triggerRows) startsOf.set(row.routineId, [...startsOf.get(row.routineId) ?? [], row]);

    const routineList = routineRows.map((row): RoutineStartRow => {
      const canChange = row.agentId ? changeable.has(row.agentId) : reader.changesRoutines;
      return { kind: "routine", id: row.id, title: row.title, status: row.status, agent: row.agentId ? { id: row.agentId, name: row.agentName! } : null, canChange,
        starts: (startsOf.get(row.id) ?? []).map((start): RoutineStart => ({
          id: start.id, kind: start.kind === "schedule" ? "time" : "event",
          sender: start.kind === "schedule" ? null : start.label ?? senderOfMode[start.signingMode ?? ""] ?? null,
          schedule: start.kind === "schedule" ? { cronExpression: start.cronExpression, timezone: start.timezone, nextRunAt: start.nextRunAt?.toISOString() ?? null } : null,
          github: null, enabled: start.enabled, setupPending: start.setupPending, setUpAt: start.createdAt.toISOString(),
          last: last.get(start.id) ?? null, days: daysFor(start.id, start.createdAt, days, timeZone, counts), canChange,
        })) };
    });
    const githubList = connections.map((row): RoutineStartRow => ({
      kind: "github_review", id: row.id, title: row.name ?? row.username ?? row.account ?? "GitHub", status: row.status,
      agent: row.agentId ? { id: row.agentId, name: row.agentName! } : null, canChange: reader.changesConnections,
      starts: [{ id: row.id, kind: "event", sender: "GitHub", schedule: null, github: { events: row.events, repositories: row.repositories }, enabled: githubEnabled(row), setupPending: false,
        setUpAt: row.createdAt.toISOString(), last: last.get(row.id) ?? null, days: daysFor(row.id, row.createdAt, days, timeZone, counts), canChange: reader.changesConnections }],
    }));
    return { timeZone, days, rows: [...routineList, ...githubList] };
  }

  /** `<moment>~<id>` of the last item sent. */
  function readCursor(value: string | undefined) {
    if (value === undefined) return null;
    const match = /^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z)~([0-9a-f-]{36})$/i.exec(value);
    if (!match) throw badRequest("Unknown cursor");
    return { at: match[1]!, id: match[2]! };
  }

  async function activity(companyId: string, startId: string, reader: RoutineStartsReader,
    input: { timeZone: string; day?: string; cursor?: string; limit?: number }): Promise<RoutineStartActivity> {
    const { timeZone } = input;
    const days = lastDays(timeZone);
    const day = input.day ?? days.at(-1)!;
    if (!days.includes(day)) throw badRequest(`Choose one of the last ${ROUTINE_START_DAYS} days`);
    const limit = Math.min(Math.max(input.limit ?? DEFAULT_PAGE, 1), ROUTINE_START_MAX_PAGE);
    const cursor = readCursor(input.cursor);
    const [trigger] = await db.select({ kind: routineTriggers.kind, routineId: routineTriggers.routineId }).from(routineTriggers)
      .innerJoin(routines, and(eq(routines.id, routineTriggers.routineId), ne(routines.status, "archived")))
      .where(and(eq(routineTriggers.companyId, companyId), eq(routineTriggers.id, startId), eq(routineTriggers.archived, false), inArray(routineTriggers.kind, SELF_STARTING_KINDS)));
    const connection = !trigger && reader.seesConnections ? (await githubConnections(companyId)).find((row) => row.id === startId) : undefined;
    if (!trigger && !connection) throw notFound("Nothing starts here by itself");
    const [from, to] = [startOfDay(day, timeZone), startOfNextDay(day, timeZone)];
    const at = trigger ? sql`${routineRuns.triggeredAt}` : sql`${chatDeliveries.createdAt}`;
    const id = trigger ? sql`${routineRuns.id}` : sql`${chatDeliveries.id}`;
    const page = sql`${at} >= ${from} and ${at} < ${to} ${cursor ? sql`and (${at}, ${id}) < (${cursor.at}::timestamptz, ${cursor.id}::uuid)` : sql``}`;
    const task = sql`${issues.id} as "taskId", ${issues.identifier} as "taskIdentifier", ${issues.title} as "taskTitle", ${issues.status} as "taskStatus"`;
    type Item = { id: string; at: string; result: RoutineStartResult; reason: string | null;
      taskId: string | null; taskIdentifier: string | null; taskTitle: string | null; taskStatus: string | null };
    const [found, [refused]] = await Promise.all([
      execute<Item>(trigger ? sql`select ${id} as id, ${utc(at)} as at, ${runResult} as result, case
            when ${routineRuns.status} = 'skipped' and ${routineRuns.linkedIssueId} is not null then 'already_running'
            when ${routineRuns.status} = 'skipped' or ${routineRuns.linkedIssueId} is null then ${routineRuns.failureReason} end as reason, ${task}
          from ${runsWithTasks}
          where ${routineRuns.companyId} = ${companyId} and ${routineRuns.triggerId} = ${startId}::uuid and ${routineRuns.source} in ('schedule', 'webhook')
            and ${routineRuns.createdAt} < ${to} and ${page} and ${visibleRun(reader)}
          order by ${at} desc, ${id} desc limit ${limit + 1}`
        : sql`select ${id} as id, ${utc(at)} as at, ${deliveryResult} as result, ${skipReason} as reason, ${task}
          from ${deliveriesWithTasks}
          where ${chatDeliveries.companyId} = ${companyId} and ${chatDeliveries.endpointId} = ${startId}::uuid and ${page} and ${visibleDelivery(reader)}
          order by ${at} desc, ${id} desc limit ${limit + 1}`),
      trigger?.kind === "webhook" ? execute<{ count: number; firstAt: string; lastAt: string }>(sql`select count(*)::int as count,
          ${utc(sql`min(${activityLog.createdAt})`)} as "firstAt", ${utc(sql`max(${activityLog.createdAt})`)} as "lastAt"
        from ${activityLog}
        where ${activityLog.companyId} = ${companyId} and ${activityLog.entityType} = 'routine' and ${activityLog.entityId} = ${trigger.routineId}
          and ${activityLog.action} = 'routine.webhook_rejected' and ${activityLog.details}->>'triggerId' = ${startId}
          and ${activityLog.createdAt} >= ${from} and ${activityLog.createdAt} < ${to}`) : [],
    ]);
    const items = found.slice(0, limit).map((row): RoutineStartActivityItem => ({ id: row.id, at: row.at, result: row.result, reason: row.reason,
      task: row.taskId ? { id: row.taskId, identifier: row.taskIdentifier, title: row.taskTitle!, status: row.taskStatus! } : null }));
    const tail = items.at(-1);
    return { timeZone, day, rejected: refused?.count ? refused : null, items, nextCursor: found.length > limit && tail ? `${tail.at}~${tail.id}` : null };
  }

  return { list, activity };
}
