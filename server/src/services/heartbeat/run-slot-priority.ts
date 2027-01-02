import { agents, companies, heartbeatRuns, issueRelations, issues, type Db } from "@paperclipai/db";
import { and, eq, gte, or, sql, type SQLWrapper } from "drizzle-orm";
import { RESTART_CLASS_FAILURE_CODES } from "../continuation-cause.js";
import { ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE } from "../environment-provider-unavailable-error.js";
import { NATIVE_PROVIDER_PROCESS_CRASHED } from "../native-runtime/native-session-resume.js";
import { codingProviderChoice, movableCodingRunSql, type CodingRefusals } from "./coding-provider-choice.js";
import { askedByPersonSql } from "./queued-run-line.js";
import { fallenStartsSql, type NextRun } from "./fallen-starts.js";
import { runModelMakerSql } from "./run-model.js";
import { engineerRoleSql, modelRoomSql, reservedPlaceFreeSql, reservedRunSql, runTaskSql, serverRunHasRoomSql, serverRunLimit } from "./run-slot-admission.js";
import { hasModelRoom, modelLimitsSql, runSlotShare, type ModelMaker, type ModelSlots } from "./run-slot-settings.js";
import { HOLDS_MANY, waitingPriorities } from "./run-priority.js";
import { maxConcurrentRunsSql } from "./timer-policy.js";

/** How long the line waits for the answer of a run it gave a place to. */
export const RUN_SLOT_ANSWER_MS = 2_000;

export { runSlotShare, runSlotsByPriority } from "./run-slot-settings.js";

/** Who asks for a look at the line: an agent whose turn ended or that got a new run, or everybody (`all`); `among`: only for
 * runs of these agents. */
export type RunSlotAsks = { agentIds: ReadonlySet<string>; all: boolean; among?: ReadonlySet<string>; attachSetupRequest: boolean; retryRefused: boolean };
const both = (a: ReadonlySet<string>, b: ReadonlySet<string>) => new Set([...a, ...b]);
export const joinAsks = (a: RunSlotAsks, b: RunSlotAsks): RunSlotAsks => ({ agentIds: both(a.agentIds, b.agentIds), all: a.all || b.all,
  among: a.among && b.among && both(a.among, b.among), attachSetupRequest: a.attachSetupRequest || b.attachSetupRequest, retryRefused: a.retryRefused || b.retryRefused });

/** What one process remembers: the look at the line that is at work and the one that comes after it; the runs it gave places
 * to since the longest wait had its turn; the agents whose start is not answered yet (`open`) and those that kept the line
 * waiting (`slow`); whether the last look passed over somebody who was only held; and the runs that rest. */
type RunSlotMemory = { looking: Promise<unknown>; next?: { asks: RunSlotAsks; done: Promise<void> }; again?: NodeJS.Timeout; given: Set<string>;
  open: Set<string>; slow: Set<string>; missed: boolean; codingRefusals: CodingRefusals;
  resting: Map<string, { issueId: string | null; times: number; until: number }> };
const memories = new WeakMap<Db, RunSlotMemory>();
export function runSlotMemory(db: Db): RunSlotMemory {
  let memory = memories.get(db);
  if (!memory) memories.set(db, memory = { looking: Promise.resolve(), given: new Set(), open: new Set(), slow: new Set(), missed: false, codingRefusals: new Map(), resting: new Map() });
  return memory;
}

/** The starts that took a guaranteed place, because no ordinary one was left: they are none of the line's places. The claim knows it, under the lock
 * of the server's limit. One pass can start several of an agent's runs, in places of both kinds, and two queues of one process can share a pass: so
 * this stands beside the counts that they share, too. */
export const guaranteedStarts = new WeakSet<object>();

/** How many starts may be without an answer while the line goes on: each holds a connection that the pages need, too. */
export const RUN_SLOT_OPEN_STARTS = 4;

/** Whether a claim of this run would get an answer now: "gone" when it no longer waits for a place (another look at the line
 * has just started it, or has filled its agent with another run), "held" while another transaction holds the run, its task,
 * its requests or its agent's admission. A claim would hang behind that, on every server that tries, and take a place on
 * each. */
export async function readRunForSlot(db: Db, runId: string): Promise<"free" | "held" | "gone"> {
  const r = heartbeatRuns, ofRun = sql`${r.id} = ${runId} and ${r.status} = 'queued'`;
  const task = sql`select issues.id from ${r} join ${issues} on ${runTaskSql()} where ${ofRun}`;
  const requests = sql`select wake.id from ${r} join agent_wakeup_requests wake on wake.company_id = ${r.companyId} and wake.run_id = ${r.id} where ${ofRun}`;
  const [row] = await db.execute<{ state: "free" | "held" | "gone" }>(sql`with
    free_run as materialized (select ${r.id} from ${r} where ${ofRun} for update skip locked),
    free_task as materialized (${task} for update of issues skip locked),
    free_requests as materialized (${requests} for update of wake skip locked)
    select case when not exists (select 1 from ${r} join ${agents} on ${agents.id} = ${r.agentId} where ${ofRun} and ${maxConcurrentRunsSql()} >
        (select count(*) from heartbeat_runs busy where busy.agent_id = ${r.agentId} and busy.status = 'running')) then 'gone' when (select count(*) from free_run) = 0
      or (select count(*) from free_task) < (select count(*) from (${task}) every_task)
      or (select count(*) from free_requests) < (select count(*) from (${requests}) every_request)
      -- The lock of modules/external-agents/admission.ts, shared, so that two servers that ask do not hold each other up.
      or not (select pg_try_advisory_xact_lock_shared(hashtextextended('paperclip:external-admission:' || ${r.companyId}::text || ':' || ${r.agentId}::text, 0))
        from ${r} where ${ofRun}) then 'held' else 'free' end as state`);
  return row!.state;
}

/** How often in a row a task's runs may be cut off before the next one waits like any other: one that never gets through
 * must not take every free place. */
const CUT_OFF_IN_A_ROW = 3;
// Built at each use: the crash code comes from a module that can still be loading when this one is read.
const cutOffCodes = () => sql.join([...RESTART_CLASS_FAILURE_CODES, NATIVE_PROVIDER_PROCESS_CRASHED, ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE]
  .map(code => sql`${code}`), sql`, `);

/** Whether the agent's last run of this task had its place and lost it to a lost machine, a lost Runner or this server,
 * not to anything the agent or a person did. Null when the task has not run yet. For a run that has begun: when it began. */
export const cutOffSql = (run: NextRun & { id: SQLWrapper }, issueId: SQLWrapper) => sql<boolean | null>`(select (array_agg(last.cut order by last.created_at desc))[1] and not (count(*) = ${CUT_OFF_IN_A_ROW} and bool_and(last.cut))
  from (select before.created_at, before.status in ('failed', 'timed_out', 'interrupted') and before.error_code is not null
      and (before.error_code in (${cutOffCodes()}) or coalesce(before.result_json ? 'nativeRunnerLost', false)) as cut
    from heartbeat_runs before where before.company_id = ${run.companyId} and before.issue_id = ${issueId}
      and before.agent_id = ${run.agentId} and before.started_at < coalesce(${run.startedAt}, 'infinity') and before.id <> ${run.id}
    order by before.created_at desc limit ${CUT_OFF_IN_A_ROW}) last)`;

/** Since when a run counts as waiting: it goes on with the time that the starts before it had waited which fell before the agent
 * could begin. Only time in the line counts, not the time between two of them, and time that two of them waited side by side
 * counts once. After `CUT_OFF_IN_A_ROW` such falls in a row it waits anew: one that never gets through must not keep the longest
 * wait's place. */
export const waitsSinceSql = (run: NextRun, issueId: SQLWrapper) => sql<Date>`coalesce((select case when count(*) < ${CUT_OFF_IN_A_ROW}
    then ${run.createdAt} - coalesce(sum(greatest(waited.until - greatest(waited.since, waited.counted), interval '0')), interval '0') end
  from (select fallen.created_at as since, least(fallen.started_at, ${run.createdAt}) as until,
      max(least(fallen.started_at, ${run.createdAt})) over (order by fallen.created_at, fallen.id rows between unbounded preceding and 1 preceding) as counted
    from ${fallenStartsSql(run, issueId, CUT_OFF_IN_A_ROW)} fallen) waited), ${run.createdAt})`;

/** From how many blocked tasks on that wait for it a task goes right behind the critical ones, whatever its own priority:
 * each hour it waits, all of them wait. Those that wait behind a waiting one count, too: a chain of four has one that can
 * start, and it blocks only the next one itself. */
export const holdsManySql = (companyId: SQLWrapper, issueId: SQLWrapper) => sql<boolean>`(with recursive waits_for_it(id) as (
    select edge.related_issue_id from ${issueRelations} edge join ${issues} held on held.company_id = edge.company_id and held.id = edge.related_issue_id and held.status = 'blocked'
    where edge.company_id = ${companyId} and edge.issue_id = ${issueId} and edge.type = 'blocks'
    union select edge.related_issue_id from waits_for_it join ${issueRelations} edge on edge.company_id = ${companyId}
      and edge.issue_id = waits_for_it.id and edge.type = 'blocks'
    join ${issues} held on held.company_id = edge.company_id and held.id = edge.related_issue_id and held.status = 'blocked')
  select count(*) >= ${HOLDS_MANY} from (select 1 from waits_for_it limit ${HOLDS_MANY}) counted)`;

// Start retries copy the original context, but can have a different wake reason.
export const checkEndedSql = (context: SQLWrapper) =>
  sql<boolean>`coalesce(${context}->'monitorCheckEnded' = 'true'::jsonb, false)`;

/** Whoever others report to, or a role that decides for others. Their people wait for their word. */
const leadsSql = sql<boolean>`(${agents.role} in ('ceo', 'cto', 'cmo', 'cfo', 'pm', 'security') or exists (select 1 from ${agents} report
  where report.company_id = ${agents.companyId} and report.reports_to = ${agents.id} and report.status <> 'terminated'))`;

/** Every run that waits for a place, longest wait first, with one shared dependency walk. While the server is full only reserved runs come
 * back, and only with `reserved`, and those of an agent that has one of its guaranteed places free (`placeFree`). */
export async function readRunsWaitingForSlot(db: Db, { reserved = false, cutoff }: { reserved?: boolean; cutoff: Date | null }) {
  const r = heartbeatRuns, i = issues, limit = serverRunLimit();
  // What each agent has at work, counted once an agent, not anew for every run of it that waits.
  const work = db.select({ agentId: r.agentId, runs: sql<number>`count(*)`.as("runs") }).from(r).where(sql`${r.status} = 'running'`).groupBy(r.agentId).as("work");
  const choose = codingProviderChoice();
  const rows = await db.select({
    ...(choose ? { codingGroup: movableCodingRunSql() } : {}),
    ...(runSlotShare() === null ? {} : {
      maker: choose ? runModelMakerSql() : sql<ModelMaker | null>`case when ${modelLimitsSql()} is not null then ${runModelMakerSql()} end`,
      engineer: engineerRoleSql,
      room: modelRoomSql(),
    }),
    id: r.id, companyId: r.companyId, agentId: r.agentId, issueId: i.id, projectId: i.projectId, priority: i.priority,
    reserved: reservedRunSql(), placeFree: limit === null ? sql<boolean>`false` : reservedPlaceFreeSql(), person: askedByPersonSql(sql`${r.companyId}`, sql`${r.id}`),
    readsFinishedWork: sql<boolean>`coalesce(${agents.metadata}->'readsFinishedWork' = 'true'::jsonb, false)`,
    // How many more runs its agent can take now; none while the agent may not work.
    agentRoom: sql<number>`(case when ${agents.lifecycleState} = 'ready'
        and ${agents.status} not in ('paused', 'terminated', 'pending_approval') then ${maxConcurrentRunsSql()}
      - coalesce(${work.runs}, 0) else 0 end)::int`,
    agentIdle: sql<boolean>`coalesce(${work.runs}, 0) = 0`,
    cutOff: cutOffSql(r, i.id),
    checkEnded: checkEndedSql(r.contextSnapshot),
    leads: leadsSql,
    // Terminal roots cannot inherit a priority, so they are absent from the shared walk below.
    holdsMany: sql<boolean>`case when ${i.status} in ('done','cancelled') then ${holdsManySql(r.companyId, i.id)} else false end`,
  }).from(r)
    .innerJoin(companies, eq(companies.id, r.companyId))
    .innerJoin(agents, and(eq(agents.id, r.agentId), eq(agents.companyId, r.companyId)))
    .leftJoin(i, runTaskSql())
    .leftJoin(work, eq(work.agentId, r.agentId))
    .where(and(sql`${r.status} = 'queued'`, eq(companies.status, "active"), cutoff ? gte(r.createdAt, cutoff) : undefined,
      limit === null ? undefined : or(serverRunHasRoomSql(limit), reservedPlaceFreeSql(), reserved ? reservedRunSql() : undefined)))
    .orderBy(waitsSinceSql(r, i.id), r.id);
  // Remove full makers before even looking for holds, budgets or the oldest wait. They keep their age and rank.
  const eligible = rows.filter(run => run.reserved || run.person || !run.maker || hasModelRoom(run.room, run.maker, run.engineer)
    || (run.codingGroup && hasModelRoom(run.room, run.maker === "gpt" ? "claude" : "gpt", true)));
  const many = new Set<string>();
  const ranks = await waitingPriorities(db, eligible.flatMap(run => run.issueId ? [run.issueId] : []), many);
  return eligible.map(run => {
    const rank = run.issueId && ranks.get(run.issueId);
    const borrowed = !!rank && priorityRank(rank) < priorityRank(run.priority);
    return { ...run, priority: borrowed ? rank : run.priority, borrowed, holdsMany: run.holdsMany || (!!run.issueId && many.has(run.issueId)) };
  });
}
type RunWaitingForSlot = Awaited<ReturnType<typeof readRunsWaitingForSlot>>[number];

const priorityRank = (priority: string | null) => priority === "critical" ? 1 : priority === "high" ? 2 : priority === "low" ? 4 : 3;

/** The line at a free place: what a person asked for, then by the best of the task's priority and those waiting for it.
 * Three or more blocked tasks, or a return from a finished check, lift it to at least the place right behind the critical ones.
 * Within one priority, first such a return or what a lost machine or this server cut off: both had their place already. Then what a
 * reader of finished work has to read; then one
 * run of each agent that has nothing at work, or one busy agent after another could keep it waiting for hours; then the
 * longest wait. Who leads others and has nothing at work comes with its best run right behind those that many wait for, but never
 * with a low one: a low task takes no place from a high one. An agent that asks (`agentIds`, its turn has just ended) goes on with what a person asked of it meanwhile.
 * `waiting` comes longest wait first. */
export function lineUpForSlots(waiting: RunWaitingForSlot[], agentIds: ReadonlySet<string>) {
  const line = waiting.map((run, age) => ({
    ...run, age, checked: false,
    rank: run.person ? 0 : run.holdsMany || run.checkEnded ? Math.min(priorityRank(run.priority), 1.5) : priorityRank(run.priority),
    lift: run.person || run.agentRoom <= 0 ? 0 : run.cutOff || run.checkEnded ? 3 : run.readsFinishedWork ? 2 : 0,
  }))
    .sort((a, b) => a.rank - b.rank || (a.person ? Number(agentIds.has(b.agentId)) - Number(agentIds.has(a.agentId)) : 0) || b.lift - a.lift || a.age - b.age);
  // Only its best run, whatever the rest of its queue: with that one it is at work.
  const served = new Set<string>();
  for (const run of line) {
    if (run.agentIdle && run.agentRoom > 0 && !served.has(run.agentId) && !run.person) {
      run.lift ||= 1;
      if (run.leads && run.priority !== "low") run.rank = Math.min(run.rank, 1.6);
    }
    served.add(run.agentId);
  }
  return line.sort((a, b) => a.rank - b.rank || b.lift - a.lift || (a.rank === 0 ? 0 : a.age - b.age));
}
type SlotLine = ReturnType<typeof lineUpForSlots>;

/** Takes the next run out of the line. Every `share`th place given goes to the longest wait, whoever took the others. */
export function takeNextForSlot(line: SlotLine, memory: RunSlotMemory, share: number) {
  const longestWait = memory.given.size >= share - 1;
  const next = longestWait ? line.reduce((oldest, run) => run.age < oldest.age ? run : oldest) : line[0]!;
  line.splice(line.indexOf(next), 1);
  return { ...next, longestWait };
}

/** Keep the snapshot current within this look. Another server can also take the last place between read and claim. */
export function usedModelSlot(line: SlotLine, started: ModelSlots, run: RunWaitingForSlot, full: boolean) {
  if (!run.maker || run.person) return;
  if (full) {
    // A different maker may still have room for a grouped waiter.
    started[run.maker === "claude" && run.engineer ? "claudeHelpers" : run.maker] = Infinity;
  } else {
    started[run.maker] = (started[run.maker] ?? 0) + 1;
    if (run.maker === "claude" && run.engineer) started.claudeHelpers = (started.claudeHelpers ?? 0) + 1;
    if (hasModelRoom(run.room, run.maker, true, started)) return;
  }
  for (let i = line.length - 1; i >= 0; i--) {
    const other = line[i]!;
    if (other.maker !== run.maker || other.person) continue;
    if (other.codingGroup && hasModelRoom(other.room, run.maker === "gpt" ? "claude" : "gpt", true, started)) continue;
    // An engineer losing a race may only have lost the last helper place. Still try other roles.
    if (full && run.maker === "claude" && run.engineer && !other.engineer) continue;
    if (full || !hasModelRoom(run.room, run.maker, other.engineer, started)) line.splice(i, 1);
  }
}

export function gaveSlot(memory: RunSlotMemory, run: ReturnType<typeof takeNextForSlot>) {
  memory.resting.delete(run.id);
  if (run.longestWait) memory.given.clear();
  else memory.given.add(run.id);
}

/** A run that could not start rests for 5 seconds, then 10, up to 60. What a person asked for never rests. */
export function passOver(memory: RunSlotMemory, run: RunWaitingForSlot) {
  if (run.person) return;
  const now = Date.now(), times = (memory.resting.get(run.id)?.times ?? 0) + 1;
  for (const [id, { until }] of memory.resting) if (until < now - 120_000) memory.resting.delete(id);
  memory.resting.set(run.id, { issueId: run.issueId, times, until: now + Math.min(5_000 * 2 ** (times - 1), 60_000) });
}
