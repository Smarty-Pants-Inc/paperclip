import { agents, companies, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { and, eq, gte, or, sql } from "drizzle-orm";
import { logger } from "../../middleware/logger.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { canonicalExecutionUuid } from "../execution-identity.js";
import { savedBehindRunSql, turnOriginSql } from "./queued-run-line.js";
import { reservedRunSql, serverRunHasRoomSql, serverRunLimit } from "./run-slot-admission.js";
import { maxConcurrentRunsSql } from "./timer-policy.js";

/** How long the line waits for the answer of a run it gave a place to. */
export const RUN_SLOT_ANSWER_MS = 2_000;

let wrongValue: string | undefined;
/** PAPERCLIP_RUN_SLOTS_BY_PRIORITY: every how many places one goes to the run that has waited longest. Null, and places go
 * as they do without the setting, for anything but a whole number from 1. */
export function runSlotsByPriority(): number | null {
  const value = process.env.PAPERCLIP_RUN_SLOTS_BY_PRIORITY?.trim() ?? "";
  if (/^[1-9]\d{0,5}$/.test(value)) return Number(value);
  if (!["", "off", wrongValue].includes(value)) {
    wrongValue = value;
    logger.warn("PAPERCLIP_RUN_SLOTS_BY_PRIORITY is not a whole number from 1; free run slots do not go by priority");
  }
  return null;
}

/** The same in a process that starts runs; null, too, while nothing limits its places. */
export function runSlotShare(): number | null {
  const share = runSlotsByPriority();
  const limited = serverRunLimit() !== null
    || (crossProcessWorkEnabled() && process.env.PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS !== undefined);
  return limited ? share : null;
}

type Area = { tasks: string[]; projects: string[]; agents: string[]; keep: number };
let areasRead: { value: string; areas: Area[] } | undefined;
/** PAPERCLIP_RUN_SLOTS_AREAS: `[{"tasks":[ids],"projects":[ids],"agents":[ids],"keep":5}, ...]`, the areas of work in the
 * order in which they go within one priority. While fewer than `keep` runs of an area are at work, its next one goes first,
 * unless its priority is low. */
function runSlotAreas(): Area[] {
  const value = process.env.PAPERCLIP_RUN_SLOTS_AREAS?.trim() || "[]";
  if (areasRead?.value === value) return areasRead.areas;
  areasRead = { value, areas: [] };
  try {
    areasRead.areas = (JSON.parse(value) as Partial<Area>[]).map(({ tasks = [], projects = [], agents: workers = [], keep = 0 }) =>
      ({ tasks: tasks.map(id => id.toLowerCase()), projects: projects.map(id => id.toLowerCase()), agents: workers.map(id => id.toLowerCase()), keep }));
  } catch {
    logger.warn("PAPERCLIP_RUN_SLOTS_AREAS cannot be read; free run slots go by priority and waiting time alone");
  }
  return areasRead.areas;
}

/** The task's area, else its project's, else the agent's, else after all areas. */
function areaOf(run: { issueId: string | null; projectId: string | null; agentId: string }) {
  const areas = runSlotAreas(), named = [areas.findIndex(area => run.issueId !== null && area.tasks.includes(run.issueId)),
    areas.findIndex(area => run.projectId !== null && area.projects.includes(run.projectId)), areas.findIndex(area => area.agents.includes(run.agentId))];
  return named.find(at => at >= 0) ?? areas.length;
}

/** What one process remembers from one free place to the next: the runs it gave places to since the longest wait had its
 * turn (`oldestAsked`: it is having it), the agents that kept the line waiting, how many claims are open and how many of them hang, and the runs that rest. */
type RunSlotMemory = { given: Set<string>; oldestAsked: boolean; claims: number; hanging: number; slow: Set<string>; resting: Map<string, { issueId: string | null; times: number; until: number }> };
const memories = new WeakMap<Db, RunSlotMemory>();
export function runSlotMemory(db: Db): RunSlotMemory {
  let memory = memories.get(db);
  if (!memory) memories.set(db, memory = { given: new Set(), oldestAsked: false, claims: 0, hanging: 0, slow: new Set(), resting: new Map() });
  return memory;
}

/** Once two claims hang, no more than four are open at a time: each holds a connection that the pages need, too. */
export function tooManyClaimsHang(memory: RunSlotMemory) {
  return memory.hanging >= 2 && memory.claims >= 4;
}

const itsTask = () => and(eq(issues.companyId, heartbeatRuns.companyId), eq(issues.id, sql`coalesce(${heartbeatRuns.issueId},
  ${heartbeatRuns.nativeIssueId}, ${canonicalExecutionUuid(sql`${heartbeatRuns.contextSnapshot} ->> 'issueId'`)})`));

/** Whether a claim of this run would get an answer now: "gone" when it no longer waits (another look at the line has just
 * started it), "held" while another transaction holds the run, its task or its requests. A claim would hang behind that, on
 * every server that tries, and take a place on each. */
export async function readRunForSlot(db: Db, runId: string): Promise<"free" | "held" | "gone"> {
  const r = heartbeatRuns, ofRun = sql`${r.id} = ${runId} and ${r.status} = 'queued'`;
  const task = sql`select issues.id from ${r} join ${issues} on ${itsTask()} where ${ofRun}`;
  const requests = sql`select wake.id from ${r} join agent_wakeup_requests wake on wake.company_id = ${r.companyId} and wake.run_id = ${r.id} where ${ofRun}`;
  const [row] = await db.execute<{ state: "free" | "held" | "gone" }>(sql`with
    free_run as materialized (select ${r.id} from ${r} where ${ofRun} for update skip locked),
    free_task as materialized (${task} for update of issues skip locked),
    free_requests as materialized (${requests} for update of wake skip locked)
    select case when not exists (select 1 from ${r} where ${ofRun}) then 'gone' when (select count(*) from free_run) = 0
      or (select count(*) from free_task) < (select count(*) from (${task}) every_task)
      or (select count(*) from free_requests) < (select count(*) from (${requests}) every_request) then 'held' else 'free' end as state`);
  return row!.state;
}

/** Every run that waits for a place, longest wait first, in one read. While the server is full only reserved runs come
 * back, and only those of `agentId` when one is given. */
export async function readRunsWaitingForSlot(db: Db, { agentId, cutoff }: { agentId?: string; cutoff: Date | null }) {
  const r = heartbeatRuns, i = issues, limit = serverRunLimit();
  const rows = await db.select({
    id: r.id, companyId: r.companyId, agentId: r.agentId, issueId: i.id, projectId: i.projectId, priority: i.priority,
    reserved: reservedRunSql(), turn: turnOriginSql(sql`${r.companyId}`, sql`${r.id}`),
    createdAt: r.createdAt, saved: savedBehindRunSql(),
    // A run that was put back in line after its start goes on, too.
    again: sql<boolean>`(${r.startedAt} is not null or coalesce(${r.processLossRetryCount}, 0) > 0 or coalesce(${r.continuationAttempt}, 0) > 0)`,
    // How many more runs its agent can take now; none while the agent may not work.
    agentRoom: sql<number>`(case when ${agents.lifecycleState} = 'ready'
        and ${agents.status} not in ('paused', 'terminated', 'pending_approval') then ${maxConcurrentRunsSql()}
      - (select count(*) from heartbeat_runs busy where busy.agent_id = ${r.agentId} and busy.status = 'running') else 0 end)::int`,
  }).from(r)
    .innerJoin(companies, eq(companies.id, r.companyId))
    .innerJoin(agents, and(eq(agents.id, r.agentId), eq(agents.companyId, r.companyId)))
    .leftJoin(i, itsTask())
    .where(and(sql`${r.status} = 'queued'`, eq(companies.status, "active"), cutoff ? gte(r.createdAt, cutoff) : undefined,
      limit === null ? undefined : or(serverRunHasRoomSql(limit),
        and(agentId ? eq(r.agentId, agentId) : undefined, reservedRunSql()))))
    .orderBy(r.createdAt, r.id);
  return rows.map(({ turn, again, saved, createdAt, ...run }) => {
    const asked = [turn.asked, saved].filter(at => at !== null).map(Number);
    // Her own hour counts, not the hour of an older run that her word joined or waits behind.
    return { ...run, person: asked.length > 0, askedAt: Math.min(...asked) || createdAt.getTime(), goesOn: turn.goesOn || again };
  });
}
type RunWaitingForSlot = Awaited<ReturnType<typeof readRunsWaitingForSlot>>[number];

const priorityRank = (priority: string | null) => priority === "critical" ? 1 : priority === "high" ? 2 : priority === "low" ? 4 : 3;

/** The line at a free place: what a person asked for, then by the task's priority, then by its area, then a turn that
 * goes on, then the longest wait. Among persons who asked first counts alone, but the agent that asks (`agentId`, its
 * turn has just ended) goes on with what a person asked of it meanwhile. `waiting` comes longest wait first. */
export async function lineUpForSlots(db: Db, waiting: RunWaitingForSlot[], agentId?: string) {
  const line = waiting.map((run, age) => ({ ...run, age, checked: false, area: areaOf(run), rank: run.person ? 0 : priorityRank(run.priority) }))
    .sort((a, b) => a.rank - b.rank || (a.person ? Number(b.agentId === agentId) - Number(a.agentId === agentId) || a.askedAt - b.askedAt
      : a.area - b.area || Number(b.goesOn) - Number(a.goesOn)) || a.age - b.age);
  // How many runs each area that keeps places still lacks.
  const lacks = runSlotAreas().map(area => area.keep);
  if (line.some(run => lacks[run.area]! > 0)) {
    for (const run of await db.select({ agentId: heartbeatRuns.agentId, issueId: issues.id, projectId: issues.projectId }).from(heartbeatRuns)
      .leftJoin(issues, itsTask()).where(sql`${heartbeatRuns.status} = 'running'`)) lacks[areaOf(run)]! -= 1;
  }
  return { line, lacks };
}
type SlotLine = Awaited<ReturnType<typeof lineUpForSlots>>;

/** Takes the next run out of the line. Every `share`th place given goes to the longest wait, whoever took the others. */
export function takeNextForSlot({ line, lacks }: SlotLine, memory: RunSlotMemory, share: number) {
  const longestWait = !memory.oldestAsked && memory.given.size >= share - 1;
  const next = longestWait ? line.reduce((oldest, run) => run.age < oldest.age ? run : oldest)
    : line[0]!.person ? line[0]! : line.find(run => lacks[run.area]! > 0 && run.rank < 4) ?? line[0]!;
  line.splice(line.indexOf(next), 1);
  return { ...next, longestWait };
}

export function gaveSlot({ lacks }: SlotLine, memory: RunSlotMemory, run: ReturnType<typeof takeNextForSlot>) {
  memory.resting.delete(run.id);
  lacks[run.area]! -= 1;
  if (run.longestWait) memory.given.clear();
  else memory.given.add(run.id);
}

/** Takes a run that could not start out of the line, for 5 seconds, then 10, up to 60. What a person asked for never rests. */
export function passOver(slots: SlotLine, memory: RunSlotMemory, run: RunWaitingForSlot) {
  slots.line = slots.line.filter(({ id }) => id !== run.id);
  if (run.person) return;
  const now = Date.now(), times = (memory.resting.get(run.id)?.times ?? 0) + 1;
  for (const [id, { until }] of memory.resting) if (until < now - 120_000) memory.resting.delete(id);
  memory.resting.set(run.id, { issueId: run.issueId, times, until: now + Math.min(5_000 * 2 ** (times - 1), 60_000) });
}
