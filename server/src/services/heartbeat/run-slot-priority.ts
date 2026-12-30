import { agents, companies, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { and, eq, gte, or, sql } from "drizzle-orm";
import { logger } from "../../middleware/logger.js";
import { canonicalExecutionUuid } from "../execution-identity.js";
import { personOriginRunSql } from "./queued-run-line.js";
import { reservedRunSql, serverRunHasRoomSql, serverRunLimit } from "./run-slot-admission.js";
import { maxConcurrentRunsSql } from "./timer-policy.js";

/** PAPERCLIP_RUN_SLOTS_BY_PRIORITY: every how many places one goes to the run that has waited longest. Anything but a
 * whole number from 1 leaves the places going as they do without the setting. */
export function runSlotsByPriority(): number | null {
  const value = process.env.PAPERCLIP_RUN_SLOTS_BY_PRIORITY?.trim() ?? "";
  return /^[1-9]\d{0,5}$/.test(value) ? Number(value) : null;
}

type Area = { projects?: string[]; agents?: string[]; keep?: number };
let areasRead: { value: string; areas: Area[] } | undefined;
/** PAPERCLIP_RUN_SLOTS_AREAS: `[{"projects":[ids],"agents":[ids],"keep":5}, ...]`, the areas of work in the order in which
 * they go within one priority. While fewer than `keep` runs of an area are at work, its next one goes first. */
function runSlotAreas(): Area[] {
  const value = process.env.PAPERCLIP_RUN_SLOTS_AREAS?.trim() || "[]";
  if (areasRead?.value === value) return areasRead.areas;
  areasRead = { value, areas: [] };
  try {
    areasRead.areas = (JSON.parse(value) as Area[]).map(({ projects = [], agents: workers = [], keep = 0 }) =>
      ({ projects: projects.map(id => id.toLowerCase()), agents: workers.map(id => id.toLowerCase()), keep }));
  } catch {
    logger.warn("PAPERCLIP_RUN_SLOTS_AREAS cannot be read; free run slots go by priority and waiting time alone");
  }
  return areasRead.areas;
}

/** The project's area, else the agent's, else after all areas. */
function areaOf(run: { projectId: string | null; agentId: string }) {
  const areas = runSlotAreas(), byProject = areas.findIndex(area => run.projectId !== null && area.projects!.includes(run.projectId));
  const at = byProject >= 0 ? byProject : areas.findIndex(area => area.agents!.includes(run.agentId));
  return at >= 0 ? at : areas.length;
}

/** What one process remembers from one free place to the next. `full` counts the refusals for want of a place. */
type RunSlotMemory = { sinceOldest: number; full: number; passedOver: Map<string, { issueId: string | null; times: number; until: number }> };
const memories = new WeakMap<Db, RunSlotMemory>();
export function runSlotMemory(db: Db): RunSlotMemory {
  let memory = memories.get(db);
  if (!memory) memories.set(db, memory = { sinceOldest: 0, full: 0, passedOver: new Map() });
  return memory;
}

const itsTask = () => and(eq(issues.companyId, heartbeatRuns.companyId), eq(issues.id, sql`coalesce(${heartbeatRuns.issueId},
  ${heartbeatRuns.nativeIssueId}, ${canonicalExecutionUuid(sql`${heartbeatRuns.contextSnapshot} ->> 'issueId'`)})`));

/** Every run that waits for a place, longest wait first, in one read. While the server is full only reserved runs come
 * back, and only those of `agentId` when one is given. */
export function readRunsWaitingForSlot(db: Db, { agentId, cutoff }: { agentId?: string; cutoff: Date | null }) {
  const r = heartbeatRuns, i = issues, limit = serverRunLimit();
  return db.select({
    id: r.id, agentId: r.agentId, issueId: i.id, projectId: i.projectId, priority: i.priority, reserved: reservedRunSql(),
    person: sql<boolean>`${personOriginRunSql(sql`${r.companyId}`, sql`${r.id}`)}`,
    // A turn that was cut or not finished and goes on, as the start after a restart tells it (resumeFreshQueuedRunsAtStartup).
    goesOn: sql<boolean>`(${r.startedAt} is not null or ${r.retryOfRunId} is not null
      or coalesce(${r.processLossRetryCount}, 0) > 0 or coalesce(${r.continuationAttempt}, 0) > 0)`,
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
}
type RunWaitingForSlot = Awaited<ReturnType<typeof readRunsWaitingForSlot>>[number];

/** The line at a free place: what a person asked for, then by the task's priority, then by its area, then a turn that
 * goes on, then the longest wait. `waiting` comes longest wait first. */
export async function lineUpForSlots(db: Db, waiting: RunWaitingForSlot[]) {
  const priority = (run: RunWaitingForSlot) => run.priority === "critical" ? 1 : run.priority === "high" ? 2 : run.priority === "low" ? 4 : 3;
  const line = waiting.map((run, age) => ({ ...run, age, rank: run.person ? 0 : priority(run), area: areaOf(run) }))
    .sort((a, b) => a.rank - b.rank || (a.rank && (a.area - b.area || Number(b.goesOn) - Number(a.goesOn))) || a.age - b.age);
  // How many runs each area that keeps places still lacks.
  const lacks = runSlotAreas().map(area => area.keep ?? 0);
  if (line.some(run => lacks[run.area])) {
    for (const run of await db.select({ agentId: heartbeatRuns.agentId, projectId: issues.projectId }).from(heartbeatRuns)
      .leftJoin(issues, itsTask()).where(sql`${heartbeatRuns.status} = 'running'`)) lacks[areaOf(run)]! -= 1;
  }
  return { line, lacks };
}
type SlotLine = Awaited<ReturnType<typeof lineUpForSlots>>;

/** Takes the next run out of the line. Every `share`th place that went by priority goes to the longest wait alone. */
export function takeNextForSlot({ line, lacks }: SlotLine, memory: RunSlotMemory, share: number) {
  const kept = line[0]!.person ? undefined : line.find(run => lacks[run.area]! > 0);
  const next = kept ?? (line[0]!.person || memory.sinceOldest < share - 1 ? line[0]!
    : line.reduce((oldest, run) => run.age < oldest.age ? run : oldest));
  line.splice(line.indexOf(next), 1);
  return { ...next, byPriority: !kept && !next.person };
}

export function gaveSlot({ lacks }: SlotLine, memory: RunSlotMemory, run: ReturnType<typeof takeNextForSlot>, share: number) {
  memory.passedOver.delete(run.id);
  lacks[run.area]! -= 1;
  if (run.byPriority) memory.sinceOldest = memory.sinceOldest >= share - 1 ? 0 : memory.sinceOldest + 1;
}

/** Leaves a run that could not start out of the line for 5 seconds, then 10, up to 60; one that a person asked for, 2. */
export function passOver(memory: RunSlotMemory, run: RunWaitingForSlot) {
  const now = Date.now(), times = (memory.passedOver.get(run.id)?.times ?? 0) + 1;
  for (const [id, { until }] of memory.passedOver) if (until < now - 120_000) memory.passedOver.delete(id);
  memory.passedOver.set(run.id, { issueId: run.issueId, times, until: now + (run.person ? 2_000 : Math.min(5_000 * 2 ** (times - 1), 60_000)) });
}
