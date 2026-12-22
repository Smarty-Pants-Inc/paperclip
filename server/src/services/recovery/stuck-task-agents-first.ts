/**
 * A stuck task goes to agents first; a person's card for it comes last.
 *
 * "Stuck" is what the attention feed already calls it: a blocked task whose
 * blocker graph needs attention, one that Paperclip itself (not an agent)
 * handed to the board, one that a recovery hold keeps for the board, or a
 * review with no way forward. Before this module each of those became a
 * person's card at once, also when it cleared by itself minutes later.
 *
 * Two settings. The quiet period holds the card back for STUCK_TASK_PERSON_MS
 * from the first stop. Agents first uses that time to ask the task's agents.
 *
 * To ask, this module sets the ordinary task watchdog (task-watchdogs.ts) on such a
 * task for one agent at a time: its assignee, then up the reporting chain. The
 * watchdog's own review task, mandate, scope checks and wake do the work. A
 * person's card is due only when no agent in the chain is left, never before
 * the task was stuck for STUCK_TASK_PERSON_MS without a break, and at
 * STUCK_TASK_LIMIT_MS at the latest.
 *
 * The clock belongs to the stoppage. A restart that fails again does not reset
 * it, so a task that falls over every ten minutes still reaches a person. The
 * stoppage ends when a run succeeds and the task is no longer stuck, when the
 * task is closed, or when it kept going for STUCK_TASK_GOING_MS.
 *
 * State lives in the watchdog row: `waiting` (stuck, nobody asked yet),
 * `active` (an agent is asked), `person` (the card is due), `disabled`
 * (cleared). Each step is also an activity row on the task, so an agent sees
 * it from the first pass and a count needs no feed access.
 *
 * A question, an approval, a sign-in, a permission and a block that an agent
 * declared are a person's move already. They never enter here.
 */
import { and, desc, eq, gte, inArray, isNotNull, isNull, ne, notInArray, or, sql } from "drizzle-orm";
import { activityLog, agents, agentWakeupRequests, approvals, heartbeatRuns, issueApprovals, issueRecoveryActions, issueRecoveryFullPasses, issueThreadInteractions,
  issueWatchdogs, issues, statusDecisions, type Db } from "@paperclipai/db";
import { evaluateAgentInvokability } from "../agent-invokability.js";
import { persistActivity, publishActivity, type ActivityPublication } from "../activity-log.js";
import { terminalBlockerRequiresAttention } from "../attention-source-eligibility.js";
import { notifyIssueRecovery } from "../issue-recovery-notifications.js";
import { attentionIssueCondition } from "../issue-visibility.js";
import { issueService } from "../issues.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { NATIVE_TOOL_CALL_LIMIT_EXHAUSTED_CODE } from "../native-runtime/native-tool-call-limit.js";
import { PROVIDER_POLICY_REFUSAL } from "../native-runtime/native-provider-failure.js";
import { parseIssueExecutionState } from "../issue-execution-policy.js";
import { hasLivePathForIssue } from "../task-watchdogs.js";
import { isProspectiveBlockedTransition } from "../routable-blocked.js";
import { TASK_WATCHDOG_ORIGIN_KIND } from "../task-watchdog-scope.js";
import { STUCK_TASK_INSTRUCTIONS } from "./stuck-task-instructions.js";

/** Most stuck tasks clear by themselves in this time; no agent is asked before. */
export const STUCK_TASK_FIRST_ASK_MS = 10 * 60_000;
/** One agent's time, once its review task has no run or wake left. */
export const STUCK_TASK_AGENT_MS = 30 * 60_000;
/** No person's card before the task was stuck this long without a break. */
export const STUCK_TASK_PERSON_MS = 30 * 60_000;
/** The card is due at this age, whatever the agents still do. */
export const STUCK_TASK_LIMIT_MS = 2 * 60 * 60_000;
/** A task that kept going this long is over its stoppage, whatever its runs said. */
export const STUCK_TASK_GOING_MS = 30 * 60_000;
/** After this silence the feed stops trusting the passes and shows every card as before. */
const STUCK_TASK_PASS_DEAD_MS = 30 * 60_000;
const PASS_INTERVAL_MS = 60_000;
/** Time alone can end a wait, with no write to signal it. A pass runs at least this often while the quiet period is on. */
const QUIET_RECHECK_MS = 5 * 60_000;

export const STUCK_TASK_STARTED = "issue.stuck_started";
export const STUCK_TASK_AGENT_ASKED = "issue.stuck_agent_asked";
export const STUCK_TASK_MOVING = "issue.stuck_moving";
export const STUCK_TASK_AGAIN = "issue.stuck_again";
export const STUCK_TASK_PERSON_ASKED = "issue.stuck_person_asked";
export const STUCK_TASK_CLEARED = "issue.stuck_cleared";

/** Blocks Paperclip writes itself after its own retries. Every other board block was declared by an agent or a person. */
const PLATFORM_BLOCK_REASONS = ["native_run_failed_continuation_exhausted", "native_provider_overloaded_exhausted",
  "native_provider_model_rejected", PROVIDER_POLICY_REFUSAL, NATIVE_TOOL_CALL_LIMIT_EXHAUSTED_CODE];

/** Board holds that only a person can settle, or that end at a known time. */
const PERSON_HOLD_CAUSES = ["configuration_incomplete", "ownership_owner_unprovable", "provider_quota", "native_provider_usage_limit"];

type Watchdog = typeof issueWatchdogs.$inferSelect;
type BlockedRow = Pick<typeof issues.$inferSelect, "id" | "status" | "assigneeAgentId" | "updatedAt">
  & Partial<Pick<typeof issues.$inferSelect, "unblockDescriptor" | "blockedTransitionAt">>;

/** An agent or a person said that a person must act. The caller leaves out the blocks Paperclip wrote itself. */
const namesAPerson = (row: Pick<BlockedRow, "unblockDescriptor"> | undefined) =>
  row?.unblockDescriptor?.owner === "board" || Boolean(row?.unblockDescriptor && typeof row.unblockDescriptor.owner === "object"
    && "userId" in row.unblockDescriptor.owner);

const isOurs = (row: Pick<Watchdog, "instructions">) => row.instructions === STUCK_TASK_INSTRUCTIONS;

/** Which of these tasks are blocked by Paperclip's own hand-over to the board. */
export async function platformBlockedIssueIds(db: Db, companyId: string, rows: readonly BlockedRow[]): Promise<Set<string>> {
  const ids = rows.filter(row => row.unblockDescriptor?.owner === "board" && isProspectiveBlockedTransition(row)).map(row => row.id);
  if (!ids.length) return new Set();
  const found = await db.select({ id: issues.id }).from(issues)
    .innerJoin(statusDecisions, and(eq(statusDecisions.companyId, issues.companyId), eq(statusDecisions.id, issues.lastStatusDecisionId)))
    .where(and(eq(issues.companyId, companyId), inArray(issues.id, ids), inArray(statusDecisions.reasonCode, PLATFORM_BLOCK_REASONS)));
  return new Set(found.map(row => row.id));
}

type StuckTaskRecords = Array<Pick<Watchdog, "issueId" | "status" | "instructions" | "createdAt">>;

/** The open watchdogs of a company, this rule's and others, or null when the feed must show every card as before: no
 * pass has run for STUCK_TASK_PASS_DEAD_MS. A pass leaves its mark only while the quiet period is on, so the feed needs
 * no setting. A feed read starts this beside its other reads. */
export async function readStuckTaskRecords(db: Db, companyId: string): Promise<StuckTaskRecords | null> {
  const [records, [alive]] = await Promise.all([
    db.select({ issueId: issueWatchdogs.issueId, status: issueWatchdogs.status, instructions: issueWatchdogs.instructions,
      createdAt: issueWatchdogs.createdAt }).from(issueWatchdogs).where(and(eq(issueWatchdogs.companyId, companyId),
        inArray(issueWatchdogs.status, ["waiting", "active", "person"]))),
    db.select({ startedAt: issueRecoveryFullPasses.startedAt }).from(issueRecoveryFullPasses).where(and(
      eq(issueRecoveryFullPasses.companyId, companyId), eq(issueRecoveryFullPasses.queue, DELIVERY_QUEUES.stuckTasks),
      gte(issueRecoveryFullPasses.startedAt, new Date(Date.now() - STUCK_TASK_PASS_DEAD_MS)))),
  ]);
  return alive ? records : null;
}

/** The feed's side of the rule. With the quiet period off every card shows as before. */
export async function loadStuckTaskGate(db: Db, companyId: string, records: StuckTaskRecords | null, blocked: readonly BlockedRow[],
  reviews: ReadonlyArray<Pick<BlockedRow, "id" | "assigneeAgentId" | "updatedAt">>, now = Date.now()) {
  const handed = new Map(records?.filter(row => row.status === "person" && isOurs(row)).map(row => [row.issueId, row.createdAt]));
  // A watchdog that a person or an agent set already asks its own agent. Its task's card shows as before.
  const watchedByOthers = new Set(records?.filter(row => !isOurs(row)).map(row => row.issueId));
  const taskOf = new Map<string, Pick<BlockedRow, "id" | "assigneeAgentId" | "updatedAt" | "unblockDescriptor">>(
    [...blocked, ...reviews].map(row => [row.id, row]));
  const platform = records ? await platformBlockedIssueIds(db, companyId, blocked) : new Set<string>();
  const showsAsBefore = (issueId: string) => handed.has(issueId) || watchedByOthers.has(issueId)
    || !platform.has(issueId) && namesAPerson(taskOf.get(issueId));
  const personDue = (issueId: string, terminalId?: string | null) => {
    if (!records || showsAsBefore(issueId) || terminalId && showsAsBefore(terminalId)) return true;
    // No pass keeps a record for a task without an agent: there is nobody to ask, so only its age counts.
    const task = taskOf.get(issueId);
    return Boolean(task && !task.assigneeAgentId && now - task.updatedAt.getTime() >= STUCK_TASK_PERSON_MS);
  };
  return {
    on: records !== null,
    /** Since when a task handed to a person is stuck: the time its card shows. Null for every other card. */
    stuckSince: (issueId: string, terminalId?: string | null) => handed.get(issueId) ?? (terminalId ? handed.get(terminalId) : null) ?? null,
    /** The task, or the blocker it waits on, was handed to a person. */
    personDue,
    /** A block an agent or a person declared shows at once; one Paperclip wrote waits. */
    ownerCardDue: (issueId: string) => !platform.has(issueId) || personDue(issueId),
    handedToPerson: (issueId: string) => handed.has(issueId),
  };
}

const stuckRows = (companyId: string, issueId: string, actions: string[]) => and(eq(activityLog.companyId, companyId),
  eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issueId), inArray(activityLog.action, actions));

export function stuckTaskAgentsFirst(db: Db, deps: { settings(): Promise<{ enabled: boolean; askAgents: boolean }>; now?: () => Date }) {
  const now = () => deps.now?.() ?? new Date();

  /** The stuck tasks of a company, each by the task an agent can act on. */
  async function readStuck(companyId: string) {
    const svc = issueService(db);
    const reviews = await stalledReviewIds(companyId);
    const roots = await svc.listBlockerAttentionRoots(companyId, { status: "blocked" });
    if (!roots.length) return reviews;
    const attention = await svc.listBlockerAttention(companyId, roots);
    const rows: BlockedRow[] = await db.select({ id: issues.id, status: issues.status, assigneeAgentId: issues.assigneeAgentId,
      updatedAt: issues.updatedAt, unblockDescriptor: issues.unblockDescriptor, blockedTransitionAt: issues.blockedTransitionAt })
      .from(issues).where(and(eq(issues.companyId, companyId), inArray(issues.id, roots.map(root => root.id)), attentionIssueCondition(false)));
    const platform = await platformBlockedIssueIds(db, companyId, rows);
    const terminals = [...attention.values()].flatMap(state => state.terminalBlockerIssueId ?? []);
    const waitsOnPerson = await personMoves(companyId, [...new Set([...rows.map(row => row.id), ...terminals])]);
    for (const row of rows) if (!platform.has(row.id) && namesAPerson(row)) waitsOnPerson.add(row.id);
    const boardHeld = await boardHeldIssueIds(companyId, rows.map(row => row.id));
    const stuck = new Map<string, string>(reviews);
    for (const row of rows) {
      const state = attention.get(row.id);
      // Neither the task a person must act on nor a task that only waits for it is the agents' to move.
      if (waitsOnPerson.has(row.id) || waitsOnPerson.has(state?.terminalBlockerIssueId ?? row.id)) continue;
      if (terminalBlockerRequiresAttention(state)) stuck.set(state.terminalBlockerIssueId ?? row.id, state.state);
      else if (boardHeld.has(row.id) && state?.state === "covered" && !state.unresolvedBlockerCount) stuck.set(row.id, "board_hold");
    }
    return actionable(companyId, stuck, rows.filter(row => !waitsOnPerson.has(row.id)), attention);
  }

  /** A terminal blocker that is closed, parked or a person's cannot take a review: ask about each task that waits on it. */
  async function actionable(companyId: string, stuck: Map<string, string>, rows: readonly BlockedRow[],
    attention: Awaited<ReturnType<ReturnType<typeof issueService>["listBlockerAttention"]>>) {
    if (!stuck.size) return stuck;
    const open = new Set((await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId),
      inArray(issues.id, [...stuck.keys()]), notInArray(issues.status, ["done", "cancelled"]), attentionIssueCondition(false),
      sql`${issues.assigneeAgentId} is not null`, sql`${issues.originKind} <> ${TASK_WATCHDOG_ORIGIN_KIND}`))).map(row => row.id));
    const result = new Map<string, string>();
    for (const [id, state] of stuck) {
      if (open.has(id)) { result.set(id, state); continue; }
      for (const row of rows) {
        if (row.assigneeAgentId && row.id !== id && attention.get(row.id)?.terminalBlockerIssueId === id) result.set(row.id, state);
      }
    }
    return result;
  }

  /** Tasks held for the board that an agent could move. A sign-in, a stop to confirm and a usage limit are not. */
  async function boardHeldIssueIds(companyId: string, issueIds: string[]) {
    if (!issueIds.length) return new Set<string>();
    const rows = await db.select({ id: issueRecoveryActions.sourceIssueId }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, companyId), inArray(issueRecoveryActions.sourceIssueId, issueIds),
      sql`${issueRecoveryActions.status} in ('active', 'escalated')`, eq(issueRecoveryActions.ownerType, "board"),
      notInArray(issueRecoveryActions.cause, PERSON_HOLD_CAUSES)));
    return new Set(rows.map(row => row.id));
  }

  /** Reviews held by an agent with no reviewer, question, check, run or wake behind them. */
  async function stalledReviewIds(companyId: string) {
    const rows = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.status, "in_review"),
      isNotNull(issues.assigneeAgentId), isNull(issues.assigneeUserId), attentionIssueCondition(false),
      ne(issues.originKind, TASK_WATCHDOG_ORIGIN_KIND)));
    if (!rows.length) return new Map<string, string>();
    const attention = await issueService(db).listReviewAttention(companyId, rows);
    const stalled = rows.filter(row => attention.get(row.id)?.state === "stalled").map(row => row.id);
    const waitsOnPerson = await personMoves(companyId, stalled);
    return new Map(stalled.filter(id => !waitsOnPerson.has(id)).map(id => [id, "stalled_review"]));
  }

  async function personMoves(companyId: string, issueIds: string[], reader: Db = db) {
    if (!issueIds.length) return new Set<string>();
    const [questions, decisions] = await Promise.all([
      reader.select({ id: issueThreadInteractions.issueId }).from(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, companyId),
        inArray(issueThreadInteractions.issueId, issueIds), eq(issueThreadInteractions.status, "pending"))),
      reader.select({ id: issueApprovals.issueId }).from(issueApprovals).innerJoin(approvals, eq(approvals.id, issueApprovals.approvalId))
        .where(and(eq(issueApprovals.companyId, companyId), inArray(issueApprovals.issueId, issueIds),
          inArray(approvals.status, ["pending", "revision_requested"]))),
    ]);
    return new Set([...questions, ...decisions].map(row => row.id));
  }

  /** The assignee, then its reporting chain. A private task stays with its assignee. */
  async function agentChain(tx: Db, companyId: string, issueId: string) {
    const [issue] = await tx.select({ assigneeAgentId: issues.assigneeAgentId, visibility: issues.visibility }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    const company = await tx.select({ id: agents.id, companyId: agents.companyId, name: agents.name, reportsTo: agents.reportsTo,
      status: agents.status }).from(agents).where(eq(agents.companyId, companyId));
    const byId = new Map(company.map(agent => [agent.id, agent]));
    const chain: string[] = [];
    const seen = new Set<string>();
    for (let id = issue?.assigneeAgentId ?? null; id && !seen.has(id); id = byId.get(id)?.reportsTo ?? null) {
      seen.add(id);
      const agent = byId.get(id);
      if (agent && evaluateAgentInvokability(agent, company).invokable) chain.push(id);
      if (issue?.visibility === "private") break;
    }
    return chain;
  }

  /** Whether the asked agent is done with its review task, or let its time pass with nothing running. */
  async function agentIsThrough(tx: Db, row: Watchdog, askedAt: number, at: number) {
    if (!row.watchdogIssueId) return at - askedAt >= STUCK_TASK_AGENT_MS;
    const [review] = await tx.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId }).from(issues)
      .where(and(eq(issues.companyId, row.companyId), eq(issues.id, row.watchdogIssueId)));
    // Before the watchdog's own pass reopens the review for this agent, its old status says nothing.
    if (!review || review.assigneeAgentId !== row.watchdogAgentId || !row.lastObservedFingerprint) return at - askedAt >= STUCK_TASK_AGENT_MS;
    if (await reviewIsHeld(tx, row)) return false;
    if (["done", "cancelled", "blocked"].includes(review.status)) return true;
    return at - askedAt >= STUCK_TASK_AGENT_MS;
  }

  /** The review has a run, a wake or a check of its own, or it waits for a person. Then it is neither passed over nor closed. */
  async function reviewIsHeld(tx: Db, row: Watchdog) {
    if (!row.watchdogIssueId) return false;
    const [review] = await tx.select({ id: issues.id, status: issues.status, assigneeAgentId: issues.assigneeAgentId, updatedAt: issues.updatedAt,
      assigneeUserId: issues.assigneeUserId, executionState: issues.executionState, monitorNextCheckAt: issues.monitorNextCheckAt,
      unblockDescriptor: issues.unblockDescriptor, blockedTransitionAt: issues.blockedTransitionAt }).from(issues)
      .where(and(eq(issues.companyId, row.companyId), eq(issues.id, row.watchdogIssueId)));
    if (!review || ["done", "cancelled"].includes(review.status)) return false;
    if (review.assigneeUserId || parseIssueExecutionState(review.executionState)?.status === "pending") return true;
    if (review.status !== "blocked" && review.monitorNextCheckAt && review.monitorNextCheckAt.getTime() > now().getTime()) return true;
    if (review.status === "blocked" && namesAPerson(review) && !(await platformBlockedIssueIds(tx, row.companyId, [review])).has(review.id)) return true;
    if ((await personMoves(row.companyId, [review.id], tx)).has(review.id)) return true;
    return hasLivePathForIssue(tx, row.companyId, review.id);
  }

  /** Give the row back. A watchdog that someone had switched off before keeps its own settings. */
  async function retire(tx: Db, row: Watchdog, at: Date) {
    const [started] = await tx.select({ details: activityLog.details }).from(activityLog).where(stuckRows(row.companyId, row.issueId, [STUCK_TASK_STARTED]))
      .orderBy(desc(activityLog.createdAt)).limit(1);
    const before = started?.details?.replaced as { watchdogAgentId: string; instructions: string | null; createdAt: string } | undefined;
    await tx.update(issueWatchdogs).set({ status: "disabled", updatedAt: at, ...(before ? { watchdogAgentId: before.watchdogAgentId,
      instructions: before.instructions, createdAt: new Date(before.createdAt) } : {}) }).where(and(eq(issueWatchdogs.id, row.id),
      eq(issueWatchdogs.instructions, STUCK_TASK_INSTRUCTIONS)));
  }

  /** One locked step for one task. Two servers never take the same step twice. */
  async function step(companyId: string, issueId: string, state: string | null, askAgents: boolean, publications: ActivityPublication[]): Promise<number | null> {
    return db.transaction(async transaction => {
      const tx = transaction as unknown as Db;
      await tx.execute(sql`select pg_advisory_xact_lock(hashtext(${`stuck-task:${issueId}`}))`);
      const [row] = await tx.select().from(issueWatchdogs).where(and(eq(issueWatchdogs.companyId, companyId), eq(issueWatchdogs.issueId, issueId))).for("update");
      const open = row && row.status !== "disabled" && isOurs(row);
      if (row && row.status !== "disabled" && !open) return null;
      const at = now();
      const record = async (action: string, details: Record<string, unknown>, agentId: string | null = null) => {
        const { publication } = await persistActivity(tx, { companyId, actorType: "system", actorId: "stuck-task", agentId, runId: null,
          action, entityType: "issue", entityId: issueId, details });
        publications.push(publication);
      };
      if (state === null) {
        if (!open) return null;
        const since = await startedAt(tx, companyId, issueId);
        const [last] = await tx.select({ action: activityLog.action, createdAt: activityLog.createdAt }).from(activityLog)
          .where(stuckRows(companyId, issueId, [STUCK_TASK_STARTED, STUCK_TASK_MOVING, STUCK_TASK_AGAIN]))
          .orderBy(desc(activityLog.createdAt)).limit(1);
        if (since && !await stoppageIsOver(tx, companyId, issueId, since)) {
          if (last?.action !== STUCK_TASK_MOVING) {
            await record(STUCK_TASK_MOVING, {});
            return at.getTime() + STUCK_TASK_GOING_MS;
          }
          const over = last.createdAt.getTime() + STUCK_TASK_GOING_MS;
          if (at.getTime() < over) return over;
          // Queued is not going: a full agent or a stopped queue must not end the stoppage.
          if (await waitsForItsRun(tx, companyId, issueId, last.createdAt)) return at.getTime() + PASS_INTERVAL_MS;
        }
        // The agent that moved it may still be finishing its review, and its rights end with this watchdog.
        if (await reviewIsHeld(tx, row)) return at.getTime() + PASS_INTERVAL_MS;
        await retire(tx, row, at);
        await record(STUCK_TASK_CLEARED, { stuckMs: since ? at.getTime() - since.getTime() : null, personAsked: row.status === "person" });
        await closeReview(tx, row);
        return null;
      }
      const chain = await agentChain(tx, companyId, issueId);
      if (!open) {
        const [issue] = await tx.select({ assigneeAgentId: issues.assigneeAgentId }).from(issues)
          .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
        const agentId = chain[0] ?? issue?.assigneeAgentId;
        if (!agentId) return null;
        const fresh = { watchdogAgentId: agentId, instructions: STUCK_TASK_INSTRUCTIONS, status: "waiting", lastObservedFingerprint: null,
          lastObservedStopSnapshot: null, lastReviewedFingerprint: null, lastReviewedStopSnapshot: null, createdAt: at, updatedAt: at };
        const [taken] = await tx.insert(issueWatchdogs).values({ companyId, issueId, ...fresh })
          .onConflictDoUpdate({ target: [issueWatchdogs.companyId, issueWatchdogs.issueId], set: fresh, setWhere: eq(issueWatchdogs.status, "disabled") })
          .returning({ id: issueWatchdogs.id });
        // Someone set a watchdog of their own in this moment. It is theirs.
        if (!taken) return null;
        await record(STUCK_TASK_STARTED, { state, ...(row && !isOurs(row) ? { replaced: { watchdogAgentId: row.watchdogAgentId,
          instructions: row.instructions, createdAt: row.createdAt.toISOString() } } : {}) });
        return at.getTime() + STUCK_TASK_FIRST_ASK_MS;
      }
      const [last] = await tx.select({ action: activityLog.action }).from(activityLog)
        .where(stuckRows(companyId, issueId, [STUCK_TASK_STARTED, STUCK_TASK_MOVING, STUCK_TASK_AGAIN]))
        .orderBy(desc(activityLog.createdAt)).limit(1);
      if (last?.action === STUCK_TASK_MOVING) await record(STUCK_TASK_AGAIN, { state });
      if (row.status === "person") return null;
      const since = (await startedAt(tx, companyId, issueId) ?? row.createdAt).getTime();
      const age = at.getTime() - since;
      if (age < STUCK_TASK_FIRST_ASK_MS) return since + STUCK_TASK_FIRST_ASK_MS;
      const asked = await tx.select({ agentId: activityLog.agentId, createdAt: activityLog.createdAt }).from(activityLog)
        .where(and(stuckRows(companyId, issueId, [STUCK_TASK_AGENT_ASKED]), gte(activityLog.createdAt, new Date(since)))).orderBy(desc(activityLog.createdAt));
      if (age < STUCK_TASK_LIMIT_MS) {
        if (row.status === "active" && asked[0] && !await agentIsThrough(tx, row, asked[0].createdAt.getTime(), at.getTime())) {
          return Math.min(at.getTime() + PASS_INTERVAL_MS, since + STUCK_TASK_LIMIT_MS);
        }
        const next = askAgents ? chain.find(id => !asked.some(entry => entry.agentId === id)) : undefined;
        if (next) {
          await closeReview(tx, row);
          await notifyIssueRecovery(tx, { companyId, issueId });
          // The watchdog's own pass creates or reopens the review task and wakes the agent.
          await tx.update(issueWatchdogs).set({ watchdogAgentId: next, status: "active", lastObservedFingerprint: null,
            lastObservedStopSnapshot: null, lastReviewedFingerprint: null, lastReviewedStopSnapshot: null, updatedAt: at })
            .where(eq(issueWatchdogs.id, row.id));
          await record(STUCK_TASK_AGENT_ASKED, { step: asked.length + 1, of: chain.length, stuckMs: age }, next);
          return at.getTime() + PASS_INTERVAL_MS;
        }
        if (age < STUCK_TASK_PERSON_MS) return since + STUCK_TASK_PERSON_MS;
      }
      await tx.update(issueWatchdogs).set({ status: "person", updatedAt: at }).where(eq(issueWatchdogs.id, row.id));
      await record(STUCK_TASK_PERSON_ASKED, { reason: age >= STUCK_TASK_LIMIT_MS ? "time_limit" : asked.length ? "agents_could_not_move_it"
        : askAgents ? "no_agent" : "agents_not_asked",
        agentsAsked: asked.length, stuckMs: age });
      return null;
    });
  }

  async function startedAt(tx: Db, companyId: string, issueId: string) {
    const [row] = await tx.select({ createdAt: activityLog.createdAt }).from(activityLog)
      .where(stuckRows(companyId, issueId, [STUCK_TASK_STARTED]))
      .orderBy(desc(activityLog.createdAt)).limit(1);
    return row?.createdAt ?? null;
  }

  /** Closed, or a run on it succeeded since it stopped. Asked only while the task is not stuck. */
  async function stoppageIsOver(tx: Db, companyId: string, issueId: string, since: Date) {
    const [issue] = await tx.select({ status: issues.status }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    if (!issue || issue.status === "done" || issue.status === "cancelled") return true;
    const [run] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      or(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId)), eq(heartbeatRuns.status, "succeeded"),
      gte(heartbeatRuns.finishedAt, since))).limit(1);
    return Boolean(run);
  }

  async function waitsForItsRun(tx: Db, companyId: string, issueId: string, since: Date) {
    const mine = or(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId));
    const [started] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), mine, gte(heartbeatRuns.startedAt, since))).limit(1);
    if (started) return false;
    const [queued] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), mine, eq(heartbeatRuns.status, "queued"))).limit(1);
    if (queued) return true;
    const [wake] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "queued"), isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)).limit(1);
    return Boolean(wake);
  }

  /** A review that nobody works on or waits for must not stay open under the task. */
  async function closeReview(tx: Db, row: Watchdog) {
    if (!row.watchdogIssueId || await reviewIsHeld(tx, row)) return;
    const [review] = await tx.select({ status: issues.status }).from(issues)
      .where(and(eq(issues.companyId, row.companyId), eq(issues.id, row.watchdogIssueId)));
    if (!review || ["done", "cancelled"].includes(review.status)) return;
    await issueService(tx).update(row.watchdogIssueId, { status: "cancelled" }, tx);
  }

  /** One pass over a company. Returns when the next one is due, or null while the quiet period is off. */
  async function reconcile(scope: { companyId: string }): Promise<number | null> {
    const { companyId } = scope;
    const { enabled, askAgents } = await deps.settings();
    if (!enabled) {
      // Switched off: the feed goes back to every card, and the watchdogs this rule set stop asking.
      await db.delete(issueRecoveryFullPasses).where(and(eq(issueRecoveryFullPasses.companyId, companyId),
        eq(issueRecoveryFullPasses.queue, DELIVERY_QUEUES.stuckTasks)));
      const ours = await db.select().from(issueWatchdogs).where(and(eq(issueWatchdogs.companyId, companyId),
        eq(issueWatchdogs.instructions, STUCK_TASK_INSTRUCTIONS), ne(issueWatchdogs.status, "disabled")));
      for (const row of ours) await retire(db, row, now());
      return null;
    }
    const watched = (await db.select().from(issueWatchdogs).where(and(eq(issueWatchdogs.companyId, companyId),
      inArray(issueWatchdogs.status, ["waiting", "active", "person"])))).filter(isOurs);
    const stuck = await readStuck(companyId);
    const publications: ActivityPublication[] = [];
    let next: number | null = null;
    for (const issueId of new Set([...stuck.keys(), ...watched.map(row => row.issueId)])) {
      const due = await step(companyId, issueId, stuck.get(issueId) ?? null, askAgents, publications);
      if (due !== null) next = next === null ? due : Math.min(next, due);
    }
    for (const publication of publications) publishActivity(publication);
    await db.execute(sql`insert into issue_recovery_full_passes (company_id, queue, started_at)
      values (${companyId}::uuid, ${DELIVERY_QUEUES.stuckTasks}, now())
      on conflict (company_id, queue) do update set started_at = excluded.started_at`);
    const quiet = now().getTime() + QUIET_RECHECK_MS;
    return next === null ? quiet : Math.min(next, quiet);
  }

  return { reconcile };
}
