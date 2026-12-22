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
 * A task that only waits for a stuck one has a clock too, and nothing more. Its
 * blocker is asked about and handed over. Only when that blocker keeps being
 * replaced, so that none gets old enough, is the waiting task handed over; its
 * card then names the blocker of that moment.
 *
 * While Paperclip has its own next repeat of a task planned, no person is asked
 * before STUCK_TASK_LIMIT_MS: that card would come and go with each repeat.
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
import { activityLog, agents, agentWakeupRequests, approvals, companies, heartbeatRuns, issueApprovals, issueRecoveryActions, issueRecoveryDeferrals, issueRecoveryFullPasses, issueRelations, issueThreadInteractions,
  issueWatchdogs, issues, statusDecisions, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { redactNativeResultText } from "../../redaction.js";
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
import { STUCK_TASK_INSTRUCTIONS, isStuckTaskWatchdog } from "./stuck-task-instructions.js";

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
/** Which server runs the current pass. The proof that a pass finished is a row of its own. */
const PASS_CLAIM = `${DELIVERY_QUEUES.stuckTasks}:claim`;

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

/** This rule's own rows, in SQL. The rule never touches another one, and that task's card shows as before. */
const ownRow = and(eq(issueWatchdogs.instructions, STUCK_TASK_INSTRUCTIONS), isNull(issueWatchdogs.updatedByUserId),
  isNull(issueWatchdogs.updatedByAgentId))!;

/** Which of these tasks are blocked by Paperclip's own hand-over to the board. A request that someone wrote over that
 * block since then, such as a sign-in, is theirs: only the text the saved decision put there counts. */
export async function platformBlockedIssueIds(db: Db, companyId: string, rows: readonly BlockedRow[]): Promise<Set<string>> {
  const ids = rows.filter(row => row.unblockDescriptor?.owner === "board" && isProspectiveBlockedTransition(row)).map(row => row.id);
  if (!ids.length) return new Set();
  const found = await db.select({ id: issues.id, written: sql<string | null>`${statusDecisions.decisionJson}#>>'{unblockDescriptor,action}'` }).from(issues)
    .innerJoin(statusDecisions, and(eq(statusDecisions.companyId, issues.companyId), eq(statusDecisions.id, issues.lastStatusDecisionId)))
    .where(and(eq(issues.companyId, companyId), inArray(issues.id, ids), inArray(statusDecisions.reasonCode, PLATFORM_BLOCK_REASONS)));
  const actionOf = new Map(rows.map(row => [row.id, row.unblockDescriptor?.action]));
  return new Set(found.filter(row => row.written !== null && redactNativeResultText(row.written) === actionOf.get(row.id)).map(row => row.id));
}

type StuckTaskRecords = Array<Pick<Watchdog, "issueId" | "status" | "instructions" | "createdAt" | "updatedByUserId" | "updatedByAgentId">>;

/** The watchdogs of a company that matter to its feed, this rule's open ones and everyone else's, or null when the feed must show every card as before: no
 * pass has run for STUCK_TASK_PASS_DEAD_MS. A pass leaves its mark only while the quiet period is on, so the feed needs
 * no setting. A feed read starts this beside its other reads. */
export async function readStuckTaskRecords(db: Db, companyId: string): Promise<StuckTaskRecords | null> {
  const [records, [alive]] = await Promise.all([
    db.select({ issueId: issueWatchdogs.issueId, status: issueWatchdogs.status, instructions: issueWatchdogs.instructions,
      createdAt: issueWatchdogs.createdAt, updatedByUserId: issueWatchdogs.updatedByUserId, updatedByAgentId: issueWatchdogs.updatedByAgentId })
      .from(issueWatchdogs).where(and(eq(issueWatchdogs.companyId, companyId), sql`(${issueWatchdogs.status} <> 'disabled' or (${ownRow}) is not true)`)),
    db.select({ startedAt: issueRecoveryFullPasses.startedAt }).from(issueRecoveryFullPasses).where(and(
      eq(issueRecoveryFullPasses.companyId, companyId), eq(issueRecoveryFullPasses.queue, DELIVERY_QUEUES.stuckTasks),
      gte(issueRecoveryFullPasses.startedAt, new Date(Date.now() - STUCK_TASK_PASS_DEAD_MS)))),
  ]);
  return alive ? records : null;
}

/** The feed's side of the rule. With the quiet period off every card shows as before. */
export async function loadStuckTaskGate(db: Db, companyId: string, records: StuckTaskRecords | null, blocked: readonly BlockedRow[],
  reviews: ReadonlyArray<Pick<BlockedRow, "id" | "assigneeAgentId" | "updatedAt">>, now = Date.now()) {
  const handed = new Map(records?.filter(row => row.status === "person" && isStuckTaskWatchdog(row)).map(row => [row.issueId, row.createdAt]));
  const watchedByOthers = new Set(records?.filter(row => !isStuckTaskWatchdog(row)).map(row => row.issueId));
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

export function stuckTaskAgentsFirst(db: Db, deps: { settings(reader?: Db): Promise<{ enabled: boolean; askAgents: boolean }>; now?: () => Date }) {
  const now = () => deps.now?.() ?? new Date();

  /** The stuck tasks of a company, each by the task an agent can act on, and the tasks that wait for one of them. */
  async function readStuck(companyId: string): Promise<{ stuck: Map<string, string>; waitsFor: Map<string, string> }> {
    const svc = issueService(db);
    const reviews = await stalledReviewIds(companyId);
    const waitsFor = new Map<string, string>();
    const roots = await svc.listBlockerAttentionRoots(companyId, { status: "blocked" });
    if (!roots.length) return { stuck: reviews, waitsFor };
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
      if (terminalBlockerRequiresAttention(state)) {
        stuck.set(state.terminalBlockerIssueId ?? row.id, state.state);
        waitsFor.set(row.id, state.terminalBlockerIssueId ?? row.id);
      } else if (boardHeld.has(row.id) && state?.state === "covered" && !state.unresolvedBlockerCount) stuck.set(row.id, "board_hold");
    }
    const found = await actionable(companyId, stuck, rows.filter(row => !waitsOnPerson.has(row.id)), attention);
    for (const id of found.keys()) waitsFor.delete(id);
    return { stuck: found, waitsFor };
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
    if (await reviewIsHeld(tx, row)) return false;
    const [review] = await tx.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId }).from(issues)
      .where(and(eq(issues.companyId, row.companyId), eq(issues.id, row.watchdogIssueId)));
    // Before the watchdog's own pass reopens the review for this agent, its old status says nothing.
    if (!review || review.assigneeAgentId && review.assigneeAgentId !== row.watchdogAgentId || !row.lastObservedFingerprint) return at - askedAt >= STUCK_TASK_AGENT_MS;
    if (["done", "cancelled", "blocked"].includes(review.status)) return true;
    return at - askedAt >= STUCK_TASK_AGENT_MS;
  }

  /** Whether the asked agent's review is with a person now: "card" when that person sees a card for it already,
   * "no_card" when nothing in the Inbox shows it, such as a review task assigned to the person as ordinary work. */
  async function reviewWithPerson(tx: Db, row: Watchdog): Promise<"card" | "no_card" | null> {
    if (!row.watchdogIssueId) return null;
    const [review] = await tx.select({ id: issues.id, status: issues.status, assigneeAgentId: issues.assigneeAgentId, updatedAt: issues.updatedAt,
      assigneeUserId: issues.assigneeUserId, executionState: issues.executionState, unblockDescriptor: issues.unblockDescriptor,
      blockedTransitionAt: issues.blockedTransitionAt }).from(issues)
      .where(and(eq(issues.companyId, row.companyId), eq(issues.id, row.watchdogIssueId)));
    if (!review || ["done", "cancelled"].includes(review.status)) return null;
    if ((await personMoves(row.companyId, [review.id], tx)).has(review.id)) return "card";
    const state = parseIssueExecutionState(review.executionState);
    const participant = state?.status === "pending" ? state.currentParticipant : null;
    if (review.status === "in_review" && (review.assigneeUserId || participant?.type === "user")) return "card";
    if (review.status === "blocked" && namesAPerson(review) && isProspectiveBlockedTransition(review)
      && !(await platformBlockedIssueIds(tx, row.companyId, [review])).has(review.id)) return "card";
    return review.assigneeUserId ? "no_card" : null;
  }

  /** The review is with a person, or it has a run, a wake or a check of its own. Then it is neither passed over nor closed. */
  async function reviewIsHeld(tx: Db, row: Watchdog) {
    if (!row.watchdogIssueId) return false;
    if (await reviewWithPerson(tx, row)) return true;
    const [review] = await tx.select({ status: issues.status, monitorNextCheckAt: issues.monitorNextCheckAt,
      executionState: issues.executionState }).from(issues)
      .where(and(eq(issues.companyId, row.companyId), eq(issues.id, row.watchdogIssueId)));
    if (!review || ["done", "cancelled"].includes(review.status)) return false;
    if (parseIssueExecutionState(review.executionState)?.status === "pending") return true;
    if (review.status !== "blocked" && review.monitorNextCheckAt && review.monitorNextCheckAt.getTime() > now().getTime()) return true;
    return hasLivePathForIssue(tx, row.companyId, row.watchdogIssueId);
  }

  /** End this rule's watch on a task. The condition leaves a row alone that someone took over in this moment. */
  async function retire(tx: Db, row: Watchdog, at: Date) {
    await tx.update(issueWatchdogs).set({ status: "disabled", updatedByAgentId: null, updatedByUserId: null, updatedByRunId: null, updatedAt: at })
      .where(and(eq(issueWatchdogs.companyId, row.companyId), eq(issueWatchdogs.id, row.id), ownRow, ne(issueWatchdogs.status, "disabled")));
  }

  /** Whether the quiet period is still on. Until the caller's transaction ends, the clean-up of this company waits for
   * it, so a pass that was under way when the setting went off leaves nothing behind. */
  async function stillOn(tx: Db, companyId: string) {
    await tx.execute(sql`select pg_advisory_xact_lock_shared(hashtext(${`${DELIVERY_QUEUES.stuckTasks}:${companyId}`}))`);
    return (await deps.settings(tx)).enabled;
  }

  /** One locked step for one task. Two servers never take the same step twice. `waitsOn` is the stuck task it waits
   * for, when it is not stuck itself. `lastPassAt` is when the pass before this one began. */
  async function step(companyId: string, issueId: string, state: string | null, waitsOn: string | null, lastPassAt: Date | null,
    askAgents: boolean, publications: ActivityPublication[]): Promise<void> {
    await db.transaction(async transaction => {
      const tx = transaction as unknown as Db;
      await tx.execute(sql`select pg_advisory_xact_lock(hashtext(${`stuck-task:${issueId}`}))`);
      if (!await stillOn(tx, companyId)) return;
      const [row] = await tx.select().from(issueWatchdogs).where(and(eq(issueWatchdogs.companyId, companyId), eq(issueWatchdogs.issueId, issueId))).for("update");
      if (row && !isStuckTaskWatchdog(row)) return;
      const open = row && row.status !== "disabled";
      const at = now();
      const record = async (action: string, details: Record<string, unknown>, agentId: string | null = null) => {
        const { publication } = await persistActivity(tx, { companyId, actorType: "system", actorId: "stuck-task", agentId, runId: null,
          action, entityType: "issue", entityId: issueId, details });
        publications.push(publication);
      };
      if (state === null) {
        if (!open) return;
        const since = await startedAt(tx, companyId, issueId);
        const [last] = await tx.select({ action: activityLog.action, createdAt: activityLog.createdAt, details: activityLog.details }).from(activityLog)
          .where(stuckRows(companyId, issueId, [STUCK_TASK_STARTED, STUCK_TASK_MOVING, STUCK_TASK_AGAIN]))
          .orderBy(desc(activityLog.createdAt)).limit(1);
        // Work that succeeded before the task was last seen stuck did not get it going.
        const seenStuck = last && (last.action === STUCK_TASK_MOVING || !lastPassAt || lastPassAt < last.createdAt) ? last.createdAt : lastPassAt;
        const over = !since || !seenStuck || last?.details?.over === true || await stoppageIsOver(tx, companyId, issueId, seenStuck);
        if (since && !over) {
          if (last?.action !== STUCK_TASK_MOVING) {
            await record(STUCK_TASK_MOVING, {});
            return;
          }
          const over = last.createdAt.getTime() + STUCK_TASK_GOING_MS;
          if (at.getTime() < over) return;
          // Queued is not going: a full agent or a stopped queue must not end the stoppage.
          if (await waitsForItsRun(tx, companyId, issueId, last.createdAt)) return;
        }
        // The agent that moved it may still be finishing its review, and its rights end with this watchdog.
        if (await reviewIsHeld(tx, row)) {
          if (last?.details?.over !== true) await record(STUCK_TASK_MOVING, { over: true });
          return;
        }
        await retire(tx, row, at);
        await record(STUCK_TASK_CLEARED, { stuckMs: since ? at.getTime() - since.getTime() : null, personAsked: row.status === "person" });
        await closeReview(tx, row);
        return;
      }
      const chain = await agentChain(tx, companyId, issueId);
      if (!open) {
        const assigned = await tx.select({ id: issues.id, agentId: issues.assigneeAgentId }).from(issues)
          .where(and(eq(issues.companyId, companyId), inArray(issues.id, waitsOn ? [issueId, waitsOn] : [issueId])));
        const agentOf = (id: string | null) => assigned.find(row => row.id === id)?.agentId;
        // A waiting task's clock asks nobody, so its blocker's agent stands in when it has none.
        const agentId = chain[0] ?? agentOf(issueId) ?? agentOf(waitsOn);
        if (!agentId) return;
        const fresh = { watchdogAgentId: agentId, instructions: STUCK_TASK_INSTRUCTIONS, status: "waiting", lastObservedFingerprint: null,
          lastObservedStopSnapshot: null, lastReviewedFingerprint: null, lastReviewedStopSnapshot: null,
          updatedByAgentId: null, updatedByUserId: null, updatedByRunId: null, createdAt: at, updatedAt: at };
        const [taken] = await tx.insert(issueWatchdogs).values({ companyId, issueId, ...fresh })
          .onConflictDoUpdate({ target: [issueWatchdogs.companyId, issueWatchdogs.issueId], set: fresh, setWhere: and(
            eq(issueWatchdogs.status, "disabled"), ownRow) })
          .returning({ id: issueWatchdogs.id });
        // Someone set a watchdog of their own in this moment. It is theirs.
        if (!taken) return;
        await record(STUCK_TASK_STARTED, { state, ...(waitsOn ? { waitsOn } : {}) });
        return;
      }
      const [last] = await tx.select({ action: activityLog.action }).from(activityLog)
        .where(stuckRows(companyId, issueId, [STUCK_TASK_STARTED, STUCK_TASK_MOVING, STUCK_TASK_AGAIN]))
        .orderBy(desc(activityLog.createdAt)).limit(1);
      // It stopped again since the last pass. Paperclip may only now be planning its next repeat, so no person is asked yet.
      const stoppedAgain = last?.action === STUCK_TASK_MOVING;
      if (stoppedAgain) await record(STUCK_TASK_AGAIN, { state, ...(waitsOn ? { waitsOn } : {}) });
      const since = (await startedAt(tx, companyId, issueId) ?? row.createdAt).getTime();
      const age = at.getTime() - since;
      if (waitsOn) {
        if (row.status === "person" || row.status === "active" && await reviewIsHeld(tx, row)) return;
        if (row.status === "active") {
          // It was asked about itself before. Its blocker's agents are asked now.
          await closeReview(tx, row);
          await tx.update(issueWatchdogs).set({ status: "waiting", updatedAt: at }).where(eq(issueWatchdogs.id, row.id));
        }
        const limit = askAgents ? STUCK_TASK_LIMIT_MS : STUCK_TASK_PERSON_MS;
        if (age < limit || age < STUCK_TASK_LIMIT_MS && (stoppedAgain || await repeatPlanned(tx, companyId, waitsOn, at))) return;
        const [end] = await tx.select({ createdAt: issueWatchdogs.createdAt }).from(issueWatchdogs).where(and(
          eq(issueWatchdogs.companyId, companyId), eq(issueWatchdogs.issueId, waitsOn), ownRow, ne(issueWatchdogs.status, "disabled")));
        // This blocker is old enough itself: its own step in this pass has handed it over, or a person has its review.
        if (end && at.getTime() - end.createdAt.getTime() >= limit) return;
        await tx.update(issueWatchdogs).set({ status: "person", updatedAt: at }).where(eq(issueWatchdogs.id, row.id));
        await record(STUCK_TASK_PERSON_ASKED, { reason: "blocker_keeps_changing", waitsOn, agentsAsked: 0, stuckMs: age });
        return;
      }
      // While a person has the review in hand no other agent is asked, and one card is enough: also when the review
      // got its own card only after the task was handed over. Then the task's card gives way until the review is back.
      const withPerson = row.status === "waiting" ? null : await reviewWithPerson(tx, row);
      if (withPerson === "card") {
        if (row.status === "person") await tx.update(issueWatchdogs).set({ status: "active", updatedAt: at }).where(eq(issueWatchdogs.id, row.id));
        return;
      }
      if (row.status === "person") return;
      const [handedBefore] = await tx.select({ id: activityLog.id }).from(activityLog)
        .where(and(stuckRows(companyId, issueId, [STUCK_TASK_PERSON_ASKED]), gte(activityLog.createdAt, new Date(since)))).limit(1);
      if (handedBefore) {
        // The task's card had given way to the review's. The person gave the review back and the task is still stuck.
        await tx.update(issueWatchdogs).set({ status: "person", updatedAt: at }).where(eq(issueWatchdogs.id, row.id));
        return;
      }
      if (age < STUCK_TASK_FIRST_ASK_MS) return;
      const asked = await tx.select({ agentId: activityLog.agentId, createdAt: activityLog.createdAt }).from(activityLog)
        .where(and(stuckRows(companyId, issueId, [STUCK_TASK_AGENT_ASKED]), gte(activityLog.createdAt, new Date(since)))).orderBy(desc(activityLog.createdAt));
      if (age < STUCK_TASK_LIMIT_MS) {
        if (withPerson === null && row.status === "active" && asked[0] && !await agentIsThrough(tx, row, asked[0].createdAt.getTime(), at.getTime())) {
          return;
        }
        const next = askAgents && withPerson === null ? chain.find(id => !asked.some(entry => entry.agentId === id)) : undefined;
        if (next) {
          await closeReview(tx, row);
          await notifyIssueRecovery(tx, { companyId, issueId });
          // The watchdog's own pass creates or reopens the review task and wakes the agent.
          await tx.update(issueWatchdogs).set({ watchdogAgentId: next, status: "active", lastObservedFingerprint: null,
            lastObservedStopSnapshot: null, lastReviewedFingerprint: null, lastReviewedStopSnapshot: null, updatedAt: at })
            .where(eq(issueWatchdogs.id, row.id));
          await record(STUCK_TASK_AGENT_ASKED, { step: asked.length + 1, of: chain.length, stuckMs: age }, next);
          return;
        }
        if (age < STUCK_TASK_PERSON_MS || stoppedAgain || await repeatPlanned(tx, companyId, issueId, at)) return;
      }
      await tx.update(issueWatchdogs).set({ status: "person", updatedAt: at }).where(eq(issueWatchdogs.id, row.id));
      await record(STUCK_TASK_PERSON_ASKED, { reason: withPerson ? "review_with_person" : age >= STUCK_TASK_LIMIT_MS ? "time_limit" : asked.length ? "agents_could_not_move_it"
        : askAgents ? "no_agent" : "agents_not_asked",
        agentsAsked: asked.length, stuckMs: age });
    });
  }

  /** Whether Paperclip's own sweep has saved when it looks after this task again (assigned-work-sweep.ts). A repeat that
   * is due right now may take a moment to start. */
  async function repeatPlanned(tx: Db, companyId: string, issueId: string, at: Date) {
    const [row] = await tx.select({ dueAt: issueRecoveryDeferrals.dueAt }).from(issueRecoveryDeferrals).where(and(
      eq(issueRecoveryDeferrals.companyId, companyId), eq(issueRecoveryDeferrals.queue, DELIVERY_QUEUES.assignedWorkInvariant),
      eq(issueRecoveryDeferrals.issueId, issueId), gte(issueRecoveryDeferrals.dueAt, new Date(at.getTime() - 2 * PASS_INTERVAL_MS)))).limit(1);
    return Boolean(row);
  }

  async function startedAt(tx: Db, companyId: string, issueId: string) {
    const [row] = await tx.select({ createdAt: activityLog.createdAt }).from(activityLog)
      .where(stuckRows(companyId, issueId, [STUCK_TASK_STARTED]))
      .orderBy(desc(activityLog.createdAt)).limit(1);
    return row?.createdAt ?? null;
  }

  /** Closed, or since then a run on it succeeded or a task it waited for was finished. Asked only while the task is not stuck. */
  async function stoppageIsOver(tx: Db, companyId: string, issueId: string, since: Date) {
    const [issue] = await tx.select({ status: issues.status }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    if (!issue || issue.status === "done" || issue.status === "cancelled") return true;
    const [run] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      or(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId)), eq(heartbeatRuns.status, "succeeded"),
      gte(heartbeatRuns.finishedAt, since))).limit(1);
    if (run) return true;
    const [finished] = await tx.select({ id: issues.id }).from(issueRelations).innerJoin(issues, and(eq(issues.companyId, issueRelations.companyId),
      eq(issues.id, issueRelations.issueId))).where(and(eq(issueRelations.companyId, companyId), eq(issueRelations.relatedIssueId, issueId),
      eq(issueRelations.type, "blocks"), eq(issues.status, "done"), gte(issues.completedAt, since))).limit(1);
    return Boolean(finished);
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

  /** One pass over a company. */
  async function reconcile(scope: { companyId: string }): Promise<void> {
    const { companyId } = scope;
    const { enabled, askAgents } = await deps.settings();
    if (!enabled) return standDown(companyId);
    const begun = new Date();
    const [lastPass] = await db.select({ at: issueRecoveryFullPasses.startedAt }).from(issueRecoveryFullPasses).where(and(
      eq(issueRecoveryFullPasses.companyId, companyId), eq(issueRecoveryFullPasses.queue, DELIVERY_QUEUES.stuckTasks)));
    const watched = (await db.select().from(issueWatchdogs).where(and(eq(issueWatchdogs.companyId, companyId),
      inArray(issueWatchdogs.status, ["waiting", "active", "person"])))).filter(isStuckTaskWatchdog);
    const { stuck, waitsFor } = await readStuck(companyId);
    const publications: ActivityPublication[] = [];
    // The blockers before the tasks that wait for them: a waiting task looks at what became of its blocker.
    for (const issueId of new Set([...stuck.keys(), ...waitsFor.keys(), ...watched.map(row => row.issueId)])) {
      const waitsOn = waitsFor.get(issueId) ?? null;
      await step(companyId, issueId, stuck.get(issueId) ?? (waitsOn && "waits"), waitsOn, lastPass?.at ?? null, askAgents, publications);
    }
    for (const publication of publications) publishActivity(publication);
    // Written last: only a finished pass proves to the feed that this rule is at work.
    await db.transaction(async transaction => {
      const tx = transaction as unknown as Db;
      if (await stillOn(tx, companyId)) await tx.insert(issueRecoveryFullPasses).values({ companyId, queue: DELIVERY_QUEUES.stuckTasks, startedAt: begun })
        .onConflictDoUpdate({ target: [issueRecoveryFullPasses.companyId, issueRecoveryFullPasses.queue], set: { startedAt: begun } });
    });
  }

  /** Whether this server takes the company's next pass. */
  async function claimPass(companyId: string) {
    const rows = await db.execute<{ company_id: string }>(sql`insert into issue_recovery_full_passes (company_id, queue, started_at)
      values (${companyId}::uuid, ${PASS_CLAIM}, now()) on conflict (company_id, queue) do update set started_at = excluded.started_at
      where issue_recovery_full_passes.started_at <= now() - ${`${PASS_INTERVAL_MS * 0.75} milliseconds`}::interval returning company_id`);
    return [...rows].length > 0;
  }

  /** Switched off: this company's feed goes back to every card, and the watchdogs this rule set there stop asking. */
  async function standDown(companyId: string) {
    await db.transaction(async transaction => {
      const tx = transaction as unknown as Db;
      await tx.execute(sql`select pg_advisory_xact_lock(hashtext(${`${DELIVERY_QUEUES.stuckTasks}:${companyId}`}))`);
      // Switched on again in the meantime: a pass may have run already.
      if ((await deps.settings(tx)).enabled) return;
      await tx.delete(issueRecoveryFullPasses).where(and(eq(issueRecoveryFullPasses.companyId, companyId),
        inArray(issueRecoveryFullPasses.queue, [DELIVERY_QUEUES.stuckTasks, PASS_CLAIM])));
      const ours = await tx.select().from(issueWatchdogs).where(and(eq(issueWatchdogs.companyId, companyId), ownRow, ne(issueWatchdogs.status, "disabled")));
      for (const row of ours) await retire(tx, row, now());
    });
  }

  /** One pass over every active company, by one server at a time. Returns when the next is due, or null while the
   * quiet period is off: then nothing here touches the database again until the setting changes. */
  async function runDue(): Promise<number | null> {
    if (!(await deps.settings()).enabled) {
      for (const { id } of await db.select({ id: companies.id }).from(companies)) await standDown(id);
      return null;
    }
    const active = await db.select({ id: companies.id }).from(companies).where(eq(companies.status, "active"));
    for (const { id } of active) {
      try {
        if (await claimPass(id)) await reconcile({ companyId: id });
      } catch (err) {
        // No finished pass is recorded, so after STUCK_TASK_PASS_DEAD_MS this company's feed shows every card again.
        // A database error carries its query's values, so only its kind is logged.
        logger.warn({ companyId: id, errorName: err instanceof Error ? err.name : typeof err }, "stuck-task pass failed; the next one retries");
      }
    }
    return Date.now() + PASS_INTERVAL_MS;
  }

  return { reconcile, runDue };
}
