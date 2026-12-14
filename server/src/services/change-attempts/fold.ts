import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { changeAttempts, changeHandIns, changeRecords, type Db } from "@paperclipai/db";
import { readRetryRuleConfig, type RetryRulePin } from "./config.js";
import { lockChangePull, lockEpochShared, openEpoch, type Tx } from "./epochs.js";
import { loadPullFacts, type PullFacts, type Verdict } from "./verdicts.js";
import { choose, ladderEntryFor, type ChoiceHistory, type Pair } from "./choice.js";
import { entryFloors, readLadder } from "./ladder.js";

type HandIn = typeof changeHandIns.$inferSelect;
type Attempt = typeof changeAttempts.$inferSelect;

export class ChangeAttemptCloseConflict extends Error {
  constructor() { super("change_attempt_close_conflict"); }
}

const pairOf = (handIn: HandIn | undefined): Pair => {
  const pair = handIn?.requestedPair as { provider?: string; model?: string; thinking?: string } | null | undefined;
  return { provider: pair?.provider ?? null, model: pair?.model ?? null, thinking: pair?.thinking ?? null };
};

/**
 * One fold of one change, in one transaction (design r3 §4.5 with the final challenge's fixes):
 * - placement by generation only; a new attempt opens on another writer, or on the same writer's verified repair
 *   link to a processed required failure of the latest attempt (never on visibility or delivery order);
 * - an attempt closes `failed` at its lowest failing head only when every earlier head of it is settled, and only
 *   when every earlier attempt is settled too, so no dependent count is final while an earlier one is uncertain;
 * - no `superseded` close: a writer change leaves the earlier attempt `ending`, a non-failure display state;
 * - each close is one guarded write; a zero-row update aborts the whole fold;
 * - an ended epoch, a digest other than this instance's, or a contested change is never written.
 */
export async function foldChange(db: Db, changeId: string): Promise<"folded" | "frozen" | "digest_mismatch" | "contested" | "gone"> {
  return db.transaction(async (tx) => {
    const [located] = await tx.select({ companyId: changeRecords.companyId, epochId: changeRecords.epochId,
      repositoryId: changeRecords.repositoryId, pullNumber: changeRecords.pullNumber })
      .from(changeRecords).where(eq(changeRecords.id, changeId));
    if (!located) return "gone";
    await lockEpochShared(tx, located.companyId);
    const epoch = await openEpoch(tx, located.companyId);
    if (!epoch || epoch.id !== located.epochId) return "frozen";
    const config = readRetryRuleConfig();
    if (epoch.configDigest !== config.digest) return "digest_mismatch";
    const pinned = epoch.config as { reviews: RetryRulePin[]; row: string; fleet: string | null; policySha256: string | null };
    const pin = pinned.reviews.find(entry => entry.repositoryId === located.repositoryId);
    if (!pin) return "frozen";
    await lockChangePull(tx, located.companyId, located.repositoryId, located.pullNumber);
    const [change] = await tx.select().from(changeRecords).where(eq(changeRecords.id, changeId)).for("update");
    if (!change) return "gone";
    if ((change.flags as Record<string, unknown>).contested) return "contested";
    const handIns = await tx.select().from(changeHandIns).where(and(eq(changeHandIns.changeId, change.id),
      eq(changeHandIns.companyId, change.companyId), eq(changeHandIns.disposition, "bound")))
      .orderBy(asc(changeHandIns.generation));
    const attempts = await tx.select().from(changeAttempts).where(and(eq(changeAttempts.changeId, change.id),
      eq(changeAttempts.companyId, change.companyId))).orderBy(asc(changeAttempts.attemptNo));
    const facts = await loadPullFacts(tx, { companyId: change.companyId, pin, epoch, number: change.pullNumber });

    await place(tx, change, handIns, attempts);
    await settle(tx, { change, handIns, attempts, facts, pin, pinned });
    return "folded";
  });
}

async function place(tx: Tx, change: typeof changeRecords.$inferSelect, handIns: HandIn[], attempts: Attempt[]) {
  const generationOf = new Map(handIns.map(handIn => [handIn.id, handIn.generation!]));
  let applied = change.appliedGeneration;
  for (const handIn of handIns) {
    const g = handIn.generation!;
    if (g <= applied) continue;
    const latest = attempts[attempts.length - 1];
    const repairOfLatest = latest && handIn.repairsHandInId !== null && (() => {
      const repaired = generationOf.get(handIn.repairsHandInId!);
      return repaired !== undefined && repaired >= latest.firstGeneration && repaired <= latest.lastGeneration;
    })();
    if (!latest || handIn.agentId !== latest.writerAgentId || repairOfLatest) {
      if (latest && latest.state === "open") {
        await tx.update(changeAttempts).set({ state: "ending", version: sql`${changeAttempts.version} + 1` })
          .where(and(eq(changeAttempts.id, latest.id), eq(changeAttempts.state, "open")));
        latest.state = "ending"; latest.version += 1;
      }
      const [opened] = await tx.insert(changeAttempts).values({ companyId: change.companyId, epochId: change.epochId,
        changeId: change.id, attemptNo: (latest?.attemptNo ?? 0) + 1, writerAgentId: handIn.agentId,
        writerIssueRef: handIn.writerIssueRef, firstGeneration: g, lastGeneration: g }).returning();
      attempts.push(opened!);
    } else if (latest.state !== "closed") {
      await tx.update(changeAttempts).set({ lastGeneration: g }).where(eq(changeAttempts.id, latest.id));
      latest.lastGeneration = g;
    }
    // Otherwise the head was handed in before its closed attempt's failure was recorded: `after_close` evidence.
    applied = g;
  }
  if (applied !== change.appliedGeneration) {
    await tx.update(changeRecords).set({ appliedGeneration: applied, updatedAt: new Date() }).where(eq(changeRecords.id, change.id));
  }
}

function settledHead(facts: PullFacts, handIns: HandIn[], handIn: HandIn, verdictHeads: Set<string>): boolean {
  const state = facts.heads.get(handIn.headSha);
  if (state && state.unsettled > 0) return false;
  if (state && state.reviews > 0) return true;
  // Never reviewed: settled once a later head of the change has a processed verdict (PCR's lease and head check).
  return handIns.some(other => other.generation! > handIn.generation! && verdictHeads.has(other.headSha));
}

async function settle(tx: Tx, input: {
  change: typeof changeRecords.$inferSelect; handIns: HandIn[]; attempts: Attempt[]; facts: PullFacts; pin: RetryRulePin;
  pinned: { row: string; fleet: string | null; policySha256: string | null };
}) {
  const { change, handIns, attempts, facts, pin, pinned } = input;
  const required = facts.verdicts.filter(verdict => verdict.kind !== "not_required");
  const verdictHeads = new Set(required.map(verdict => verdict.headSha));
  const failures = new Map<string, Verdict>();
  for (const verdict of required) if (verdict.kind === "required_failure" && !failures.has(verdict.headSha)) failures.set(verdict.headSha, verdict);
  const headsOf = (attempt: Attempt) => handIns.filter(handIn =>
    handIn.generation! >= attempt.firstGeneration && handIn.generation! <= attempt.lastGeneration);
  const ladderRead = readLadder({ row: pinned.row, pinnedPolicySha256: pinned.policySha256 });
  let uncertain = false, anomaly: string | null = null;
  for (const attempt of attempts) {
    const heads = headsOf(attempt);
    if (attempt.state === "closed") {
      const closedAt = heads.find(handIn => handIn.id === attempt.failedHandInId);
      if (closedAt && heads.some(handIn => handIn.generation! < closedAt.generation! && failures.has(handIn.headSha)))
        anomaly = "earlier_failure_after_close";
      continue;
    }
    const failedHandIn = heads.find(handIn => failures.has(handIn.headSha));
    const earlier = failedHandIn ? heads.filter(handIn => handIn.generation! < failedHandIn.generation!) : heads;
    const earlierSettled = earlier.every(handIn => settledHead(facts, handIns, handIn, verdictHeads));
    if (!failedHandIn || !earlierSettled || uncertain) {
      // Waiting is a state of durable facts, not a timer. A later attempt cannot be scored while this one is open.
      if (!failedHandIn ? !(earlierSettled && attempt.state === "ending") : true) uncertain = true;
      continue;
    }
    const verdict = failures.get(failedHandIn.headSha)!;
    const failedPair = pairOf(failedHandIn);
    let rungAtClose: number | null = null;
    let choice: Record<string, unknown>;
    let choiceInputs: Record<string, unknown>;
    if (ladderRead.status === "ok") {
      const familyOf = (pair: Pair) => ladderEntryFor(ladderRead.ladder, pair)?.provider_family ?? null;
      rungAtClose = ladderEntryFor(ladderRead.ladder, failedPair)?.rung ?? null;
      const history: ChoiceHistory = attempts.filter(other => other.attemptNo < attempt.attemptNo).map(other => {
        const otherHeads = headsOf(other);
        const pair = pairOf(otherHeads.find(handIn => handIn.id === other.failedHandInId) ?? otherHeads[otherHeads.length - 1]);
        return { n: other.attemptNo, writer: other.writerAgentId, outcome: other.state === "closed" ? "failed" as const
          : other.state === "ending" ? "ending" as const : "open" as const, pair, family: familyOf(pair),
          rungAtClose: other.rungAtClose, head: other.failedHead };
      });
      // The candidate failure, overlaid exactly once.
      history.push({ n: attempt.attemptNo, writer: attempt.writerAgentId, outcome: "failed", pair: failedPair,
        family: familyOf(failedPair), rungAtClose, head: failedHandIn.headSha });
      const usedFamilies = [...new Set(handIns.filter(handIn => handIn.generation! <= attempt.lastGeneration)
        .map(handIn => familyOf(pairOf(handIn))).filter((family): family is NonNullable<typeof family> => family !== null))];
      const job = { fleet: pinned.fleet, privateCode: pin.privateCode, workClass: "unknown", concreteFindings: verdict.findings,
        usedFamilies, entryMeetsFloor: entryFloors(ladderRead), policySha256: ladderRead.policySha256,
        ladderDigest: ladderRead.ladderDigest };
      choiceInputs = { ladder: ladderRead.ladder, job, history };
      choice = { ...choose({ ladder: ladderRead.ladder, job, history }), at: new Date().toISOString() };
    } else {
      const sha12 = (ladderRead.policySha256 ?? "none").slice(0, 12);
      const line = ladderRead.reasonCode === "no_ladder"
        ? `degraded: no retry ladder in policy ${sha12}; not evidence of the policy`
        : `degraded: ${ladderRead.reasonCode} (${ladderRead.detail}); not evidence of the policy`;
      choiceInputs = { ladderRead: { reasonCode: ladderRead.reasonCode, policySha256: ladderRead.policySha256, detail: ladderRead.detail } };
      choice = { decision: "hold", reasonCode: ladderRead.reasonCode, degraded: true, pair: null, rung: null, step: null, skipped: [],
        line, policySha256: ladderRead.policySha256, ladderDigest: null, at: new Date().toISOString() };
    }
    const closed = await tx.update(changeAttempts).set({ state: "closed", outcome: "failed", failedHandInId: failedHandIn.id,
      failedActionId: verdict.actionId, failedReviewId: verdict.reviewId, failedHead: failedHandIn.headSha,
      failedPair: failedHandIn.requestedPair ?? null, rungAtClose, choice, choiceInputs,
      version: sql`${changeAttempts.version} + 1`, closedAt: new Date() })
      .where(and(eq(changeAttempts.id, attempt.id), eq(changeAttempts.companyId, change.companyId),
        eq(changeAttempts.epochId, change.epochId), eq(changeAttempts.changeId, change.id),
        eq(changeAttempts.attemptNo, attempt.attemptNo), eq(changeAttempts.writerAgentId, attempt.writerAgentId),
        eq(changeAttempts.version, attempt.version), inArray(changeAttempts.state, ["open", "ending"])))
      .returning({ id: changeAttempts.id });
    if (closed.length !== 1) throw new ChangeAttemptCloseConflict();
    Object.assign(attempt, { state: "closed", failedHandInId: failedHandIn.id, failedHead: failedHandIn.headSha, rungAtClose,
      version: attempt.version + 1 });
  }
  if (anomaly && !(change.flags as Record<string, unknown>).order_anomaly) {
    await tx.update(changeRecords).set({
      flags: sql`${changeRecords.flags} || ${JSON.stringify({ order_anomaly: anomaly })}::jsonb`, updatedAt: new Date(),
    }).where(eq(changeRecords.id, change.id));
  }
}
