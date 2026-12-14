import { and, asc, eq, ne, sql } from "drizzle-orm";
import {
  agents,
  changeHandIns,
  changeRecords,
  heartbeatRuns,
  issues,
  issueWorkProducts,
  statusDecisionEffects,
} from "@paperclipai/db";
import { isConversation } from "../../lib/conversation-wake-policy.js";
import { logger } from "../../middleware/logger.js";
import { loadModelPolicy, modelPolicyRowFor } from "../model-policy.js";
import { readNativeReviewAssignmentContext } from "../native-runtime/native-review-participant.js";
import { pinForRepository, readRetryRuleConfig, type RetryRulePin } from "./config.js";
import { lockChangeHead, lockChangePull, lockEpochShared, openEpoch, type Epoch, type Tx } from "./epochs.js";
import { loadPullFacts } from "./verdicts.js";
import { notifyChangeAttempts } from "./notify.js";

/** A writer's explicit declaration, validated by the route (create only). */
export type HandInRequest = {
  agentId: string;
  runId: string;
  repository: string;
  pullNumber: number;
  branch: string;
  headSha: string;
  treeSha: string | null;
  repairsHeadSha: string | null;
};

const SHA = /^[0-9a-f]{40}$/;

/**
 * The route's check of a hand-in (design r3 §4.3): a `github` `commit` product whose URL and metadata agree on one
 * repository and one full SHA, and a pull request URL in that same repository. Null when they do not.
 */
export function parseWorkProductHandIn(body: Record<string, unknown>, handIn: unknown): Omit<HandInRequest, "agentId" | "runId"> | null {
  if (!handIn || typeof handIn !== "object") return null;
  const declared = handIn as { pullRequestUrl?: unknown; branch?: unknown; treeSha?: unknown; repairsHeadSha?: unknown };
  if (body.type !== "commit" || typeof body.provider !== "string" || body.provider.toLowerCase() !== "github") return null;
  const commit = /^https:\/\/github\.com\/([^/\s]+)\/([^/\s#?]+)\/commit\/([0-9a-f]{40})\/?$/.exec(String(body.url ?? ""));
  const pull = /^https:\/\/github\.com\/([^/\s]+)\/([^/\s#?]+)\/pull\/(\d+)\/?$/.exec(String(declared.pullRequestUrl ?? ""));
  const metadata = (body.metadata ?? {}) as Record<string, unknown>;
  if (!commit || !pull) return null;
  const repository = `${commit[1]}/${commit[2]}`.toLowerCase();
  if (`${pull[1]}/${pull[2]}`.toLowerCase() !== repository) return null;
  if (typeof metadata.repo !== "string" || metadata.repo.toLowerCase() !== repository || metadata.sha !== commit[3]) return null;
  const pullNumber = Number(pull[3]);
  if (!Number.isSafeInteger(pullNumber) || pullNumber < 1 || typeof declared.branch !== "string" || !declared.branch.trim()) return null;
  const treeSha = typeof declared.treeSha === "string" ? declared.treeSha : null;
  const repairsHeadSha = typeof declared.repairsHeadSha === "string" ? declared.repairsHeadSha : null;
  if ((treeSha && !SHA.test(treeSha)) || (repairsHeadSha && !SHA.test(repairsHeadSha))) return null;
  return { repository, pullNumber, branch: declared.branch.trim(), headSha: commit[3]!, treeSha, repairsHeadSha };
}

export type HandInResult =
  | { state: "not_recorded"; reason: string }
  | { state: "quarantined"; reason: string; id: string }
  | { state: "duplicate"; id: string; generation: number | null }
  | { state: "recorded"; id: string; generation: number };

export type HandInCapture = {
  /** Locks and the hint, taken before the task row lock the product write takes first. */
  prepared: { epoch: Epoch; pin: RetryRulePin } | { result: HandInResult };
};

const REVIEW_LEVEL_FIELDS = ["piRpcThinkingLevel", "piThinkingLevel", "reasoningEffort", "claudeEffort", "grokEffort"] as const;

/**
 * Step 1 and 2 of the capture (design r3 §4.3), run first in the work-product POST transaction: the hint, the
 * epoch key shared, the epoch and digest fence, then the pull-request and head locks. Lock order everywhere:
 * epoch (shared), pull request, head, task row.
 */
export async function prepareHandInCapture(tx: Tx, companyId: string, request: HandInRequest): Promise<HandInCapture> {
  const config = readRetryRuleConfig();
  if (config.mode !== "watch") return { prepared: { result: { state: "not_recorded", reason: "watch_off" } } };
  const pin = pinForRepository(config, request.repository);
  if (!pin) return { prepared: { result: { state: "not_recorded", reason: "repository_not_pinned" } } };
  await notifyChangeAttempts(tx, { companyId, repositoryId: pin.repositoryId, number: request.pullNumber });
  await lockEpochShared(tx, companyId);
  const epoch = await openEpoch(tx, companyId);
  if (!epoch) return { prepared: { result: { state: "not_recorded", reason: "watch_off" } } };
  // Reject the observation, never the product, when this instance's configuration is not the epoch's.
  if (epoch.configDigest !== config.digest) {
    return { prepared: { result: { state: "not_recorded", reason: "epoch_digest_mismatch" } } };
  }
  await lockChangePull(tx, companyId, pin.repositoryId, request.pullNumber);
  await lockChangeHead(tx, companyId, pin.repositoryId, request.headSha);
  return { prepared: { epoch, pin } };
}

const canonicalPullUrl = (repository: string, number: number) => `https://github.com/${repository}/pull/${number}`;
function normalizePullUrl(url: string | null | undefined): string | null {
  if (!url) return null;
  const match = /^https:\/\/github\.com\/([^/\s]+)\/([^/\s#?]+)\/pull\/(\d+)\/?(?:[#?].*)?$/i.exec(url.trim());
  return match ? canonicalPullUrl(`${match[1]}/${match[2]}`.toLowerCase(), Number(match[3])) : null;
}

async function flagContested(tx: Tx, companyId: string, changeId: string, reason: string) {
  await tx.update(changeRecords).set({
    flags: sql`${changeRecords.flags} || ${JSON.stringify({ contested: true, contestedReason: reason })}::jsonb`,
    updatedAt: new Date(),
  }).where(and(eq(changeRecords.id, changeId), eq(changeRecords.companyId, companyId),
    sql`not (${changeRecords.flags} ? 'contested')`));
}

/**
 * Steps 4 to 6: the snapshot, the disposition and the immutable insert, after the product row exists. It runs in
 * a savepoint: any failure of the observation (a policy read included) is recorded as `not_recorded` and never
 * aborts the product write.
 */
export async function captureHandIn(tx: Tx, input: {
  capture: HandInCapture; companyId: string; issueId: string; workProductId: string; sourceTrust: unknown; request: HandInRequest;
}): Promise<HandInResult> {
  const { capture, companyId, issueId, workProductId, request } = input;
  if ("result" in capture.prepared) return capture.prepared.result;
  const { epoch, pin } = capture.prepared;
  try {
    return await tx.transaction(async (sp) => await captureLocked(sp, { epoch, pin, companyId, issueId, workProductId,
      sourceTrust: input.sourceTrust, request }));
  } catch (error) {
    logger.warn({ err: error, companyId, issueId }, "retry rule watch could not record a hand-in");
    return { state: "not_recorded", reason: "capture_failed" };
  }
}

async function captureLocked(tx: Tx, input: {
  epoch: Epoch; pin: RetryRulePin; companyId: string; issueId: string; workProductId: string; sourceTrust: unknown;
  request: HandInRequest;
}): Promise<HandInResult> {
  const { epoch, pin, companyId, issueId, workProductId, request } = input;
  const config = readRetryRuleConfig();
  // The task row is already locked by the product write (agent-interaction-policy, lock: true).
  const [task] = await tx.select().from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)));
  if (!task) return { state: "not_recorded", reason: "task_missing" };
  const parent = task.parentId
    ? (await tx.select().from(issues).where(and(eq(issues.id, task.parentId), eq(issues.companyId, companyId))).for("key share"))[0] ?? null
    : null;
  const [agent] = await tx.select({ id: agents.id, role: agents.role }).from(agents)
    .where(and(eq(agents.id, request.agentId), eq(agents.companyId, companyId)));
  const [run] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
    issueId: heartbeatRuns.issueId, nativeIssueId: heartbeatRuns.nativeIssueId, contextSnapshot: heartbeatRuns.contextSnapshot,
    provider: sql<Record<string, unknown> | null>`${heartbeatRuns.runnerProfileJson}#>'{nativeExecutionInput,provider}'` })
    .from(heartbeatRuns).where(eq(heartbeatRuns.id, request.runId));
  const provider = run?.provider ?? null;
  const levelField = provider ? REVIEW_LEVEL_FIELDS.find(key => typeof provider[key] === "string" && provider[key]) : undefined;
  const requestedPair = provider && typeof provider.kind === "string"
    ? { provider: provider.kind, model: typeof provider.model === "string" ? provider.model : null,
        thinking: levelField ? String(provider[levelField]) : null, levelField: levelField ?? null }
    : null;

  let policySha256: string | null = null, policyRow: string | null = null, policyFailure: string | null = null;
  try {
    const policy = loadModelPolicy();
    if (!policy) policyFailure = "no_policy";
    else {
      policySha256 = policy.sha256;
      policyRow = modelPolicyRowFor(policy, { point: "task_reassign", role: agent?.role, agentId: request.agentId });
      if (policyRow !== config.row) policyFailure = "writer_not_in_scope";
    }
  } catch { policyFailure = "policy_unverified"; }

  const base = {
    companyId, epochId: epoch.id, workProductId, writerIssueId: task.id, writerIssueRef: task.id,
    writerParentIssueId: task.parentId ?? null, agentId: request.agentId, agentRole: agent?.role ?? null, runId: request.runId,
    requestedPair, policySha256, policyRow, issueStatusVersion: task.statusVersion, issueStatus: task.status,
    repository: pin.repository, repositoryId: pin.repositoryId, pullNumber: request.pullNumber, branch: request.branch,
    headSha: request.headSha, treeSha: request.treeSha, repairsHeadSha: request.repairsHeadSha,
  };
  const quarantine = async (reason: string, extra: { changeId?: string | null; changeIssueRef?: string | null;
    delegation?: Record<string, unknown> | null } = {}): Promise<HandInResult> => {
    const [row] = await tx.insert(changeHandIns).values({ ...base, disposition: reason, changeId: extra.changeId ?? null,
      changeIssueRef: extra.changeIssueRef ?? null, delegation: extra.delegation ?? null }).returning({ id: changeHandIns.id });
    return { state: "quarantined", reason, id: row!.id };
  };

  // 1-6: who may hand in.
  if (task.assigneeAgentId !== request.agentId) return quarantine("not_assignee");
  if (!run || run.agentId !== request.agentId || run.companyId !== companyId || (run.nativeIssueId ?? run.issueId) !== task.id)
    return quarantine("run_not_bound");
  if (readNativeReviewAssignmentContext(run.contextSnapshot)) return quarantine("review_run");
  if (isConversation(task) || task.originKind === "chat_channel") return quarantine("conversation_task");
  if (policyFailure) return quarantine(policyFailure);
  if (input.sourceTrust !== null && input.sourceTrust !== undefined) return quarantine("source_trust");

  // 7: the owner of the pull request, on the task or its parent; a child's delegation must be a delivered effect.
  const url = canonicalPullUrl(pin.repository, request.pullNumber);
  const owners: string[] = [];
  for (const candidate of [task, parent]) {
    if (!candidate) continue;
    const products = await tx.select({ url: issueWorkProducts.url }).from(issueWorkProducts).where(and(
      eq(issueWorkProducts.companyId, companyId), eq(issueWorkProducts.issueId, candidate.id),
      eq(issueWorkProducts.type, "pull_request"), eq(issueWorkProducts.provider, "github"), eq(issueWorkProducts.status, "active")));
    if (products.some(product => normalizePullUrl(product.url) === url)) owners.push(candidate.id);
  }
  if (owners.length === 0) return quarantine("no_pr_owner");
  if (owners.length > 1) return quarantine("ambiguous_pr_owner");
  const owner = owners[0] === task.id ? task : parent!;
  let delegation: Record<string, unknown> = { kind: "owner" };
  if (owner.id !== task.id) {
    const [effect] = await tx.select({ id: statusDecisionEffects.id, decisionId: statusDecisionEffects.decisionId })
      .from(statusDecisionEffects).where(and(
        eq(statusDecisionEffects.companyId, companyId), eq(statusDecisionEffects.issueId, owner.id),
        eq(statusDecisionEffects.effectKind, "create_delegated_issue"), eq(statusDecisionEffects.targetType, "delegated_issue"),
        eq(statusDecisionEffects.targetId, task.id), eq(statusDecisionEffects.deliveryState, "delivered"),
        sql`${statusDecisionEffects.payload}->>'agentId' = ${request.agentId}`))
      .orderBy(asc(statusDecisionEffects.createdAt)).limit(1);
    if (!effect) return quarantine("delegation_unverified", { changeIssueRef: owner.id });
    delegation = { kind: "delegated", effectId: effect.id, decisionId: effect.decisionId };
  }
  if (isConversation(owner) || owner.originKind === "chat_channel") return quarantine("conversation_task", { changeIssueRef: owner.id });

  // 8: only tasks created inside the epoch can form attempts, so no earlier attempt exists.
  if (owner.createdAt < epoch.startedAt || task.createdAt < epoch.startedAt)
    return quarantine("pre_epoch_task", { changeIssueRef: owner.id, delegation });

  // 9: one owner, one writer task and one branch per change, bound at its first hand-in.
  let [change] = await tx.select().from(changeRecords).where(and(eq(changeRecords.epochId, epoch.id),
    eq(changeRecords.repositoryId, pin.repositoryId), eq(changeRecords.pullNumber, request.pullNumber))).for("update");
  const refs = { changeId: change?.id ?? null, changeIssueRef: owner.id, delegation };
  if (change) {
    if (!change.changeIssueId) return quarantine("owner_deleted", refs);
    if (change.changeIssueRef !== owner.id) return quarantine("foreign_task", refs);
    if (change.writerIssueRef !== task.id) {
      await flagContested(tx, companyId, change.id, "competing_writer_task");
      return quarantine("competing_writer_task", refs);
    }
    if (change.branch !== request.branch) return quarantine("branch_mismatch", refs);
  } else {
    const [other] = await tx.select({ id: changeRecords.id }).from(changeRecords).where(and(eq(changeRecords.epochId, epoch.id),
      eq(changeRecords.changeIssueRef, owner.id), eq(changeRecords.repositoryId, pin.repositoryId),
      ne(changeRecords.pullNumber, request.pullNumber))).limit(1);
    if (other) return quarantine("second_pr_on_task", refs);
  }

  // 10: one bound claim per head in an epoch; only an identical claim is idempotent.
  const [claim] = await tx.select().from(changeHandIns).where(and(eq(changeHandIns.epochId, epoch.id),
    eq(changeHandIns.repositoryId, pin.repositoryId), eq(changeHandIns.headSha, request.headSha),
    eq(changeHandIns.disposition, "bound")));
  if (claim) {
    const identical = change && claim.changeId === change.id && claim.agentId === request.agentId
      && claim.writerIssueRef === task.id && claim.branch === request.branch;
    if (identical) return { state: "duplicate", id: claim.id, generation: claim.generation };
    if (claim.changeId) await flagContested(tx, companyId, claim.changeId, "head_claimed");
    if (change && change.id !== claim.changeId) await flagContested(tx, companyId, change.id, "head_claimed");
    return quarantine("head_claimed", refs);
  }

  // 11: a declared repair must name a bound head of this change whose required failure is already processed.
  let repairsHandInId: string | null = null, repairsActionId: string | null = null;
  if (request.repairsHeadSha) {
    const [predecessor] = change && request.repairsHeadSha !== request.headSha
      ? await tx.select().from(changeHandIns).where(and(eq(changeHandIns.changeId, change.id),
        eq(changeHandIns.headSha, request.repairsHeadSha), eq(changeHandIns.disposition, "bound"))).limit(1)
      : [];
    const facts = predecessor ? await loadPullFacts(tx, { companyId, pin, epoch, number: request.pullNumber }) : null;
    const failure = facts?.verdicts.find(verdict => verdict.headSha === request.repairsHeadSha && verdict.kind === "required_failure");
    if (!predecessor || !failure) return quarantine("repair_link_invalid", refs);
    repairsHandInId = predecessor.id;
    repairsActionId = failure.actionId;
  }

  // 12: bind.
  if (!change) {
    [change] = await tx.insert(changeRecords).values({ companyId, epochId: epoch.id, repository: pin.repository,
      repositoryId: pin.repositoryId, pullNumber: request.pullNumber, changeIssueId: owner.id, changeIssueRef: owner.id,
      writerIssueRef: task.id, branch: request.branch }).returning();
  }
  const [counter] = await tx.update(changeRecords).set({ nextGeneration: sql`${changeRecords.nextGeneration} + 1`, updatedAt: new Date() })
    .where(and(eq(changeRecords.id, change!.id), eq(changeRecords.companyId, companyId)))
    .returning({ generation: sql<number>`${changeRecords.nextGeneration} - 1` });
  const generation = Number(counter!.generation);
  const [row] = await tx.insert(changeHandIns).values({ ...base, disposition: "bound", changeId: change!.id, generation,
    changeIssueRef: owner.id, delegation, repairsHandInId, repairsActionId }).returning({ id: changeHandIns.id });
  return { state: "recorded", id: row!.id, generation };
}
