import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { notifyChatRunMilestones } from "./chat-run-milestone-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { updateAgentConfigurationInTransaction } from "./agent-configuration-transaction.js";
import { withAgentAppearance } from "@paperclipai/shared";
import { and, count, desc, eq, gte, inArray, isNull, lte, ne, notInArray, or, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import {
  agentTaskSessions,
  agents,
  companies,
  companySecretBindingApprovalRequirements,
  companySecretBindingUnsortedSecrets,
  companySecretBindings,
  companySecretProposals,
  companySecrets,
  heartbeatRuns,
  issueThreadInteractions,
  issues,
  userCompanyPreferences,
  userSecretDeclarations,
  userSecretDefinitions,
} from "@paperclipai/db";
import type {
  AgentSecretBindingPolicyMode,
  AgentSecretBindingPolicyView,
  AgentSecretSortChoice,
  SecretProvider,
  SecretVersionSelector,
} from "@paperclipai/shared";
import { badRequest, conflict, forbidden, HttpError, notFound, unprocessable } from "../errors.js";
import { ONEPASSWORD_PROVIDER_ID, ONEPASSWORD_REFUSALS } from "../secrets/onepassword-provider.js";
import { parseOnePasswordReference } from "../secrets/onepassword/reference.js";
import { readOnePasswordProviderSettings } from "../secrets/onepassword/settings.js";
import { getSecretProvider } from "../secrets/provider-registry.js";
import { agentService } from "./agents.js";
import { bindingAuthority, CLOSED_BINDING_REASON, tasksHeldByRun } from "./secret-binding-authority.js";
import { collectSecretRefs } from "./agent-secret-bindings.js";
import { logActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
import { isOnePasswordPointer, onePasswordReadCheckService } from "./onepassword-read-check.js";
import { forgetPolicyMadeBinding, recordPolicyMadeBinding } from "./policy-made-bindings.js";
import { boundRunIssueId } from "./run-task-binding.js";
import { normalizeSecretKey, secretService } from "./secrets.js";

const CONFIG_PATH_RE = /^(?:env\.[A-Za-z_][A-Za-z0-9_]*|access\.[A-Za-z_][A-Za-z0-9_]*)$/;
const SECRET_NAME_RE = /^[^/\s]+(?:\/[^/\s]+)*$/;
const MAX_PENDING_PROPOSALS_PER_AGENT = 20;
const MAX_PROPOSALS_PER_MINUTE = 20;
const MAX_SECRET_VALUE_BYTES = 64 * 1024;
const PENDING_EXPIRY_MS = 14 * 24 * 60 * 60 * 1000;
const DEFAULT_PROPOSAL_LIST_LIMIT = 100;
const DEFAULT_EXPIRY_SWEEP_LIMIT = 100;

export type SecretProposalTerminalStatus = "approved" | "rejected" | "withdrawn" | "expired";

export type ProposalRunContext = {
  companyId: string;
  heartbeatRunId: string;
  registerForRedaction: (value: string) => void | Promise<void>;
};

type Proposal = typeof companySecretProposals.$inferSelect;

/** The activity actor id of the company's agent secret binding policy. */
export const AGENT_SECRET_BINDING_POLICY_ACTOR_ID = "agent_secret_binding_policy";

/**
 * Who approves a binding: a person, or the company's agent secret binding
 * policy acting on the proposing agent's own request.
 */
type BindingApprover =
  | { kind: "user"; userId: string }
  | {
      kind: "policy";
      mode: "automatic";
      agentId: string;
      runId: string;
      /** The config path of the proposer's own binding whose version the target gets; null when it gets the latest. */
      sourceConfigPath: string | null;
      targetAgentId: string;
      /** The version the target gets (bindingVersion). */
      versionSelector: SecretVersionSelector;
    };

async function loadRunContext(db: Db, context: Pick<ProposalRunContext, "companyId" | "heartbeatRunId">) {
  const run = await db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, context.heartbeatRunId),
    eq(heartbeatRuns.companyId, context.companyId),
  )).then((rows) => rows[0] ?? null);
  if (!run) throw forbidden("Secret proposals require a verified run-bound agent token");
  const [originIssueId = null] = await tasksHeldByRun(db, context.companyId, run.id);
  return { run, originIssueId };
}

async function ancestorIds(db: Db, companyId: string, agentId: string, lockForUpdate = false) {
  const query = db.select({ id: agents.id, reportsTo: agents.reportsTo }).from(agents)
    .where(eq(agents.companyId, companyId));
  const rows = lockForUpdate ? await query.orderBy(agents.id).for("update") : await query;
  const byId = new Map(rows.map((row) => [row.id, row.reportsTo]));
  if (!byId.has(agentId)) throw notFound("Agent not found");
  const result: string[] = [];
  const seen = new Set<string>([agentId]);
  let current = byId.get(agentId) ?? null;
  while (current && !seen.has(current)) {
    result.push(current);
    seen.add(current);
    current = byId.get(current) ?? null;
  }
  return result;
}

/** Run statuses that are not finished: a run in them may start or continue a conversation. */
const UNFINISHED_RUN_STATUSES = ["queued", "scheduled_retry", "running"] as const;

/**
 * What would start over if the target's configuration changed now. A binding
 * changes the target's configuration, which the session fingerprint covers,
 * so each kept conversation would start over at the target's next run:
 * - task sessions on a task that is not done or cancelled (a session keyed by
 *   something other than a task counts too), including a stub whose session
 *   is not saved yet, as a first live turn leaves it before it publishes;
 * - runs of the target that are not finished, since a live or queued turn may
 *   save its session only when it ends.
 * The total is what a waiting binding waits for and what a card counts.
 */
async function targetConversationHold(db: Db, companyId: string, agentId: string) {
  const [sessions, runs] = await Promise.all([
    db.select({ value: count() }).from(agentTaskSessions)
      .leftJoin(issues, and(
        eq(issues.companyId, agentTaskSessions.companyId),
        sql`${issues.id}::text = ${agentTaskSessions.taskKey}`,
      ))
      .where(and(
        eq(agentTaskSessions.companyId, companyId),
        eq(agentTaskSessions.agentId, agentId),
        or(isNull(issues.id), notInArray(issues.status, ["done", "cancelled"])),
      ))
      .then((rows) => Number(rows[0]?.value ?? 0)),
    db.select({ value: count() }).from(heartbeatRuns)
      .where(and(
        eq(heartbeatRuns.companyId, companyId),
        eq(heartbeatRuns.agentId, agentId),
        inArray(heartbeatRuns.status, [...UNFINISHED_RUN_STATUSES]),
      ))
      .then((rows) => Number(rows[0]?.value ?? 0)),
  ]);
  return { sessions, runs, total: sessions + runs };
}

/** A binding the policy will apply once its target holds no kept conversation. */
export const WAITS_FOR_TARGET_CONVERSATIONS = "target_conversations";
/** How often a waiting binding is checked again when no run of its target has ended meanwhile. */
const WAITING_BINDING_RECHECK_MS = 10 * 60 * 1000;
const WAITING_BINDING_SETTLE_LIMIT = 50;

/**
 * Whether a run of a waiting binding's target has finished since the binding
 * was last checked (its updated_at): then it is due at once. Written with
 * explicit names, so the run is matched to the proposal's own company and
 * target, and with no bound on when the run started, so a long run that ends
 * now still counts.
 */
const targetRunEndedSinceCheck = sql<boolean>`exists (
  select 1 from "heartbeat_runs" as "target_run"
   where "target_run"."company_id" = "company_secret_proposals"."company_id"
     and "target_run"."agent_id" = "company_secret_proposals"."target_id"
     and "target_run"."finished_at" > "company_secret_proposals"."updated_at")`;

/** What the policy reads of the secret a binding names. */
const policySecretColumns = {
  status: companySecrets.status,
  scope: companySecrets.scope,
  provider: companySecrets.provider,
  externalRef: companySecrets.externalRef,
};
type PolicySecret = { status: string; scope: string; provider: string; externalRef: string | null };

type PolicyDecision =
  | { kind: "card" }
  | { kind: "wait"; keptConversations: number; unfinishedRuns: number; sourceConfigPath: string | null; versionSelector: SecretVersionSelector }
  | { kind: "apply"; sourceConfigPath: string | null; versionSelector: SecretVersionSelector };

/**
 * The refusal of a linked item that the operator does not serve; it may have
 * been put on that list since it was linked. It comes before any path to a
 * card, for a request and when a waiting one is settled, whatever the policy.
 * A provider that is not available is not itself an entry on the list.
 */
function refusedItem(secret: PolicySecret): HttpError | null {
  const ids = isOnePasswordPointer(secret) ? parseOnePasswordReference(secret.externalRef) : null;
  if (!ids || !readOnePasswordProviderSettings().deniedItemIds.has(ids.itemId.toLowerCase())) return null;
  return forbidden(ONEPASSWORD_REFUSALS.refusedItem, { code: "access_denied", provider: ONEPASSWORD_PROVIDER_ID });
}

/**
 * The proposer's own binding a request named by sourceConfigPath: its config
 * path, and the version selector it held when the policy decided (null before
 * the first decision, when the one it holds now is taken).
 */
type OwnSource = { configPath: string; versionSelector: string | null };

/** Whether the agent is a person's own main agent (their primary agent) in this company. */
async function isPersonsPrimaryAgent(db: Db, companyId: string, agentId: string) {
  return db.select({ id: userCompanyPreferences.id }).from(userCompanyPreferences).where(and(
    eq(userCompanyPreferences.companyId, companyId),
    eq(userCompanyPreferences.primaryAgentId, agentId),
  )).limit(1).then((rows) => rows.length > 0);
}

function bindingTargetAllowed(proposerAgentId: string, targetAgentId: string, targetAncestorIds: string[]) {
  return proposerAgentId === targetAgentId || targetAncestorIds.includes(proposerAgentId);
}

/**
 * The version selector a binding row stores ("latest" or a version number),
 * as a secret reference writes it; null for anything else, which the policy
 * does not pass on.
 */
function usableVersionSelector(stored: string): SecretVersionSelector | null {
  if (stored === "latest") return "latest";
  if (!/^[1-9][0-9]*$/.test(stored)) return null;
  const version = Number(stored);
  return Number.isSafeInteger(version) ? version : null;
}

function asRecord(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? value as Record<string, unknown>
    : {};
}

export function createSecretProposalsService(db: Db) {
  async function getById(companyId: string, proposalId: string, dbClient: Db = db, lockForUpdate = false) {
    const query = dbClient.select().from(companySecretProposals).where(and(
      eq(companySecretProposals.id, proposalId),
      eq(companySecretProposals.companyId, companyId),
    ));
    if (lockForUpdate) return query.for("update").then((rows) => rows[0] ?? null);
    return query.then((rows) => rows[0] ?? null);
  }

  async function requirePending(companyId: string, proposalId: string, dbClient: Db = db, lockForUpdate = false) {
    const proposal = await getById(companyId, proposalId, dbClient, lockForUpdate);
    if (!proposal) throw notFound("Secret proposal not found");
    if (proposal.status !== "pending") throw conflict("Only pending proposals can be resolved");
    return proposal;
  }

  function assertNotExpired(proposal: Proposal) {
    if (proposal.expiresAt.getTime() <= Date.now()) {
      throw conflict("Expired proposals cannot be approved");
    }
  }

  type CreationQuotaInput = { companyId: string; agentId: string; runId: string; issueId: string | null };

  async function creationQuotaDenial(dbClient: Db, input: CreationQuotaInput) {
    const [pending, recent] = await Promise.all([
      dbClient.select({ value: count() }).from(companySecretProposals).where(and(
        eq(companySecretProposals.companyId, input.companyId),
        eq(companySecretProposals.proposedByAgentId, input.agentId),
        eq(companySecretProposals.status, "pending"),
      )).then((rows) => Number(rows[0]?.value ?? 0)),
      dbClient.select({ value: count() }).from(companySecretProposals).where(and(
        eq(companySecretProposals.companyId, input.companyId),
        eq(companySecretProposals.proposedByAgentId, input.agentId),
        gte(companySecretProposals.createdAt, new Date(Date.now() - 60_000)),
      )).then((rows) => Number(rows[0]?.value ?? 0)),
    ]);
    const denial = pending >= MAX_PENDING_PROPOSALS_PER_AGENT
      ? { code: "pending_cap", message: `Agents may have at most ${MAX_PENDING_PROPOSALS_PER_AGENT} pending secret proposals` }
      : recent >= MAX_PROPOSALS_PER_MINUTE
        ? { code: "rate_limit", message: `Agents may create at most ${MAX_PROPOSALS_PER_MINUTE} secret proposals per minute` }
        : null;
    return denial ? { ...denial, pending, recent } : null;
  }

  async function createWithinQuota<T>(input: CreationQuotaInput, create: (txDb: Db) => Promise<T>) {
    const result = await db.transaction(async (tx) => {
      const txDb = tx as unknown as Db;
      await tx.execute(sql`SELECT pg_advisory_xact_lock(hashtext(${input.companyId}), hashtext(${input.agentId}))`);
      const denial = await creationQuotaDenial(txDb, input);
      if (denial) {
        await logActivity(txDb, {
          companyId: input.companyId,
          actorType: "agent",
          actorId: input.agentId,
          action: "secret.proposal.denied",
          entityType: "agent",
          entityId: input.agentId,
          agentId: input.agentId,
          runId: input.runId,
          details: { code: denial.code, issueId: input.issueId, pending: denial.pending, recent: denial.recent },
        });
        return { denial, value: null };
      }
      await notifyDeliveryWork(txDb, DELIVERY_QUEUES.secretProposalExpiry, input.companyId);
      return { denial: null, value: await create(txDb) };
    });
    if (result.denial) throw unprocessable(result.denial.message);
    return result.value as T;
  }

  async function recordCreated(proposal: Proposal, dbClient: Db = db, publications?: ActivityPublication[]) {
    await logActivity(dbClient, {
      companyId: proposal.companyId,
      actorType: "agent",
      actorId: proposal.proposedByAgentId,
      action: "secret.proposal.created",
      entityType: "company_secret_proposal",
      entityId: proposal.id,
      agentId: proposal.proposedByAgentId,
      runId: proposal.originRunId,
      details: {
        kind: proposal.kind,
        issueId: proposal.originIssueId,
        targetAgentId: proposal.targetId,
        configPath: proposal.configPath,
      },
    }, publications);
  }

  async function createBindingInteraction(
    txDb: Db,
    proposal: Proposal,
    sourceSecretLabel: string,
  ) {
    if (!proposal.originIssueId || !proposal.targetId || !proposal.configPath) return proposal;
    const target = await txDb
      .select({ name: agents.name })
      .from(agents)
      .where(and(eq(agents.id, proposal.targetId), eq(agents.companyId, proposal.companyId)))
      .then((rows) => rows[0] ?? null);
    if (!target) throw notFound("Target agent not found");
    const kept = (await targetConversationHold(txDb, proposal.companyId, proposal.targetId)).total;
    // A card that waited for its target keeps that hold: it is approved only
    // once the target's conversations and runs have ended, so none starts over.
    const keptNotice = proposal.approvalWaitsFor === WAITS_FOR_TARGET_CONVERSATIONS
      ? ` It can be approved once ${target.name}'s open conversations and unfinished runs have ended, so none of them starts over.`
      : kept > 0
        ? ` ${target.name} has ${kept} kept conversation${kept === 1 ? "" : "s"}; ${kept === 1 ? "it starts" : "each starts"} over at its next run.`
        : "";

    const [interaction] = await txDb
      .insert(issueThreadInteractions)
      .values({
        companyId: proposal.companyId,
        issueId: proposal.originIssueId,
        kind: "request_confirmation",
        status: "pending",
        continuationPolicy: "wake_assignee",
        requestedResolverPolicy: "human_only",
        effectiveResolverPolicy: "human_only",
        resolverPolicyProvenance: "explicit",
        effectiveResolverPolicySource: "governed_action",
        idempotencyKey: `secret-proposal:${proposal.id}`,
        sourceRunId: proposal.originRunId,
        title: "Confirm secret binding",
        summary: `Bind ${sourceSecretLabel} to ${target.name} as ${proposal.configPath}${keptNotice}`,
        createdByAgentId: proposal.proposedByAgentId,
        addresseeAgentId: null,
        payload: {
          version: 1,
          prompt: `Bind secret ${sourceSecretLabel} to ${target.name} as ${proposal.configPath}?${keptNotice}`,
          acceptLabel: "Create binding",
          rejectLabel: "Reject",
          rejectRequiresReason: true,
          rejectReasonLabel: "Why should this binding not be created?",
          allowDeclineReason: true,
          supersedeOnUserComment: false,
          secretProposal: {
            version: 1,
            proposalId: proposal.id,
            sourceSecretLabel,
            configPath: proposal.configPath,
            targetAgentId: proposal.targetId,
            targetAgentName: target.name,
            justification: proposal.justification,
            expiresAt: proposal.expiresAt.toISOString(),
          },
        },
      })
      .returning();

    const [linked] = await txDb
      .update(companySecretProposals)
      .set({ interactionId: interaction.id, updatedAt: new Date() })
      .where(eq(companySecretProposals.id, proposal.id))
      .returning();
    await txDb.update(issues).set({ updatedAt: new Date() }).where(eq(issues.id, proposal.originIssueId));
    await logActivity(txDb, {
      companyId: proposal.companyId,
      actorType: "agent",
      actorId: proposal.proposedByAgentId,
      action: "issue.thread_interaction_created",
      entityType: "issue",
      entityId: proposal.originIssueId,
      agentId: proposal.proposedByAgentId,
      runId: proposal.originRunId,
      details: {
        interactionId: interaction.id,
        interactionKind: "request_confirmation",
        interactionStatus: "pending",
        continuationPolicy: "wake_assignee",
        addresseeAgentId: null,
        requestedResolverPolicy: "board_only",
        effectiveResolverPolicy: "board_only",
        serverOwnedPayload: "secretProposal",
      },
    });
    return linked;
  }

  async function reflectProposalLifecycleOnInteraction(
    txDb: Db,
    proposal: Proposal,
    outcome: "approved" | "rejected" | "withdrawn" | "expired",
    input: { resolvedByUserId?: string | null; reason?: string | null } = {},
  ) {
    if (!proposal.interactionId) return;
    const current = await txDb
      .select()
      .from(issueThreadInteractions)
      .where(and(
        eq(issueThreadInteractions.id, proposal.interactionId),
        eq(issueThreadInteractions.companyId, proposal.companyId),
      ))
      .for("update")
      .then((rows) => rows[0] ?? null);
    if (!current || (current.status !== "pending" && !(outcome === "approved" && current.status === "accepted"))) return;
    const payload = asRecord(current.payload);
    const linked = asRecord(payload.secretProposal);
    if (linked.proposalId !== proposal.id) return;

    const now = new Date();
    const currentResult = asRecord(current.result);
    const status = outcome === "approved"
      ? "accepted"
      : outcome === "rejected"
        ? "rejected"
        : outcome === "withdrawn"
          ? "cancelled"
          : "expired";
    const resultOutcome = outcome === "approved"
      ? "accepted"
      : outcome === "rejected"
        ? "rejected"
        : "withdrawn";
    if (current.status !== status) await notifyChatRunMilestones(txDb, current);
    await txDb
      .update(issueThreadInteractions)
      .set({
        status,
        result: {
          ...currentResult,
          version: 1,
          outcome: resultOutcome,
          ...(input.reason ? { reason: input.reason } : {}),
          secretProposal: {
            version: 1,
            status: outcome === "approved" ? "executed" : outcome,
            updatedAt: now.toISOString(),
          },
        },
        resolvedByUserId: input.resolvedByUserId ?? current.resolvedByUserId ?? null,
        resolvedAt: current.resolvedAt ?? now,
        updatedAt: now,
      })
      .where(and(
        eq(issueThreadInteractions.id, current.id),
        inArray(issueThreadInteractions.status, outcome === "approved" ? ["pending", "accepted"] : ["pending"]),
      ));
  }

  async function createSecret(context: ProposalRunContext, input: {
    name: string;
    key?: string | null;
    description?: string | null;
    value: string;
    justification: string;
  }) {
    if (typeof input.name !== "string") throw unprocessable("Secret name is required");
    if (typeof input.justification !== "string") throw unprocessable("Justification is required");
    const name = input.name.trim();
    const justification = input.justification.trim();
    if (!SECRET_NAME_RE.test(name)) throw unprocessable("Secret name must be a slash-separated path without empty segments");
    if (!justification) throw unprocessable("Justification is required");
    if (!input.value) throw unprocessable("Secret value is required");
    if (Buffer.byteLength(input.value, "utf8") > MAX_SECRET_VALUE_BYTES) {
      throw unprocessable(`Secret value must be at most ${MAX_SECRET_VALUE_BYTES} bytes`);
    }
    const proposedKey = normalizeSecretKey(input.key?.trim() || name.split("/").at(-1) || "");
    if (!proposedKey) throw unprocessable("Secret key is required");
    const { run, originIssueId } = await loadRunContext(db, context);
    const prepared = await getSecretProvider("local_encrypted").createSecret({ value: input.value });
    await context.registerForRedaction(input.value);
    return createWithinQuota(
      { companyId: context.companyId, agentId: run.agentId, runId: run.id, issueId: originIssueId },
      async (txDb) => {
        const proposal = await txDb.insert(companySecretProposals).values({
          companyId: context.companyId,
          kind: "secret",
          proposedName: name,
          proposedKey,
          proposedDescription: input.description?.trim() || null,
          justification,
          valueCiphertext: prepared.material,
          valueFingerprintSha256: prepared.fingerprintSha256 ?? prepared.valueSha256,
          valueLength: Buffer.byteLength(input.value, "utf8"),
          proposedByAgentId: run.agentId,
          originIssueId,
          originRunId: run.id,
          expiresAt: new Date(Date.now() + PENDING_EXPIRY_MS),
        }).returning().then((rows) => rows[0]);
        await recordCreated(proposal, txDb);
        return proposal;
      },
    );
  }

  async function createBinding(context: Pick<ProposalRunContext, "companyId" | "heartbeatRunId">, input: {
    secretId?: string | null;
    sourceConfigPath?: string | null;
    secretProposalId?: string | null;
    targetAgentId?: string | null;
    configPath: string;
    justification: string;
    bindingTargetPolicy: "self_and_reports";
  }) {
    const referenceCount = [input.secretId, input.sourceConfigPath, input.secretProposalId]
      .filter((value) => Boolean(value)).length;
    if (referenceCount !== 1) {
      throw badRequest(
        "Binding proposals require exactly one of secretId, sourceConfigPath, or secretProposalId",
      );
    }
    if (!CONFIG_PATH_RE.test(input.configPath)) throw unprocessable("configPath must use env.<KEY> or access.<ALIAS>");
    if (input.sourceConfigPath && !CONFIG_PATH_RE.test(input.sourceConfigPath)) {
      throw unprocessable("sourceConfigPath must use env.<KEY> or access.<ALIAS>");
    }
    if (typeof input.justification !== "string" || !input.justification.trim()) {
      throw unprocessable("Justification is required");
    }
    if (input.justification.trim().length > 20_000) throw unprocessable("Justification must be at most 20000 characters");
    const { run, originIssueId } = await loadRunContext(db, context);
    const targetAgentId = input.targetAgentId ?? run.agentId;
    const [proposerAncestors, targetAncestors] = await Promise.all([
      ancestorIds(db, context.companyId, run.agentId),
      ancestorIds(db, context.companyId, targetAgentId),
    ]);
    if (!bindingTargetAllowed(run.agentId, targetAgentId, targetAncestors)) {
      throw forbidden("Binding proposals may target only the proposing agent or its reports");
    }
    let resolvedSecretId = input.secretId ?? null;
    let sourceSecretLabel: string | null = null;
    // The proposer's own company binding the proposal named by sourceConfigPath,
    // whose version the target gets when the policy applies it (bindingVersion).
    let ownSourceConfigPath: string | null = null;
    if (input.sourceConfigPath) {
      const sourceBinding = await db.select({ id: companySecretBindings.id, secretId: companySecretBindings.secretId })
        .from(companySecretBindings)
        .where(and(
          eq(companySecretBindings.companyId, context.companyId),
          eq(companySecretBindings.targetType, "agent"),
          eq(companySecretBindings.targetId, run.agentId),
          eq(companySecretBindings.configPath, input.sourceConfigPath),
        ))
        .then((rows) => rows[0] ?? null);
      if (sourceBinding) {
        resolvedSecretId = sourceBinding.secretId;
        ownSourceConfigPath = input.sourceConfigPath;
      } else if (run.responsibleUserId) {
        const sourceDeclaration = await db
          .select({ secretId: companySecrets.id })
          .from(userSecretDeclarations)
          .innerJoin(companySecrets, and(
            eq(companySecrets.companyId, context.companyId),
            eq(companySecrets.scope, "user"),
            eq(companySecrets.ownerUserId, run.responsibleUserId),
            eq(companySecrets.userSecretDefinitionId, userSecretDeclarations.userSecretDefinitionId),
            eq(companySecrets.status, "active"),
          ))
          .where(and(
            eq(userSecretDeclarations.companyId, context.companyId),
            eq(userSecretDeclarations.targetType, "agent"),
            eq(userSecretDeclarations.targetId, run.agentId),
            eq(userSecretDeclarations.configPath, input.sourceConfigPath),
          ))
          .then((rows) => rows[0] ?? null);
        resolvedSecretId = sourceDeclaration?.secretId ?? null;
      }
      if (!resolvedSecretId) throw notFound("Source secret binding not found");
    }
    if (resolvedSecretId) {
      const secret = await db.select().from(companySecrets).where(and(
        eq(companySecrets.id, resolvedSecretId),
        eq(companySecrets.companyId, context.companyId),
      )).then((rows) => rows[0] ?? null);
      const sourceBindingAllowsUserSecret = Boolean(input.sourceConfigPath) && secret?.scope === "user";
      if (
        !secret
        || secret.status === "deleted"
        || (secret.scope !== "company" && !sourceBindingAllowsUserSecret)
      ) {
        throw notFound("Secret not found");
      }
      sourceSecretLabel = secret.name;
    }
    // Live events of this request are published only after its transaction
    // commits, so a binding that rolls back is never announced.
    const publications: ActivityPublication[] = [];
    const created = await createWithinQuota(
      { companyId: context.companyId, agentId: run.agentId, runId: run.id, issueId: originIssueId },
      async (txDb) => {
        let liveSecret: PolicySecret | null = null;
        if (resolvedSecretId) {
          // Hold the secret against a concurrent delete: the delete marks it
          // deleted first, then settles the proposals that reference it. The
          // same share lock orders this request after a company admin's
          // concurrent mark of the secret (updateBindingPolicy).
          liveSecret = await txDb.select(policySecretColumns).from(companySecrets)
            .where(and(eq(companySecrets.id, resolvedSecretId), eq(companySecrets.companyId, context.companyId)))
            .for("share").then((rows) => rows[0] ?? null);
          if (!liveSecret || liveSecret.status === "deleted") throw notFound("Secret not found");
        }
        if (input.secretProposalId) {
          const dependency = await txDb.select().from(companySecretProposals).where(and(
            eq(companySecretProposals.id, input.secretProposalId),
            eq(companySecretProposals.companyId, context.companyId),
          )).for("update").then((rows) => rows[0] ?? null);
          if (!dependency || dependency.kind !== "secret") throw notFound("Secret proposal not found");
          if (dependency.status !== "pending") {
            throw unprocessable(
              "Prerequisite secret proposal is no longer pending; use secretId to reference an approved secret",
            );
          }
          sourceSecretLabel = dependency.proposedName;
        }
        if (!sourceSecretLabel) throw conflict("Binding proposal source secret label is unavailable");
        // Kept with the request: after a wait the run may hold no task any more and work for another person.
        const requestedOnIssueId = originIssueId ?? boundRunIssueId(run);
        const authority = await bindingAuthority(txDb, {
          companyId: context.companyId, proposerAgentId: run.agentId, targetAgentId, originRunId: run.id,
          issueId: requestedOnIssueId, userId: run.responsibleUserId,
        }, false);
        if (authority === "closed") throw conflict(CLOSED_BINDING_REASON);
        const refusal = liveSecret && refusedItem(liveSecret);
        if (refusal) throw refusal;
        const decision: PolicyDecision = authority === "automatic" && resolvedSecretId && liveSecret
          ? await policyDecision(txDb, {
              companyId: context.companyId,
              proposerAgentId: run.agentId,
              proposerRunId: run.id,
              targetAgentId,
              secretId: resolvedSecretId,
              secret: liveSecret,
              ownSource: ownSourceConfigPath ? { configPath: ownSourceConfigPath, versionSelector: null } : null,
            })
          : { kind: "card" };
        const proposal = await txDb.insert(companySecretProposals).values({
          companyId: context.companyId,
          kind: "binding",
          justification: input.justification.trim(),
          secretId: resolvedSecretId,
          secretProposalId: input.secretProposalId ?? null,
          targetType: "agent",
          targetId: targetAgentId,
          configPath: input.configPath,
          bindingTargetPolicySnapshot: input.bindingTargetPolicy,
          proposerAncestorIdsSnapshot: proposerAncestors,
          targetAncestorIdsSnapshot: targetAncestors,
          proposedByAgentId: run.agentId,
          originIssueId,
          originRunId: run.id,
          requestedOnIssueId,
          requestedForUserId: run.responsibleUserId,
          waitsFor: decision.kind === "wait" ? WAITS_FOR_TARGET_CONVERSATIONS : null,
          sourceConfigPath: ownSourceConfigPath,
          // The version the named source held when the policy decided; a waiting
          // binding applies only while the source still holds it.
          sourceVersionSelector: ownSourceConfigPath && decision.kind !== "card" ? String(decision.versionSelector) : null,
          expiresAt: new Date(Date.now() + PENDING_EXPIRY_MS),
        }).returning().then((rows) => rows[0]);
        await recordCreated(proposal, txDb, publications);
        if (decision.kind === "apply") {
          return applyBindingByPolicy(txDb, proposal, decision, publications);
        }
        if (decision.kind === "wait") {
          await logActivity(txDb, {
            companyId: proposal.companyId,
            actorType: "agent",
            actorId: proposal.proposedByAgentId,
            action: "secret.proposal.waiting",
            entityType: "company_secret_proposal",
            entityId: proposal.id,
            agentId: proposal.proposedByAgentId,
            runId: proposal.originRunId,
            details: {
              issueId: proposal.originIssueId,
              waitsFor: WAITS_FOR_TARGET_CONVERSATIONS,
              keptConversations: decision.keptConversations,
              unfinishedRuns: decision.unfinishedRuns,
              versionSelector: decision.versionSelector,
              targetAgentId,
              secretId: resolvedSecretId,
              sourceConfigPath: decision.sourceConfigPath,
            },
          }, publications);
          return proposal;
        }
        return createBindingInteraction(txDb, proposal, sourceSecretLabel);
      },
    );
    for (const publication of publications) publishActivity(publication);
    return created;
  }

  /**
   * What the company's agent secret binding policy does with a binding
   * proposal. It may apply it only when all of these hold: the policy is
   * `automatic`; the secret is an active company-scope secret (a pending secret
   * proposal and a person's own user secret go to a person); no company admin
   * marked it as holding a client's or another party's data; a company admin
   * has sorted it (every company secret starts unsorted, decided from the
   * stored rows, never from a name); no connection or
   * grant uses it as its own credential, since holding a connection is no
   * right to its raw key (a sign-in token is refused outright when written);
   * and the target is not a person's own main agent. The proposer need not hold the secret
   * itself; the target is already limited to the proposer and its reports. The
   * company row and the proposer's bindings of the secret are read under a
   * share lock to the end of the transaction, so a concurrent change waits and
   * what is read is what applies.
   *
   * For a 1Password pointer, the read check must pass too: the proposer, in its
   * run, and the target, with no run (one check when they are the same agent),
   * must pass the shared account audience and tool access checks.
   *
   * A target that holds a kept conversation waits instead: applying would start
   * each of them over at its next run, so the binding stays pending and applies
   * when the target has none left (settleWaitingBindings). Everything else gets
   * a person's card.
   */
  async function policyDecision(txDb: Db, input: {
    companyId: string;
    proposerAgentId: string;
    /** The proposer's run when it asks; null when a waiting binding is settled. */
    proposerRunId: string | null;
    targetAgentId: string;
    secretId: string;
    secret: PolicySecret;
    ownSource: OwnSource | null;
  }): Promise<PolicyDecision> {
    if (input.secret.scope !== "company" || input.secret.status !== "active") return { kind: "card" };
    // bindingAuthority holds the company and agent rows until this decision commits.
    // A connection's sign-in token is left to the write, which refuses it
    // outright, sorted or not: no card is made for one.
    const secrets = secretService(txDb);
    const signInToken = (await secrets.findConnectionOAuthTokenSecretIds(input.companyId, [input.secretId], txDb)).size > 0;
    // A marked secret, and one no company admin has sorted yet, wait for a person.
    // Both are read here, in the caller's transaction, so a waiting binding is
    // checked again when it applies: a secret sorted as client data meanwhile
    // goes to a person. The caller holds the secret row for share, which
    // orders this read after a company admin's concurrent sort or mark of it.
    const [marked, unsorted] = signInToken ? [null, null] : await Promise.all([
      txDb.select({ secretId: companySecretBindingApprovalRequirements.secretId })
        .from(companySecretBindingApprovalRequirements)
        .where(and(
          eq(companySecretBindingApprovalRequirements.companyId, input.companyId),
          eq(companySecretBindingApprovalRequirements.secretId, input.secretId),
        ))
        .then((rows) => rows[0] ?? null),
      txDb.select({ secretId: companySecretBindingUnsortedSecrets.secretId })
        .from(companySecretBindingUnsortedSecrets)
        .where(and(
          eq(companySecretBindingUnsortedSecrets.companyId, input.companyId),
          eq(companySecretBindingUnsortedSecrets.secretId, input.secretId),
        ))
        .then((rows) => rows[0] ?? null),
    ]);
    if (marked || unsorted) return { kind: "card" };
    // Read in the caller's transaction, so a waiting binding is checked again
    // when it applies: a secret that became a connection's credential while it
    // waited goes to a person. A connection's sign-in token is left to the
    // write, which refuses it outright, as before.
    const connectionCredential = await secrets.findConnectionCredentialSecretIds(input.companyId, [input.secretId], txDb);
    if (connectionCredential.size > 0 && !signInToken) {
      return { kind: "card" };
    }
    const version = await bindingVersion(txDb, input);
    if (!version || await isPersonsPrimaryAgent(txDb, input.companyId, input.targetAgentId)) return { kind: "card" };
    if (!(await readCheckPasses(txDb, input))) return { kind: "card" };
    const hold = await targetConversationHold(txDb, input.companyId, input.targetAgentId);
    if (hold.total > 0) {
      return { kind: "wait", keptConversations: hold.sessions, unfinishedRuns: hold.runs, ...version };
    }
    return { kind: "apply", ...version };
  }

  /**
   * The read check for a binding of a 1Password pointer, as a preview that
   * counts against no limit. Any other secret passes. The proposer is decided
   * in its run when it asks, and with no run when a waiting binding is settled;
   * a target that is another agent is always decided with no run, since the
   * binding applies in every run of it.
   */
  async function readCheckPasses(txDb: Db, input: {
    companyId: string;
    proposerAgentId: string;
    proposerRunId: string | null;
    targetAgentId: string;
    secret: PolicySecret;
  }) {
    if (!isOnePasswordPointer(input.secret)) return true;
    const readCheck = onePasswordReadCheckService(txDb);
    const checks = [{ agentId: input.proposerAgentId, runId: input.proposerRunId }];
    if (input.targetAgentId !== input.proposerAgentId) checks.push({ agentId: input.targetAgentId, runId: null });
    for (const agent of checks) {
      const outcome = await readCheck.checkSecretForAgent({
        companyId: input.companyId,
        agentId: agent.agentId,
        runId: agent.runId,
        secret: input.secret,
        mode: "preview",
      });
      if (!outcome.allowed) return false;
    }
    return true;
  }

  /**
   * The version the target gets: the one the proposer itself uses. For a
   * request that named the proposer's own binding by sourceConfigPath, that is
   * the version the proposer's configuration binds at that path, read in the
   * caller's transaction: it must bind the same secret there, and when a
   * waiting binding applies, with the same version as when the policy first
   * decided. Any save of the proposer's configuration that keeps that holds
   * (an unrelated alias added, the configuration saved again) changes nothing;
   * if the path is gone, or names another secret or version, or selects no
   * usable version, it returns null and a person decides. For a request that
   * named no source, it is the one version all of the proposer's own bindings
   * of the secret select; when the proposer holds none, or they select
   * different versions, the target gets the latest version, as a person's
   * approval gives. Those bindings are held for share.
   *
   * Either way the company's agent rows are locked first, as the apply path
   * locks them (assertBindingSnapshotCurrent), and before any other agent row
   * or binding row lock of this transaction. A write of the proposer's
   * configuration, such as a person's approval of a binding onto it, takes
   * the same order (agent rows, then binding rows), so it either commits
   * before this read or waits for this transaction, and neither waits for
   * the other.
   */
  async function bindingVersion(txDb: Db, input: {
    companyId: string;
    proposerAgentId: string;
    secretId: string;
    ownSource: OwnSource | null;
  }): Promise<{ sourceConfigPath: string | null; versionSelector: SecretVersionSelector } | null> {
    if (input.ownSource) {
      const proposer = await txDb.select({ adapterConfig: agents.adapterConfig }).from(agents)
        .where(and(eq(agents.id, input.proposerAgentId), eq(agents.companyId, input.companyId)))
        .then((rows) => rows[0] ?? null);
      const configPath = input.ownSource.configPath;
      const held = collectSecretRefs(proposer?.adapterConfig).find((ref) => ref.configPath === configPath);
      if (!held || held.secretId !== input.secretId) return null;
      const heldSelector = String(held.versionSelector ?? "latest");
      if (input.ownSource.versionSelector !== null && heldSelector !== input.ownSource.versionSelector) return null;
      const versionSelector = usableVersionSelector(heldSelector);
      return versionSelector === null ? null : { sourceConfigPath: configPath, versionSelector };
    }
    const rows = await txDb.select({
      id: companySecretBindings.id,
      configPath: companySecretBindings.configPath,
      versionSelector: companySecretBindings.versionSelector,
    })
      .from(companySecretBindings)
      .where(and(
        eq(companySecretBindings.companyId, input.companyId),
        eq(companySecretBindings.targetType, "agent"),
        eq(companySecretBindings.targetId, input.proposerAgentId),
        eq(companySecretBindings.secretId, input.secretId),
      ))
      .orderBy(companySecretBindings.id)
      .for("share");
    const source = new Set(rows.map((row) => row.versionSelector)).size === 1 ? rows[0] : undefined;
    const versionSelector = source ? usableVersionSelector(source.versionSelector) : null;
    return source && versionSelector !== null
      ? { sourceConfigPath: source.configPath, versionSelector }
      : { sourceConfigPath: null, versionSelector: "latest" };
  }

  /**
   * Applies a binding under the `automatic` policy, in the caller's
   * transaction, with the steps a person's approval runs: the expiry and
   * chain-of-command checks, the agent configuration write, and the approval
   * record. Any failure rolls the transaction back.
   */
  async function applyBindingByPolicy(
    txDb: Db,
    proposal: Proposal,
    source: { sourceConfigPath: string | null; versionSelector: SecretVersionSelector },
    publications: ActivityPublication[],
  ) {
    assertNotExpired(proposal);
    await assertBindingSnapshotCurrent(proposal, txDb, true);
    if (!proposal.secretId || !proposal.targetId) throw conflict("Binding proposal has no approved secret");
    // Only a secret of the proposal's own company is read.
    const liveSecret = await txDb.select().from(companySecrets)
      .where(and(eq(companySecrets.id, proposal.secretId), eq(companySecrets.companyId, proposal.companyId)))
      .then((rows) => rows[0] ?? null);
    if (!liveSecret || liveSecret.status !== "active") {
      throw conflict("Binding proposal secret is not active");
    }
    const approver: BindingApprover = {
      kind: "policy",
      mode: "automatic",
      agentId: proposal.proposedByAgentId,
      runId: proposal.originRunId,
      sourceConfigPath: source.sourceConfigPath,
      targetAgentId: proposal.targetId,
      versionSelector: source.versionSelector,
    };
    await applyBindingApproval(txDb, proposal, liveSecret, approver, publications);
    // The record of who made the binding, for the checks at each delivery and for a cut-over.
    await recordPolicyMadeBinding(txDb, {
      companyId: proposal.companyId,
      agentId: proposal.targetId,
      configPath: proposal.configPath!,
      secretId: liveSecret.id,
      proposalId: proposal.id,
    });
    return markApproved(txDb, proposal, {
      approver,
      appliedBindingConfigPath: proposal.configPath,
      publications,
    });
  }

  type SettleOutcome = "applied" | "waiting" | "card" | "rejected" | "expired" | "skipped";

  /**
   * Settles one binding proposal that waits for its target's kept
   * conversations to end: applies it when the target has none left; keeps it
   * waiting (and stamps the check) while it has some; gives it a person's card
   * when the policy no longer allows it (the policy turned to approval, the
   * secret was marked or sorted as client data or became a connection's or
   * grant's own credential, a 1Password pointer no longer passes the read
   * check, the target became a person's own main agent, or the source the
   * request named is gone or names another secret or version); and rejects it
   * with the reason if the proposer loses authority, the operator no longer
   * serves the linked item, or the write fails. Closure expires it just as it
   * expires a linked card.
   */
  async function settleWaitingBinding(companyId: string, proposalId: string, requestedOnIssueId: string | null): Promise<SettleOutcome> {
    const publications: ActivityPublication[] = [];
    const outcome = await db.transaction(async (tx) => {
      const txDb = tx as unknown as Db;
      // Terminal task updates and card answers lock the task before its
      // proposals. Take the same order here, then re-read the proposal.
      if (requestedOnIssueId) {
        await tx.select({ id: issues.id }).from(issues)
          .where(and(eq(issues.companyId, companyId), eq(issues.id, requestedOnIssueId))).for("update");
      }
      const proposal = await getById(companyId, proposalId, txDb, true);
      if (!proposal || proposal.status !== "pending" || proposal.waitsFor !== WAITS_FOR_TARGET_CONVERSATIONS) {
        return "skipped" as const;
      }
      if (proposal.expiresAt.getTime() <= Date.now() || !proposal.secretId || !proposal.targetId) return "skipped" as const;
      // Never release the proposal lock between refusing the write and
      // recording its reason: simultaneous settlers see one terminal result.
      async function finish(status: "rejected" | "expired", reason: string) {
        await transition(companyId, proposalId, status, { reason }, txDb, publications);
        return status;
      }
      // Only a secret of the proposal's own company: an id that names another
      // company's secret reads as no secret, and the request is rejected
      // without reading, showing or applying anything of that secret.
      const live = await txDb.select({ ...policySecretColumns, name: companySecrets.name })
        .from(companySecrets)
        .where(and(eq(companySecrets.id, proposal.secretId), eq(companySecrets.companyId, companyId)))
        .for("share").then((rows) => rows[0] ?? null);
      let authority;
      try {
        authority = await bindingAuthority(txDb, {
          companyId, proposerAgentId: proposal.proposedByAgentId, targetAgentId: proposal.targetId,
          originRunId: proposal.originRunId, issueId: proposal.requestedOnIssueId, userId: proposal.requestedForUserId,
        }, true);
      } catch (error) {
        if (!(error instanceof HttpError) || error.status !== 403) throw error;
        return finish("rejected", error.message);
      }
      if (authority === "closed") return finish("expired", CLOSED_BINDING_REASON);
      if (!live) return finish("rejected", "The binding could not be applied: its secret is not a secret of this company");
      const refusal = refusedItem(live);
      if (refusal) return finish("rejected", refusal.message);
      const decision: PolicyDecision = authority === "approval" ? { kind: "card" } : await policyDecision(txDb, {
        companyId,
        proposerAgentId: proposal.proposedByAgentId,
        proposerRunId: null,
        targetAgentId: proposal.targetId,
        secretId: proposal.secretId,
        secret: live,
        // A request that named its source applies only while the proposer's
        // configuration still binds that secret there at the version the
        // policy first decided on; a row without that version goes to a person.
        ownSource: proposal.sourceConfigPath
          ? { configPath: proposal.sourceConfigPath, versionSelector: proposal.sourceVersionSelector ?? "" }
          : null,
      });
      const thisProposal = and(eq(companySecretProposals.id, proposal.id), eq(companySecretProposals.companyId, companyId));
      if (decision.kind === "wait") {
        // Stamping the check moves it behind every other due binding (settleWaitingBindings).
        await txDb.update(companySecretProposals).set({ updatedAt: new Date() }).where(thisProposal);
        return "waiting" as const;
      }
      if (decision.kind === "card") {
        // The card keeps the hold the binding waited for: a person's approval
        // writes it only once the target holds no kept conversation or
        // unfinished run, so none of them starts over (approve).
        const [stopped] = await txDb.update(companySecretProposals)
          .set({ waitsFor: null, approvalWaitsFor: WAITS_FOR_TARGET_CONVERSATIONS, updatedAt: new Date() })
          .where(thisProposal).returning();
        if (!stopped) return "skipped" as const;
        await logActivity(txDb, {
          companyId,
          actorType: "system",
          actorId: AGENT_SECRET_BINDING_POLICY_ACTOR_ID,
          action: "secret.proposal.waiting_ended",
          entityType: "company_secret_proposal",
          entityId: proposal.id,
          agentId: proposal.proposedByAgentId,
          runId: proposal.originRunId,
          details: { issueId: proposal.originIssueId, outcome: "person_card" },
        }, publications);
        await createBindingInteraction(txDb, stopped, live.name);
        return "card" as const;
      }
      const published = publications.length;
      try {
        await tx.transaction(async (inner) => {
          await applyBindingByPolicy(inner as unknown as Db, proposal, decision, publications);
        });
        return "applied" as const;
      } catch (error) {
        if (!(error instanceof HttpError)) throw error;
        // The savepoint rolled back what the failed write logged; announce none of it.
        publications.length = published;
        return finish("rejected", `The binding could not be applied when the target's conversations ended: ${error.message}`);
      }
    });
    for (const publication of publications) publishActivity(publication);
    return outcome;
  }

  /**
   * Settles up to 50 of a company's waiting bindings; called by the proposal
   * deadline work, which a run's end also starts. Due ones come first (a run
   * of the target ended since the last check, or the ten minutes passed), then
   * the ones checked longest ago. A check that leaves a binding waiting stamps
   * it, which moves it behind the others, so a binding beyond the first 50 is
   * reached on the next pass instead of never.
   */
  async function settleWaitingBindings(companyId: string, now = new Date()) {
    const recheckBefore = new Date(now.getTime() - WAITING_BINDING_RECHECK_MS);
    const due = sql`(${lte(companySecretProposals.updatedAt, recheckBefore)} or ${targetRunEndedSinceCheck})`;
    const waiting = await db.select({
      id: companySecretProposals.id, requestedOnIssueId: companySecretProposals.requestedOnIssueId,
    }).from(companySecretProposals).where(and(
      eq(companySecretProposals.companyId, companyId),
      eq(companySecretProposals.status, "pending"),
      eq(companySecretProposals.waitsFor, WAITS_FOR_TARGET_CONVERSATIONS),
    )).orderBy(
      sql`case when ${due} then 0 else 1 end`,
      companySecretProposals.updatedAt,
      companySecretProposals.id,
    ).limit(WAITING_BINDING_SETTLE_LIMIT);
    const outcomes: Record<SettleOutcome, number> = { applied: 0, waiting: 0, card: 0, rejected: 0, expired: 0, skipped: 0 };
    for (const row of waiting) {
      try {
        outcomes[await settleWaitingBinding(companyId, row.id, row.requestedOnIssueId)] += 1;
      } catch (error) {
        if (error instanceof HttpError && error.status === 409) { outcomes.skipped += 1; continue; }
        throw error;
      }
    }
    return outcomes;
  }

  async function enrich(proposal: Proposal) {
    const [proposer, target, originIssue, secret, secretProposal] = await Promise.all([
      db.select({ id: agents.id, name: agents.name, icon: agents.icon, appearance: agents.appearance }).from(agents)
        .where(eq(agents.id, proposal.proposedByAgentId)).then((rows) => rows[0] ?? null),
      proposal.targetId
        ? db.select({ id: agents.id, name: agents.name, icon: agents.icon, appearance: agents.appearance }).from(agents)
            .where(eq(agents.id, proposal.targetId)).then((rows) => rows[0] ?? null)
        : Promise.resolve(null),
      proposal.originIssueId
        ? db.select({ id: issues.id, key: issues.identifier, title: issues.title }).from(issues)
            .where(eq(issues.id, proposal.originIssueId)).then((rows) => rows[0] ?? null)
        : Promise.resolve(null),
      proposal.secretId
        ? db.select({ name: companySecrets.name }).from(companySecrets)
            .where(eq(companySecrets.id, proposal.secretId)).then((rows) => rows[0] ?? null)
        : Promise.resolve(null),
      proposal.secretProposalId
        ? db.select({ proposedName: companySecretProposals.proposedName }).from(companySecretProposals)
            .where(eq(companySecretProposals.id, proposal.secretProposalId)).then((rows) => rows[0] ?? null)
        : Promise.resolve(null),
    ]);
    if (!proposer) throw notFound("Proposal agent not found");
    // A short value can be guessed from its plain hash or its length: no answer holds either.
    const {
      valueCiphertext: _ciphertext,
      valueFingerprintSha256: _fingerprint,
      valueLength: _length,
      bindingTargetPolicySnapshot: _policy,
      proposerAncestorIdsSnapshot: _proposerAncestors,
      targetAncestorIdsSnapshot: _targetAncestors,
      sourceConfigPath: _sourceConfigPath,
      sourceVersionSelector: _sourceVersionSelector,
      requestedOnIssueId,
      requestedForUserId: _requestedForUserId,
      ...safe
    } = proposal;
    const waiting = proposal.status === "pending" && proposal.waitsFor === WAITS_FOR_TARGET_CONVERSATIONS;
    return {
      ...safe,
      secretName: secret?.name ?? null,
      secretProposalName: secretProposal?.proposedName ?? null,
      proposedBy: withAgentAppearance(proposer),
      target: target ? withAgentAppearance(target) : null,
      originIssue,
      // Plain words for the proposer and the target while the policy holds the binding.
      waitingNote: waiting
        ? `Pending: the secret is not attached yet. It is attached by itself once ${target?.name ?? "this agent"}'s open conversations and `
          + "unfinished runs have all ended, so that none starts over. "
          + (requestedOnIssueId ? "It ends without being attached when the task it was asked on is finished or cancelled, "
            + "also when the asking agent finishes it, or at expiresAt (14 days after it was raised). "
            : "If they have not ended by expiresAt (14 days after it was raised), it ends without being attached. ")
          + `If the value is needed now: ask a person to attach it in ${target?.name ?? "the agent"}'s settings, or fetch it at run time `
          + "where it is kept (for example 1Password), inside the script that uses it."
        : null,
    };
  }

  async function listForAgent(
    companyId: string,
    agentId: string,
    options: { limit?: number; offset?: number } = {},
  ) {
    const rows = await db.select().from(companySecretProposals).where(and(
      eq(companySecretProposals.companyId, companyId),
      or(
        eq(companySecretProposals.proposedByAgentId, agentId),
        and(eq(companySecretProposals.kind, "binding"), eq(companySecretProposals.targetId, agentId)),
      ),
    )).orderBy(desc(companySecretProposals.createdAt))
      .limit(options.limit ?? DEFAULT_PROPOSAL_LIST_LIMIT)
      .offset(options.offset ?? 0);
    return Promise.all(rows.map(enrich));
  }

  async function listForBoard(
    companyId: string,
    status?: string | null,
    options: { limit?: number; offset?: number; order?: "created" | "resolved" } = {},
  ) {
    const rows = await db.select().from(companySecretProposals).where(and(
      eq(companySecretProposals.companyId, companyId),
      status ? eq(companySecretProposals.status, status) : undefined,
    )).orderBy(
      // "resolved" puts the most recent decisions first; undecided rows follow by age.
      ...(options.order === "resolved"
        ? [sql`${companySecretProposals.resolvedAt} desc nulls last`, desc(companySecretProposals.createdAt)]
        : [desc(companySecretProposals.createdAt)]),
    )
      .limit(options.limit ?? DEFAULT_PROPOSAL_LIST_LIMIT)
      .offset(options.offset ?? 0);
    return Promise.all(rows.map(enrich));
  }

  async function assertBindingSnapshotCurrent(proposal: Proposal, dbClient: Db = db, lockForUpdate = false) {
    if (proposal.kind !== "binding" || !proposal.targetId) return;
    const snapshotAllowed = proposal.bindingTargetPolicySnapshot === "self_and_reports"
      && bindingTargetAllowed(proposal.proposedByAgentId, proposal.targetId, proposal.targetAncestorIdsSnapshot ?? []);
    const currentTargetAncestors = await ancestorIds(
      dbClient,
      proposal.companyId,
      proposal.targetId,
      lockForUpdate,
    );
    const currentAllowed = bindingTargetAllowed(proposal.proposedByAgentId, proposal.targetId, currentTargetAncestors);
    if (!snapshotAllowed || !currentAllowed) {
      throw conflict("Binding proposal target is no longer allowed by its proposal-time and current chain-of-command policy");
    }
  }

  async function applySecretApproval(txDb: Db, proposal: Proposal, input: {
    resolvedByUserId: string;
    overrides?: { name?: string; description?: string | null; providerConfigId?: string | null };
  }) {
    if (!proposal.valueCiphertext) throw conflict("Proposed secret value is no longer available");
    const name = input.overrides?.name?.trim() || proposal.proposedName || "";
    if (!SECRET_NAME_RE.test(name)) throw unprocessable("Secret name must be a slash-separated path without empty segments");
    const value = await getSecretProvider("local_encrypted").resolveVersion({
      material: proposal.valueCiphertext,
      externalRef: null,
    });
    const secrets = secretService(txDb);
    const providerConfigId = input.overrides?.providerConfigId ?? null;
    const providerConfig = providerConfigId
      ? await secrets.getProviderConfigById(providerConfigId)
      : null;
    if (providerConfigId && (!providerConfig || providerConfig.companyId !== proposal.companyId)) {
      throw notFound("Provider vault not found");
    }
    const provider = (providerConfig?.provider ?? "local_encrypted") as SecretProvider;
    const created = await secrets.create(
      proposal.companyId,
      {
        name,
        key: proposal.proposedKey || normalizeSecretKey(name.split("/").at(-1) || ""),
        provider,
        providerConfigId,
        value,
        description: input.overrides?.description === undefined
          ? proposal.proposedDescription
          : input.overrides.description,
      },
      { userId: input.resolvedByUserId, agentId: proposal.proposedByAgentId },
    );
    await logActivity(txDb, {
      companyId: proposal.companyId,
      actorType: "user",
      actorId: input.resolvedByUserId,
      action: "secret.created",
      entityType: "secret",
      entityId: created.id,
      agentId: proposal.proposedByAgentId,
      runId: proposal.originRunId,
      details: { name: created.name, provider: created.provider, proposalId: proposal.id },
    });
    return created;
  }

  async function markApproved(txDb: Db, proposal: Proposal, input: {
    approver: BindingApprover;
    createdSecretId?: string | null;
    appliedBindingConfigPath?: string | null;
    publications?: ActivityPublication[];
  }) {
    const { approver } = input;
    const resolvedByUserId = approver.kind === "user" ? approver.userId : null;
    const now = new Date();
    await notifyDeliveryWork(txDb, DELIVERY_QUEUES.secretProposalExpiry, proposal.companyId);
    const updated = await txDb.update(companySecretProposals).set({
      status: "approved",
      resolvedByUserId,
      resolvedByPolicy: approver.kind === "policy" ? approver.mode : null,
      // A settled proposal waits for nothing (the shared view's contract).
      waitsFor: null,
      approvalWaitsFor: null,
      resolvedAt: now,
      createdSecretId: input.createdSecretId ?? null,
      appliedBindingConfigPath: input.appliedBindingConfigPath ?? null,
      valueCiphertext: null,
      ciphertextScrubbedAt: now,
      updatedAt: now,
    }).where(and(
      eq(companySecretProposals.id, proposal.id),
      eq(companySecretProposals.companyId, proposal.companyId),
      eq(companySecretProposals.status, "pending"),
    )).returning().then((rows) => rows[0] ?? null);
    if (!updated) throw conflict("Proposal is no longer pending");
    await logActivity(txDb, {
      companyId: proposal.companyId,
      actorType: approver.kind === "user" ? "user" : "system",
      actorId: approver.kind === "user" ? approver.userId : AGENT_SECRET_BINDING_POLICY_ACTOR_ID,
      action: "secret.proposal.approved",
      entityType: "company_secret_proposal",
      entityId: proposal.id,
      agentId: proposal.proposedByAgentId,
      runId: proposal.originRunId,
      details: {
        issueId: proposal.originIssueId,
        createdSecretId: input.createdSecretId ?? null,
        appliedBindingConfigPath: input.appliedBindingConfigPath ?? null,
        ciphertextScrubbed: true,
        ...(approver.kind === "policy"
          ? {
              approvedBy: "policy",
              policy: AGENT_SECRET_BINDING_POLICY_ACTOR_ID,
              mode: approver.mode,
              proposerAgentId: approver.agentId,
              targetAgentId: approver.targetAgentId,
              secretId: proposal.secretId,
              sourceConfigPath: approver.sourceConfigPath,
              versionSelector: approver.versionSelector,
            }
          : {}),
      },
    }, input.publications);
    await reflectProposalLifecycleOnInteraction(txDb, proposal, "approved", { resolvedByUserId });
    return updated;
  }

  function isBlankConfigValue(value: unknown) {
    if (value === undefined || value === "") return true;
    const record = asRecord(value);
    return record.type === "plain" && record.value === "";
  }

  /**
   * Whether a config value stands in the way of this binding. A person may
   * approve the binding that is already there, as one the policy made: it then
   * becomes theirs. The policy never writes over a value, not even the same
   * binding, which a person may have approved. A saved reference also holds the
   * defaults a save fills in, and its keys come back in another order.
   */
  function isPathTaken(existing: unknown, binding: Record<string, unknown>, approver: BindingApprover) {
    if (isBlankConfigValue(existing)) return false;
    if (approver.kind !== "user") return true;
    const savedDefaults = { projectionClass: "unclassified", projectionAllowlistKey: null };
    return !isDeepStrictEqual({ ...savedDefaults, ...asRecord(existing) }, { ...savedDefaults, ...binding });
  }

  async function applyBindingApproval(
    txDb: Db,
    proposal: Proposal,
    secret: typeof companySecrets.$inferSelect,
    approver: BindingApprover,
    publications?: ActivityPublication[],
  ) {
    if (!proposal.targetId || !proposal.configPath) throw conflict("Binding proposal is incomplete");
    const agentSvc = agentService(txDb);
    const target = await agentSvc.getById(proposal.targetId);
    if (!target || target.companyId !== proposal.companyId) throw notFound("Target agent not found");
    const adapterConfig = { ...asRecord(target.adapterConfig) };
    const [namespace, key] = proposal.configPath.split(".", 2);
    const userSecretDefinition = secret.scope === "user" && secret.userSecretDefinitionId
      ? await txDb.select({ key: userSecretDefinitions.key }).from(userSecretDefinitions).where(and(
          eq(userSecretDefinitions.id, secret.userSecretDefinitionId),
          eq(userSecretDefinitions.companyId, proposal.companyId),
          eq(userSecretDefinitions.status, "active"),
        )).then((rows) => rows[0] ?? null)
      : null;
    if (secret.scope === "user" && !userSecretDefinition) {
      throw conflict("Binding proposal user secret definition is not active");
    }
    const binding = userSecretDefinition
      ? {
          type: "user_secret_ref",
          key: userSecretDefinition.key,
          version: "latest",
          required: true,
          allowMissingOverride: false,
        }
      : {
          type: "secret_ref",
          secretId: secret.id,
          // A person approves the latest version, as before. The policy passes
          // on the version the proposer itself uses (bindingVersion).
          version: approver.kind === "policy" ? approver.versionSelector : "latest",
        };
    if (namespace === "env") {
      const env = { ...asRecord(adapterConfig.env) };
      const existing = env[key];
      if (isPathTaken(existing, binding, approver)) {
        throw conflict(`Agent config path already exists: ${proposal.configPath}`);
      }
      adapterConfig.env = { ...env, [key]: binding };
    } else {
      const existing = adapterConfig[proposal.configPath];
      if (isPathTaken(existing, binding, approver)) {
        throw conflict(`Agent config path already exists: ${proposal.configPath}`);
      }
      adapterConfig[proposal.configPath] = binding;
    }
    const updated = await updateAgentConfigurationInTransaction(txDb, target.id, { adapterConfig }, {
      recordRevision: approver.kind === "user"
        ? { createdByUserId: approver.userId, source: "patch" }
        : { createdByAgentId: approver.agentId, source: "patch" },
    }, publications);
    if (!updated) throw notFound("Target agent not found");
    await logActivity(txDb, approver.kind === "user"
      ? {
          companyId: proposal.companyId,
          actorType: "user",
          actorId: approver.userId,
          action: "agent.updated",
          entityType: "agent",
          entityId: target.id,
          details: { adapterConfig: true, proposalId: proposal.id, configPath: proposal.configPath },
        }
      : {
          companyId: proposal.companyId,
          actorType: "agent",
          actorId: approver.agentId,
          agentId: approver.agentId,
          runId: approver.runId,
          action: "agent.updated",
          entityType: "agent",
          entityId: target.id,
          details: {
            adapterConfig: true,
            proposalId: proposal.id,
            configPath: proposal.configPath,
            approvedByPolicy: approver.mode,
          },
        }, publications);
  }

  async function approve(companyId: string, proposalId: string, input: {
    resolvedByUserId: string;
    cascade?: boolean;
    overrides?: { name?: string; description?: string | null; providerConfigId?: string | null };
    assertCanResolve?: (proposal: Proposal, txDb: Db) => Promise<void>;
  }) {
    const loadForApproval = async (txDb: Db) => {
      const proposal = await requirePending(companyId, proposalId, txDb, true);
      // The policy applies a waiting binding by itself once its target's open
      // conversations and unfinished runs end; applying it now would start
      // them over. It can be rejected, never approved early.
      if (proposal.kind === "binding" && proposal.waitsFor === WAITS_FOR_TARGET_CONVERSATIONS) {
        throw conflict(
          "This binding applies by itself when its target's open conversations and unfinished runs end; it cannot be approved before then",
          { code: "secret_binding_waits_for_target" },
        );
      }
      assertNotExpired(proposal);
      await input.assertCanResolve?.(proposal, txDb);
      await assertBindingSnapshotCurrent(proposal, txDb, true);
      // A card that waited for its target keeps that hold. Checked in the
      // transaction that writes the binding, after the company's agent rows
      // are locked (assertBindingSnapshotCurrent): while the target holds a
      // kept conversation or an unfinished run, approving would start it over.
      if (
        proposal.kind === "binding"
        && proposal.approvalWaitsFor === WAITS_FOR_TARGET_CONVERSATIONS
        && proposal.targetId
        && (await targetConversationHold(txDb, companyId, proposal.targetId)).total > 0
      ) {
        throw conflict(
          "This binding waited for its target's open conversations and unfinished runs, which have not ended; it can be approved once they have",
          { code: "secret_binding_target_busy" },
        );
      }
      return proposal;
    };
    const saved = await db.transaction(async (tx) => {
      const txDb = tx as unknown as Db;
      const proposal = await loadForApproval(txDb);
      if (proposal.kind === "secret") {
        const created = await applySecretApproval(txDb, proposal, input);
        return { kind: "secret" as const, proposal: await markApproved(txDb, proposal, {
          approver: { kind: "user", userId: input.resolvedByUserId },
          createdSecretId: created.id,
        }) };
      }

      let secretId = proposal.secretId;
      if (proposal.secretProposalId) {
        const dependency = await getById(companyId, proposal.secretProposalId, txDb, true);
        if (!dependency || dependency.kind !== "secret") throw notFound("Prerequisite secret proposal not found");
        if (dependency.status !== "pending") {
          if (dependency.status !== "approved" || !dependency.createdSecretId) {
            throw conflict(`Prerequisite secret proposal ${dependency.id} is not approvable`);
          }
          secretId = dependency.createdSecretId;
        } else {
          if (!input.cascade) {
            throw conflict(`Binding proposal requires pending secret proposal ${dependency.id}; retry with cascade=true`);
          }
          assertNotExpired(dependency);
          const created = await applySecretApproval(txDb, dependency, input);
          await markApproved(txDb, dependency, {
            approver: { kind: "user", userId: input.resolvedByUserId },
            createdSecretId: created.id,
          });
          secretId = created.id;
        }
      }
      if (!secretId) throw conflict("Binding proposal has no approved secret");
      return { kind: "binding" as const, secretId };
    });
    if (saved.kind === "secret") return saved.proposal;

    // Keep the approved secret if applying its reference fails.
    return db.transaction(async tx => {
      const txDb = tx as unknown as Db;
      const proposal = await loadForApproval(txDb);
      const liveSecret = await secretService(txDb).getById(saved.secretId);
      if (!liveSecret || liveSecret.companyId !== companyId || liveSecret.status !== "active") {
        throw conflict("Binding proposal secret is not active");
      }
      await applyBindingApproval(txDb, proposal, liveSecret, { kind: "user", userId: input.resolvedByUserId });
      // A person approved this agent's binding at this path: it is not the policy's any more.
      await forgetPolicyMadeBinding(txDb, { companyId, agentId: proposal.targetId!, configPath: proposal.configPath! });
      return markApproved(txDb, proposal, {
        approver: { kind: "user", userId: input.resolvedByUserId },
        appliedBindingConfigPath: proposal.configPath,
      });
    });
  }

  async function transition(companyId: string, proposalId: string, status: Exclude<SecretProposalTerminalStatus, "approved">, input: {
    resolvedByUserId?: string | null;
    reason?: string | null;
    proposerAgentId?: string | null;
  } = {}, dbClient: Db = db, publications?: ActivityPublication[]) {
    const proposal = await requirePending(companyId, proposalId, dbClient);
    if (status === "withdrawn" && proposal.proposedByAgentId !== input.proposerAgentId) {
      throw forbidden("Only the proposer can withdraw this proposal");
    }
    const now = new Date();
    return dbClient.transaction(async (tx) => {
      const txDb = tx as unknown as Db;
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.secretProposalExpiry, companyId);
      const updated = await tx.update(companySecretProposals).set({
        status,
        resolvedByUserId: input.resolvedByUserId ?? null,
        resolvedAt: now,
        resolutionReason: input.reason ?? null,
        waitsFor: null,
        approvalWaitsFor: null,
        valueCiphertext: null,
        ciphertextScrubbedAt: now,
        updatedAt: now,
      }).where(and(
        eq(companySecretProposals.id, proposalId),
        eq(companySecretProposals.companyId, companyId),
        eq(companySecretProposals.status, "pending"),
      )).returning().then((rows) => rows[0] ?? null);
      if (!updated) throw conflict("Proposal is no longer pending");
      const dependents = proposal.kind === "secret" && (status === "rejected" || status === "expired" || status === "withdrawn")
        ? await tx.update(companySecretProposals).set({
            status: "rejected",
            resolvedByUserId: input.resolvedByUserId ?? null,
            resolvedAt: now,
            resolutionReason: `Dependent secret proposal ${proposal.id} was ${status}`,
            waitsFor: null,
            approvalWaitsFor: null,
            valueCiphertext: null,
            ciphertextScrubbedAt: now,
            updatedAt: now,
          }).where(and(
            eq(companySecretProposals.companyId, companyId),
            eq(companySecretProposals.status, "pending"),
            eq(companySecretProposals.secretProposalId, proposal.id),
          )).returning()
        : [];
      const actorType = input.resolvedByUserId ? "user" as const : status === "withdrawn" ? "agent" as const : "system" as const;
      const actorId = input.resolvedByUserId ?? input.proposerAgentId ?? "system";
      await logActivity(txDb, {
        companyId,
        actorType,
        actorId,
        action: `secret.proposal.${status}`,
        entityType: "company_secret_proposal",
        entityId: proposal.id,
        agentId: proposal.proposedByAgentId,
        runId: proposal.originRunId,
        details: { ciphertextScrubbed: true, issueId: proposal.originIssueId, reason: input.reason ?? null },
      }, publications);
      for (const dependent of dependents) {
        await logActivity(txDb, {
          companyId,
          actorType,
          actorId,
          action: "secret.proposal.rejected",
          entityType: "company_secret_proposal",
          entityId: dependent.id,
          agentId: dependent.proposedByAgentId,
          runId: dependent.originRunId,
          details: {
            ciphertextScrubbed: true,
            issueId: dependent.originIssueId,
            reason: dependent.resolutionReason,
            cascadeFromProposalId: proposal.id,
          },
        });
        await reflectProposalLifecycleOnInteraction(txDb, dependent, "rejected", {
          resolvedByUserId: input.resolvedByUserId,
          reason: dependent.resolutionReason,
        });
      }
      await reflectProposalLifecycleOnInteraction(txDb, proposal, status, {
        resolvedByUserId: input.resolvedByUserId,
        reason: input.reason ?? (status === "expired" ? "Pending proposal expired" : null),
      });
      return updated;
    });
  }

  /**
   * Waiting requests have no interaction for the task's card cleanup to find.
   * They are found by the task they were made on: a run that held no task when
   * it asked has no origin task.
   */
  async function expireWaitingBindingsForIssue(companyId: string, issueId: string) {
    const waiting = await db.select({ id: companySecretProposals.id }).from(companySecretProposals).where(and(
      eq(companySecretProposals.companyId, companyId), eq(companySecretProposals.requestedOnIssueId, issueId),
      eq(companySecretProposals.status, "pending"), eq(companySecretProposals.waitsFor, WAITS_FOR_TARGET_CONVERSATIONS),
    ));
    for (const row of waiting) {
      try {
        await transition(companyId, row.id, "expired", { reason: CLOSED_BINDING_REASON });
      } catch (error) {
        if (!(error instanceof HttpError) || error.status !== 409) throw error;
      }
    }
  }

  async function sweepExpired(
    now = new Date(),
    limit = DEFAULT_EXPIRY_SWEEP_LIMIT,
    expireProposal: (companyId: string, proposalId: string) => Promise<unknown> =
      (companyId, proposalId) => transition(companyId, proposalId, "expired", { reason: "Pending proposal expired" }),
    companyId?: string,
  ) {
    const expired = await db.select({ id: companySecretProposals.id, companyId: companySecretProposals.companyId })
      .from(companySecretProposals)
      .where(and(eq(companySecretProposals.status, "pending"), lte(companySecretProposals.expiresAt, now),
        companyId === undefined ? undefined : eq(companySecretProposals.companyId, companyId)))
      .orderBy(companySecretProposals.expiresAt)
      .limit(limit);
    let expiredCount = 0;
    for (const proposal of expired) {
      try {
        await expireProposal(proposal.companyId, proposal.id);
        expiredCount += 1;
      } catch (error) {
        if (error instanceof HttpError && error.status === 409) continue;
        throw error;
      }
    }
    return expiredCount;
  }

  async function sweepExpiredForCompany(companyId: string) {
    return sweepExpired(new Date(), DEFAULT_EXPIRY_SWEEP_LIMIT, undefined, companyId);
  }

  /**
   * Each company's next proposal deadline: the earliest pending expiry, or a
   * waiting binding's next check. A waiting binding is due at once when a run
   * of its target ended after its last check (the run end notifies this work),
   * and otherwise ten minutes after it, while it still waits.
   */
  async function expiryDeadlines(companyId?: string) {
    const [expiries, waiting] = await Promise.all([
      db.select({ companyId: companySecretProposals.companyId,
        at: sql<string | Date>`min(${companySecretProposals.expiresAt})` })
        .from(companySecretProposals)
        .where(and(eq(companySecretProposals.status, "pending"),
          companyId === undefined ? undefined : eq(companySecretProposals.companyId, companyId)))
        .groupBy(companySecretProposals.companyId),
      db.select({
        companyId: companySecretProposals.companyId,
        checkedAt: companySecretProposals.updatedAt,
        targetRunEnded: targetRunEndedSinceCheck,
      })
        .from(companySecretProposals)
        .where(and(
          eq(companySecretProposals.status, "pending"),
          eq(companySecretProposals.waitsFor, WAITS_FOR_TARGET_CONVERSATIONS),
          companyId === undefined ? undefined : eq(companySecretProposals.companyId, companyId),
        )),
    ]);
    const dueByCompany = new Map<string, number>();
    const consider = (company: string, dueAt: number) => {
      const current = dueByCompany.get(company);
      if (current === undefined || dueAt < current) dueByCompany.set(company, dueAt);
    };
    for (const row of expiries) consider(row.companyId, new Date(row.at).getTime());
    for (const row of waiting) {
      const checkedAt = new Date(row.checkedAt).getTime();
      consider(row.companyId, row.targetRunEnded ? checkedAt : checkedAt + WAITING_BINDING_RECHECK_MS);
    }
    return [...dueByCompany].map(([company, dueAt]) => ({ companyId: company, dueAt }));
  }

  async function nextExpiryAt(): Promise<number | null> {
    const [row] = await db.select({ at: sql<string | Date | null>`min(${companySecretProposals.expiresAt})` })
      .from(companySecretProposals).where(eq(companySecretProposals.status, "pending"));
    return row?.at == null ? null : new Date(row.at).getTime();
  }

  /**
   * Deleting a secret also deletes the binding proposals that reference it.
   * Settle pending ones first, so their review cards close as rejected with
   * the reason instead of pointing at a proposal that no longer exists. Call
   * it after the secret is marked deleted: createBinding holds the secret row
   * and refuses a deleted one, so no new pending proposal can follow.
   */
  async function rejectPendingBindingsForSecret(companyId: string, secretId: string, input: { resolvedByUserId?: string | null; reason: string }) {
    const pending = await db.select().from(companySecretProposals).where(and(
      eq(companySecretProposals.companyId, companyId),
      eq(companySecretProposals.secretId, secretId),
      eq(companySecretProposals.kind, "binding"),
      eq(companySecretProposals.status, "pending"),
    ));
    const rejected: Proposal[] = [];
    for (const row of pending) {
      try {
        await transition(companyId, row.id, "rejected", {
          resolvedByUserId: input.resolvedByUserId ?? null,
          reason: input.reason,
        });
        rejected.push(row);
      } catch (error) {
        // Resolved concurrently; the secret deletion still removes the row.
        if (!(error instanceof HttpError) || error.status !== 409) throw error;
      }
    }
    return rejected;
  }

  /**
   * The company's agent secret binding policy, for a company admin: the mode,
   * the live company secrets marked as needing a person, the live company
   * secrets not sorted yet, and a revision
   * of all three that a change names to say what it was based on. Null when
   * the company does not exist.
   */
  async function getBindingPolicy(companyId: string, dbClient: Db = db): Promise<AgentSecretBindingPolicyView | null> {
    const company = await dbClient.select({ mode: companies.agentSecretBindingPolicy }).from(companies)
      .where(eq(companies.id, companyId)).then((rows) => rows[0] ?? null);
    if (!company) return null;
    const personApprovalSecrets = await dbClient
      .select({ id: companySecrets.id, name: companySecrets.name, key: companySecrets.key })
      .from(companySecretBindingApprovalRequirements)
      .innerJoin(companySecrets, eq(companySecrets.id, companySecretBindingApprovalRequirements.secretId))
      .where(and(
        eq(companySecretBindingApprovalRequirements.companyId, companyId),
        eq(companySecrets.companyId, companyId),
        ne(companySecrets.status, "deleted"),
      ))
      .orderBy(companySecrets.name);
    const unsortedSecrets = await dbClient
      .select({ id: companySecrets.id, name: companySecrets.name, key: companySecrets.key })
      .from(companySecretBindingUnsortedSecrets)
      .innerJoin(companySecrets, eq(companySecrets.id, companySecretBindingUnsortedSecrets.secretId))
      .where(and(
        eq(companySecretBindingUnsortedSecrets.companyId, companyId),
        eq(companySecrets.companyId, companyId),
        ne(companySecrets.status, "deleted"),
      ))
      .orderBy(companySecrets.name);
    const markedIds = personApprovalSecrets.map((secret) => secret.id.toLowerCase()).sort();
    const unsortedIds = unsortedSecrets.map((secret) => secret.id.toLowerCase()).sort();
    const revision = createHash("sha256")
      .update(JSON.stringify([company.mode, markedIds, unsortedIds])).digest("hex").slice(0, 32);
    return { companyId, mode: company.mode, personApprovalSecrets, unsortedSecrets, revision };
  }

  /**
   * A company admin's change to the policy. `personApprovalSecretIds`, when
   * given, replaces the marks: each id must be a live company-scope secret of
   * this company. `sort` sorts secrets not sorted yet, each once:
   * `fine_for_agents` removes it from that list;
   * `client_data` removes it and marks it. A mark given in
   * `personApprovalSecretIds` sorts a secret as client data too, and a change
   * that sorts a secret differently from the marks it sends is refused (422).
   * The change applies only if the policy (mode, marks and secrets not yet
   * sorted) is still the one `expectedRevision` names, so a save from a view
   * read before another admin's change is refused (409) instead of undoing it.
   * Changes are serialized per company. The marked and sorted secret rows are
   * locked against an in-flight binding of them (createBinding and
   * settleWaitingBinding hold the secret for share), so a binding either
   * commits before the change or sees it.
   *
   * The mode and the marks are for company admins only. The company activity
   * that every member and agent reads, and its live event, say only that the
   * policy changed, who changed it and when; what changed stays with the
   * policy, which only company admins read (each mark keeps who made it and
   * when).
   */
  async function updateBindingPolicy(companyId: string, input: {
    mode?: AgentSecretBindingPolicyMode;
    personApprovalSecretIds?: string[];
    sort?: Array<{ secretId: string; as: AgentSecretSortChoice }>;
    expectedRevision: string;
    actor: { actorType: "user" | "system"; actorId: string; userId: string | null };
  }) {
    const publications: ActivityPublication[] = [];
    await db.transaction(async (tx) => {
      const txDb = tx as unknown as Db;
      await tx.execute(sql`SELECT pg_advisory_xact_lock(hashtext('agent_secret_binding_policy'), hashtext(${companyId}))`);
      const before = await getBindingPolicy(companyId, txDb);
      if (!before) throw notFound("Company not found");
      if (input.expectedRevision !== before.revision) {
        throw conflict("The agent secret binding policy changed since it was read; read it again and retry");
      }
      const sort = input.sort ?? [];
      if (sort.length > 0) {
        const sortIds = sort.map((entry) => entry.secretId.toLowerCase());
        const waiting = await txDb.select({ id: companySecrets.id }).from(companySecrets)
          .innerJoin(companySecretBindingUnsortedSecrets, eq(companySecretBindingUnsortedSecrets.secretId, companySecrets.id))
          .where(and(
            eq(companySecrets.companyId, companyId),
            eq(companySecretBindingUnsortedSecrets.companyId, companyId),
            eq(companySecrets.scope, "company"),
            ne(companySecrets.status, "deleted"),
            inArray(companySecrets.id, sortIds),
          ))
          .orderBy(companySecrets.id)
          .for("no key update");
        const waitingIds = new Set(waiting.map((row) => row.id.toLowerCase()));
        const notWaiting = sortIds.filter((id) => !waitingIds.has(id));
        if (notWaiting.length > 0) {
          throw unprocessable(`Not a secret of this company waiting to be sorted: ${notWaiting.join(", ")}`);
        }
        if (input.personApprovalSecretIds) {
          const marks = new Set(input.personApprovalSecretIds.map((id) => id.toLowerCase()));
          const contradicting = sort
            .filter((entry) => (entry.as === "client_data") !== marks.has(entry.secretId.toLowerCase()))
            .map((entry) => entry.secretId);
          if (contradicting.length > 0) {
            throw unprocessable(`Sorted differently from personApprovalSecretIds: ${contradicting.join(", ")}`);
          }
        }
      }
      if (input.personApprovalSecretIds) {
        const ids = input.personApprovalSecretIds;
        const live = ids.length === 0 ? [] : await txDb.select({ id: companySecrets.id }).from(companySecrets)
          .where(and(
            eq(companySecrets.companyId, companyId),
            eq(companySecrets.scope, "company"),
            ne(companySecrets.status, "deleted"),
            inArray(companySecrets.id, ids),
          ))
          .orderBy(companySecrets.id)
          .for("no key update");
        const liveIds = new Set(live.map((row) => row.id.toLowerCase()));
        const unknown = ids.filter((id) => !liveIds.has(id.toLowerCase()));
        if (unknown.length > 0) {
          throw unprocessable(`Not a live company secret of this company: ${unknown.join(", ")}`);
        }
        await txDb.delete(companySecretBindingApprovalRequirements).where(and(
          eq(companySecretBindingApprovalRequirements.companyId, companyId),
          ids.length === 0 ? undefined : notInArray(companySecretBindingApprovalRequirements.secretId, ids),
        ));
        if (ids.length > 0) {
          await txDb.insert(companySecretBindingApprovalRequirements)
            .values(ids.map((secretId) => ({ secretId, companyId, createdByUserId: input.actor.userId })))
            .onConflictDoNothing();
        }
      }
      if (sort.length > 0) {
        const clientData = sort.filter((entry) => entry.as === "client_data").map((entry) => entry.secretId);
        if (clientData.length > 0) {
          await txDb.insert(companySecretBindingApprovalRequirements)
            .values(clientData.map((secretId) => ({ secretId, companyId, createdByUserId: input.actor.userId })))
            .onConflictDoNothing();
        }
      }
      // A secret sorted either way, or marked, is sorted: it leaves the list.
      const sorted = [...sort.map((entry) => entry.secretId), ...(input.personApprovalSecretIds ?? [])];
      if (sorted.length > 0) {
        await txDb.delete(companySecretBindingUnsortedSecrets).where(and(
          eq(companySecretBindingUnsortedSecrets.companyId, companyId),
          inArray(companySecretBindingUnsortedSecrets.secretId, sorted),
        ));
      }
      const mode = input.mode ?? before.mode;
      if (mode !== before.mode) {
        await txDb.update(companies).set({ agentSecretBindingPolicy: mode, updatedAt: new Date() })
          .where(eq(companies.id, companyId));
      }
      await logActivity(txDb, {
        companyId,
        actorType: input.actor.actorType,
        actorId: input.actor.actorId,
        action: "company.agent_secret_binding_policy_updated",
        entityType: "company",
        entityId: companyId,
        details: null,
      }, publications);
    });
    for (const publication of publications) publishActivity(publication);
    const after = await getBindingPolicy(companyId);
    if (!after) throw notFound("Company not found");
    return after;
  }

  /**
   * Refuses, before a person's card is accepted, a binding whose card waited
   * for its target while that target still holds a kept conversation or an
   * unfinished run: the same 409 the approval gives, before anything is
   * written, so the card and its request stay pending. The approval checks it
   * again in the transaction that writes the binding.
   */
  async function assertCardHoldReleased(companyId: string, proposalId: string) {
    const proposal = await getById(companyId, proposalId);
    if (
      proposal?.kind === "binding"
      && proposal.status === "pending"
      && proposal.approvalWaitsFor === WAITS_FOR_TARGET_CONVERSATIONS
      && proposal.targetId
      && (await targetConversationHold(db, companyId, proposal.targetId)).total > 0
    ) {
      throw conflict(
        "This binding waited for its target's open conversations and unfinished runs, which have not ended; it can be approved once they have",
        { code: "secret_binding_target_busy" },
      );
    }
  }

  /**
   * The sort a company admin gives a company secret in the request that makes
   * it, applied once the secret is written: as `updateBindingPolicy`'s `sort`
   * for that one secret, with no `expectedRevision`. Every company secret
   * starts unsorted (migration 0656's trigger), so until this commits a
   * binding of it waits for a person. Serialized with policy changes, and the
   * secret row is locked as there; the activity stays content-free.
   *
   * The secret may be older than the request: linking a 1Password field again
   * returns the secret that already links it, and another admin may sort a new
   * one first. So this only ever gives a first sort. The sort the secret
   * already has is left as it is, with nothing written; a different one is
   * refused (409), so no such request takes off a client-data mark.
   */
  async function sortNewSecret(companyId: string, secretId: string, as: AgentSecretSortChoice, actor: {
    actorType: "user" | "system"; actorId: string; userId: string | null;
  }) {
    const publications: ActivityPublication[] = [];
    await db.transaction(async (tx) => {
      const txDb = tx as unknown as Db;
      await tx.execute(sql`SELECT pg_advisory_xact_lock(hashtext('agent_secret_binding_policy'), hashtext(${companyId}))`);
      const [secret] = await txDb.select({ id: companySecrets.id }).from(companySecrets)
        .where(and(
          eq(companySecrets.id, secretId),
          eq(companySecrets.companyId, companyId),
          eq(companySecrets.scope, "company"),
          ne(companySecrets.status, "deleted"),
        ))
        .for("no key update");
      if (!secret) throw unprocessable(`Not a live company secret of this company: ${secretId}`);
      const [marked] = await txDb.select({ id: companySecretBindingApprovalRequirements.secretId })
        .from(companySecretBindingApprovalRequirements)
        .where(and(
          eq(companySecretBindingApprovalRequirements.companyId, companyId),
          eq(companySecretBindingApprovalRequirements.secretId, secretId),
        ));
      const [unsorted] = await txDb.select({ id: companySecretBindingUnsortedSecrets.secretId })
        .from(companySecretBindingUnsortedSecrets)
        .where(and(
          eq(companySecretBindingUnsortedSecrets.companyId, companyId),
          eq(companySecretBindingUnsortedSecrets.secretId, secretId),
        ));
      const sortedAs: AgentSecretSortChoice | null = marked ? "client_data" : unsorted ? null : "fine_for_agents";
      if (sortedAs === as) return;
      if (sortedAs) {
        throw conflict(
          `This secret is already sorted as ${sortedAs === "client_data" ? "holding a client's or another party's data" : "fine for agents"}, and that was not changed. A company admin changes it in Settings, Secrets, Requests.`,
          { code: "secret_already_sorted", secretId, sortedAs },
        );
      }
      if (as === "client_data") {
        await txDb.insert(companySecretBindingApprovalRequirements)
          .values({ secretId, companyId, createdByUserId: actor.userId })
          .onConflictDoNothing();
      }
      await txDb.delete(companySecretBindingUnsortedSecrets).where(and(
        eq(companySecretBindingUnsortedSecrets.companyId, companyId),
        eq(companySecretBindingUnsortedSecrets.secretId, secretId),
      ));
      await logActivity(txDb, {
        companyId,
        actorType: actor.actorType,
        actorId: actor.actorId,
        action: "company.agent_secret_binding_policy_updated",
        entityType: "company",
        entityId: companyId,
        details: null,
      }, publications);
    });
    for (const publication of publications) publishActivity(publication);
  }

  return { getById, view: enrich, createSecret, createBinding, listForAgent, listForBoard, assertBindingSnapshotCurrent, approve, assertCardHoldReleased, transition, expireWaitingBindingsForIssue, rejectPendingBindingsForSecret, sweepExpired, sweepExpiredForCompany, expiryDeadlines, nextExpiryAt, getBindingPolicy, updateBindingPolicy, sortNewSecret, settleWaitingBindings };
}
