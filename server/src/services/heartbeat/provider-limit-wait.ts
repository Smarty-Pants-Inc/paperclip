import { and, eq, gt, inArray, isNull, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import type { Db } from "@paperclipai/db";
import { agents, agentWakeupRequests, heartbeatRuns } from "@paperclipai/db";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { AI_CONNECTION_POOL_WAIT_RETRY_REASON, PROVIDER_LIMIT_WAIT_RETRY_REASON } from "../../modules/run-dispatch/index.js";
import { aiConnectionMetadataSchema, aiRuntimeConnectionBindingSchema, isAntigravityAgent, readProviderFailure,
  supportsAiConnectionUsage, type AiConnectionBinding, type AiConnectionUsage } from "@paperclipai/shared";
import { mustWaitForAccount } from "./account-refusal.js";
import { ACCOUNT_GONE_MESSAGE, ACCOUNT_WAIT_MESSAGE, accountActive, boundAccount, connectionWaitOver, currentAccount, holdMessage, readConnections, workHold, type ConnectionWait } from "./connection-wait.js";
import { taskProviderReset } from "./provider-reset.js";
import { parseProviderQuotaClockReset } from "../provider-quota-reset.js";
import { PROVIDER_LIMIT_DEFAULT_COOLDOWN_MS } from "../system-recovery-state.js";
import {
  agentHasProviderLimitEvidence, agentProviderLimitCooldown, runProviderLimitCredential, runProviderQuotaScope,
  type AgentProviderLimitCooldown, type ProviderLimitCredential,
} from "../native-runtime/native-startup-retry.js";

/** Plain words for the work a scoped quota serves. */
function quotaScopeLabel(scope: string): string {
  return scope === ANTIGRAVITY_CLI_QUOTA_SCOPE ? "Swarms" : "Some requests for this agent";
}
import { aiConnectionService } from "../ai-connections.js";
import { ANTIGRAVITY_CLI_QUOTA_SCOPE } from "../antigravity-swarm-refusal.js";
import { parseObject } from "../../adapters/utils.js";
import { logActivity, publishActivity } from "../activity-log.js";
import { notifyScheduledRetryDispatch } from "../run-dispatch-notifications.js";
import type { ActivityPublication } from "../../types/activity-publication.js";

type HeartbeatRun = typeof heartbeatRuns.$inferSelect;
type Agent = typeof agents.$inferSelect;
type DispatchCooldown = AgentProviderLimitCooldown & { accountSha256?: string; maxAttempts?: number };

export interface ProviderLimitWaitDependencies {
  /** Fork: only the prepared run can tell which account it uses. The check after its preparation decides then (accountKnown). */
  accountUndecided?: (agent: Agent, run: HeartbeatRun) => Promise<boolean>;
  setRunStatusIfRunning: (runId: string, status: "cancelled", patch: {
    error: string; errorCode: string; finishedAt: Date; resultJson: Record<string, unknown>;
  }) => Promise<{ updated: boolean; run?: HeartbeatRun | null }>;
  setWakeupStatus: (wakeupRequestId: string | null | undefined, status: "cancelled", patch: { finishedAt: Date; error: string }) => Promise<unknown>;
  appendRunEvent: (run: HeartbeatRun, event: {
    eventType: string; stream: "system"; level: "info" | "warn"; message: string; payload: Record<string, unknown>;
  }) => Promise<unknown>;
  scheduleBoundedRetryForRun: (run: HeartbeatRun, agent: Agent, opts: {
    now: Date; retryReason: string; wakeReason: string; maxAttempts: number; delayMs: number;
  }) => Promise<{ outcome: string; run?: { id: string } }>;
  releaseIssueExecutionAndPromote: (run: HeartbeatRun, options?: { suppressImmediateRecovery: boolean }) => Promise<unknown>;
  finalizeAgentStatus: (agentId: string, outcome: "cancelled") => Promise<unknown>;
  /**
   * How the run's SSH environment signs the harness in, as run admission
   * decides it, or "undecided" when only later preparation knows the
   * environment (a low-trust task's own environment).
   */
  sshAuthentication?: (agent: Agent, run: HeartbeatRun) => Promise<SshAuthentication | "undecided">;
  /**
   * The provider quota the pending run would draw on (PROVIDER_QUOTA_SCOPE_CONTEXT_KEY),
   * decided read-only before dispatch; null is the credential's default quota.
   */
  providerQuotaScope?: (agent: Agent, run: HeartbeatRun) => Promise<string | null>;
}

/** How an SSH environment signs the harness in; null when no SSH environment applies. */
export type SshAuthentication = "host" | "managed" | null;

/** Disabled windows and missing counters are not proof of exhaustion. A separate
 * third-party model bucket says nothing about this Gemini task. */
export function geminiQuotaWait(usage: AiConnectionUsage, now: Date) {
  if (usage.status !== "ok" || usage.source !== "agy_usage" || usage.provider !== "google" || usage.method !== "subscription") return null;
  const empty = usage.limits.filter(limit => ["gemini-5h", "gemini-weekly"].includes(limit.id) && limit.allowed !== false
    && limit.limitReached === true && (!limit.resetsAt || Date.parse(limit.resetsAt) > now.getTime()));
  if (!empty.length) return null;
  const reset = empty.every(limit => limit.resetsAt) ? Math.max(...empty.map(limit => Date.parse(limit.resetsAt!))) : null;
  return { category: "quota_exhausted", grantId: usage.grantId, sourceRunId: null, resetReported: reset !== null,
    // Without a known reset the observation can persist indefinitely. Allow
    // one recheck for the whole episode, not one per hourly observation.
    maxAttempts: reset === null ? 1 : undefined,
    resetAt: new Date(reset ?? now.getTime() + PROVIDER_LIMIT_DEFAULT_COOLDOWN_MS) };
}

async function probeGeminiQuota(db: Db, agent: Agent, run: HeartbeatRun, binding: AiConnectionBinding) {
  if (!run.responsibleUserId) return null;
  const service = aiConnectionService(db);
  const config = parseObject(agent.adapterConfig);
  const { connection, grant } = await service.select({ companyId: run.companyId, agentId: agent.id,
    userId: run.responsibleUserId, adapterType: agent.adapterType, model: config.model,
    runnerProvider: config.provider, acpxAgent: config.acpxAgent, binding });
  const metadata = aiConnectionMetadataSchema.parse(connection.config.ai);
  if (!supportsAiConnectionUsage(metadata.provider, metadata.method, metadata.routing, metadata.agyOsUser)) return null;
  const usage = await service.probeUsage(run.companyId, run.responsibleUserId, connection.id, grant.id);
  const wait = geminiQuotaWait(usage, new Date());
  if (!wait || !grant.providerTenant?.name) return null;
  const { antigravityAccountDigest } = await import("../native-runtime/antigravity-runner-credentials.js");
  return { ...wait, accountSha256: antigravityAccountDigest(grant.providerTenant.name) };
}

/** A generic recovery may change the retry reason and counter. Follow the
 * durable predecessor instead, and never charge a new account for the old one. */
export async function undatedQuotaEpisode(db: Db, run: HeartbeatRun, grantId: string) {
  const input = sql`(coalesce(${heartbeatRuns.resultJson}#>'{providerLimitWait,recoveredInput}', '{}'::jsonb)
    || coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb))`;
  const [previous] = run.retryOfRunId && run.issueId ? await db.select({ id: heartbeatRuns.id,
    episode: sql<string | null>`${heartbeatRuns.resultJson}#>>'{providerLimitWait,episodeRunId}'`,
    input: sql<Record<string, unknown>>`(select jsonb_strip_nulls(jsonb_build_object(
      'wakeCommentIds', ctx->'wakeCommentIds', 'wakeCommentId', ctx->'wakeCommentId', 'commentId', ctx->'commentId',
      'annotationCommentId', ctx->'annotationCommentId', 'annotationThreadId', ctx->'annotationThreadId',
      'annotationReaction', ctx->'annotationReaction', 'annotationReactionUserId', ctx->'annotationReactionUserId'))
      from (select ${input} as ctx offset 0) prior)`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, run.retryOfRunId), eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.issueId, run.issueId),
    eq(heartbeatRuns.status, "cancelled"), eq(heartbeatRuns.errorCode, "provider_limit_wait"),
    sql`${heartbeatRuns.resultJson}#>>'{providerLimitWait,grantId}' = ${grantId}`,
    sql`${heartbeatRuns.resultJson}#>>'{providerLimitWait,category}' = 'quota_exhausted'`,
    sql`${heartbeatRuns.responsibleUserId} is not distinct from ${run.responsibleUserId}`,
    sql`${heartbeatRuns.resultJson}#>'{providerLimitWait,resetReported}' = 'false'::jsonb`,
    sql`${heartbeatRuns.resultJson}#>'{executionRecovery,providerWorkStarted}' = 'false'::jsonb`,
    sql`${heartbeatRuns.resultJson}->'personStop' is null`)) : [];
  // A crash between cancellation and scheduling can leave an immediate
  // recovery with a blank input envelope. Carry only the predecessor's input
  // references, never its session, credentials or other execution settings.
  const recovery = run.contextSnapshot?.source === "issue.assignment_recovery" || run.contextSnapshot?.source === "issue.continuation_recovery";
  return { episodeRunId: previous?.episode ?? previous?.id ?? run.id, parked: Boolean(previous),
    ...(previous && recovery ? { recoveredInput: previous.input } : {}) };
}

/** Holds new work while the agent's provider account is out of allowance. */
export function createProviderLimitWait(db: Db, deps: ProviderLimitWaitDependencies) {
  const {
    setRunStatusIfRunning, setWakeupStatus, appendRunEvent, scheduleBoundedRetryForRun,
    releaseIssueExecutionAndPromote, finalizeAgentStatus,
  } = deps;

  /**
   * An agent whose provider account recently reported an exhausted allowance
   * would fail new work the same way. Before any workspace or provider work,
   * hold the wake until the reported reset and retry it then. A manual run, a
   * recovering run, a conversation turn, and pool routing (which selects
   * another account) still start, so an operator can always test a repair.
   */
  async function deferRunForProviderLimit(
    run: HeartbeatRun,
    agent: Agent,
    options: {
      resumingAdmittedRun: boolean; conversation: boolean;
      /** Set once dispatch has chosen the run's environment. */
      sshAuthentication?: SshAuthentication;
      /** Fork: the run is prepared, and `agent` has the connection that it will use. */
      accountKnown?: boolean;
    },
  ): Promise<boolean> {
    if (options.resumingAdmittedRun) return false;
    // A hold is a person's decision and not quota evidence: it counts for a chat and a manual run too, and a failed read starts nothing.
    // So does an account that refuses every call.
    const held = await connectionHold(run, agent, options);
    if (held) return waitForConnection(run, agent, held.wait, held.message, !options.accountKnown);
    if (options.conversation) return false;
    if (run.invocationSource === "on_demand" && run.triggerDetail === "manual") return false;
    if (parseObject(parseObject(agent.runtimeConfig).aiConnection).mode === "router") return false;
    const now = new Date();
    // The limit belongs to the credential it was reported on. A run that would
    // use another account, or whose limited account was revoked, is not held.
    // A direct Gemini task can also discover an empty account before its first refusal.
    const issueId = run.issueId ?? run.nativeIssueId ?? run.contextSnapshot?.issueId;
    const geminiTask = isAntigravityAgent(agent) && typeof issueId === "string" && agent.runtimeConfig?.quotaFallbackAgentId != null;
    const binding = geminiTask ? aiRuntimeConnectionBindingSchema.safeParse(agent.runtimeConfig.aiConnection).data : null;
    const probeBinding = binding?.mode === "shared" && binding.provider === "google" && binding.method === "subscription" ? binding : null;
    let quotaScope: string | null = null;
    const cooldown: DispatchCooldown | null = await agentHasProviderLimitEvidence(db, {
      companyId: run.companyId, agentId: run.agentId, runId: run.id, now,
    }).then(async limited => {
      if (!limited && !probeBinding) return null;
      if (!options.accountKnown && await deps.accountUndecided?.(agent, run)) return null;
      quotaScope = deps.providerQuotaScope ? await deps.providerQuotaScope(agent, run) : runProviderQuotaScope(run.contextSnapshot, run.runnerProfileJson);
      const ssh = options.sshAuthentication !== undefined ? options.sshAuthentication
        : deps.sshAuthentication ? await deps.sshAuthentication(agent, run) : null;
      // Dispatch checks again once the environment, and so the account, is known.
      if (ssh === "undecided") return null;
      const known = limited ? await agentProviderLimitCooldown(db, {
        companyId: run.companyId, agentId: run.agentId, runId: run.id, now,
        credential: await agentProviderLimitCredential(db, agent, run.responsibleUserId, ssh),
        quotaScope,
      }) : null;
      if (known || !probeBinding || quotaScope || ssh === "host" || (ssh !== "managed" && agent.adapterConfig?.homeMode === "preconfigured")) return known;
      return probeGeminiQuota(db, agent, run, probeBinding);
    }).catch((err: unknown) => {
      // Missing evidence must not stop work; the provider still reports its own limit.
      logger.warn({ ...boundedErrorFields(err), runId: run.id }, "provider limit evidence unavailable before dispatch");
      return null;
    });
    if (!cooldown) return false;
    const pacing = !isAntigravityAgent(agent) && cooldown.sourceRunId
      ? await taskProviderReset(db, run, cooldown.grantId, quotaScope).catch((err: unknown) => {
        // The slower wait only spares the provider. Without its history the reset alone decides.
        logger.warn({ ...boundedErrorFields(err), runId: run.id }, "provider limit history unavailable before dispatch");
        return null;
      }) : null;
    const delayMs = Math.max(1000, cooldown.resetAt.getTime() - now.getTime() + 1000, (pacing?.notBefore?.getTime() ?? 0) - now.getTime());
    const resetAt = cooldown.resetAt.toISOString();
    // The native wait caps its deadline at one day. Never present that cap as
    // Google's weekly reset, or mistake a former provider's cooldown for Gemini.
    let googleQuota: { resetAt: Date | null; accountSha256?: string } | null = null;
    if (geminiTask && !quotaScope && cooldown.category === "quota_exhausted") {
      if (cooldown.sourceRunId) {
        const [source] = await db.select({ failure: sql<unknown>`${heartbeatRuns.resultJson}->'providerFailure'`,
          account: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{quotaAttribution,accountSha256}'`,
          finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId),
          eq(heartbeatRuns.agentId, agent.id), eq(heartbeatRuns.id, cooldown.sourceRunId)));
        const failure = readProviderFailure(source?.failure);
        if (failure?.provider === "antigravity" && failure.category === "quota_exhausted") {
          googleQuota = { resetAt: failure.retryAt ? new Date(failure.retryAt) : parseProviderQuotaClockReset(failure.message, source.finishedAt ?? now),
            accountSha256: source.account ?? undefined };
        }
      } else if (cooldown.accountSha256) {
        googleQuota = { resetAt: cooldown.resetReported ? cooldown.resetAt : null, accountSha256: cooldown.accountSha256 };
      }
    }
    const episode = googleQuota && !cooldown.resetReported && cooldown.grantId
      ? await undatedQuotaEpisode(db, run, cooldown.grantId) : null;
    const message = googleQuota ? "Antigravity quota exhausted before dispatch. See the task for the next step." : quotaScope !== null
      // A limit on a separate quota (such as Google's Antigravity CLI for swarms) holds only that kind of work.
      ? `${quotaScopeLabel(quotaScope)} are out of quota for now. Paperclip will try again after ${resetAt}; other work on this agent continues.`
      : cooldown.resetReported
      ? `This agent's provider usage limit has a reported reset at ${resetAt}. Work is held; a retry must recheck availability before starting work.`
      : `This agent's provider usage limit has no reported reset time. Work is held; a retry can recheck availability after ${resetAt}; the limit may still apply then.`;
    const cancelled = await setRunStatusIfRunning(run.id, "cancelled", {
      error: message, errorCode: "provider_limit_wait", finishedAt: now,
      resultJson: {
        executionRecovery: { kind: "ai_connection_wait", providerWorkStarted: false },
        providerLimitWait: {
          ...(pacing ? { missedResets: pacing.misses, recheckAt: new Date(now.getTime() + delayMs).toISOString() } : {}),
          ...episode, resetAt: episode?.parked ? null : resetAt, resetReported: cooldown.resetReported, category: cooldown.category,
          sourceRunId: cooldown.sourceRunId, grantId: cooldown.grantId, actionUrl: `/agents/${agent.id}/runtime`,
          ...(quotaScope !== null ? { quotaScope } : {}),
        },
        cancellation: {
          source: "control_plane", expected: true, initiator: { type: "system" },
          reason: "Waiting for the agent's provider usage limit to reset", recordedAt: now.toISOString(),
        },
        ...(!episode?.parked ? { retryAt: resetAt } : {}),
      },
    });
    if (!cancelled.updated) return true;
    const deferred = cancelled.run ?? run;
    // The cancellation is committed. From here the wake must either gain its
    // retry or release its task lock; diagnostics never decide that.
    let scheduled = false;
    let parked = false;
    try {
      if (googleQuota && typeof issueId === "string") {
        let reassigned: boolean;
        try {
          const { continueAfterQuota } = await import("../quota-fallback.js");
          const handoff = await continueAfterQuota(db, { companyId: run.companyId, issueId, agentId: agent.id, runId: run.id,
            ...googleQuota });
          reassigned = Boolean(handoff?.requestId);
        } catch (err) {
          // Cancellation already committed. A failed handoff still needs the
          // normal reset retry, unless the assignment committed before the error.
          const [receipt] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
            eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.idempotencyKey, `quota-fallback:${run.id}`),
            eq(agentWakeupRequests.requestedByActorId, "quota-fallback"))).limit(1);
          reassigned = Boolean(receipt);
          logger.warn({ ...boundedErrorFields(err), runId: run.id, reassigned }, "provider limit handoff failed; checked assignment receipt");
        }
        if (reassigned) {
          await setWakeupStatus(run.wakeupRequestId, "cancelled", { finishedAt: now, error: "Quota exhausted; reassigned before dispatch." });
          return true;
        }
      }
      // Scheduling is idempotent per source run, so one more attempt is safe.
      for (let attempt = 1; attempt <= 2; attempt += 1) {
        try {
          // Each wait is one retry at the reset; evidence expires within a day.
          const retry = await scheduleBoundedRetryForRun(deferred, agent, {
            now, retryReason: PROVIDER_LIMIT_WAIT_RETRY_REASON, wakeReason: "provider_limit_retry",
            maxAttempts: cooldown.maxAttempts ?? (run.scheduledRetryAttempt ?? 0) + 1,
            delayMs,
          });
          parked = retry.outcome === "parked";
          scheduled = retry.outcome === "scheduled";
          break;
        } catch (err) {
          logger.warn({ ...boundedErrorFields(err), runId: run.id, attempt }, "failed to schedule the provider limit retry");
        }
      }
      await appendRunEvent(deferred, {
        eventType: "lifecycle", stream: "system", level: scheduled ? "info" : "warn",
        message: parked
          ? "Google has not reported a quota reset. The task is saved for its agent. Retry or reply to recheck."
          : scheduled ? `Waiting to recheck the provider usage limit after ${resetAt} before starting work`
          : "Waiting for provider availability; this wake could not schedule its recheck and released the task",
        payload: { ...(episode ? { episodeRunId: episode.episodeRunId, parked } : {}),
          resetAt: parked ? null : resetAt, resetReported: cooldown.resetReported, category: cooldown.category,
          sourceRunId: cooldown.sourceRunId, retryScheduled: scheduled },
      }).catch((err: unknown) => logger.warn({ err, runId: run.id }, "failed to record the provider limit wait"));
      await setWakeupStatus(run.wakeupRequestId, "cancelled", { finishedAt: now, error: message })
        .catch((err: unknown) => logger.warn({ err, runId: run.id }, "failed to settle the provider limit wakeup"));
    } finally {
      try {
        if (!scheduled && !parked) await releaseIssueExecutionAndPromote(deferred,
          episode ? { suppressImmediateRecovery: true } : undefined);
      } finally {
        await finalizeAgentStatus(run.agentId, "cancelled");
      }
    }
    return true;
  }

  async function connectionHold(run: HeartbeatRun, agent: Agent, options: Parameters<typeof deferRunForProviderLimit>[2]) {
    const binding = aiRuntimeConnectionBindingSchema.safeParse(agent.runtimeConfig?.aiConnection).data;
    // A pool chooses its account later, and passes over one that is on hold. An agent that has left its pool is on its own account,
    // whatever its run still carries. Only a run that is taken up again with its saved input keeps the pool's choice.
    const poolsChoice = run.contextSnapshot?.aiRouterSelection && Object.keys(parseObject(run.runnerProfileJson?.nativeExecutionInput)).length > 0;
    if (!binding || binding.mode === "router" || poolsChoice) return null;
    const account = await boundAccount(db, run.companyId, run.responsibleUserId, binding);
    const config = account && (await readConnections(db, run.companyId, [account.connectionId])).get(account.connectionId);
    const hold = config && workHold(config);
    // What has waited for an account that is gone by now goes on waiting, because starting it would only fail.
    const gone = !hold && account !== null && Boolean(run.resultJson?.connectionWait) && !await accountActive(db, run.companyId, account.grantId);
    // Codex and Antigravity have their own ways to deal with a refusal.
    const refusals = !hold && !gone && !isAntigravityAgent(agent) && agent.adapterType !== "codex_local" && agent.adapterConfig?.provider !== "codex"
      && account && (config?.aiRefusals as Record<string, unknown> | undefined)?.[account.grantId];
    if ((!hold && !gone && !refusals) || (!options.accountKnown && await deps.accountUndecided?.(agent, run))) return null;
    // A harness that signs in on its own host doesn't use the connection.
    const ssh = options.sshAuthentication !== undefined ? options.sshAuthentication : await deps.sshAuthentication?.(agent, run);
    if (ssh === "host" || (ssh !== "managed" && agent.adapterType === "paperclip_runner" && agent.adapterConfig?.homeMode === "preconfigured")) return null;
    if (!hold && !gone && !await mustWaitForAccount(db, { ...account, companyId: run.companyId }, config!, run)) return null;
    return { wait: { connectionIds: [account!.connectionId], grantId: account!.grantId }, message: hold ? holdMessage(hold) : gone ? ACCOUNT_GONE_MESSAGE : ACCOUNT_WAIT_MESSAGE };
  }

  /** Puts a run that hasn't started back in line, without a deadline: a lift, another account or a person makes it due. */
  async function waitForConnection(run: HeartbeatRun, agent: Agent, wait: ConnectionWait, message: string, agentsOwn = false) {
    const now = new Date();
    const cancelled = await setRunStatusIfRunning(run.id, "cancelled", {
      error: message, errorCode: "provider_limit_wait", finishedAt: now,
      resultJson: {
        executionRecovery: { kind: "ai_connection_wait", providerWorkStarted: false },
        providerLimitWait: { category: "connection_hold", grantId: wait.grantId, episodeRunId: run.id, parked: true, connectionWait: wait },
        cancellation: { source: "control_plane", expected: true, initiator: { type: "system" },
          reason: message, recordedAt: now.toISOString() },
      },
    });
    if (!cancelled.updated) return true;
    const deferred = cancelled.run ?? run;
    let scheduled = false;
    try {
      const retry = await scheduleBoundedRetryForRun(deferred, agent, {
        now, retryReason: PROVIDER_LIMIT_WAIT_RETRY_REASON, wakeReason: "provider_limit_retry", maxAttempts: 1, delayMs: 1000,
      });
      scheduled = retry.outcome === "parked" || retry.outcome === "scheduled";
      // The agent can have moved to another account just before its wait was saved.
      if (agentsOwn && retry.run && (await currentAccount(db, run.companyId, agent.id, run.responsibleUserId))?.grantId !== wait.grantId) {
        await releaseProviderLimitWaits(db, { companyId: run.companyId, runId: retry.run.id, reason: "ai_connection_changed" });
      }
      await setWakeupStatus(run.wakeupRequestId, "cancelled", { finishedAt: now, error: message });
      await appendRunEvent(deferred, { eventType: "lifecycle", stream: "system", level: "info", message,
        payload: { retryScheduled: scheduled } });
    } finally {
      try {
        if (!scheduled) await releaseIssueExecutionAndPromote(deferred);
      } finally {
        await finalizeAgentStatus(agent.id, "cancelled");
      }
    }
    return true;
  }

  return { deferRunForProviderLimit, waitForConnection };
}

/**
 * The account the agent's next run would use, chosen by the same selection a
 * run makes when it starts.
 */
async function agentProviderLimitCredential(
  db: Db, agent: Agent, responsibleUserId: string | null, ssh: SshAuthentication,
): Promise<ProviderLimitCredential> {
  const saved = parseObject(agent.runtimeConfig).aiConnection;
  if (saved === undefined || saved === null) return { kind: "host" };
  // Run admission ignores the saved account when the harness uses the host's
  // own sign-in: an SSH host that keeps its login, or a preconfigured home.
  if (ssh === "host" || (ssh !== "managed" && agent.adapterType === "paperclip_runner"
    && parseObject(agent.adapterConfig).homeMode === "preconfigured")) return { kind: "host" };
  const parsed = aiRuntimeConnectionBindingSchema.safeParse(saved);
  if (!parsed.success || parsed.data.mode === "router") return { kind: "unresolved" };
  const binding = parsed.data;
  const config = parseObject(agent.adapterConfig);
  try {
    const selection = await aiConnectionService(db).select({
      companyId: agent.companyId, agentId: agent.id, userId: responsibleUserId, adapterType: agent.adapterType,
      model: config.model, runnerProvider: config.provider, acpxAgent: config.acpxAgent, binding,
    });
    return { kind: "grants", grantIds: [selection.grant.id] };
  } catch {
    // A run that cannot select an account fails on its own setup check. An
    // explicit binding still names the account that check would use.
    return binding.mode === "responsible_user" ? { kind: "unresolved" } : { kind: "grants", grantIds: [binding.grantId] };
  }
}

export type ProviderLimitWaitRelease =
  /** The agent's AI connection changed, so its next run may use another account. */
  | "ai_connection_changed"
  /** An account was revoked or removed, so limits reported on it no longer apply. */
  | "ai_connection_revoked"
  /** Someone replied on the task; the reply rechecks the wait now. */
  | "user_reply";

/**
 * Makes waiting provider limit retries due now, so each rechecks availability
 * through the normal dispatch path. The recheck reads only saved evidence and
 * holds the run again, with no provider work, when the same account is still
 * out of allowance. A user reply also rechecks a connection pool wait.
 * Work on hold stays only while it waits for the connection that its agent uses today.
 */
export async function releaseProviderLimitWaits(db: Db, input: {
  companyId: string;
  reason: ProviderLimitWaitRelease;
  agentId?: string;
  /** A specific waiting retry. */
  runId?: string;
  /** Only waits whose limit was reported on one of these grants. */
  grantIds?: readonly string[];
  actor?: { actorType: "user" | "agent" | "system" | "plugin"; actorId: string };
  publications?: ActivityPublication[];
  now?: Date;
}): Promise<string[]> {
  if (input.grantIds && input.grantIds.length === 0) return [];
  const now = input.now ?? new Date();
  const waitRun = alias(heartbeatRuns, "provider_limit_wait_run");
  const waiting = or(gt(heartbeatRuns.scheduledRetryAt, now), and(isNull(heartbeatRuns.scheduledRetryAt),
    eq(heartbeatRuns.scheduledRetryReason, PROVIDER_LIMIT_WAIT_RETRY_REASON)));
  const candidates = await db
    .select({
      id: heartbeatRuns.id,
      agentId: heartbeatRuns.agentId,
      issueId: sql<string | null>`${heartbeatRuns.contextSnapshot} ->> 'issueId'`,
      limitGrantId: sql<string | null>`${waitRun.resultJson} #>> '{providerLimitWait,grantId}'`,
      sourceRunId: sql<string | null>`${waitRun.resultJson} #>> '{providerLimitWait,sourceRunId}'`,
      responsibleUserId: heartbeatRuns.responsibleUserId,
      connectionWait: sql<ConnectionWait | null>`${heartbeatRuns.resultJson} -> 'connectionWait'`,
    })
    .from(heartbeatRuns)
    .innerJoin(waitRun, and(eq(waitRun.id, heartbeatRuns.retryOfRunId), eq(waitRun.companyId, heartbeatRuns.companyId)))
    .where(and(
      eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.status, "scheduled_retry"),
      inArray(heartbeatRuns.scheduledRetryReason, [PROVIDER_LIMIT_WAIT_RETRY_REASON, AI_CONNECTION_POOL_WAIT_RETRY_REASON]),
      waiting,
      ...(input.agentId ? [eq(heartbeatRuns.agentId, input.agentId)] : []),
      ...(input.runId ? [eq(heartbeatRuns.id, input.runId)] : []),
      // A pool wait rechecks only on a reply; an account change cannot free a pool.
      input.reason === "user_reply"
        ? inArray(waitRun.errorCode, ["provider_limit_wait", "ai_connection_pool_exhausted"])
        : eq(waitRun.errorCode, "provider_limit_wait"),
    ));
  let released = candidates;
  if (input.grantIds) {
    // Waits saved before the grant was recorded on them name their evidence run.
    const sourceRunIds = candidates.flatMap(row => !row.limitGrantId && row.sourceRunId && UUID.test(row.sourceRunId) ? [row.sourceRunId] : []);
    const sources = sourceRunIds.length === 0 ? [] : await db
      .select({ id: heartbeatRuns.id, contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), inArray(heartbeatRuns.id, sourceRunIds)));
    const sourceGrant = new Map(sources.map(source => {
      const credential = runProviderLimitCredential(source.contextSnapshot);
      return [source.id, credential.kind === "grants" ? credential.grantIds[0] : null] as const;
    }));
    released = candidates.filter(row => {
      const grantId = row.limitGrantId ?? (row.sourceRunId ? sourceGrant.get(row.sourceRunId) : null);
      return Boolean(grantId && input.grantIds!.includes(grantId));
    });
  }
  // The account that each agent uses today, when that one is on hold.
  const held = new Map<string, Awaited<ReturnType<typeof currentAccount>>>();
  for (const { agentId, responsibleUserId } of released.filter(row => row.connectionWait)) {
    const key = `${agentId}:${responsibleUserId}`;
    if (held.has(key)) continue;
    const account = await currentAccount(db, input.companyId, agentId, responsibleUserId);
    const config = account && (await readConnections(db, input.companyId, [account.connectionId])).get(account.connectionId);
    held.set(key, config && workHold(config) ? account : null);
  }
  released = released.filter(({ connectionWait: wait, agentId, responsibleUserId }) => {
    if (!wait) return true;
    // A revoked account gives its agents nothing else to run on, so their work waits until they have another one.
    if (input.reason === "ai_connection_revoked") return false;
    // Work that waits for another account than today's checks again, and then waits for the one whose lift frees it.
    const account = held.get(`${agentId}:${responsibleUserId}`);
    return !account || !wait.connectionIds.includes(account.connectionId) || (wait.grantId ?? account.grantId) !== account.grantId;
  });
  if (released.length === 0) return [];
  const recheck = { reason: input.reason, requestedAt: now.toISOString() };
  // Inside a caller's transaction its publications commit with it; otherwise
  // this release publishes its own after its commit.
  const publications = input.publications ?? [];
  const releasedIds = await db.transaction(async tx => {
    // Dispatch learns of the due retries before they are written, so drain and
    // sleep account for them; the notice commits only with the write.
    await notifyScheduledRetryDispatch(tx, { companyId: input.companyId });
    const updated = await tx.update(heartbeatRuns)
      .set({
        scheduledRetryAt: now,
        contextSnapshot: sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) || ${JSON.stringify({ scheduledRetryAt: now.toISOString(), providerLimitRecheck: recheck })}::jsonb`,
        ...connectionWaitOver,
        updatedAt: now,
      })
      .where(and(
        eq(heartbeatRuns.companyId, input.companyId),
        inArray(heartbeatRuns.id, released.map(row => row.id)),
        eq(heartbeatRuns.status, "scheduled_retry"),
        waiting,
      ))
      .returning({ id: heartbeatRuns.id });
    if (updated.length === 0) return [];
    const updatedIds = new Set(updated.map(row => row.id));
    for (const row of released.filter(candidate => updatedIds.has(candidate.id))) {
      await logActivity(tx as unknown as Db, {
        companyId: input.companyId,
        actorType: input.actor?.actorType ?? "system",
        actorId: input.actor?.actorId ?? "provider-limit-wait",
        agentId: row.agentId,
        runId: row.id,
        action: "issue.scheduled_retry_retry_now",
        entityType: row.issueId ? "issue" : "heartbeat_run",
        entityId: row.issueId ?? row.id,
        details: { source: "provider_limit_recheck", reason: input.reason },
      }, publications);
    }
    return [...updatedIds];
  });
  if (!input.publications) publications.forEach(publishActivity);
  return releasedIds;
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
