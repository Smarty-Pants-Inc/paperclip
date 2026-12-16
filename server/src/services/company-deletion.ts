import { preparePhotonCompanyDeletion } from "./chat-channels/imessage-photon/company-retirement.js";
import { mcpCompanyDeletion } from "./public-mcp/company-deletion.js";
import { HttpError, conflict } from "../errors.js";
import {
  COMPANY_DELETING_STATUS,
  irreversibleChangeSince,
  takeDeletionSnapshot,
  withCompanyDeletionOwnership,
  type DeletionOwnership,
  type DeletionSnapshot,
} from "./company-deletion-fence.js";
import { notifyStatusCardEvaluation } from "./status-card-notifications.js";
import { notifyExternalObjectRefresh } from "./external-object-refresh-notifications.js";
import { notifyIssueRecovery } from "./issue-recovery-notifications.js";
import { notifyUnsafeWorkspaceExportRecovery } from "./unsafe-workspace-export-notifications.js";
import { notifyCancelledWorkspacePreservation } from "./cancelled-workspace-preservation-notifications.js";
import { notifyInstructionCollection } from "./instruction-collection-notifications.js";
import { notifyDirectoryCleanup } from "./directory-cleanup-notifications.js";
import { notifyInstructionCommit } from "./instruction-commit-notifications.js";
import { notifyScheduledRetryCancellation } from "./scheduled-retry-cancellation-notifications.js";
import { notifyChatCompanyConfiguration } from "./chat-channels/configuration-work-notifications.js";
import { chatCompanyDeletion } from "./chat-channels/company-deletion.js";
import { createTailscaleCompanyDeletion } from "./connectors/tailscale/deletion.js";
import { notifyToolConnectionHealth } from "./tool-connection-health-notifications.js";
import { invalidateMembershipReadCache, invalidatePermissionGrantReadCache } from "./membership-read-cache.js";
import { notifyCompanyRetentionWork } from "./retention-work-notifications.js";
import { notifyToolReviewChange } from "./tool-review-work-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { agentObservabilityService } from "./agent-observability.js";
import { withAccountHomeSecretMutationLock } from "@paperclipai/adapter-codex-local/server";
import type { Db } from "@paperclipai/db";
import { and, eq, inArray } from "drizzle-orm";
import { createAgentLifecycle, processAgentLifecycle } from "./agent-lifecycle.js";
import { requestRestorePointDeletion } from "./git-restore-point-ledger.js";
import { requestCompanyStoredObjectDeletion } from "./tool-access/connections/stored-object-deletion.js";
import { queueCompanyGoogleRevocations } from "./tool-access/connections/google-pending-revocation.js";
import { agentLifecycleCompanyDeletion } from "../modules/agent-lifecycle/company-deletion.js";
import { executionAdmissionCompanyDeletion } from "../modules/execution-admission/company-deletion.js";
import {
  companies,
  agents,
  companyLogos,
  assets,
  agentApiKeys,
  agentRuntimeState,
  agentTaskSessions,
  agentWakeupRequests,
  issues,
  issueComments,
  projects,
  executionWorkspaces,
  goals,
  heartbeatRuns,
  runIdentityContexts,
  heartbeatRunEvents,
  costEvents,
  decisionInvocations,
  financeEvents,
  budgetPolicies,
  budgetIncidents,
  issueReadStates,
  approvalComments,
  approvals,
  activityLog,
  companySecrets,
  joinRequests,
  invites,
  principalPermissionGrants,
  companyMemberships,
  companySkills,
  cases,
  documents,
  routineRuns,
  routineTriggers,
  routineRevisions,
  routines,
} from "@paperclipai/db";

function isLateCompanyActivityForeignKey(error: unknown): boolean {
  const seen = new Set<unknown>();
  while (error && typeof error === "object" && !seen.has(error)) {
    seen.add(error);
    const failure = error as { code?: string; constraint_name?: string; constraint?: string; cause?: unknown };
    if (failure.code === "23503" &&
      (failure.constraint_name ?? failure.constraint) === "activity_log_company_id_companies_id_fk") return true;
    error = failure.cause;
  }
  return false;
}

type DeletionTx = Parameters<Parameters<Db["transaction"]>[0]>[0];

async function sweepLateActivity(tx: DeletionTx, companyId: string) {
  await tx.delete(activityLog).where(eq(activityLog.companyId, companyId));
}

async function lockRunsAndSweepLateActivity(tx: DeletionTx, companyId: string) {
  await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(eq(heartbeatRuns.companyId, companyId)).orderBy(heartbeatRuns.id).for("update");
  await sweepLateActivity(tx, companyId);
}

async function lockAgentsAndSweepLateActivity(tx: DeletionTx, companyId: string) {
  await tx.select({ id: agents.id }).from(agents)
    .where(eq(agents.companyId, companyId)).orderBy(agents.id).for("update");
  await sweepLateActivity(tx, companyId);
}

async function lockCompanyAndSweepLateActivity(tx: DeletionTx, companyId: string) {
  await tx.select({ id: companies.id }).from(companies)
    .where(eq(companies.id, companyId)).for("update");
  await sweepLateActivity(tx, companyId);
}

/** The company's runs and their events are the record of what its agents did. Never erase them with the company. */
function runHistoryRetained() {
  return conflict("Saved run history requires this company record. Leave or pause the company instead of deleting it.", {
    code: "company_run_history_retained",
  });
}

async function refuseWhileRunHistoryRetained(db: Pick<Db, "select">, companyId: string) {
  const [retained] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)).limit(1);
  if (retained) throw runHistoryRetained();
  // An event can name a run of another company: the events are history as well, and the final transaction would refuse them
  // after the external steps had run.
  const [retainedEvent] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
    .where(eq(heartbeatRunEvents.companyId, companyId)).limit(1);
  if (retainedEvent) throw runHistoryRetained();
}

type DeletionClaim = { previousStatus: string; snapshot: DeletionSnapshot };

/**
 * Admits no first run for the company from now on, after checking that it has none. The check and the status are one
 * transaction on the company row held FOR UPDATE: a run that was admitted before has its own KEY SHARE on that row, so this
 * waits for it and then sees it; a run admitted after reads the status under the same row (see `companyIsBeingDeleted`).
 * Returns null when the company does not exist. It throws, changing nothing, when the company has a run or an event of one.
 * The snapshot is what the deletion compares against to tell whether it can still be undone.
 */
export async function claimCompanyForDeletion(db: Db, companyId: string): Promise<DeletionClaim | null> {
  return db.transaction(async (tx) => {
    const [company] = await tx.select({ id: companies.id, status: companies.status }).from(companies)
      .where(eq(companies.id, companyId)).for("update");
    if (!company) return null;
    await refuseWhileRunHistoryRetained(tx, companyId);
    if (company.status !== COMPANY_DELETING_STATUS) {
      await tx.update(companies).set({ status: COMPANY_DELETING_STATUS, updatedAt: new Date() }).where(eq(companies.id, companyId));
    }
    return { previousStatus: company.status, snapshot: await takeDeletionSnapshot(tx, companyId) };
  });
}

/** The claim without the snapshot, for callers that only need the fence. */
export async function fenceCompanyAgainstFirstRuns(db: Db, companyId: string): Promise<boolean> {
  return (await claimCompanyForDeletion(db, companyId)) !== null;
}

/**
 * A deletion failed. If nothing it cannot take back has happened (no Photon endpoint retired, no agent's termination begun),
 * the company goes back to the status it had and its work is dispatched again as when a pause is lifted; the original error
 * is the answer. Otherwise it stays `deleting`: the only way forward is to delete again, which resumes, and the answer says so.
 */
async function settleFailedDeletion(
  db: Db, companyId: string, claim: DeletionClaim, ownership: DeletionOwnership, error: unknown,
): Promise<unknown> {
  try {
    const changed = await irreversibleChangeSince(db, companyId, claim.snapshot);
    if (changed) {
      return conflict("Part of this organization's deletion cannot be undone. Delete it again to finish.", {
        code: "company_deletion_incomplete",
        // What a person may be told: the reason of a refusal the service itself raised, never an internal error.
        ...(error instanceof HttpError ? { reason: error.message } : {}),
      });
    }
    // A deletion that resumed an earlier one does not know the status before it, and one that lost its lock may no longer be alone.
    if (claim.previousStatus === COMPANY_DELETING_STATUS || !(await ownership.stillHeld())) return error;
    if (claim.previousStatus === "active" || claim.previousStatus === "paused") {
      const { companyService } = await import("./companies.js");
      await companyService(db).update(companyId, { status: claim.previousStatus }, undefined, { deletionOwner: true });
    } else {
      await db.update(companies).set({ status: claim.previousStatus, updatedAt: new Date() })
        .where(and(eq(companies.id, companyId), eq(companies.status, COMPANY_DELETING_STATUS)));
    }
  } catch {
    // The company stays as it is: `deleting`, and the original error is what the person is told.
  }
  return error;
}

export async function deleteCompany(db: Db, id: string, actorUserId?: string | null) {
  return withCompanyDeletionOwnership(db, id, async (ownership) => {
    // First of all, before the Photon endpoints are retired and before the agents are terminated or anything is removed:
    // check that the company has no run and keep it that way. A refused deletion changes nothing.
    const claim = await claimCompanyForDeletion(db, id);
    if (!claim) return null;
    try {
      return await tearDownAndDeleteCompany(db, id, actorUserId);
    } catch (error) {
      throw await settleFailedDeletion(db, id, claim, ownership, error);
    }
  });
}

async function tearDownAndDeleteCompany(db: Db, id: string, actorUserId?: string | null) {
  await preparePhotonCompanyDeletion(db, id, actorUserId);
  const tailscaleDeletion = createTailscaleCompanyDeletion();
  const lifecycle = createAgentLifecycle(db);
  const companyAgents = await db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, id));
  for (const agent of companyAgents) {
    await lifecycle.terminateAgent(agent.id);
    await processAgentLifecycle(db, agent.id);
  }
  const deleted = await withAccountHomeSecretMutationLock(undefined, id, () => db.transaction(async (tx) => {
        // Exclude accounting writers before taking child locks. KEY SHARE must
        // remain compatible here: native writers can already hold a child row
        // while saving a company-scoped result, so FOR UPDATE now would deadlock
        // that save. Runs, agents and the company row are locked FOR UPDATE only
        // immediately before each is deleted, where the DELETE needs that
        // conflicting lock anyway; each lock is followed by a sweep of activity
        // entries that writers committed after the first sweep.
        const [existing] = await tx.select({ id: companies.id }).from(companies)
          .where(eq(companies.id, id)).for("no key update");
        if (!existing) return null;
        // A run created while the agents were being terminated still stops the deletion, before any of it.
        await refuseWhileRunHistoryRetained(tx, id);
        await requestCompanyStoredObjectDeletion(tx as unknown as Db, id);
        await queueCompanyGoogleRevocations(tx as unknown as Db, id, "company_deleted");
        await mcpCompanyDeletion.deleteCompanyData(tx, id);
        await notifyExternalObjectRefresh(tx, id);
        await notifyIssueRecovery(tx, { companyId: id });
        await notifyChatCompanyConfiguration(tx, id);
        await chatCompanyDeletion.deleteCompanyData(tx, id);
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.skillSourceSync);
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.skillPackages);
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.routineSchedules);
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
          await notifyStatusCardEvaluation(tx, id);
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.secretProposalExpiry, id);
        await notifyToolReviewChange(tx, id);
        await agentObservabilityService(tx as unknown as Db).removeForCompanyDeletion(id);
        // Finance can reference costs and both can reference runs. Incidents
        // reference policies and approvals; delete these dependents first.
        await tx.delete(financeEvents).where(eq(financeEvents.companyId, id));
        await tx.delete(decisionInvocations).where(eq(decisionInvocations.companyId, id));
        await tx.delete(costEvents).where(eq(costEvents.companyId, id));
        await tx.delete(budgetIncidents).where(eq(budgetIncidents.companyId, id));
        await tx.delete(budgetPolicies).where(eq(budgetPolicies.companyId, id));
        // Cases retain task and agent references. Their dependent handoffs and
        // access sources cascade here before those task/agent records are removed.
        await tx.delete(cases).where(eq(cases.companyId, id));
        // Delete from child tables in dependency order
        const companyRunIds = await tx
          .select({ id: heartbeatRuns.id })
          .from(heartbeatRuns)
          .where(eq(heartbeatRuns.companyId, id));

        // Fail closed: a run or event that appeared after the checks is never swept. Throwing here rolls back every
        // delete of this transaction, so nothing of the company is lost.
        if (companyRunIds.length > 0) throw runHistoryRetained();
        if ((await tx.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.companyId, id)).returning({ id: heartbeatRunEvents.id })).length > 0) {
          throw runHistoryRetained();
        }
        await tx.delete(agentTaskSessions).where(eq(agentTaskSessions.companyId, id));
        await tx.delete(activityLog).where(eq(activityLog.companyId, id));
        await tx.delete(runIdentityContexts).where(eq(runIdentityContexts.companyId, id));
        await notifyScheduledRetryCancellation(tx, { companyId: id });
        await notifyInstructionCommit(tx, { companyId: id });
        await notifyDirectoryCleanup(tx, { companyId: id });
        await notifyInstructionCollection(tx, { companyId: id });
        await notifyCancelledWorkspacePreservation(tx, { companyId: id });
        await notifyUnsafeWorkspaceExportRecovery(tx, { companyId: id });
        await executionAdmissionCompanyDeletion.deleteCompanyData(tx, id);
        await lockRunsAndSweepLateActivity(tx, id);
        if ((await tx.delete(heartbeatRuns).where(eq(heartbeatRuns.companyId, id)).returning({ id: heartbeatRuns.id })).length > 0) {
          throw runHistoryRetained();
        }
        await tx.delete(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, id));
        await tx.delete(agentApiKeys).where(eq(agentApiKeys.companyId, id));
        await tx.delete(agentRuntimeState).where(eq(agentRuntimeState.companyId, id));
        // Match receipt completion and comment deletion: task before comment.
        await tx.select({ id: issues.id }).from(issues)
          .where(eq(issues.companyId, id)).orderBy(issues.id).for("no key update");
        await tx.delete(issueComments).where(eq(issueComments.companyId, id));
        await tx.delete(approvalComments).where(eq(approvalComments.companyId, id));
        await notifyCompanyRetentionWork(tx, id);
        await tx.delete(approvals).where(eq(approvals.companyId, id));
        await tailscaleDeletion.deleteCompanyData(tx, id);
        await tx.delete(companySecrets).where(eq(companySecrets.companyId, id));
        await tx.delete(joinRequests).where(eq(joinRequests.companyId, id));
        await tx.delete(invites).where(eq(invites.companyId, id));
        await tx.delete(principalPermissionGrants).where(eq(principalPermissionGrants.companyId, id));
        await tx.delete(companyMemberships).where(eq(companyMemberships.companyId, id));
        await tx.delete(companySkills).where(eq(companySkills.companyId, id));
        await tx.delete(routineRuns).where(eq(routineRuns.companyId, id));
        await tx.delete(routineTriggers).where(eq(routineTriggers.companyId, id));
        await tx.delete(routineRevisions).where(eq(routineRevisions.companyId, id));
        await tx.delete(routines).where(eq(routines.companyId, id));
        await tx.delete(issueReadStates).where(eq(issueReadStates.companyId, id));
        await tx.delete(documents).where(eq(documents.companyId, id));
        await tx.delete(issues).where(eq(issues.companyId, id));
        await tx.delete(companyLogos).where(eq(companyLogos.companyId, id));
        await tx.delete(assets).where(eq(assets.companyId, id));
        await tx.delete(goals).where(eq(goals.companyId, id));
        await requestRestorePointDeletion(tx, { companyId: id });
        await tx.delete(executionWorkspaces).where(eq(executionWorkspaces.companyId, id));
        await tx.delete(projects).where(eq(projects.companyId, id));
        await lockAgentsAndSweepLateActivity(tx, id);
        await agentLifecycleCompanyDeletion.deleteCompanyData(tx, id);
        await notifyToolConnectionHealth(tx, id);
        await lockCompanyAndSweepLateActivity(tx, id);
        // An authorized activity writer can finish after the earlier audit
        // cleanup: its FK KEY SHARE intentionally remains compatible with our
        // NO KEY UPDATE fence. Roll back only this final statement, not the
        // participants above (which may already have performed external cleanup).
        const removeCompanyRow = () => tx.transaction(nested => nested
          .delete(companies)
          .where(eq(companies.id, id))
          .returning());
        let rows: Awaited<ReturnType<typeof removeCompanyRow>>;
        try {
          rows = await removeCompanyRow();
        } catch (error) {
          if (!isLateCompanyActivityForeignKey(error)) throw error;
          // The savepoint has rolled back. READ COMMITTED sees the activity
          // that committed during deletion. Keep every FK and company boundary;
          // if another writer wins again, propagate that second real failure.
          await tx.delete(activityLog).where(eq(activityLog.companyId, id));
          rows = await removeCompanyRow();
        }
        return rows[0] ?? null;
      }));
  invalidateMembershipReadCache(db, { companyId: id });
  invalidatePermissionGrantReadCache(db, { companyId: id });
  await tailscaleDeletion.stopNetworks();
  return deleted;
}
