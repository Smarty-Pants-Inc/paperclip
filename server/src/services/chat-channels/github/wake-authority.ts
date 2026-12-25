import { GitHubWakeLabelRefreshRequired, samePullLabelTarget, type GitHubWakeLabelCheck } from "./wake-authority.fork.js";
export { assertGitHubWakePullHead, GitHubCompanyPaused, GitHubWakeLabelRefreshRequired, readCurrentGitHubWakeLabels, type GitHubWakeLabelCheck } from "./wake-authority.fork.js";
import { githubAutomaticAdmission } from "../../chat-github-events.js";
import type { Db } from "@paperclipai/db";
import { githubResponseCommentService } from "../../chat-github-response-comments.js";
import type { DbOrTransaction, EndpointRow } from "../runtime-types.js";
import type { chatDeliveries } from "@paperclipai/db";
import type { GitHubAutomaticEventContext } from "@paperclipai/shared";
export async function resolveGitHubWakeAuthority(tx: DbOrTransaction, endpoint: EndpointRow,
  delivery: typeof chatDeliveries.$inferSelect, labelCheck?: GitHubWakeLabelCheck
): Promise<{ kind: "not_automatic" } | { kind: "denied" } | { kind: "allowed"; userId: string | null }> {
  const pr = delivery.normalizedEvent.githubAutomatic;
  const automatic = (pr ?? delivery.normalizedEvent.githubIssue) as { context: GitHubAutomaticEventContext } | undefined;
  if (!automatic) return { kind: "not_automatic" };
  let { context } = automatic;
  const target = pr && delivery.state === "processed" && "pullNumber" in context ? {
    companyId: endpoint.companyId, endpointId: endpoint.id, deliveryId: delivery.id,
    repositoryId: context.repositoryId, repository: context.repository, pullNumber: context.pullNumber, headSha: context.headSha,
  } : null;
  if (labelCheck && labelCheck !== "refresh_if_denied") {
    if (!target || !samePullLabelTarget(target, labelCheck.target)) return { kind: "denied" };
    context = { ...context, labels: labelCheck.labels };
  }
  const admission = await githubAutomaticAdmission(tx, endpoint, context);
  if (!admission?.allowed) {
    if (target && labelCheck === "refresh_if_denied" &&
      (admission?.reason === "required_label_missing" || admission?.reason === "label_excluded"))
      throw new GitHubWakeLabelRefreshRequired(target);
    return { kind: "denied" };
  }
  return { kind: "allowed", userId: admission.responsibleUserId ?? null };
}

export function isGitHubAutomaticDelivery(delivery: Pick<typeof chatDeliveries.$inferSelect, "normalizedEvent">): boolean { return Boolean(delivery.normalizedEvent.githubAutomatic); }
export async function acknowledgeGitHubWakeup(db: Db, fetchImpl: typeof globalThis.fetch, deliveryId: string): Promise<void> { await githubResponseCommentService(db, fetchImpl).tryAcknowledge(deliveryId); }
