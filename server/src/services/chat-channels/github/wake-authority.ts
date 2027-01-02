import { GitHubWakeLabelRefreshRequired, samePullLabelTarget, type GitHubWakeLabelCheck } from "./wake-authority.fork.js";
export { assertGitHubWakePullHead, GitHubWakeLabelRefreshRequired, readCurrentGitHubWakeLabels, type GitHubWakeLabelCheck } from "./wake-authority.fork.js";
import { githubAutomaticAdmission, githubAutomaticStartAdmission } from "../../chat-github-events.js";
import type { Db } from "@paperclipai/db";
import { githubResponseCommentService } from "../../chat-github-response-comments.js";
import type { DbOrTransaction, EndpointRow } from "../runtime-types.js";
import type { chatDeliveries } from "@paperclipai/db";
import type { GitHubAutomaticEventContext } from "@paperclipai/shared";
/** `starting` is false where the wake only reports on, or a person tries again, work that was admitted before. */
export async function resolveGitHubWakeAuthority(tx: DbOrTransaction, endpoint: EndpointRow,
  delivery: typeof chatDeliveries.$inferSelect, labelCheck?: GitHubWakeLabelCheck, starting = true
): Promise<{ kind: "not_automatic" } | { kind: "denied"; reason: "automatic_policy" | "reviews_paused" } | { kind: "allowed"; userId: string | null }> {
  const pr = delivery.normalizedEvent.githubAutomatic;
  const automatic = (pr ?? delivery.normalizedEvent.githubIssue) as { context: GitHubAutomaticEventContext } | undefined;
  if (!automatic) return { kind: "not_automatic" };
  let { context } = automatic;
  const target = pr && delivery.state === "processed" && "pullNumber" in context ? {
    companyId: endpoint.companyId, endpointId: endpoint.id, deliveryId: delivery.id,
    repositoryId: context.repositoryId, repository: context.repository, pullNumber: context.pullNumber, headSha: context.headSha,
  } : null;
  if (labelCheck && labelCheck !== "refresh_if_denied") {
    if (!target || !samePullLabelTarget(target, labelCheck.target)) return { kind: "denied", reason: "automatic_policy" };
    context = { ...context, labels: labelCheck.labels };
  }
  const admission = await (starting ? githubAutomaticStartAdmission : githubAutomaticAdmission)(tx, endpoint, context);
  if (!admission?.allowed) {
    if (target && labelCheck === "refresh_if_denied" &&
      (admission?.reason === "required_label_missing" || admission?.reason === "label_excluded"))
      throw new GitHubWakeLabelRefreshRequired(target);
    return { kind: "denied", reason: admission?.reason === "reviews_paused" ? "reviews_paused" : "automatic_policy" };
  }
  return { kind: "allowed", userId: admission.responsibleUserId ?? null };
}

export function isGitHubAutomaticDelivery(delivery: Pick<typeof chatDeliveries.$inferSelect, "normalizedEvent">): boolean { return Boolean(delivery.normalizedEvent.githubAutomatic); }
export async function acknowledgeGitHubWakeup(db: Db, fetchImpl: typeof globalThis.fetch, deliveryId: string): Promise<void> { await githubResponseCommentService(db, fetchImpl).tryAcknowledge(deliveryId); }
