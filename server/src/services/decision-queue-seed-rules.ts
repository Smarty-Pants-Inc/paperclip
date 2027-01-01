import { and, eq, type SQLWrapper } from "drizzle-orm";
import { decisionTriageEvents, issueWorkProducts } from "@paperclipai/db";

export function pullRequestSeedProductCondition(companyId: string | SQLWrapper) {
  return and(eq(issueWorkProducts.companyId, companyId), eq(issueWorkProducts.type, "pull_request"));
}

/**
 * Rows that say a card was taken out of a queue by hand. Automatic adding skips
 * such a card for good; adding it by hand still works. Every automatic add path
 * has to use this, or one of them puts the card straight back.
 */
export function takenOutByHandCondition(companyId: string | SQLWrapper) {
  return and(eq(decisionTriageEvents.companyId, companyId), eq(decisionTriageEvents.action, "queue_item.removed"));
}
