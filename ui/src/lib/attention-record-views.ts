import type { QueryClient } from "@tanstack/react-query";
import type { AttentionItem } from "@paperclipai/shared";
import { queryKeys } from "./queryKeys";
import type { IssueThreadInteraction } from "./issue-thread-interactions";

/**
 * One record, many views (PAP-749 design review, Part 2). A card's source
 * record also shows in task detail, chat, and the approval, decision and
 * budget pages. After a person acts on a card, each of those reads refetches,
 * not only the Needs You feed. Other people's open pages get the same change
 * from LiveUpdatesProvider.
 */
export function attentionRecordQueryKeys(companyId: string, item: AttentionItem): ReadonlyArray<readonly unknown[]> {
  const keys: Array<readonly unknown[]> = [queryKeys.attention(companyId)];
  const metadata = item.subject.metadata;
  switch (item.sourceKind) {
    case "issue_thread_interaction": {
      // Task detail caches interactions under the route's identifier, while
      // the card resolver uses the task UUID.
      const refs = new Set(
        [metadata?.issueId, item.relatedIssue?.id, item.relatedIssue?.identifier]
          .filter((ref): ref is string => typeof ref === "string" && ref.length > 0),
      );
      for (const ref of refs) keys.push(queryKeys.issues.interactions(ref));
      keys.push(["issues", "pending-questions"], ["issues", "decision-receipts"]);
      break;
    }
    case "approval":
      keys.push(["approvals", companyId], queryKeys.approvals.detail(item.subject.id));
      break;
    case "decision":
      keys.push(["decisions", companyId], queryKeys.decisions.detail(item.subject.id), ["issues", "decision-receipts"]);
      break;
    case "join_request":
      keys.push(queryKeys.access.joinRequests(companyId));
      break;
    case "budget_alert": {
      // A hard stop answers its override approval in the same write (PAP-768).
      keys.push(queryKeys.budgets.overview(companyId), ["approvals", companyId]);
      const approvalId = metadata?.approvalId;
      if (typeof approvalId === "string" && approvalId) keys.push(queryKeys.approvals.detail(approvalId));
      break;
    }
  }
  return keys;
}

export function invalidateAttentionRecordViews(queryClient: QueryClient, companyId: string, item: AttentionItem) {
  for (const queryKey of attentionRecordQueryKeys(companyId, item)) {
    void queryClient.invalidateQueries({ queryKey });
  }
}

/**
 * The names an interaction's task is cached under. A task page keys its reads
 * by the route's reference (identifier or UUID) while a card only knows the
 * UUID, so the other names come from the cache: the key of any interactions
 * list that holds the interaction, and the key and identifier of any cached
 * copy of a task already named.
 */
export function issueCacheNames(queryClient: QueryClient, interaction: Pick<IssueThreadInteraction, "id" | "issueId">): Set<unknown> {
  const names = new Set<unknown>([interaction.issueId]);
  for (const [key, rows] of queryClient.getQueriesData<IssueThreadInteraction[]>({ queryKey: ["issues", "interactions"] })) {
    if (typeof key[2] === "string" && Array.isArray(rows) && rows.some(entry => entry.id === interaction.id)) names.add(key[2]);
  }
  for (const [key, issue] of queryClient.getQueriesData<{ id?: string; identifier?: string | null }>({ queryKey: ["issues", "detail"] })) {
    if (!issue || typeof key[2] !== "string") continue;
    if (!names.has(key[2]) && !(issue.id && names.has(issue.id)) && !(issue.identifier && names.has(issue.identifier))) continue;
    names.add(key[2]);
    if (issue.id) names.add(issue.id);
    if (issue.identifier) names.add(issue.identifier);
  }
  return names;
}

/**
 * One record, many views, in every direction (PAP-775, UX2). After a person
 * answers, accepts, rejects or withdraws an interaction in Needs You, the
 * agent's chat or task detail, every open view of it refetches in this tab:
 * the Needs You feed and badge, the chat's pending question and receipts, and
 * the task's interaction list under both its UUID and its identifier key.
 * Other people's tabs get the same change from LiveUpdatesProvider.
 */
export function invalidateInteractionRecordViews(
  queryClient: QueryClient,
  companyId: string,
  interaction?: IssueThreadInteraction,
  options?: { cancelAttention?: boolean },
) {
  const attentionKey = queryKeys.attention(companyId);
  const cancelAttention = options?.cancelAttention ?? true;
  const keys = [["issues", "interactions"], attentionKey, ["issues", "pending-questions"], ["issues", "decision-receipts"]];
  // Initial reads can also predate this write. Cancel before invalidation so
  // they cannot restore a question that has already been answered. Off-surface
  // background socket events opt out of cancelling `attention` so they never
  // abort an in-flight sidebar summary read.
  if (interaction) {
    // The answered task is known, and only its reads can predate the write, so
    // only they are cancelled. Another task's first read has no cached copy to
    // fall back to: cancelling it would throw away a good answer.
    const names = issueCacheNames(queryClient, interaction);
    // A read still in flight under a name not yet known to be this task's is
    // left to finish: it may be another task's. If it lands holding this
    // interaction as it was before the write, it is this task's list: give it
    // the receipt and read it again. A row changed after the receipt is kept.
    const receiptAt = new Date(interaction.updatedAt).getTime();
    for (const query of queryClient.getQueryCache().findAll({ queryKey: ["issues", "interactions"], fetchStatus: "fetching" })) {
      if (names.has(query.queryKey[2])) continue;
      void query.promise?.then((rows) => {
        const landed = Array.isArray(rows) ? rows.find(entry => entry?.id === interaction.id) : undefined;
        if (!landed || new Date(landed.updatedAt).getTime() > receiptAt) return;
        const late = { queryKey: query.queryKey, exact: true };
        queryClient.setQueriesData<IssueThreadInteraction[]>(late, current => current?.map(entry => entry.id === interaction.id ? interaction : entry));
        void queryClient.invalidateQueries(late);
      }, () => undefined);
    }
    for (const name of names) void queryClient.cancelQueries({ queryKey: ["issues", "interactions", name] });
  }
  for (const queryKey of keys) {
    if (!cancelAttention && queryKey === attentionKey) continue;
    // With the answered interaction known, its task's lists were cancelled just
    // above and no other task's are. The chat's pending question and receipts
    // are keyed by the conversation that shows them, which is not known here,
    // so those reads are cancelled for every conversation, as before.
    if (interaction && queryKey === keys[0]) continue;
    void queryClient.cancelQueries({ queryKey });
  }
  if (interaction) {
    // UUID and identifier routes can both be mounted. Give every cached copy
    // the same canonical receipt before their authoritative reads complete.
    queryClient.setQueriesData<IssueThreadInteraction[]>(
      { queryKey: ["issues", "interactions"] },
      current => current?.map(entry => entry.id === interaction.id ? interaction : entry),
    );
  }
  for (const queryKey of keys) void queryClient.invalidateQueries({ queryKey });
}
