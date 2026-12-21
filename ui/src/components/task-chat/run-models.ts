import { createContext, useMemo } from "react";
import { skipToken, useQuery, type QueryClient } from "@tanstack/react-query";
import { activityApi } from "@/api/activity";
import { issuesApi } from "@/api/issues";
import { collectKnownBootstrapAliases } from "@/lib/issue-alias-cache";
import { knownRecentIssueRuns, recentIssueRunWindowQueryKey, type RecentIssueRunWindow } from "@/lib/issue-chat-history-queries";
import { queryKeys } from "@/lib/queryKeys";
import { isUuidLike, type IssueRunModel } from "@paperclipai/shared";
import type { TaskChatItem } from "./task-chat-model";
import { EFFORT_LABELS, piModelName } from "./composer-run-settings";

type Runs = ReadonlyMap<string, { agentId: string; admittedModel?: IssueRunModel }>;

export const RunModelContext = createContext<ReadonlyMap<string, string>>(new Map());

function recentRuns(client: QueryClient, issueId: string) {
  return collectKnownBootstrapAliases(client, issueId, []).flatMap(ref =>
    knownRecentIssueRuns(client.getQueryData<RecentIssueRunWindow>(recentIssueRunWindowQueryKey(ref))),
  );
}

/** A compact task can start at the question that switched models. Include
 * the answer just before that question so the first switch has both anchors. */
export function useSwitchPredecessor(
  companyId: string | null | undefined,
  issueId: string | null,
  questionId: string | undefined,
  replyRunId: string | null | undefined,
) {
  return useQuery({
    queryKey: [...queryKeys.issues.comments(issueId ?? ""), "switch-predecessor", companyId, questionId, replyRunId],
    queryFn: companyId && issueId && questionId && replyRunId ? async ({ client, signal }) => {
      const visit = recentRuns(client, issueId).find(run => run.runId === replyRunId);
      if (visit?.admittedModel?.source !== "person_pick" || visit.wakeCommentId !== questionId) return null;
      const [prior] = await issuesApi.listComments(issueId, { order: "desc", after: questionId, limit: 1 }, { signal });
      return prior?.companyId === companyId && prior.authorType === "agent" && !prior.deletedAt && prior.origin !== "fast_response"
        && prior.authorAgentId === visit.agentId && prior.createdByRunId && prior.createdByRunId !== replyRunId
        ? prior : null;
    } : skipToken,
  });
}

/** A compact task hides earlier work, not its saved replies. Join only the
 * model records for those replies; never add their work to the timeline. */
export function useReplyModelRuns(
  companyId: string | null | undefined, issueId: string | null, items: TaskChatItem[], linked: Runs,
): Runs {
  const ids = useMemo(() => {
    if (!issueId || ![...linked.values()].some(run => run.admittedModel)) return [];
    const missing = new Set<string>();
    for (const item of items) {
      if (item.kind === "message" && item.author === "agent" && !item.interstitial
        && item.sourceRunId && isUuidLike(item.sourceRunId) && !linked.has(item.sourceRunId)) missing.add(item.sourceRunId);
    }
    return [...missing];
  }, [issueId, items, linked]);
  const { data } = useQuery({
    queryKey: [...queryKeys.issues.runs(issueId ?? ""), "reply-models", companyId, ids],
    queryFn: companyId && issueId && ids.length ? async ({ client }) => {
      // The recent window already includes the predecessor on a cold open.
      const pending = new Set(ids);
      const rows = [];
      for (const run of recentRuns(client, issueId)) {
        if (run.admittedModel && pending.delete(run.runId)) rows.push(run);
      }
      if (pending.size) rows.push(...await activityApi.runsByIdsForIssue(issueId, [...pending]));
      return rows.map(({ runId, agentId, admittedModel }) => ({ runId, agentId, admittedModel }));
    } : skipToken,
  });
  return useMemo(() => {
    if (!data?.length) return linked;
    const runs = new Map(linked);
    for (const run of data) runs.set(run.runId, run);
    return runs;
  }, [data, linked]);
}

export function runModelFooters(runs: Runs) {
  const models = new Map<string, string>();
  for (const [id, { admittedModel: choice }] of runs) {
    if (choice?.model) models.set(id, piModelName(choice.model));
  }
  return models;
}

/** Work segments and saved replies may both describe one turn. Use the displayed
 * reply order, never the order in which the history and live reads arrived. */
export function withModelSwitches(items: TaskChatItem[], runs: Runs): TaskChatItem[] {
  const seen = new Set<string>();
  const result: TaskChatItem[] = [];
  let previous: ReturnType<Runs["get"]>;
  for (const item of items) {
    if (item.kind === "marker" && item.variant === "session_start") previous = undefined;
    const id = item.kind === "turn" && !item.workOnly ? item.sourceRunId
      : item.kind === "message" && item.author === "agent" && !item.interstitial
        ? item.sourceRunId ?? item.attachedTurn?.sourceRunId : undefined;
    if (id && !seen.has(id)) {
      seen.add(id);
      const run = runs.get(id);
      const choice = run?.admittedModel;
      const last = previous?.admittedModel;
      if (choice?.nativeSessionId && choice.nativeSessionId === last?.nativeSessionId
        && run?.agentId === previous?.agentId && choice.model && last.model
        && piModelName(choice.model) !== piModelName(last.model)) {
        const name = piModelName(choice.model);
        const level = choice.level ? ` · ${EFFORT_LABELS[choice.level] ?? choice.level}` : "";
        const returning = choice.source === "agent_default";
        result.push({
          id: `${id}:model-switch`, runId: id, kind: "marker", variant: "model_switch",
          label: returning ? `Back on ${name}${level} (agent default). Same conversation.`
            : `Now on ${name}${level}. Same conversation. ${name} does not see ${piModelName(last.model)}'s private reasoning.`,
        });
      }
      previous = run;
    }
    result.push(item);
  }
  return result.length === items.length ? items : result;
}
