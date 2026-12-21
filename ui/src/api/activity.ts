import type { ActivityEvent, ExecutionProjection, IssueDisplayStatus, IssueUnblockDescriptor, RunLivenessState } from "@paperclipai/shared";
import { api, type RequestOptions } from "./client";

export type { RunLivenessState } from "@paperclipai/shared";

export type RunWorkMark = { at: string } & (
  | { kind: "tool" | "check" | "progress"; name: string | null; eventSeq?: number }
  | { kind: "reasoning"; name: null }
  /** A context compaction that divides the run's work (body-free: its token sizes only). */
  | { kind: "compaction"; name: null; eventSeq?: number; preTokens?: number | null; postTokens?: number | null }
  /** An earlier answer of a turn that wrote a later one: not work; the run is read in full on open. */
  | { kind: "answer"; name: string | null; eventSeq?: number }
);

export interface RunAnswerCarrier {
  /** The saved comment that owns one of the run's finals. */
  commentId: string;
  /** Native item id named by the comment's reply key, when it has one. */
  itemId?: string | null;
  /** True when the carrier comment was deleted; ids only, never a body. */
  deleted: boolean;
  /** True when the carrier comment row was masked or quarantined in place. */
  masked?: boolean;
  /** True when recorded metadata or a native reply key names this comment as owner. */
  recorded?: boolean;
}

export interface RunForIssue {
  runId: string;
  workPreview?: RunWorkMark[];
  /** Native runs: when each saved final answer completed (the runner's emit time), by saved reply or native item. */
  nativeAnswerCompletions?: { commentId?: string; itemId?: string; emittedAt: string }[] | null;
  /** Saved reply carriers and their deleted/masked flags, read independently of the comment page. */
  answerCarriers?: RunAnswerCarrier[] | null;
  /** False when the carrier/tombstone read failed or was skipped: fail closed on unsaved finals. */
  answerCarriersComplete?: boolean;
  execution?: ExecutionProjection | null;
  runtimeMode?: "legacy" | "native";
  wakeupRequestId?: string | null;
  queuedCommentSourceWakeIds?: string[] | null;
  status: string;
  agentId: string;
  adapterType: string;
  startedAt: string | null;
  finishedAt: string | null;
  createdAt: string;
  invocationSource: string;
  responsibleUserId?: string | null;
  errorCode?: string | null;
  /** Bounded model rejection or the fixed credential-sharing denial message. */
  error?: string | null;
  /** Bounded code naming why a generic failure (such as `adapter_failed`) failed, e.g. `40001`. */
  failureCause?: string | null;
  usageJson: Record<string, unknown> | null;
  resultJson: Record<string, unknown> | null;
  logBytes?: number | null;
  retryOfRunId?: string | null;
  scheduledRetryAt?: string | null;
  scheduledRetryAttempt?: number;
  scheduledRetryReason?: string | null;
  retryExhaustedReason?: string | null;
  /** Who started a retry run: a named person who pressed Retry, or automatic recovery. */
  retriedBy?: { kind: "person"; personName: string; summary: string } | { kind: "automatic"; summary: string } | null;
  livenessState?: RunLivenessState | null;
  livenessReason?: string | null;
  continuationAttempt?: number;
  lastUsefulActionAt?: string | null;
  nextAction?: string | null;
  triggeringChatInputId?: string | null;
  wakeCommentIds?: string[] | null;
  /** Queued messages this run's first provider turn took while it was starting. */
  firstTurnCommentIds?: string[] | null;
  wakeCommentId?: string | null;
  contextCommentId?: string | null;
  contextIssueId?: string | null;
  contextSnapshot?: Record<string, unknown> | null;
  environment?: {
    id: string;
    name: string;
    driver: string;
  } | null;
  environmentLease?: {
    id: string;
    status: string;
    leasePolicy: string;
    provider: string | null;
    providerLeaseId: string | null;
    executionWorkspaceId: string | null;
    workspacePath: string | null;
    failureReason: string | null;
    cleanupStatus: string | null;
    acquiredAt: string | Date;
    releasedAt: string | Date | null;
  } | null;
}

export interface IssueForRun {
  displayStatus?: IssueDisplayStatus;
  unblockDescriptor?: IssueUnblockDescriptor | null;
  issueId: string;
  identifier: string | null;
  title: string;
  status: string;
  priority: string;
}

export const activityApi = {
  list: (
    companyId: string,
    filters?: { entityType?: string; entityId?: string; agentId?: string; limit?: number },
    options?: RequestOptions,
  ) => {
    const params = new URLSearchParams();
    if (filters?.entityType) params.set("entityType", filters.entityType);
    if (filters?.entityId) params.set("entityId", filters.entityId);
    if (filters?.agentId) params.set("agentId", filters.agentId);
    if (filters?.limit) params.set("limit", String(filters.limit));
    const qs = params.toString();
    return api.get<ActivityEvent[]>(`/companies/${companyId}/activity${qs ? `?${qs}` : ""}`, options);
  },
  recentForIssue: (issueId: string, options?: RequestOptions) =>
    options
      ? api.get<ActivityEvent[]>(`/issues/${issueId}/activity?view=recent`, options)
      : api.get<ActivityEvent[]>(`/issues/${issueId}/activity?view=recent`),
  inputFactsForIssue: async (issueId: string, commentIds: string[], options?: RequestOptions) => {
    const batches: Promise<ActivityEvent[]>[] = [];
    const requestOptions = options ? { ...options, fresh: true } : { fresh: true };
    for (let start = 0; start < commentIds.length; start += 100) {
      const params = new URLSearchParams({ view: "comment-inputs", commentIds: commentIds.slice(start, start + 100).join(",") });
      // A steer can replace an in-flight batch. The new query must read the committed receipt.
      batches.push(api.get<ActivityEvent[]>(`/issues/${issueId}/activity?${params}`, requestOptions));
    }
    return (await Promise.all(batches)).flat();
  },
  forIssue: (issueId: string, options?: RequestOptions) =>
    options
      ? api.get<ActivityEvent[]>(`/issues/${issueId}/activity`, options)
      : api.get<ActivityEvent[]>(`/issues/${issueId}/activity`),
  recentRunsForIssue: (issueId: string, options?: RequestOptions) =>
    options
      ? api.get<RunForIssue[]>(`/issues/${issueId}/runs?view=recent`, options)
      : api.get<RunForIssue[]>(`/issues/${issueId}/runs?view=recent`),
  runsForIssue: (issueId: string, options?: RequestOptions) =>
    options
      ? api.get<RunForIssue[]>(`/issues/${issueId}/runs`, options)
      : api.get<RunForIssue[]>(`/issues/${issueId}/runs`),
  runsByIdsForIssue: (issueId: string, runIds: string[], options?: RequestOptions) => {
    const ids = [...new Set(runIds)];
    // A Stop can replace an in-flight read of these runs. The new read must see the committed receipt.
    return Promise.all(Array.from({ length: Math.ceil(ids.length / 100) }, (_, index) => {
      const path = `/issues/${issueId}/runs?runIds=${ids.slice(index * 100, (index + 1) * 100).join(",")}`;
      return api.get<RunForIssue[]>(path, { ...options, fresh: true });
    })).then(pages => {
      // A reconnect uses the first row as the newest run, even when it was in a later batch.
      const runs = pages.flat();
      return pages.length < 2 ? runs : runs.sort((a, b) =>
        Date.parse(b.createdAt) - Date.parse(a.createdAt) || b.runId.localeCompare(a.runId));
    });
  },
  /** The task's runs that these comments started. */
  runsByRequestCommentsForIssue: (issueId: string, commentIds: string[]) => {
    const ids = [...new Set(commentIds)];
    return Promise.all(Array.from({ length: Math.ceil(ids.length / 100) }, (_, index) =>
      api.get<RunForIssue[]>(`/issues/${issueId}/runs?requestCommentIds=${ids.slice(index * 100, (index + 1) * 100).join(",")}`, { fresh: true }),
    )).then(pages => pages.flat());
  },
  issuesForRun: (runId: string, options?: RequestOptions) =>
    options
      ? api.get<IssueForRun[]>(`/heartbeat-runs/${runId}/issues`, options)
      : api.get<IssueForRun[]>(`/heartbeat-runs/${runId}/issues`),
};
