import { useCallback, useMemo, useRef } from "react";
import {
  useQueryClient,
  type MutateOptions,
  type QueryClient,
  type QueryKey,
} from "@tanstack/react-query";
import { useAccountBoundMutation } from "./useAccountBoundMutation";
import { SubtaskCancellationError, TaskCancellationDismissedError, useTaskCancellation } from "./useTaskCancellation";
import type { Issue } from "@paperclipai/shared";
import { ApiError } from "@/api/client";
import { describeError, isTransientError } from "@/api/errors";
import { issuesApi, type IssueUpdateResponse } from "@/api/issues";
import { useToastActions } from "@/context/ToastContext";
import { useConnectivityStore } from "@/lib/connectivity";
import { applyOptimisticIssueFieldUpdate, matchesIssueRef } from "@/lib/optimistic-issue-comments";
import { queryKeys } from "@/lib/queryKeys";

export interface UpdateIssueVariables {
  /** Read and confirm the edit's base in its existing issue write turn. Client-only. */
  expectedDescription?: { read: () => string; confirm: (saved: string) => void };
  /** Issue id or identifier. */
  id: string;
  data: Record<string, unknown>;
}

/** One cached copy of the issue, as it was before and right after the optimistic update. */
type IssueRollback = Array<{ queryKey: QueryKey; before: Issue; after: Issue }>;

export interface UpdateIssueContext {
  refs: ReadonlySet<string>;
  rollback: IssueRollback;
}

/**
 * Fields that carry more than an absolute value: replaying them could post a
 * second comment or interrupt twice. Updates with any of these never resend
 * on their own.
 */
const NON_REPLAYABLE_FIELDS = [
  "comment",
  "interrupt",
  "attachmentIds",
  "reopen",
  "expectedExecutionStageId",
  "expectedExecutionStageAttemptId",
] as const;

/** True when sending this update twice has the same effect as once. */
export function isReplayableIssueUpdate(data: Record<string, unknown>): boolean {
  return NON_REPLAYABLE_FIELDS.every((field) => !Object.prototype.hasOwnProperty.call(data, field));
}

function isIssueLike(value: unknown): value is Issue {
  return !!value && typeof value === "object" && typeof (value as Issue).id === "string";
}

/**
 * Apply `update` to every issue inside cached query data of the shapes the
 * app uses: one issue, an issue list, and infinite pages of lists.
 */
export function mapIssuesInQueryData(data: unknown, refs: ReadonlySet<string>, update: (issue: Issue) => Issue): unknown {
  if (Array.isArray(data)) {
    let changed = false;
    const next = data.map((item) => {
      if (Array.isArray(item)) {
        const mapped = mapIssuesInQueryData(item, refs, update);
        if (mapped !== item) changed = true;
        return mapped;
      }
      if (!isIssueLike(item) || !matchesIssueRef(item, refs)) return item;
      changed = true;
      return update(item);
    });
    return changed ? next : data;
  }
  if (data && typeof data === "object" && Array.isArray((data as { pages?: unknown }).pages)) {
    const infinite = data as { pages: unknown[] };
    const pages = mapIssuesInQueryData(infinite.pages, refs, update);
    return pages === infinite.pages ? data : { ...infinite, pages };
  }
  if (isIssueLike(data) && matchesIssueRef(data, refs)) return update(data);
  return data;
}

/** Optimistically apply `data` to the issue everywhere it is cached; returns what rollback needs. */
export function applyOptimisticIssueUpdate(
  queryClient: QueryClient,
  companyId: string | null | undefined,
  refs: ReadonlySet<string>,
  data: Record<string, unknown>,
): IssueRollback {
  const rollback: IssueRollback = [];
  const filters = [
    { queryKey: ["issues", "detail"] as QueryKey },
    ...(companyId ? [{ queryKey: ["issues", companyId] as QueryKey }] : []),
  ];
  for (const filter of filters) {
    for (const [queryKey, cached] of queryClient.getQueriesData({ queryKey: filter.queryKey })) {
      let copy: { before: Issue; after: Issue } | null = null;
      const next = mapIssuesInQueryData(cached, refs, (issue) => {
        const after = applyOptimisticIssueFieldUpdate(issue, data) ?? issue;
        copy ??= { before: issue, after };
        return after;
      });
      if (next === cached || !copy) continue;
      rollback.push({ queryKey, ...(copy as { before: Issue; after: Issue }) });
      queryClient.setQueryData(queryKey, next);
    }
  }
  return rollback;
}

/**
 * Undo one failed update: only the fields it changed, only on this issue, and
 * only where its value still shows. Other tasks' rows and newer edits to the
 * same field (made since, and possibly still sending) stay as they are.
 */
export function rollbackOptimisticIssueUpdate(queryClient: QueryClient, refs: ReadonlySet<string>, rollback: IssueRollback) {
  for (const rows of rollback) {
    const before = rows.before as unknown as Record<string, unknown>;
    const after = rows.after as unknown as Record<string, unknown>;
    const changed = Object.keys(after).filter((field) => !Object.is(after[field], before[field]));
    if (changed.length === 0) continue;
    queryClient.setQueryData(rows.queryKey, (current: unknown) =>
      mapIssuesInQueryData(current, refs, (issue) => {
        const shown = issue as unknown as Record<string, unknown>;
        let reverted: Record<string, unknown> | null = null;
        for (const field of changed) {
          if (!Object.is(shown[field], after[field])) continue;
          reverted ??= { ...shown };
          reverted[field] = before[field];
        }
        return (reverted as unknown as Issue | null) ?? issue;
      }),
    );
  }
}

const ISSUE_UPDATE_MUTATION_KEY = ["issues", "update"] as const;

/** Updates to this issue still pending, counting the one that asks. Matches any of its refs (id or identifier). */
export function pendingIssueUpdateCount(queryClient: QueryClient, refs: ReadonlySet<string>): number {
  if (typeof queryClient.isMutating !== "function") return 0;
  return queryClient.isMutating({
    mutationKey: ISSUE_UPDATE_MUTATION_KEY,
    predicate: (mutation) => {
      const own = (mutation.state.context as UpdateIssueContext | undefined)?.refs;
      const id = (mutation.state.variables as { input?: UpdateIssueVariables } | undefined)?.input?.id ?? "";
      return refs.has(id) || (!!own && [...own].some((ref) => refs.has(ref)));
    },
  });
}

interface IssueWriteTurn {
  /** Settles once the previous update to the same issue has settled. */
  ready: Promise<void>;
  release: () => void;
}

/**
 * Updates to one issue are sent in the order they were made, so a change
 * still retrying through an outage cannot land after, and overwrite, a newer
 * one. Updates to different issues never wait for each other.
 */
const issueWriteTails = new Map<string, Promise<void>>();
const issueWriteTurns = new WeakMap<UpdateIssueVariables, IssueWriteTurn>();

function takeIssueWriteTurn(key: string): IssueWriteTurn {
  const ready = issueWriteTails.get(key) ?? Promise.resolve();
  let release!: () => void;
  const settled = new Promise<void>((resolve) => { release = resolve; });
  const tail = ready.then(() => settled);
  issueWriteTails.set(key, tail);
  void tail.then(() => {
    if (issueWriteTails.get(key) === tail) issueWriteTails.delete(key);
  });
  return { ready, release };
}

export interface UseUpdateIssueMutationOptions {
  companyId: string | null | undefined;
  /** Query keys this surface lists issues under; refreshed after every update. */
  invalidateKeys?: QueryKey[];
  onSuccess?: (result: IssueUpdateResponse, variables: UpdateIssueVariables) => void;
  onSettled?: () => void;
  /** What the user was doing, for error copy. */
  action?: string;
}

export interface UpdateIssueMutation {
  mutate: (
    variables: UpdateIssueVariables,
    options?: MutateOptions<IssueUpdateResponse, Error, UpdateIssueVariables, UpdateIssueContext>,
  ) => void;
  mutateAsync: (
    variables: UpdateIssueVariables,
    options?: MutateOptions<IssueUpdateResponse, Error, UpdateIssueVariables, UpdateIssueContext>,
  ) => Promise<IssueUpdateResponse>;
  isPending: boolean;
  variables: UpdateIssueVariables | undefined;
  error: Error | null;
}

/**
 * The one issue-update mutation: optimistic update of every cached copy,
 * rollback and readable toast on failure, and `meta.replay = "idempotent"`
 * for absolute-field updates so they pause through an outage and resend on
 * reconnect instead of failing.
 */
export function useUpdateIssueMutation(options: UseUpdateIssueMutationOptions): UpdateIssueMutation {
  const queryClient = useQueryClient();
  const { pushToast } = useToastActions();
  const connectivity = useConnectivityStore();
  const cancelTask = useTaskCancellation();
  const { companyId, invalidateKeys, onSuccess, onSettled, action = "update the task" } = options;

  const mutationOptions = {
    mutationKey: ISSUE_UPDATE_MUTATION_KEY,
    waitForTurn: (variables: UpdateIssueVariables) => issueWriteTurns.get(variables)?.ready,
    mutationFn: async ({ id, data, expectedDescription }: UpdateIssueVariables, { assertCurrentAccount }: { assertCurrentAccount: () => void }) => {
      if (expectedDescription !== undefined) {
        const current = await issuesApi.getCore(id, { cache: "no-store", fresh: true });
        assertCurrentAccount();
        if ((current.description ?? "") !== expectedDescription.read()) {
          throw new ApiError("The body changed elsewhere. Your text is still here.", 409, {});
        }
      }
      return data.status === "cancelled" ? cancelTask(id, data) : issuesApi.update(id, data);
    },
    onMutate: async ({ id, data, expectedDescription }: UpdateIssueVariables): Promise<UpdateIssueContext> => {
      const refs = new Set([id]);
      const cached = queryClient.getQueryData<Issue>(queryKeys.issues.detail(id));
      if (cached?.id) refs.add(cached.id);
      if (cached?.identifier) refs.add(cached.identifier);
      // Stop in-flight reads of this issue and its lists from overwriting the
      // optimistic value; other issues' reads keep going.
      await Promise.all([
        ...[...refs].map((ref) => queryClient.cancelQueries({ queryKey: queryKeys.issues.detail(ref) })),
        ...(companyId ? [queryClient.cancelQueries({ queryKey: queryKeys.issues.list(companyId) })] : []),
      ]);
      return {
        refs,
        rollback:
          expectedDescription !== undefined || data.status === "cancelled" ||
          data.expectedExecutionStageId !== undefined ||
          data.expectedExecutionStageAttemptId !== undefined
            ? []
            : applyOptimisticIssueUpdate(queryClient, companyId, refs, data),
      };
    },
    onSuccess: (result: IssueUpdateResponse, variables: UpdateIssueVariables) => {
      variables.expectedDescription?.confirm(result.description ?? "");
      onSuccess?.(result, variables);
    },
    onError: (error: Error, _variables: UpdateIssueVariables, context: UpdateIssueContext | undefined) => {
      if (context) rollbackOptimisticIssueUpdate(queryClient, context.refs, context.rollback);
      if (error instanceof TaskCancellationDismissedError) return;
      if (error instanceof SubtaskCancellationError) {
        pushToast({ title: "Some subtasks could not be canceled", body: error.message, tone: "error" });
        return;
      }
      // While the connection banner is up it already explains an outage.
      if (isTransientError(error) && connectivity.getSnapshot().status !== "online") return;
      const { title, body } = describeError(error, { action });
      pushToast({ title, body, tone: "error" });
    },
    onFinished: (variables: UpdateIssueVariables) => { issueWriteTurns.get(variables)?.release(); },
    onSettled: (result: IssueUpdateResponse | undefined, _error: unknown, variables: UpdateIssueVariables, context: UpdateIssueContext | undefined) => {
      const refs = new Set([variables.id, ...(context?.refs ?? []), result?.id, result?.identifier].filter((ref): ref is string => !!ref));
      // Only the last pending update to this issue reads it again (TanStack's
      // concurrent optimistic updates), so an earlier read cannot undo a later
      // one. It reads every cached alias (id and identifier): live refreshes of
      // the issue wait for it while an update is pending.
      if (pendingIssueUpdateCount(queryClient, refs) <= 1) {
        void queryClient.invalidateQueries({
          queryKey: ["issues", "detail"],
          predicate: (query) => {
            const cached = query.state.data;
            return refs.has(String(query.queryKey[2])) || (isIssueLike(cached) && matchesIssueRef(cached, refs));
          },
        });
      }
      // This caller's own lists refresh either way; a later update from another surface would not refresh them.
      for (const queryKey of invalidateKeys ?? (companyId ? [queryKeys.issues.list(companyId)] : [])) {
        void queryClient.invalidateQueries({ queryKey });
      }
      onSettled?.();
    },
  };
  // Two observers, because `meta` is fixed per mutation: absolute updates may
  // replay across an outage, anything else fails fast.
  const replayable = useAccountBoundMutation({ ...mutationOptions, meta: { replay: "idempotent" } });
  const direct = useAccountBoundMutation(mutationOptions);

  // Stable callbacks: callers list `mutate` in effect and callback deps.
  const replayableRef = useRef(replayable);
  replayableRef.current = replayable;
  const directRef = useRef(direct);
  directRef.current = direct;
  const companyIdRef = useRef(companyId);
  companyIdRef.current = companyId;
  const queue = (variables: UpdateIssueVariables) => {
    // A copy, so each call gets its own turn even if a caller reuses variables.
    const queued = { ...variables };
    const cached = queryClient.getQueryData<Issue>(queryKeys.issues.detail(variables.id));
    issueWriteTurns.set(queued, takeIssueWriteTurn(`${companyIdRef.current ?? "none"}:${cached?.id ?? variables.id}`));
    const mutation = queued.data.status !== "cancelled" && isReplayableIssueUpdate(queued.data) ? replayableRef.current : directRef.current;
    return { mutation, queued };
  };
  const mutate = useCallback<UpdateIssueMutation["mutate"]>((variables, mutateOptions) => {
    const { mutation, queued } = queue(variables);
    mutation.mutate(queued, mutateOptions);
  }, []);
  const mutateAsync = useCallback<UpdateIssueMutation["mutateAsync"]>((variables, mutateOptions) => {
    const { mutation, queued } = queue(variables);
    return mutation.mutateAsync(queued, mutateOptions);
  }, []);
  const latest = (replayable.submittedAt ?? 0) >= (direct.submittedAt ?? 0) ? replayable : direct;

  return useMemo(
    () => ({
      mutate,
      mutateAsync,
      isPending: replayable.isPending || direct.isPending,
      variables: latest.variables,
      error: latest.error instanceof TaskCancellationDismissedError ? null : latest.error,
    }),
    [direct.isPending, latest.error, latest.variables, mutate, mutateAsync, replayable.isPending],
  );
}
