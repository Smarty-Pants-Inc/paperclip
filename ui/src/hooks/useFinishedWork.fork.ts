import { useMemo } from "react";
import { useQuery } from "@tanstack/react-query";
import { attentionApi, type FinishedTask } from "@/api/attention";
import { useLocalInboxArchiveIssueIds } from "@/lib/inboxArchiveCache";
import { queryKeys } from "@/lib/queryKeys";

const NONE: FinishedTask[] = [];

/**
 * Fork: finished tasks the person asked for and has not opened since (server: finished-work.fork.ts); null until the
 * first answer. The key sits under the sidebar badges because what changes the list already refreshes those: a task's
 * change, its read mark and its archiving.
 */
export function useFinishedWork(companyId: string | null | undefined, userId: string | null | undefined, enabled: boolean) {
  const archived = useLocalInboxArchiveIssueIds(companyId);
  const { data, isLoading } = useQuery({
    queryKey: [...queryKeys.sidebarBadges(companyId ?? "__disabled__"), "finished", userId],
    queryFn: () => attentionApi.finished(companyId!),
    enabled: enabled && !!companyId && !!userId,
    staleTime: 30_000,
  });
  return useMemo(() => {
    if (!enabled || !data) return enabled && isLoading ? null : NONE;
    return archived.size ? data.filter(task => !archived.has(task.id)) : data;
  }, [enabled, data, isLoading, archived]);
}

/** The same list for the Inbox page, cut down by its search and filters. */
export function useReadyToLookAt(companyId: string | null | undefined, userId: string | null | undefined, shown: boolean,
  { query, agentId, projectId }: { query: string; agentId: string; projectId: string }) {
  const tasks = useFinishedWork(companyId, userId, shown);
  return useMemo(() => {
    const words = query.trim().toLocaleLowerCase();
    return tasks?.filter(task => (!agentId || task.agentId === agentId) && (!projectId || task.projectId === projectId)
      && (!words || `${task.identifier ?? ""} ${task.title}`.toLocaleLowerCase().includes(words))) ?? null;
  }, [tasks, query, agentId, projectId]);
}
