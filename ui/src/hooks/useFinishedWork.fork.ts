import { useMemo } from "react";
import { useQuery } from "@tanstack/react-query";
import { attentionApi, type FinishedTask } from "@/api/attention";
import { useQueryView } from "@/components/QueryView";
import { useLocalInboxArchiveIssueIds } from "@/lib/inboxArchiveCache";
import { queryKeys } from "@/lib/queryKeys";

/**
 * Fork: finished tasks the person asked for and has not opened since (server: finished-work.fork.ts); undefined while
 * they are not known. The key sits under the sidebar badges because what changes the list already refreshes those: a
 * task's change, its read mark and its archiving.
 */
export function useFinishedWork(companyId: string | null | undefined, userId: string | null | undefined, enabled: boolean) {
  const archived = useLocalInboxArchiveIssueIds(companyId);
  const query = useQuery({
    queryKey: [...queryKeys.sidebarBadges(companyId ?? "__disabled__"), "finished", userId],
    queryFn: () => attentionApi.finished(companyId!),
    enabled: enabled && !!companyId && !!userId,
    staleTime: 30_000,
  });
  const tasks = useMemo(() => archived.size ? query.data?.filter(task => !archived.has(task.id)) : query.data, [query.data, archived]);
  return { query, tasks };
}

/** What the Inbox page shows of it: cut down by the page's search and filters, or null on a view that has no such list. */
export function useReadyToLookAt(companyId: string | null | undefined, userId: string | null | undefined, shown: boolean,
  { query: words, agentId, projectId }: { query: string; agentId: string; projectId: string }) {
  const { query, tasks } = useFinishedWork(companyId, userId, shown);
  const { kind, error, retry, isFetching } = useQueryView(query);
  const found = useMemo(() => {
    const text = words.trim().toLocaleLowerCase();
    return tasks?.filter((task: FinishedTask) => (!agentId || task.agentId === agentId) && (!projectId || task.projectId === projectId)
      && (!text || `${task.identifier ?? ""} ${task.title}`.toLocaleLowerCase().includes(text)));
  }, [tasks, words, agentId, projectId]);
  return shown ? { tasks: found, error: kind === "error" ? error : null, retry, isFetching } : null;
}
