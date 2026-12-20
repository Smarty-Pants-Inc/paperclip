import { useCallback } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import type { Issue } from "@paperclipai/shared";
import { agentChatsApi } from "@/api/agentChats";
import { accountSessionQueryOptions } from "@/api/companies-query";
import { hasUnverifiedSession } from "@/lib/cached-session";
import { queryKeys } from "@/lib/queryKeys";
import { useOpenChatReadDue, withOpenChatRead } from "@/lib/open-chat-reading";


export function useCachedUnreadChatCount(companyId: string | null) {
  const queryClient = useQueryClient();
  const session = useQuery({
    ...accountSessionQueryOptions,
    enabled: false,
  });
  const invalidated =
    session.isFetching !== undefined &&
    Boolean(queryClient.getQueryState(queryKeys.auth.session)?.isInvalidated);
  const sessionCurrent = session.isSuccess && !invalidated && !hasUnverifiedSession(queryClient);
  const userId = session.data?.user?.id ?? session.data?.session?.userId ?? null;
  // The open chat whose read receipt is due counts as read, as in useAgentChatNavigation.
  const readDue = useOpenChatReadDue();
  const countUnreadChats = useCallback((chats: Issue[]) =>
    withOpenChatRead(chats, readDue).filter(chat => chat.isUnreadForMe).length, [readDue]);
  const chats = useQuery({
    queryKey: queryKeys.agentChats.list(companyId, userId),
    queryFn: ({ signal }) => agentChatsApi.list(companyId!, { signal }),
    enabled: false,
    staleTime: 30_000,
    refetchOnWindowFocus: false,
    select: countUnreadChats,
  });
  return companyId && sessionCurrent ? chats.data ?? 0 : 0;
}
