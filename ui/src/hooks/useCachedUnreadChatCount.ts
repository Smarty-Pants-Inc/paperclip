import { useCallback } from "react";
import { useQuery } from "@tanstack/react-query";
import type { Issue } from "@paperclipai/shared";
import { agentChatsApi } from "@/api/agentChats";
import { authApi } from "@/api/auth";
import { queryKeys } from "@/lib/queryKeys";
import { useOpenChatReadDue, withOpenChatRead } from "@/lib/open-chat-reading";


export function useCachedUnreadChatCount(companyId: string | null) {
  const session = useQuery({
    queryKey: queryKeys.auth.session,
    queryFn: () => authApi.getSession(),
    enabled: false,
  });
  const userId = session.data?.user?.id ?? session.data?.session?.userId ?? null;
  // The open chat whose read receipt is due counts as read, as in useAgentChatNavigation.
  const readDue = useOpenChatReadDue();
  const countUnreadChats = useCallback((chats: Issue[]) =>
    withOpenChatRead(chats, readDue).filter(chat => chat.isUnreadForMe).length, [readDue]);
  const chats = useQuery({
    queryKey: queryKeys.agentChats.list(companyId, userId),
    queryFn: () => agentChatsApi.list(companyId!),
    enabled: false,
    select: countUnreadChats,
  });
  return companyId && session.isSuccess ? chats.data ?? 0 : 0;
}
