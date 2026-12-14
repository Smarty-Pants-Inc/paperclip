import { useQuery } from "@tanstack/react-query";
import type { Issue } from "@paperclipai/shared";
import { agentChatsApi } from "@/api/agentChats";
import { authApi } from "@/api/auth";
import { queryKeys } from "@/lib/queryKeys";
import { useChatReadAtLatest } from "@/lib/open-chat-reading";


export function useCachedUnreadChatCount(companyId: string | null) {
  const session = useQuery({
    queryKey: queryKeys.auth.session,
    queryFn: () => authApi.getSession(),
    enabled: false,
  });
  const userId = session.data?.user?.id ?? session.data?.session?.userId ?? null;
  const chats = useQuery({
    queryKey: queryKeys.agentChats.list(companyId, userId),
    queryFn: () => agentChatsApi.list(companyId!),
    enabled: false,
  });
  // A reply in the chat the person reads at its latest message is read as it lands.
  const readAtLatest = useChatReadAtLatest();
  const unread = chats.data?.filter((chat: Issue) => chat.isUnreadForMe && chat.id !== readAtLatest).length ?? 0;
  return companyId && session.isSuccess ? unread : 0;
}
