import { Menu } from "lucide-react";
import { Button } from "@/components/ui/button";
import { useCachedUnreadChatCount } from "@/hooks/useCachedUnreadChatCount";

/**
 * The phone's button that opens the sidebar. The coordinator sidebar has no Chat entry, so the count of chats
 * that are unread for the person rides here (same cached chat data and open-chat-counts-as-read rule as before).
 */
export function CoordinatorOpenSidebarButton({ companyId, onClick }: { companyId: string | null; onClick: () => void }) {
  const unread = useCachedUnreadChatCount(companyId);
  return (
    <Button variant="ghost" size="icon-sm" className="relative mr-2 shrink-0" onClick={onClick}
      aria-label={unread > 0 ? `Open sidebar, ${unread} unread chats` : "Open sidebar"}>
      <Menu className="h-5 w-5" />
      {unread > 0 ? (
        <span data-slot="sidebar-unread-badge" aria-hidden="true"
          className="absolute -right-1 -top-1 flex min-w-4 items-center justify-center rounded-full bg-primary px-1 text-(length:--text-nano) leading-4 text-primary-foreground">{unread > 99 ? "99+" : unread}</span>
      ) : null}
    </Button>
  );
}
