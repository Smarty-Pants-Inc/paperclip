import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { ApiError } from "@/api/api-error";
import { linkRequest } from "@/api/person-links";

type Notification = { event: string; state: "linked" | "ended" };
type Inbox = { userId: string; notice: Notification | null };

// A login can have no company at all. Keep this outside the company layout;
// never show a previous account's response during a login change.
export function PersonLinkNotice({ userId }: { userId: string }) {
  const [closing, setClosing] = useState(false);
  const { data, refetch } = useQuery({
    queryKey: ["person-link-notice", userId],
    queryFn: () => linkRequest<Inbox>("notices"),
    // Use the app's retry policy: a client refusal isn't a transient outage.
    // Don't repeat that refusal on each focus/reconnect either.
    enabled: query => !(query.state.error instanceof ApiError && [401, 403].includes(query.state.error.status)),
    gcTime: 0,
    refetchOnWindowFocus: "always",
  });
  const notice = data?.userId === userId ? data.notice : null;
  if (!notice) return null;
  async function close(event: string) {
    setClosing(true);
    try {
      await linkRequest("dismiss", { event });
      await refetch();
    } catch {
      // A failed dismissal isn't a receipt. Leave the message visible.
    } finally {
      setClosing(false);
    }
  }
  return (
    <aside role="status" className="fixed inset-x-3 bottom-4 z-50 mx-auto flex w-fit max-w-full flex-wrap items-center gap-3 rounded-xl border bg-background px-4 py-3 text-sm text-foreground shadow-md">
      <span>{notice.state === "linked" ? "Your accounts were linked." : "Your accounts were unlinked."}</span>
      <a className="underline" href="/link-accounts" rel="noreferrer">Review account links</a>
      <button type="button" disabled={closing} aria-label="Dismiss account notice" onClick={() => void close(notice.event)}>×</button>
    </aside>
  );
}
