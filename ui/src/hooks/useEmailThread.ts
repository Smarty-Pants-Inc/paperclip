import { useQuery } from "@tanstack/react-query";
import { emailApi } from "@/api/email";
import { useHasCompanyLiveConnection } from "@/context/LiveUpdatesProvider";

export function useEmailThread(companyId: string, issueId: string) {
  const connected = useHasCompanyLiveConnection(companyId);
  return useQuery({
    queryKey: ["email-thread", companyId, issueId],
    queryFn: () => emailApi.thread(companyId, issueId),
    enabled: Boolean(companyId && issueId) && !issueId.startsWith("chat:"),
    // A null response identifies an ordinary task. It can still refetch on
    // focus or invalidation, but only email tasks need recurring updates.
    // The socket announces each change to the thread (`email.thread.updated`),
    // and socket open and reconnect reconcile it: poll only while it is closed.
    refetchInterval: (query) => connected || query.state.data === null ? false : 3000,
  });
}
