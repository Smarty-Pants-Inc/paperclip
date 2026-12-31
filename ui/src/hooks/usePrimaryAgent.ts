import { useQuery } from "@tanstack/react-query";
import { authApi } from "@/api/auth";
import { primaryAgentApi } from "@/api/primaryAgent";
import { queryKeys } from "@/lib/queryKeys";

/** `ask`: ask the server again even if an answer from a moment ago is still there. */
export function usePrimaryAgent(companyId: string | null | undefined, { ask = false } = {}) {
  const session = useQuery({ queryKey: queryKeys.auth.session, queryFn: () => authApi.getSession() });
  const userId = session.data?.user?.id ?? session.data?.session?.userId ?? "local-board";
  const query = useQuery({
    queryKey: queryKeys.primaryAgent.mine(companyId ?? "__none__", userId),
    queryFn: () => primaryAgentApi.get(companyId!),
    enabled: !!companyId && session.isSuccess,
    ...(ask && { staleTime: 0 }),
  });
  return {
    ...query,
    userId,
    loading: !!companyId && (session.isPending || query.isPending && !session.error),
    error: session.error ?? query.error,
    retry: () => (session.isError ? session.refetch() : query.refetch()), // query-error-ok: retry dispatch targets the failed read
  };
}
