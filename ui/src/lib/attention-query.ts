import { queryOptions } from "@tanstack/react-query";
import { attentionApi } from "@/api/attention";
import { coordinatorAttentionTasksQueryKey } from "./coordinator-attention";

export function attentionTasksQuery(companyId: string, userId: string | null) {
  return queryOptions({
    queryKey: coordinatorAttentionTasksQueryKey(companyId, userId),
    queryFn: ({ signal }) => attentionApi.taskIndex(companyId, { signal }),
  });
}
