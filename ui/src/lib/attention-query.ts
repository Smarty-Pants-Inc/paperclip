import { queryOptions } from "@tanstack/react-query";
import { attentionApi } from "@/api/attention";
import type { RequestOptions } from "@/api/client";
import { coordinatorAttentionTasksQueryKey } from "./coordinator-attention";

/**
 * A missing reply looks just like a slow one. Give this query another chance
 * after 17s, then 34s more, etc., without discarding any possible answer.
 * Only the winner reaches the query cache. If all attempts fail, leave error
 * handling and retries to TanStack as usual.
 */
export function readAttention<T>(signal: AbortSignal, get: (options: RequestOptions) => Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout>;
  return new Promise<T>((resolve, reject) => {
    let pending = 0;
    let delay = 17_000;
    const start = async () => {
      pending++;
      timer = setTimeout(start, delay);
      delay = Math.min(2 * delay, 5 * 60_000);
      try {
        // TanStack shares this query. The HTTP client must not coalesce
        // separate attempts (or a future query) with a lost GET.
        resolve(await get({ signal, fresh: true, cache: "no-store" }));
      } catch (error) {
        if (--pending === 0) reject(error);
      }
    };
    void start();
  }).finally(() => clearTimeout(timer));
}

export function attentionTasksQuery(companyId: string, userId: string | null) {
  return queryOptions({
    queryKey: coordinatorAttentionTasksQueryKey(companyId, userId),
    queryFn: ({ signal }) => readAttention(signal, (options) => attentionApi.taskIndex(companyId, options)),
  });
}
