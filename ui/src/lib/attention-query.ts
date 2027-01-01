import { queryOptions } from "@tanstack/react-query";
import { attentionApi } from "@/api/attention";
import type { RequestOptions } from "@/api/client";
import { coordinatorAttentionTasksQueryKey } from "./coordinator-attention";

const FIRST_PAUSE_MS = 17_000;
const LONGEST_PAUSE_MS = 15 * 60_000;

/**
 * All Inbox reads of the page share one spare GET. A browser opens only six
 * connections to an HTTP/1.1 server, and what a person clicks needs them too.
 * The read that has waited longest is next. Its turn lasts 17s if others wait.
 */
let spare: { sentAt: number; request: AbortController } | undefined;
const waiting = new Set<AbortController>();

/**
 * A missing reply looks just like a slow one. So the first GET stays open until
 * an answer counts, and after 17s the spare one goes out beside it. Only the
 * spare is ever replaced, after a longer pause each time. The first success
 * wins. Errors and retries stay with the first GET and TanStack, as usual.
 */
export function readAttention<T>(signal: AbortSignal, get: (options: RequestOptions) => Promise<T>): Promise<T> {
  const first = new AbortController();
  let mine: typeof spare;
  let timer: ReturnType<typeof setTimeout>;
  // TanStack shares this query. The HTTP client must not coalesce separate
  // attempts (or a future query) with a lost GET.
  const send = (request: AbortController) => get({ signal: request.signal, fresh: true, cache: "no-store" });
  const close = () => { first.abort(); mine?.request.abort(); };
  if (signal.aborted) close();
  signal.addEventListener("abort", close);
  return new Promise<T>((resolve, reject) => {
    let pause = FIRST_PAUSE_MS;
    const sendSpare = () => {
      waiting.add(first);
      const taken = spare && spare !== mine && performance.now() - spare.sentAt < FIRST_PAUSE_MS;
      if (taken || waiting.values().next().value !== first) {
        timer = setTimeout(sendSpare, 1_000);
        return;
      }
      waiting.delete(first);
      spare?.request.abort();
      const sent = mine = spare = { sentAt: performance.now(), request: new AbortController() };
      pause = Math.min(2 * pause, LONGEST_PAUSE_MS);
      timer = setTimeout(sendSpare, pause);
      void send(sent.request).then(resolve, () => {}).finally(() => { if (spare === sent) spare = undefined; });
    };
    timer = setTimeout(sendSpare, pause);
    send(first).then(resolve, reject);
  }).finally(() => {
    clearTimeout(timer);
    waiting.delete(first);
    signal.removeEventListener("abort", close);
    close(); // An answer counts, so no other GET keeps a connection.
  });
}

export function attentionTasksQuery(companyId: string, userId: string | null) {
  return queryOptions({
    queryKey: coordinatorAttentionTasksQueryKey(companyId, userId),
    queryFn: ({ signal }) => readAttention(signal, (options) => attentionApi.taskIndex(companyId, options)),
  });
}
