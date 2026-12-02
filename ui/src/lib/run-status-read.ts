import type { QueryClient } from "@tanstack/react-query";
import type { Issue, LiveEvent } from "@paperclipai/shared";
import type { RunForIssue } from "../api/activity";
import type { ActiveRunForIssue, LiveRunForIssue } from "../api/heartbeats";

export type RunStatusRead = {
  interruption?: Issue["interruption"];
  run?: RunForIssue | ActiveRunForIssue | LiveRunForIssue;
};
const eventReads = new WeakMap<LiveEvent, Promise<RunStatusRead | null>>();
const deferredClients = new WeakSet<QueryClient>();
const pendingBatches = new WeakMap<object, Set<() => void>>();

export function deferRunStatusReads(client: QueryClient): QueryClient {
  deferredClients.add(client);
  return client;
}

/** Called at the existing fast-lane flush, before it starts any requests. */
export function beginRunStatusReadBatch(client: QueryClient): void {
  const pending = pendingBatches.get(client.getQueryCache());
  if (!pending) return;
  pendingBatches.delete(client.getQueryCache());
  for (const begin of pending) begin();
}

export function runStatusRead(event: LiveEvent): Promise<RunStatusRead | null> {
  return eventReads.get(event) ?? Promise.resolve(null);
}

/** Observe only the existing invalidation's reads, never a new request or poll.
 * Empty live lists and core issue reads cannot decide recovery ownership. */
export function observeRunStatusRead(client: QueryClient, event: LiveEvent, issueRefs?: ReadonlySet<string>): void {
  if (event.type !== "heartbeat.run.status" || event.payload.status !== "failed") return;
  const runId = event.payload.runId;
  const candidates = new Set(client.getQueryCache().findAll().filter(query => {
    const [domain, kind] = query.queryKey;
    if (domain !== "issues" || !query.isActive()) return false;
    const data = query.state.data as { id?: string; identifier?: string; runs?: RunForIssue[] } | undefined;
    const issueId = event.payload.issueId;
    const matchesIssue = issueRefs?.has(String(query.queryKey[2])) ||
      Boolean(issueId && (query.queryKey[2] === issueId || data?.id === issueId || data?.identifier === issueId));
    const rows = Array.isArray(data) ? data : data?.runs ?? (data ? [data] : []);
    const matchesRun = rows.some(row => row.runId === runId || row.id === runId);
    return (matchesIssue || matchesRun) &&
      (kind === "detail" && query.queryKey.length === 3 || ["runs", "live-runs", "active-run"].includes(String(kind)));
  }));
  eventReads.set(event, new Promise(resolve => {
    if (!candidates.size) { resolve(null); return; }
    let previousReads: Map<unknown, unknown> | undefined;
    const begin = () => { previousReads = new Map([...candidates].map(query => [query, query.promise])); };
    const cache = client.getQueryCache();
    if (deferredClients.has(client)) {
      const pending = pendingBatches.get(cache) ?? new Set();
      pending.add(begin);
      pendingBatches.set(cache, pending);
    } else begin();
    const finish = (receipt: RunStatusRead | null) => {
      pendingBatches.get(cache)?.delete(begin);
      unsubscribe();
      resolve(receipt);
    };
    const unsubscribe = client.getQueryCache().subscribe(change => {
      const query = change.query;
      if (!candidates.has(query)) return;
      if (change.type === "removed") {
        candidates.delete(query);
        if (!candidates.size) finish(null);
        return;
      }
      if (change.type === "observerRemoved" && !query.isActive()) {
        candidates.delete(query);
        if (!candidates.size) finish(null);
        return;
      }
      if (!previousReads || change.type !== "updated" || query.promise === previousReads.get(query)) return;
      // Refetch may replace an in-flight promise without emitting another fetch
      // action. Conversely, that older read's success is not this event's receipt.
      if (change.action.type === "error" || change.action.type === "failed") { finish(null); return; }
      if (change.action.type !== "success" || change.action.manual) return;
      const data = query.state.data as Issue | RunForIssue[] | { runs: RunForIssue[] } | ActiveRunForIssue | null;
      if (query.queryKey[1] === "detail" && data && "interruption" in data) {
        finish({ interruption: data.interruption });
        return;
      }
      const rows = Array.isArray(data) ? data : data && "runs" in data ? data.runs : data ? [data] : [];
      const run = rows.find(row => ("runId" in row ? row.runId : row.id) === runId && "execution" in row);
      if (run && "status" in run) { finish({ run: run as RunStatusRead["run"] }); return; }
      candidates.delete(query);
      if (!candidates.size) finish(null);
    });
  }));
}
