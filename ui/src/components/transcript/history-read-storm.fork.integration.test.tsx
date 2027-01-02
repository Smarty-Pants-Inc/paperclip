// @vitest-environment jsdom
import { act } from "react";
import { flushSync } from "react-dom";
import { createRoot, type Root } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { HeartbeatRunEvent } from "@paperclipai/shared";
import { CompanyProvider } from "@/context/CompanyContext";
import { __liveUpdatesTestUtils, LiveUpdatesProvider, type CompanyLiveEventHandler } from "@/context/LiveUpdatesProvider";
import { ToastProvider } from "@/context/ToastContext";
import { LiveTranscriptInterests } from "@/lib/live-transcript-interests";
import { createLiveQueryRecovery } from "@/lib/live-query-recovery";
import { isLiveReconciledQuery } from "@/lib/live-reconcile";
import { MemoryRouter } from "@/lib/router";
import { allowHistoryReads, MAX_HISTORY_READS } from "./history-read-queue";
import { useNativeRunReasoning } from "./useNativeRunReasoning";
import { useNativeRunTranscripts, type NativeRunTranscriptSource } from "./useNativeRunTranscripts";

// Fork. A page with many finished runs, on a slow or refusing server, with a live line that comes and goes: it must not ask
// for the same histories again and again. The page's own API client runs; only fetch, the clock and the socket are stood in.
(globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
const { LiveEventSubscriptionContext } = __liveUpdatesTestUtils;

interface Request { run: string; at: number; after: number; view: string | null; open: boolean; aborted: boolean }
type Answer = { status?: number; ms: number; retryAfter?: number; rows?: number[] } | "never";

let requests: Request[];
let answer: (request: Request, nth: number) => Answer;
let mostOpen: number;
let root: Root;
let client: QueryClient;
let store: LiveTranscriptInterests;
let listeners: Set<CompanyLiveEventHandler>;
let latest: ReturnType<typeof useNativeRunTranscripts>;
let visibility: DocumentVisibilityState;
let start: number;

/** What the page's frame asks the server for, besides histories. */
const shell: Record<string, unknown> = {
  "/api/health": { status: "ok", deploymentMode: "local_trusted" },
  "/api/auth/get-session": { user: { id: "person" }, session: { id: "session", userId: "person" } },
  "/api/companies": [{ id: "company", name: "Company", status: "active", issuePrefix: "CO" }],
};
const row = (runId: string, seq: number): HeartbeatRunEvent => ({ id: seq, seq, runId, companyId: "company", agentId: "agent", eventType: "item.completed",
  stream: null, level: null, color: null, message: null, createdAt: new Date("2026-01-01T00:00:00Z"), payload: { prpEvent: { schema: "paperclip.prp.event.v1",
    schemaVersion: 1, eventType: "item.completed", runId, emittedAt: "2026-01-01T00:00:00Z", itemId: `answer-${seq}`, payload: { kind: "agentMessage", text: `Row ${seq}` } } } });
const finishedRuns = (count: number): NativeRunTranscriptSource[] => Array.from({ length: count }, (_, index) => ({ id: `run-${index}`, status: "succeeded",
  runtimeMode: "native", createdAt: new Date(Date.UTC(2026, 0, 1, 0, index)) }));
const running: NativeRunTranscriptSource = { id: "running", status: "running", runtimeMode: "native", createdAt: new Date(Date.UTC(2026, 0, 2)) };
const of = (run: string) => requests.filter(request => request.run === run);
const finished = () => requests.filter(request => request.run !== "running");
const pass = async (ms: number) => { for (let left = ms; left > 0; left -= 100) await act(async () => { await vi.advanceTimersByTimeAsync(Math.min(100, left)); }); };

function Page({ runs, children }: { runs: NativeRunTranscriptSource[]; children?: React.ReactNode }) {
  latest = useNativeRunTranscripts(runs, { companyId: "company" });
  return children;
}
function page(runs: NativeRunTranscriptSource[], children?: React.ReactNode) {
  const subscription = { companyId: "company", transcripts: store, subscribe: (handler: CompanyLiveEventHandler) => { listeners.add(handler); return () => { listeners.delete(handler); }; } };
  root.render(<QueryClientProvider client={client}><LiveEventSubscriptionContext.Provider value={subscription}>
    <Page runs={runs}>{children}</Page></LiveEventSubscriptionContext.Provider></QueryClientProvider>);
}
const show = (runs: NativeRunTranscriptSource[], children?: React.ReactNode) => act(async () => page(runs, children));
/** The live line opens, and the server acknowledges what the page asks of it. */
const connect = () => act(async () => {
  store.open({ send: text => queueMicrotask(() => {
    const sent = JSON.parse(text) as { type: string; revision?: number };
    if (sent.type === "live.hello") store.receive({ type: "live.capabilities", version: 1, capabilities: ["run-interests"] });
    else store.receive({ type: "live.subscribed", version: 1, revision: sent.revision });
  }) });
});
const lose = () => act(async () => store.close());
const see = (state: DocumentVisibilityState) => act(async () => { visibility = state; document.dispatchEvent(new Event("visibilitychange")); });

beforeEach(() => {
  vi.useFakeTimers();
  visibility = "visible";
  vi.spyOn(document, "visibilityState", "get").mockImplementation(() => visibility);
  allowHistoryReads();
  requests = []; mostOpen = 0; start = Date.now();
  answer = request => ({ ms: 50, rows: request.after ? [] : [1] });
  vi.stubGlobal("fetch", (input: string, init: RequestInit) => new Promise<Response>((resolve, reject) => {
    const url = new URL(input, "http://page.test"), run = /heartbeat-runs\/([^/]+)\/events/.exec(url.pathname)?.[1];
    if (!run) { resolve(Response.json(shell[url.pathname] ?? {}, { status: url.pathname in shell ? 200 : 404 })); return; }
    const request: Request = { run, at: Date.now() - start, after: Number(url.searchParams.get("afterSeq")), view: url.searchParams.get("view"), open: true, aborted: false };
    requests.push(request);
    mostOpen = Math.max(mostOpen, finished().filter(entry => entry.open).length);
    const reply = answer(request, of(run).length);
    const timer = reply === "never" ? undefined : setTimeout(() => {
      request.open = false;
      resolve(new Response(JSON.stringify(reply.status ? { error: "busy" } : (reply.rows ?? []).map(seq => row(run, seq))), { status: reply.status ?? 200,
        headers: { "Content-Type": "application/json", ...(reply.retryAfter ? { "Retry-After": String(reply.retryAfter) } : {}) } }));
    }, reply.ms);
    init.signal?.addEventListener("abort", () => { if (!request.open) return; clearTimeout(timer); request.open = false; request.aborted = true; reject(new DOMException("Aborted", "AbortError")); });
  }));
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  store = new LiveTranscriptInterests(); listeners = new Set();
  root = createRoot(document.createElement("div"));
});
afterEach(async () => {
  await act(async () => root.unmount());
  client.clear(); vi.unstubAllGlobals(); vi.restoreAllMocks(); vi.useRealTimers();
});

it("reads 80 finished runs once each, a few at a time, the newest first", async () => {
  answer = () => ({ ms: 500, rows: [1] });
  await show([...finishedRuns(80), running]);
  expect(finished().map(request => request.run)).toEqual(Array.from({ length: MAX_HISTORY_READS }, (_, index) => `run-${79 - index}`));
  expect(of("running")).toHaveLength(1);
  await pass(10_000);
  expect(finished().map(request => request.run)).toEqual(Array.from({ length: 80 }, (_, index) => `run-${79 - index}`));
  expect(mostOpen).toBe(MAX_HISTORY_READS);
  expect(latest.terminalHydratedRunIds.size).toBe(80);
});

it("goes on with finished runs, and only with those, through a live line that is lost again and again", async () => {
  answer = () => ({ ms: 6_000, rows: [1] });
  await show([...finishedRuns(12), running]);
  for (let round = 0; round < 6; round += 1) { await connect(); await pass(2_000); await lose(); await pass(1_000); }
  expect(finished()).toHaveLength(12);
  expect(finished().filter(request => request.aborted)).toEqual([]);
  expect(latest.terminalHydratedRunIds.size).toBe(12);
  expect(of("running").length).toBeGreaterThan(1);
  await connect(); await pass(2_000); await lose(); await connect(); await pass(2_000);
  expect(finished(), "a held history is not read again").toHaveLength(12);
});

it("gives a hanging read up after 15 s and waits longer each time, also while the live line comes and goes", async () => {
  answer = () => "never";
  await show(finishedRuns(1));
  for (let round = 0; round < 100; round += 1) { await connect(); await pass(2_000); await lose(); await pass(1_000); }
  const tries = of("run-0").map(request => request.at);
  const waits = tries.slice(1).map((at, index) => at - tries[index]! - 15_000);
  expect(tries.length).toBeGreaterThanOrEqual(5);
  for (const [index, wait] of waits.entries()) {
    const longest = Math.min(60_000, 2_000 * 2 ** index);
    // The line's return may hurry a waiting read, once a minute.
    expect(wait, `wait ${index + 1}`).toBeLessThanOrEqual(longest + 200);
  }
  expect(tries.length, "reads in five minutes").toBeLessThanOrEqual(14);
  expect(latest.errorsByRun.get("run-0")?.message).toContain("too long");
});

it("spreads and doubles the waits after failures", async () => {
  answer = () => ({ ms: 10, status: 500 });
  await show(finishedRuns(1));
  await pass(200_000);
  const tries = of("run-0").map(request => request.at);
  tries.slice(1).map((at, index) => at - tries[index]!).forEach((wait, index) => {
    const longest = Math.min(60_000, 2_000 * 2 ** index);
    expect(wait).toBeGreaterThanOrEqual(longest * 0.75 - 1);
    expect(wait).toBeLessThanOrEqual(longest + 200);
  });
});

it("stops asking for the time a refusal names, for all finished runs, and then reads each of them", async () => {
  let refuse = true;
  answer = () => refuse ? { ms: 10, status: 429, retryAfter: 10 } : { ms: 50, rows: [1] };
  await show(finishedRuns(80));
  await pass(9_900);
  expect(requests).toHaveLength(MAX_HISTORY_READS);
  refuse = false;
  await pass(30_000);
  expect(latest.terminalHydratedRunIds.size).toBe(80);
  expect(latest.errorsByRun.size).toBe(0);
  expect(requests.length).toBeLessThanOrEqual(80 + MAX_HISTORY_READS);
});

it("reads a run again that left the page in the moment its turn came", async () => {
  const [run] = finishedRuns(1);
  await see("hidden");
  await show([run!]);
  expect(requests).toHaveLength(0);
  await act(async () => {
    visibility = "visible";
    document.dispatchEvent(new Event("visibilitychange"));
    // Its turn has come. Before it can ask, the page shows another chat.
    flushSync(() => root.render(null));
  });
  expect(requests).toHaveLength(0);
  await show([run!]);
  await pass(1_000);
  expect(latest.terminalHydratedRunIds.size).toBe(1);
});

it("lets a run that left and came back in the moment its turn came be read", async () => {
  const [run, other] = finishedRuns(2);
  await see("hidden");
  await show([run!, other!]);
  await act(async () => {
    visibility = "visible";
    document.dispatchEvent(new Event("visibilitychange"));
    flushSync(() => page([other!]));
  });
  await show([run!, other!]);
  await pass(1_000);
  expect(latest.terminalHydratedRunIds.size).toBe(2);
});

it("asks at once when a person presses Retry", async () => {
  answer = (_request, nth) => nth === 1 ? { ms: 10, status: 503, retryAfter: 120 } : { ms: 50, rows: [1] };
  await show(finishedRuns(1));
  await pass(1_000);
  expect(latest.errorsByRun.size).toBe(1);
  await act(async () => latest.retry());
  expect(of("run-0")).toHaveLength(2);
  await pass(100);
  expect(latest.errorsByRun.size).toBe(0);
});

it("does not let a person's Retry wait behind reads that hang", async () => {
  const runs = finishedRuns(MAX_HISTORY_READS + 1), oldest = runs[0]!;
  function Reasoning({ runId }: { runId: string }) { useNativeRunReasoning({ companyId: "company", viewerId: "person", runId, read: true, startedAt: Date.now() }); return null; }
  answer = () => ({ ms: 10, status: 500 });
  await show([oldest]);
  await pass(100);
  expect(latest.errorsByRun.size).toBe(1);
  answer = request => request.view === "reasoning" ? "never" : { ms: 50, rows: [1] };
  await show([oldest], runs.slice(1).map(run => <Reasoning key={run.id} runId={run.id} />));
  const before = of(oldest.id).length;
  await act(async () => latest.retry());
  expect(of(oldest.id).length).toBe(before + 1);
  await pass(100);
  expect(latest.errorsByRun.size).toBe(0);
});

it("keeps to the time a refusal names when the computer's clock is set back", async () => {
  let refuse = true;
  answer = () => refuse ? { ms: 10, status: 429, retryAfter: 10 } : { ms: 50, rows: [1] };
  await show(finishedRuns(20));
  await pass(1_000);
  vi.setSystemTime(Date.now() - 3_600_000);
  refuse = false;
  await pass(20_000);
  expect(latest.terminalHydratedRunIds.size).toBe(20);
});

it("reads the last rows of a run that finished while the live line was down, once", async () => {
  answer = request => ({ ms: 50, rows: request.after ? [2] : [1] });
  await show([running]);
  await connect(); await pass(1_000);
  await lose();
  answer = request => ({ ms: 50, rows: request.after < 2 ? [1, 2].filter(seq => seq > request.after) : [] });
  const before = requests.length;
  await show([{ ...running, status: "succeeded" }]);
  await pass(500); await connect(); await pass(5_000);
  expect(requests.slice(before).filter(request => request.after >= 1).length).toBe(1);
  expect(requests.slice(before)).toHaveLength(1);
  expect(latest.transcriptByRun.get("running")?.filter(entry => entry.kind === "assistant").map(entry => entry.text)).toEqual(["Row 1", "Row 2"]);
});

it("asks for nothing in the background, and goes on when the page is seen again", async () => {
  await show([...finishedRuns(2), running]);
  await pass(3_000);
  await see("hidden");
  const before = requests.length;
  answer = () => ({ ms: 50, rows: [1] });
  await show([...finishedRuns(20), running]);
  await pass(120_000);
  expect(requests.length).toBe(before);
  await see("visible");
  await pass(2_000);
  expect(latest.terminalHydratedRunIds.size).toBe(20);
  expect(new Set(finished().map(request => request.run)).size).toBe(20);
  expect(finished()).toHaveLength(20);
  expect(of("running").at(-1)!.at).toBeGreaterThan(requests[before - 1]!.at);
});

it("reads the newest answer's reasoning before the older answers", async () => {
  answer = () => ({ ms: 500, rows: [] });
  const runs = finishedRuns(20), newest = runs.at(-1)!;
  function Reasoning() { useNativeRunReasoning({ companyId: "company", viewerId: "person", runId: newest.id, read: true, startedAt: new Date(newest.createdAt!).getTime() }); return null; }
  await show(runs, <Reasoning />);
  await pass(10_000);
  expect(requests).toHaveLength(21);
  expect(requests.findIndex(request => request.run === newest.id && request.view === "reasoning"), "its place among the page's reads").toBeLessThan(MAX_HISTORY_READS);
});

it("reads the reasoning of 80 finished runs once each, though the server asks the page ten times to read anew", async () => {
  let failing = "run-3";
  answer = request => request.run === failing ? { ms: 50, status: 500 } : { ms: 100, rows: [] };
  function Reasoning({ runId }: { runId: string }) { useNativeRunReasoning({ companyId: "company", viewerId: "person", runId, read: true }); return null; }
  await show([], finishedRuns(80).map(run => <Reasoning key={run.id} runId={run.id} />));
  await pass(5_000);
  expect(requests).toHaveLength(80);
  failing = "";
  // What the page does at each such call, and when its socket opens.
  const readAnew = createLiveQueryRecovery(client, () => true, { predicate: isLiveReconciledQuery });
  for (let call = 0; call < 10; call += 1) { await act(async () => readAnew()); await pass(3_000); }
  const reads = finishedRuns(80).map(run => of(run.id).length);
  expect(reads.filter((_, index) => index !== 3), "reads of each run's reasoning").toEqual(Array(79).fill(1));
  expect(reads[3], "the one read that had failed is made again, once").toBe(2);
  expect(mostOpen, "reads at once").toBe(MAX_HISTORY_READS);
});

it("asks for a few runs at a time when a person presses Retry for thirty", async () => {
  answer = () => ({ ms: 10, status: 500 });
  await show(finishedRuns(30));
  await pass(1_500);
  expect(latest.errorsByRun.size).toBe(30);
  mostOpen = 0;
  answer = () => ({ ms: 1_000, rows: [1] });
  await act(async () => latest.retry());
  await pass(100);
  const atOnce = mostOpen;
  await pass(10_000);
  console.log("retry for thirty", JSON.stringify({ atOnce, mostOpen, whole: latest.terminalHydratedRunIds.size }));
  expect(atOnce).toBeLessThanOrEqual(MAX_HISTORY_READS);
  expect(latest.errorsByRun.size).toBe(0);
});

it("holds reasoning reads too for the time a refusal of one names", async () => {
  let refuse = true;
  answer = () => refuse ? { ms: 10, status: 429, retryAfter: 30 } : { ms: 50, rows: [] };
  function Reasoning({ runId }: { runId: string }) { useNativeRunReasoning({ companyId: "company", viewerId: "person", runId, read: true }); return null; }
  await show([], finishedRuns(20).map(run => <Reasoning key={run.id} runId={run.id} />));
  await pass(5_000);
  console.log("refused reasoning", requests.length);
  expect(requests).toHaveLength(MAX_HISTORY_READS);
  refuse = false;
  await pass(24_900);
  expect(requests).toHaveLength(MAX_HISTORY_READS);
  await pass(15_000);
  expect(new Set(requests.map(request => request.run)).size).toBe(20);
});

it("reads the reasoning of 40 finished runs once each when the page's own live line comes back while they load", async () => {
  const lines: { readyState: number; onopen?: () => void; onclose?: () => void }[] = [];
  vi.stubGlobal("WebSocket", class {
    readyState = 0;
    constructor() { lines.push(this); }
    send() {}
    close() { this.readyState = 3; }
  });
  const open = () => act(async () => { const line = lines.at(-1)!; line.readyState = 1; line.onopen!(); });
  function Reasoning({ runId }: { runId: string }) { useNativeRunReasoning({ companyId: "company", viewerId: "person", runId, read: true }); return null; }
  const chat = (runs: NativeRunTranscriptSource[]) => act(async () => root.render(<QueryClientProvider client={client}><MemoryRouter><CompanyProvider><ToastProvider>
    <LiveUpdatesProvider>{runs.map(run => <Reasoning key={run.id} runId={run.id} />)}</LiveUpdatesProvider>
  </ToastProvider></CompanyProvider></MemoryRouter></QueryClientProvider>));
  await chat([]);
  await pass(1_000);
  await open();
  await pass(3_000);
  await act(async () => { const line = lines.at(-1)!; line.readyState = 3; line.onclose!(); });
  // One read fails. That one is worth another.
  answer = (request, nth) => request.run === "run-3" && nth === 1 ? { ms: 500, status: 500 } : { ms: 500, rows: [] };
  await chat(finishedRuns(40));
  await pass(1_100);
  expect(lines, "the page asks for its live line again").toHaveLength(2);
  const before = requests.length;
  expect(before, "some histories are read, others still wait").toBeLessThan(40);
  await open();
  await pass(20_000);
  const reads = finishedRuns(40).map(run => of(run.id).length);
  console.log("reasoning of 40 over a reconnect", JSON.stringify({ before, whole: requests.length }));
  expect(reads.filter((_, index) => index !== 3), "reads of each run's reasoning").toEqual(Array(39).fill(1));
  expect(reads[3], "the one read that had failed is made again, once").toBe(2);
});
