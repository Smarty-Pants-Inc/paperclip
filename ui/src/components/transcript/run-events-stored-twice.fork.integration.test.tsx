// @vitest-environment jsdom
// Fork: a server that takes a run over can store what the Runner said a second time: new events, each naming the same Runner event. The page reads
// the run's history over HTTP, as it does from the server, and draws every row once and the tokens of one run.
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { act } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { expect, it, vi } from "vitest";
import { ThemeProvider } from "@/context/ThemeContext";
import { RunTranscriptView } from "./RunTranscriptView";
import { useNativeRunTranscripts } from "./useNativeRunTranscripts";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

type Said = { runnerEvent: number; ordinal?: number; eventType: string; itemId: string; payload: Record<string, unknown> };
const said: Said[] = [
  { runnerEvent: 1, eventType: "item.started", itemId: "thought", payload: { kind: "reasoning", status: "inProgress" } },
  { runnerEvent: 2, eventType: "item.completed", itemId: "thought", payload: { kind: "reasoning", status: "completed", channel: "summary", text: "I look first." } },
  { runnerEvent: 3, eventType: "item.delta", itemId: "note", payload: { kind: "agentMessage", channel: "progress", text: "Looking " } },
  { runnerEvent: 4, eventType: "item.completed", itemId: "note", payload: { kind: "agentMessage", channel: "progress", status: "completed", text: "Looking around." } },
  { runnerEvent: 5, eventType: "provider.notice.recorded", itemId: "notice", payload: { schema: "paperclip.provider.notice.v1", noticeId: "notice",
    category: "error", severity: "error", scope: "turn", recoverable: false, message: "The provider had a fault." } },
  // Two things made of one Runner event.
  { runnerEvent: 6, eventType: "usage.reported", itemId: "usage", payload: { runDeltaAvailable: true, runDelta: { inputTokens: 7, outputTokens: 3 } } },
  { runnerEvent: 6, ordinal: 1, eventType: "usage.reported", itemId: "usage", payload: { runDeltaAvailable: true, runDelta: { inputTokens: 1, outputTokens: 1 } } },
  { runnerEvent: 7, eventType: "item.completed", itemId: "answer", payload: { kind: "agentMessage", channel: "final", status: "completed", text: "Done." } },
];
/** How often each run's events are stored. Those of older servers do not say which event of the Runner they are. */
const runs: Record<string, { times: number; named: boolean }> = { once: { times: 1, named: true }, twice: { times: 2, named: true }, thrice: { times: 3, named: true },
  "unnamed-once": { times: 1, named: false }, "unnamed-twice": { times: 2, named: false } };

const stored = (runId: string) => Array.from({ length: runs[runId]!.times }, () => said).flat().map(({ eventType, itemId, payload, runnerEvent, ordinal = 0 }, index) => ({
  id: index + 1, seq: index + 1, companyId: "company", runId, agentId: "agent", eventType, stream: "system", level: "info", color: null, message: null,
  createdAt: "2026-12-23T04:00:00.000Z",
  payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId: "server", sourceSeq: index + 1,
    sourceEventId: `stored-${index + 1}`, runId, normalizedSessionId: "session", turnId: "turn", itemId, eventType, priority: 1,
    emittedAt: `2026-12-23T04:00:${String(runnerEvent).padStart(2, "0")}.000Z`,
    ...(runs[runId]!.named ? { runnerDelivery: { sourceEventId: `runner:${runnerEvent}`, sourceSeq: runnerEvent, ordinal } } : {}), payload: { itemId, ...payload } } },
}));

function Runs() {
  const { transcriptByRun, hydratedRunIds } = useNativeRunTranscripts(Object.keys(runs).map(id => ({ id, status: "succeeded", runtimeMode: "native" as const })));
  return <main data-read={hydratedRunIds.size}>{Object.keys(runs).map(id => <section key={id}><RunTranscriptView mode="raw" entries={transcriptByRun.get(id) ?? []} /></section>)}</main>;
}

it("draws what was stored twice or three times once, and an event that doesn't name its Runner event as often as it is there", async () => {
  const server = createServer((request, response) => {
    const url = new URL(request.url!, "http://server"), id = url.pathname.split("/").at(-2)!, after = Number(url.searchParams.get("afterSeq"));
    response.setHeader("content-type", "application/json");
    response.end(JSON.stringify(id in runs ? stored(id).filter(event => event.seq > after) : []));
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const fetch = globalThis.fetch, address = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  vi.stubGlobal("fetch", (path: string) => fetch(new URL(path, address)));
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => undefined, removeEventListener: () => undefined }));
  const page = document.body.appendChild(document.createElement("div")), root = createRoot(page), client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  try {
    await act(async () => root.render(<MemoryRouter><QueryClientProvider client={client}><ThemeProvider><Runs /></ThemeProvider></QueryClientProvider></MemoryRouter>));
    await vi.waitFor(async () => { await act(async () => undefined); expect(page.querySelector("main")?.dataset.read).toBe("5"); }, 5_000);
    const [once, twice, thrice, unnamedOnce, unnamedTwice] = [...page.querySelectorAll("section")].map(run => run.textContent!);
    for (const words of ["I look first.", "around.", "The provider had a fault.", "8 / 4 / $0.000000", "Done."]) expect(once!.split(words)).toHaveLength(2);
    expect(twice).toBe(once);
    expect(thrice).toBe(once);
    expect([unnamedOnce, unnamedTwice].map(run => run!.split("The provider had a fault.").length - 1)).toEqual([1, 2]);
  } finally {
    await act(async () => root.unmount());
    page.remove();
    client.clear();
    vi.unstubAllGlobals();
    await new Promise(resolve => server.close(resolve));
  }
});
