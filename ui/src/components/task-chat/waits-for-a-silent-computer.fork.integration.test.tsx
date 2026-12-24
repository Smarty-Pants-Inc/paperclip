// @vitest-environment jsdom
// Fork: the last answer is only on a computer that doesn't respond. The person reads that a start waits for it, from the run's startup
// stage while its files are prepared and from the run's history later, and when an answer was given up, from when it is. The page reads
// the history over HTTP, as it does from the server, and the page's own parts draw it.
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { act, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { ThemeProvider } from "@/context/ThemeContext";
import { useNativeRunTranscripts } from "../transcript/useNativeRunTranscripts";
import { TaskChatRunnerTurn } from "./TaskChatRunnerTurn";
import { TaskChatSystemNotice } from "./TaskChatSystemNotice";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
const SILENT = "The agent’s computer isn’t responding. Waiting up to 10 minutes for it to come back, then your agent continues on a new one.";

let page: HTMLElement, root: ReturnType<typeof createRoot>, client: QueryClient;
beforeEach(() => {
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => undefined, removeEventListener: () => undefined }));
  page = document.body.appendChild(document.createElement("div"));
  root = createRoot(page);
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
});
afterEach(async () => {
  await act(async () => root.unmount());
  page.remove();
  client.clear();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});
const show = (what: ReactNode) => act(async () => root.render(<MemoryRouter><QueryClientProvider client={client}><ThemeProvider>{what}</ThemeProvider></QueryClientProvider></MemoryRouter>));

const silent = { type: "native.runner_connection", payload: { state: "not_responding", waitMinutes: 10, thenElsewhere: true } };
const back = { type: "native.runner_connection", payload: { state: "back" } };
const open = (runId: string) => ({ type: "session.resumed", payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, runId, eventType: "session.resumed", sourceEventId: "s", payload: {} } } });
const histories: Record<string, { type: string; payload: unknown }[]> = { a: [silent], b: [silent, back], c: [silent, back, open("c")] };

function Lines() {
  const { activityLabelByRun, hydratedRunIds } = useNativeRunTranscripts(Object.keys(histories).map(id => ({ id, status: "succeeded", runtimeMode: "native" as const })));
  return <ul data-read={hydratedRunIds.size}>{Object.keys(histories).map(id => <li key={id}>{activityLabelByRun.get(id)}</li>)}</ul>;
}

it("says from the run's history that the computer doesn't respond, that it is back, and nothing of it once the conversation is open", async () => {
  const server = createServer((request, response) => {
    const url = new URL(request.url!, "http://server"), id = url.pathname.split("/").at(-2)!, after = Number(url.searchParams.get("afterSeq"));
    response.setHeader("content-type", "application/json");
    response.end(JSON.stringify((histories[id] ?? []).map(({ type, payload }, index) => ({ id: index + 1, seq: index + 1, runId: id, eventType: type, stream: "system",
      level: "warn", message: null, payload, createdAt: new Date(0).toISOString() })).filter(event => event.seq > after)));
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const fetch = globalThis.fetch, address = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  vi.stubGlobal("fetch", (path: string) => fetch(new URL(path, address)));
  try {
    await show(<Lines />);
    await vi.waitFor(async () => { await act(async () => undefined); expect(page.querySelector("ul")?.dataset.read).toBe("3"); }, 5_000);
    expect([...page.querySelectorAll("li")].map(line => line.textContent)).toEqual([SILENT, "The agent’s computer is back. Your agent is continuing where it left off.", "Conversation ready"]);
  } finally { await new Promise(resolve => server.close(resolve)); }
});

it("says it in the same words while the files are still prepared", async () => {
  await show(<TaskChatRunnerTurn runId="run" status="running" startedAtMs={null} items={[]} startupStage="computer_not_responding" />);
  expect(page.textContent).toContain(SILENT);
});

// The zone is the machine's own, as in a browser: the expected words are made from local times.
const answered = new Date(2026, 11, 23, 15, 40, 10), words = (when: string) => `Your agent goes on without its answer from ${when}: it couldn’t be saved.`;
const lost = (saved: string, from: string, to: string) => `Your agent goes on with its memory from ${saved}. The last turn (from ${from} to ${to}) is missing from it.`;
const copy = (when: string) => `Paperclip goes on by itself from the copy of ${when}. It goes on from the saved copy of ${when}.`;
it.each([
  ["the time in the reader's zone when it was today", words(answered.toISOString()), new Date(2026, 11, 23, 23, 59), words("3:40 PM")],
  ["the day as well when it was not today", words(answered.toISOString()), new Date(2026, 11, 24, 0, 1), words("Dec 23, 3:40 PM")],
  ["the saved copy and the hours of the turn that is missing from it", lost(answered.toISOString(), new Date(2026, 11, 23, 16, 5).toISOString(), new Date(2026, 11, 23, 16, 20).toISOString()), new Date(2026, 11, 23, 23, 59), lost("3:40 PM", "4:05 PM", "4:20 PM")],
  ["the saved copy that a waiting task will go on from", copy(answered.toISOString()), new Date(2026, 11, 23, 23, 59), copy("3:40 PM")],
  ["every other text as it is", `Reopened at ${answered.toISOString()}.`, new Date(2026, 11, 24, 0, 1), `Reopened at ${answered.toISOString()}.`],
])("names a moment in a notice: %s", async (_what, text, now, drawn) => {
  vi.useFakeTimers({ toFake: ["Date"], now });
  await show(<TaskChatSystemNotice item={{ id: "notice", kind: "message", author: "system", text }} />);
  await act(async () => page.querySelector("button")!.click());
  expect(page.textContent).toContain(drawn);
});
