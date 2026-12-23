// @vitest-environment jsdom
// Fork: a run that waits says why, in the words that the server wrote into its history. The page reads that history over HTTP, as it does from the server.
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { act } from "react";
import { createRoot } from "react-dom/client";
import { expect, it, vi } from "vitest";
import { useNativeRunTranscripts } from "./useNativeRunTranscripts";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const states = {
  saving: { state: "saving_last_turn" },
  waits: { state: "not_let_in", check: "agent_not_invokable", line: "This turn waits: the agent is paused or can't start." },
  ended: { state: "not_started", check: "pause_hold", line: "This turn did not start: the task is paused." },
  back: { state: "restored" },
  noReason: { state: "not_let_in" },
};
const histories: Record<string, (keyof typeof states)[]> = { a: ["saving"], b: ["saving", "waits"], c: ["saving", "waits", "ended"], d: ["saving", "waits", "back"], e: ["saving", "noReason"] };

function Lines() {
  const { activityLabelByRun, hydratedRunIds } = useNativeRunTranscripts(Object.keys(histories).map(id => ({ id, status: "succeeded", runtimeMode: "native" as const })));
  return <ul data-read={hydratedRunIds.size}>{Object.keys(histories).map(id => <li key={id}>{activityLabelByRun.get(id)}</li>)}</ul>;
}

it("draws the server's reason instead of the save the run waited for, and nothing once the run goes on or without a reason", async () => {
  const server = createServer((request, response) => {
    const url = new URL(request.url!, "http://server"), id = url.pathname.split("/").at(-2)!, after = Number(url.searchParams.get("afterSeq"));
    response.setHeader("content-type", "application/json");
    response.end(JSON.stringify((histories[id] ?? []).map((state, index) => ({ id: index + 1, seq: index + 1, runId: id, eventType: "native.runner_connection", stream: "system",
      level: "warn", message: null, payload: states[state], createdAt: new Date().toISOString() })).filter(event => event.seq > after)));
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const fetch = globalThis.fetch, address = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  vi.stubGlobal("fetch", (path: string) => fetch(new URL(path, address)));
  const container = document.body.appendChild(document.createElement("div")), root = createRoot(container);
  try {
    await act(async () => root.render(<Lines />));
    await vi.waitFor(async () => { await act(async () => undefined); expect(container.querySelector("ul")?.dataset.read).toBe("5"); }, 5_000);
    expect([...container.querySelectorAll("li")].map(line => line.textContent)).toEqual(["Waiting until your last turn is saved…",
      "This turn waits: the agent is paused or can't start.", "This turn did not start: the task is paused.", "", ""]);
  } finally {
    await act(async () => root.unmount());
    container.remove();
    vi.unstubAllGlobals();
    await new Promise(resolve => server.close(resolve));
  }
});
