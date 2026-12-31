// @vitest-environment jsdom
import { createRoot, type Root } from "react-dom/client";
import { flushSync } from "react-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, expect, it, vi } from "vitest";
import type { Agent } from "@paperclipai/shared";
import { ToastProvider, useToastState } from "@/context/ToastContext";
import { RunsAtOncePanel } from "./RunsAtOncePanel";

// The real panel, request and notice; the test only answers the network.
let root: Root | undefined;
afterEach(() => { flushSync(() => root?.unmount()); vi.unstubAllGlobals(); document.body.innerHTML = ""; });

const Notices = () => <output>{useToastState().map(toast => `${toast.title} | ${toast.body ?? ""}`).join("\n")}</output>;
const always = "Up to this many of this agent’s runs start even when the server is full. With 0, they all wait their turn.";

function open(mayGuarantee: boolean, { answer = {}, status = 200, provider = "codex" }: { answer?: object; status?: number; provider?: string } = {}) {
  const sent: Array<Record<string, unknown>> = [];
  // What the server holds by now: another setting changed since the page was read.
  const held = { runtimeConfig: { aiConnection: { kept: true }, heartbeat: { enabled: true, maxConcurrentRuns: 5, reservedRuns: 2 } }, configurationRevision: "r7" };
  vi.stubGlobal("fetch", async (url: unknown, init?: RequestInit) => {
    if (init?.method !== "PATCH") return Response.json(String(url).includes("/configuration") ? held : {});
    sent.push(JSON.parse(String(init.body)));
    return Response.json(answer, { status });
  });
  const agent = { id: "agent", urlKey: "mail", companyId: "company", name: "Mail", adapterType: "paperclip_runner", adapterConfig: { provider },
    runtimeConfig: { aiConnection: { kept: true }, heartbeat: { enabled: false, maxConcurrentRuns: 5, reservedRuns: 2 } } } as unknown as Agent;
  const container = document.body.appendChild(document.createElement("div"));
  root = createRoot(container);
  flushSync(() => root!.render(<QueryClientProvider client={new QueryClient()}><ToastProvider><RunsAtOncePanel agent={agent} mayGuarantee={mayGuarantee} /><Notices /></ToastProvider></QueryClientProvider>));
  const field = (label: string) => {
    const found = [...container.querySelectorAll("label")].find(item => item.textContent === label);
    return found ? document.getElementById(found.htmlFor) as HTMLInputElement : null;
  };
  return { sent, field, text: () => container.textContent!,
    words: (label: string) => [...document.getElementById(field(label)!.getAttribute("aria-describedby")!)!.children].map(line => line.textContent),
    type: (label: string, value: string) => flushSync(() => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(field(label), value);
      field(label)!.dispatchEvent(new Event("input", { bubbles: true }));
    }),
    save: () => [...container.querySelectorAll("button")].find(button => button.textContent === "Save") };
}

it("shows an admin of the server both numbers, says what is wrong with one, and saves them with the agent's other settings", async () => {
  const f = open(true);
  expect([f.field("Maximum")!.value, f.field("Guaranteed")!.value]).toEqual(["5", "2"]);
  expect(f.save()).toBeUndefined();
  expect(f.words("Maximum")).toEqual(["More than this many wait in line."]);
  expect(f.words("Guaranteed")).toEqual([always]);
  for (const wrong of ["11", "1.5", "-1", ""]) {
    f.type("Guaranteed", wrong);
    expect(f.words("Guaranteed")).toEqual([always, "Enter a whole number from 0 to 10."]);
    expect(f.field("Guaranteed")!.getAttribute("aria-invalid")).toBe("true");
    expect(f.save()!.disabled).toBe(true);
  }
  f.type("Guaranteed", "5");
  expect(f.words("Guaranteed")).toEqual([always]);
  expect(f.field("Guaranteed")!.getAttribute("aria-invalid")).toBe("false");
  f.type("Maximum", "3");
  expect(f.words("Guaranteed")).toEqual([always, "Only 3 can run at once, so more than 3 has no effect."]);
  for (const wrong of ["0", "51", "2.5", ""]) {
    f.type("Maximum", wrong);
    expect(f.words("Maximum")).toEqual(["More than this many wait in line.", "Enter a whole number from 1 to 50."]);
    expect(f.save()!.disabled).toBe(true);
  }
  f.type("Maximum", "6");
  f.save()!.click();
  await vi.waitFor(() => expect(f.sent).toHaveLength(1));
  expect(f.sent).toEqual([{ expectedConfigurationRevision: "r7", runtimeConfig: { aiConnection: { kept: true }, heartbeat: { enabled: true, maxConcurrentRuns: 6, reservedRuns: 5 } } }]);
});

it("shows everybody else only the maximum, and sends the guaranteed number as it is saved", async () => {
  const f = open(false);
  expect(f.field("Guaranteed")).toBeNull();
  expect(f.text()).not.toContain("Guaranteed");
  // Enter in the only field, with nothing changed, sends nothing.
  flushSync(() => document.querySelector("form")!.requestSubmit());
  f.type("Maximum", "7");
  f.save()!.click();
  await vi.waitFor(() => expect(f.sent).toHaveLength(1));
  expect(f.sent).toEqual([{ expectedConfigurationRevision: "r7", runtimeConfig: { aiConnection: { kept: true }, heartbeat: { enabled: true, maxConcurrentRuns: 7, reservedRuns: 2 } } }]);
});

it("keeps what was typed and shows the server's words when the server refuses", async () => {
  const f = open(true, { status: 403, answer: { error: "Only an admin of this server can change Guaranteed runs." } });
  f.type("Guaranteed", "4");
  f.save()!.click();
  await vi.waitFor(() => expect(f.text()).toContain("Save failed | Only an admin of this server can change Guaranteed runs."));
  expect(f.field("Guaranteed")!.value).toBe("4");
});

it("is not there for an agent that always runs one at a time", () => {
  expect(open(true, { provider: "muse" }).text()).toBe("");
});
