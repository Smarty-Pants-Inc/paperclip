// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { AgyAccountSignIn } from "./AgyAccountSignIn";

const companyId = "11111111-1111-4111-8111-111111111111";
const userId = "22222222-2222-4222-8222-222222222222";
const connectionId = "33333333-3333-4333-8333-333333333333";
const command = "ssh -t operator@target.invalid 'agy login --no-browser'";
const seat = {
  agentId: "44444444-4444-4444-8444-444444444444",
  agentName: "Agent 0",
  osUser: "agy-seat",
  environmentName: "Assigned host",
  connectionId,
  account: "account@example.test",
  terminalCommand: command,
  needsDirectAccess: false,
};

let container: HTMLDivElement;
let root: Root;
let queryClient: QueryClient;

function respondTo(getStatus: () => "ok" | "denied") {
  const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
    if (url.endsWith(`/companies/${companyId}/ai-connections/agy`)) {
      return Response.json([seat]);
    }
    if (url.endsWith(`/companies/${companyId}/ai-connections/${connectionId}/agy/status`)) {
      return getStatus() === "denied"
        ? Response.json({ error: "Forbidden" }, { status: 403 })
        : Response.json({ signedIn: false, creditsOff: false });
    }
    throw new Error(`Unexpected request ${url}`);
  });
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

beforeEach(() => {
  (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
  queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
});

afterEach(async () => {
  await act(async () => root.unmount());
  container.remove();
  vi.unstubAllGlobals();
});

it("clears the copyable sign-in command when a later status check is denied after the assignment is revoked", async () => {
  let status: "ok" | "denied" = "ok";
  respondTo(() => status);
  await act(async () => {
    root.render(<QueryClientProvider client={queryClient}><AgyAccountSignIn companyId={companyId} userId={userId} /></QueryClientProvider>);
  });
  await vi.waitFor(() => {
    expect(container.textContent).toContain(command);
    expect(container.textContent).toContain("Copy command");
    expect(container.textContent).toContain("Sign in with Google");
    expect([...container.querySelectorAll("button")].some(button => button.textContent?.includes("Check sign-in"))).toBe(true);
  });
  status = "denied";
  const checkButton = [...container.querySelectorAll("button")].find(button => button.textContent?.includes("Check sign-in"))!;
  await act(async () => checkButton.click());
  await vi.waitFor(() => expect(container.querySelector('[role="alert"]')).not.toBeNull());
  expect(container.textContent).not.toContain(command);
  expect([...container.querySelectorAll("button")].some(button => button.textContent?.includes("Copy command"))).toBe(false);
});

it("keeps the copyable sign-in command when the status check succeeds", async () => {
  respondTo(() => "ok");
  await act(async () => {
    root.render(<QueryClientProvider client={queryClient}><AgyAccountSignIn companyId={companyId} userId={userId} /></QueryClientProvider>);
  });
  await vi.waitFor(() => {
    expect(container.textContent).toContain(command);
    expect(container.textContent).toContain("Copy command");
    expect(container.textContent).toContain("Sign in with Google");
  });
  expect(container.querySelector('[role="alert"]')).toBeNull();
});
