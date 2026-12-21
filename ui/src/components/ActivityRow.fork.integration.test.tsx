// @vitest-environment jsdom
// Fork-only component test: an activity row written through a public-MCP
// connection names the person first and then the connecting client's
// registered name as text ("via ..."), on both the tool row and the domain
// row the dispatched route writes.
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderToStaticMarkup } from "react-dom/server";
import { MemoryRouter } from "react-router-dom";
import { expect, it } from "vitest";
import type { ActivityEvent, Agent } from "@paperclipai/shared";
import { CompanyProvider } from "../context/CompanyContext";
import { ThemeProvider } from "../context/ThemeContext";
import type { CompanyUserProfile } from "../lib/company-members";
import { ActivityRow } from "./ActivityRow";
import { TooltipProvider } from "./ui/tooltip";

const agentMap = new Map<string, Agent>();
const userProfileMap = new Map<string, CompanyUserProfile>([["user-paul", { label: "Paul", image: null }]]);
const entityNameMap = new Map<string, string>([["issue:issue-1", "PAP-1"]]);
const entityTitleMap = new Map<string, string>([["issue:issue-1", "A task"]]);

function renderActivityRow(event: ActivityEvent) {
  const html = renderToStaticMarkup(
    <MemoryRouter>
      <QueryClientProvider client={new QueryClient()}>
        <CompanyProvider>
          <ThemeProvider>
            <TooltipProvider>
              <ActivityRow
                event={event}
                agentMap={agentMap}
                userProfileMap={userProfileMap}
                entityNameMap={entityNameMap}
                entityTitleMap={entityTitleMap}
              />
            </TooltipProvider>
          </ThemeProvider>
        </CompanyProvider>
      </QueryClientProvider>
    </MemoryRouter>,
  );
  const container = document.createElement("div");
  container.innerHTML = html;
  return container;
}

function event(overrides: Partial<ActivityEvent>): ActivityEvent {
  return {
    id: "activity-1",
    companyId: "company-1",
    actorType: "user",
    actorId: "user-paul",
    action: "mcp.tool_called",
    entityType: "mcp_connection",
    entityId: "grant-1",
    agentId: null,
    runId: null,
    details: { clientName: "Agent X on Server Y" },
    createdAt: new Date("2026-12-21T04:00:00.000Z"),
    ...overrides,
  };
}

it("shows the person plus the connecting client on an mcp.tool_called row", () => {
  const row = renderActivityRow(event({}));
  expect(row.textContent).toContain("Paul via Agent X on Server Y");
});

it("shows the connecting client on the route row written in the same request", () => {
  const row = renderActivityRow(event({
    action: "issue.created",
    entityType: "issue",
    entityId: "issue-1",
    details: { clientName: "Agent X on Server Y" },
  }));
  expect(row.textContent).toContain("Paul created");
  expect(row.textContent).toContain("via Agent X on Server Y");
});

it("cuts the client name to 80 characters and renders it as text, never HTML", () => {
  const longName = `<img src=x onerror=alert(1)>${"Z".repeat(100)}`;
  const row = renderActivityRow(event({ details: { clientName: longName } }));
  expect(row.querySelector("img")).toBeNull();
  expect(row.textContent).toContain(`Paul via ${longName.slice(0, 80)}`);
  expect(row.textContent).not.toContain(longName.slice(0, 81));
});
