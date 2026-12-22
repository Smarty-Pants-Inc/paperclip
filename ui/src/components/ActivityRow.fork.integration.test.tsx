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
import { ActivityRow, type ActivityRowProps } from "./ActivityRow";
import { TooltipProvider } from "./ui/tooltip";

const agentMap = new Map<string, Agent>();
const userProfileMap = new Map<string, CompanyUserProfile>([["user-paul", { label: "Paul", image: null }]]);
const entityNameMap = new Map<string, string>([["issue:issue-1", "PAP-1"]]);
const entityTitleMap = new Map<string, string>([["issue:issue-1", "A task"]]);

function renderActivityRow(event: ActivityEvent, appearance?: ActivityRowProps["appearance"]) {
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
                appearance={appearance}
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
    details: { mcpClientName: "Agent X on Server Y" },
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
    details: { mcpClientName: "Agent X on Server Y" },
  }));
  expect(row.textContent).toContain("Paul created");
  expect(row.textContent).toContain("via Agent X on Server Y");
});

it("cuts the client name to 80 characters and renders it as text, never HTML", () => {
  const longName = `<img src=x onerror=alert(1)>${"Z".repeat(100)}`;
  const row = renderActivityRow(event({ details: { mcpClientName: longName } }));
  expect(row.querySelector("img")).toBeNull();
  expect(row.textContent).toContain(`Paul via ${longName.slice(0, 80)}`);
  expect(row.textContent).not.toContain(longName.slice(0, 81));
});

it("does not present a generic client name in the details as an MCP connection", () => {
  // Any board user can post these details, and the tool gateway copies them from a request header.
  const posted = renderActivityRow(event({ action: "issue.updated", entityType: "issue", entityId: "issue-1", details: { clientName: "Self-declared client" } }));
  expect(posted.textContent).toContain("Paul");
  expect(posted.textContent).not.toContain("Self-declared client");
  const gateway = renderActivityRow(event({ action: "tool_gateway.call_denied", actorType: "system", actorId: "gateway-1", details: { clientName: "Header client", userAgent: "curl" } }));
  expect(gateway.textContent).toContain("System");
  expect(gateway.textContent).not.toContain("Header client");
});

it("cuts a long client name between code points, so an emoji is never split", () => {
  const kept = `${"n".repeat(79)}\u{1F98A}`;
  const row = renderActivityRow(event({ details: { mcpClientName: `${kept} and a tail` } }));
  expect(row.textContent).toContain(`Paul via ${kept} `);
  expect(row.textContent).not.toContain("and a tail");
});

it.each(["default", "refreshed", "dashboard"] as const)("names the client as text in the %s layout", (appearance) => {
  const details = { mcpClientName: "<b>Agent X</b>" };
  const tool = renderActivityRow(event({ details }), appearance);
  expect(tool.textContent).toContain("Paul via <b>Agent X</b> ");
  const route = renderActivityRow(event({ action: "issue.created", entityType: "issue", entityId: "issue-1", details }), appearance);
  expect(route.textContent).toContain("Paul created via <b>Agent X</b>");
  expect(tool.querySelector("b") ?? route.querySelector("b")).toBeNull();
});
