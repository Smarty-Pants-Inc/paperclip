// Fork-only suite: an agent's tool call writes audit rows ("found", "allowed", "completed", an API receipt, a file put in place).
// Each row used to go out as a live `activity.logged` event to every open page of the company, and a page that knows the task
// then read its chat list and more again, for every call. The rows are still written with the same fields; they are not sent live.
// What a person may have to see at once still is: a refused, failed, unconfirmed or waiting call, and the receipt of a change to a task: its open page
// reads the new title, status or owner on that receipt while the agent is still at work.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterEach, expect, it } from "vitest";
import { activityLog, agents, issues } from "@paperclipai/db";
import { PLUGIN_EVENT_TYPES, type LiveEvent } from "@paperclipai/shared";
import { logActivity } from "../services/activity-log.js";
import { subscribeCompanyLiveEvents, subscribeCompanyLivePublications, subscribeLocalOutboundLiveEvents } from "../services/live-events.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const DELETE_TASK = "DELETE /api/issues/{id}";
const rowOnly: [string, Record<string, unknown>][] = [
  ["tool_gateway.discovery", { decision: "allow", visibleToolCount: 3 }],
  ["tool_gateway.call_allowed", { decision: "allow", tool: "example_read" }],
  ["tool_gateway.call_completed", { decision: "allow", tool: "example_read" }],
  ["runner.artifact_install", { outcome: "started" }],
  ["runner.artifact_install", { outcome: "completed" }],
  ["runner.api_called", { operationId: "POST /api/issues/{id}/comments", outcome: "succeeded" }],
  ["runner.api_called", { operationId: "POST /api/companies/{companyId}/assets/files", outcome: "succeeded" }],
];
// The same actions when the call did not go well, or went on a person's word, and every other action.
const sentLive: [string, Record<string, unknown>][] = [
  ["tool_gateway.discovery", { decision: "deny", reasonCode: "gateway_token_action_denied" }],
  ["tool_gateway.call_allowed", { decision: "approved", tool: "example_write" }],
  ["tool_gateway.call_denied", { decision: "deny", tool: "example_write" }],
  ["tool_gateway.call_failed", { tool: "example_write" }],
  ["tool_gateway.call_deferred", { tool: "example_write" }],
  ["tool_gateway.approval_requested", { tool: "example_write" }],
  ["runner.artifact_install", { outcome: "refused" }],
  ["runner.artifact_install", { outcome: "unconfirmed" }],
  ["runner.api_called", { operationId: "PATCH /api/issues/{id}", outcome: "failed" }],
  ["runner.api_called", { operationId: "PATCH /api/issues/{id}", outcome: "unknown" }],
  ["runner.api_called", { operationId: "PUT /api/issues/{id}/title", outcome: "succeeded" }],
  ["runner.api_called", { operationId: "PATCH /api/issues/{id}", outcome: "succeeded" }],
  ["runner.api_called", { operationId: DELETE_TASK, pathParams: { id: "example" }, outcome: "succeeded" }],
  ["issue.updated", { status: "in_progress" }],
];

describeEmbeddedPostgres("a tool call's audit rows are saved and not sent live (fork)", () => {
  const ctx = useEmbeddedPostgres("tool-call-audit-row-only-");
  const stops: Array<() => void> = [];
  afterEach(() => { for (const stop of stops.splice(0)) stop(); });

  async function write(cases: [string, Record<string, unknown>][]) {
    const { companyId } = await seedCompanyWithBoardAccess(ctx.db, `Tool audit ${randomUUID()}`);
    const [agent] = await ctx.db.insert(agents).values({ companyId, name: "Example", adapterType: "process", status: "idle" }).returning();
    const [task] = await ctx.db.insert(issues).values({ companyId, title: "Example task", status: "in_progress", visibility: "open" }).returning();
    const buses: Record<"page" | "processes" | "peers", LiveEvent[]> = { page: [], processes: [], peers: [] };
    stops.push(subscribeCompanyLiveEvents(companyId, event => { buses.page.push(event); }));
    stops.push(subscribeCompanyLivePublications(event => { if (event.companyId === companyId) buses.processes.push(event); }));
    stops.push(subscribeLocalOutboundLiveEvents(event => { if (event.companyId === companyId) buses.peers.push(event); }));
    for (const [action, details] of cases) await logActivity(ctx.db, {
      companyId, actorType: "agent", actorId: agent!.id, agentId: agent!.id, action, entityType: "issue", entityId: task!.id, details,
    });
    const rows = await ctx.db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityId, task!.id)));
    const live = Object.fromEntries(Object.entries(buses).map(([bus, events]) =>
      [bus, events.filter(event => event.type === "activity.logged").map(event => event.payload.action)]));
    return { rows, live };
  }

  it("saves each row with its details and sends none of them", async () => {
    const { rows, live } = await write(rowOnly);
    expect(rows).toHaveLength(rowOnly.length);
    expect(rows.map(row => [row.action, row.details])).toEqual(expect.arrayContaining(rowOnly));
    expect(live).toEqual({ page: [], processes: [], peers: [] });
    // Nothing for plug-ins is lost: no plug-in event has one of these names.
    expect(rowOnly.map(([action]) => action).filter(action => (PLUGIN_EVENT_TYPES as readonly string[]).includes(action))).toEqual([]);
  });

  it("still sends a refused, failed, unconfirmed or waiting call, the receipt of a changed task and the task's own changes", async () => {
    const { rows, live } = await write(sentLive);
    expect(rows).toHaveLength(sentLive.length);
    const actions = sentLive.map(([action]) => action);
    expect(live).toEqual({ page: actions, processes: actions, peers: actions });
  });
});
