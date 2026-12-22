import { describe, expect, it, vi } from "vitest";
import { CAPABILITY_SEMANTIC_TOOL_CATALOG } from "../../vendor/paperclip-runner/index.js";
import type { ToolGatewayDescriptor } from "../tool-gateway.js";
import { createAssignedMcpTools } from "./assigned-mcp-tools.js";
import { piPlanEnvironment } from "./pi-plan-environment.js";
import { planModeToolRefusal, toolSurelyReads } from "./plan-mode-tools.js";

const app = (upstreamToolName: string, over: Partial<ToolGatewayDescriptor> = {}): ToolGatewayDescriptor => ({
  name: `mcp.app:${upstreamToolName}`, displayName: upstreamToolName, description: upstreamToolName, pluginId: "mcp:app",
  parametersSchema: { type: "object", properties: {} }, providerType: "mcp_remote_http", risk: "read", upstreamToolName, ...over,
}) as ToolGatewayDescriptor;

describe("Paperclip's own tools in Plan mode", () => {
  // Every tool the catalog offers in Plan mode, so a new one is decided here and not by accident.
  const READS = ["get_task_context", "get_task_history", "list_documents", "read_document", "list_document_revisions", "list_agents", "get_agent",
    "search_tasks", "list_approvals", "get_approval", "get_approval_context", "get_workspace_runtime", "read_agent_instructions", "search_api",
    "get_agent_instruction_history", "list_project_repositories", "list_projects", "get_workspace", "list_workspaces", "list_responsibilities",
    "get_responsibility", "find_responsibilities_for", "list_routines", "list_record_databases", "get_record_database", "query_records",
    "get_record", "inspect_work_frontier"];
  // `call_api` checks each route: reads, the person's question and the provisional title. The rest speaks to a person on this task.
  const SPEAKS = ["call_api", "request_human_input", "report_progress", "answer_status_question", "set_task_title", "submit_complaint", "submit_suggestion"];
  const REFUSED = ["update_agent_instructions", "restore_agent_instructions", "register_deliverable", "comment_on_approval"];

  it("reads, writes the plan and speaks to the person, and nothing else", () => {
    const offered = CAPABILITY_SEMANTIC_TOOL_CATALOG.filter(tool => tool.allowedModes.includes("planning")).map(tool => tool.operationId);
    expect([...offered].sort()).toEqual([...READS, ...SPEAKS, ...REFUSED, "write_document"].sort());
    for (const tool of [...READS, ...SPEAKS]) expect(planModeToolRefusal("planning", tool, {}), tool).toBeNull();
    for (const tool of REFUSED) expect(planModeToolRefusal("planning", tool, {}), tool)
      .toMatchObject({ outcome: "failed", code: "paperclip_runner_tool_mode_denied", message: expect.stringContaining("Plan mode") });
    expect(planModeToolRefusal("planning", "write_document", { key: "plan" })).toBeNull();
    expect(planModeToolRefusal("planning", "write_document", { key: "report" })).toMatchObject({ code: "paperclip_runner_tool_mode_denied" });
  });
  it("control: the other modes are as before", () => {
    for (const mode of ["standard", "ask", "skill_test", null]) for (const tool of [...REFUSED, "write_document"])
      expect(planModeToolRefusal(mode, tool, { key: "report" })).toBeNull();
  });
});

describe("a connected app's tools in Plan mode", () => {
  it.each(["list_files", "searchFiles", "COMPOSIO_SEARCH_TOOLS", "notion-fetch", "Github.GetRepository"])("%s surely reads", name => {
    expect(toolSurelyReads(app(name))).toBe(true);
  });
  it.each(["run_job", "invite_user", "charge", "getaway_book"])("%s is only guessed to read", name => {
    expect(toolSurelyReads(app(name))).toBe(false);
    expect(toolSurelyReads(app(name, { providerMetadata: { annotations: { readOnlyHint: true } } }))).toBe(true);
    expect(toolSurelyReads(app(name, { risk: "write", providerMetadata: { annotations: { readOnlyHint: true } } }))).toBe(false);
  });
  it("refuses the guess in a Plan-mode run and keeps it in the others", async () => {
    const tools = [app("list_files"), app("run_job")], executeTool = vi.fn(async () => ({ status: "completed", result: { content: [{ type: "text", text: "ok" }] } }));
    const fixture = (issueId: string) => ({ gateway: { listToolsForNamedGateway: vi.fn(async () => tools), executeTool } as never,
      gatewayPublicId: `gateway-${issueId}`, bearerToken: "token" });
    const planning = await createAssignedMcpTools({ ...fixture("plan"), workMode: "planning" });
    const [list, run] = ["list_files", "run_job"].map(name => String(planning.definitions().find(tool => String(tool.name).includes(name))!.name));
    await planning.execute({ tool: list!, arguments: {} }, "planning");
    await expect(planning.execute({ tool: run!, arguments: {} }, "planning")).rejects.toThrow(/paperclip_runner_tool_mode_denied: this task is in Plan mode/);
    expect(executeTool.mock.calls).toHaveLength(1);
    const standard = await createAssignedMcpTools({ ...fixture("standard"), workMode: "standard" });
    await standard.execute({ tool: run!, arguments: {} }, "standard");
    // The task was switched to Plan mode after the session opened.
    await expect(standard.execute({ tool: run!, arguments: {} }, "planning")).rejects.toThrow("paperclip_runner_tool_mode_denied");
    expect(executeTool.mock.calls).toHaveLength(2);
  });
});

describe("Pi's launch in a Plan-mode run", () => {
  const KEYS = "PAPERCLIP_CONFIGURED_ENV_KEYS", TOOLS = "PAPERCLIP_PI_DISABLED_TOOLS", READ_ONLY = "PAPERCLIP_PI_READ_ONLY", SUBAGENTS = "PAPERCLIP_PI_SUBAGENTS";
  const OURS = ["bash", "powershell", "edit", "write"];
  it("asks for the read-only start, leaves out the changing tools beside it, and passes both on", () => {
    expect(piPlanEnvironment({ HOME: "/box" })).toEqual({ HOME: "/box", [READ_ONLY]: "on", [TOOLS]: JSON.stringify(OURS), [SUBAGENTS]: "off",
      [KEYS]: JSON.stringify([TOOLS, READ_ONLY, SUBAGENTS]) });
  });
  it("keeps every tool the agent's configuration already leaves out, and its saved environment as it is", () => {
    const environment = { [TOOLS]: '["web_search","write"]', [SUBAGENTS]: "on", ZED: "1", [KEYS]: JSON.stringify([TOOLS, SUBAGENTS, "ZED"]) };
    const saved = { ...environment };
    expect(piPlanEnvironment(environment)).toEqual({ ...environment, [READ_ONLY]: "on", [SUBAGENTS]: "off",
      [TOOLS]: '["web_search","write","bash","powershell","edit"]', [KEYS]: JSON.stringify([TOOLS, READ_ONLY, SUBAGENTS, "ZED"]) });
    expect(environment).toEqual(saved);
  });
  it.each(["not json", "{}"])("leaves a list the driver can't read to the driver's own refusal: %s", raw => {
    const environment = { [TOOLS]: raw };
    expect(piPlanEnvironment(environment)).toBe(environment);
  });
  it("does not start when the two lists together are over the driver's bound", () => {
    expect(() => piPlanEnvironment({ [TOOLS]: JSON.stringify(Array.from({ length: 13 }, (_, i) => `tool_${i}`)) }))
      .toThrow(expect.objectContaining({ code: "native_turn_start_refused" }));
  });
});
