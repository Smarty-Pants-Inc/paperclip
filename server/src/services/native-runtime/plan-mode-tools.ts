import type { ToolGatewayDescriptor } from "../tool-gateway.js";

/**
 * Fork: Plan mode changes nothing. Of Paperclip's own tools that the catalog also offers in Plan mode, these change more
 * than the plan, so a Plan-mode task refuses them: the agent's own lasting instructions, a file attached to the task,
 * a comment on an approval. They stay declared, so the session's tool contract, and with it a kept conversation, is as before.
 */
const REFUSED_IN_PLAN_MODE: ReadonlySet<string> = new Set([
  "update_agent_instructions", "restore_agent_instructions", "register_deliverable", "comment_on_approval",
]);

const REFUSED = { outcome: "failed", code: "paperclip_runner_tool_mode_denied" } as const;

/** Why a Plan-mode task refuses this first-party call, or null when it may run. */
export function planModeToolRefusal(workMode: string | null | undefined, tool: string, input: Record<string, unknown>) {
  if (workMode !== "planning") return null;
  if (tool === "write_document") return input.key === "plan" ? null : { ...REFUSED,
    message: "This task is in Plan mode: only its Plan document (key `plan`) can be written. Put what you have into the plan." };
  return REFUSED_IN_PLAN_MODE.has(tool) ? { ...REFUSED,
    message: "This task is in Plan mode, so nothing but its plan can be changed. Write this step into the plan; it can be done after the plan is approved." } : null;
}

const READING_NAME = /(^|[:._-])(get|list|search|read|find|fetch|query|lookup|view|show|describe|count|check|retrieve|recall|suggest|status|whoami)([:._-]|$)/;

/**
 * A connected app's tool that surely only reads. The tool catalog calls a tool "read" when nothing says otherwise, also
 * when its app gives no hint and its name no known verb (`run_job`, `invite_user`). Plan mode needs more than that:
 * the app's own read-only hint, or a name that says it reads.
 */
export function toolSurelyReads(tool: Pick<ToolGatewayDescriptor, "name" | "risk" | "upstreamToolName" | "providerMetadata">): boolean {
  if (tool.risk !== "read") return false;
  const annotations = (tool.providerMetadata as { annotations?: { readOnlyHint?: unknown } } | undefined)?.annotations;
  if (annotations?.readOnlyHint === true) return true;
  const name = (tool.upstreamToolName ?? tool.name.split(/[.:/]/).pop() ?? tool.name).replace(/([a-z0-9])([A-Z])/g, "$1_$2").toLowerCase();
  return READING_NAME.test(name);
}
