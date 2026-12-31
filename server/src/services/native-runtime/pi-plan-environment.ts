import { CONFIGURED_ENVIRONMENT_KEYS, NativeTurnStartRefusedError } from "../../vendor/paperclip-runner/index.js";

const READ_ONLY = "PAPERCLIP_PI_READ_ONLY";
const DISABLED_TOOLS = "PAPERCLIP_PI_DISABLED_TOOLS";
const SUBAGENTS = "PAPERCLIP_PI_SUBAGENTS";
/** The driver's own bound for the list. */
const MAX_DISABLED_TOOLS = 16;
/** Pi's built-in tools that can change something. */
const CHANGING_TOOLS = ["bash", "powershell", "edit", "write"];

/**
 * Fork: Pi has no plan mode, so a Plan-mode run gets one from its launch: Pi starts without its shell and its
 * file-changing tools, for the model and for its scripts. `PAPERCLIP_PI_READ_ONLY=on` asks the Pi driver for its
 * read-only start, which also offers Pi's search tools. A driver from before that setting ignores it, so the list of
 * tools an agent may not use, which every driver knows, says the same beside it. Child agents stay off.
 *
 * This is the launch's own copy. The agent's saved environment, on which a conversation is matched, doesn't change.
 */
export function piPlanEnvironment(environment: NodeJS.ProcessEnv): NodeJS.ProcessEnv {
  const raw = environment[DISABLED_TOOLS];
  let configured: unknown = [];
  // A list the driver can't read makes it refuse the launch, in every mode. Leave that refusal to it.
  if (raw) { try { configured = JSON.parse(raw); } catch { return environment; } }
  if (!Array.isArray(configured)) return environment;
  const tools = [...new Set([...configured, ...CHANGING_TOOLS])];
  // The agent's own entries can't be dropped for ours, nor ours for them: this agent can't plan safely.
  if (configured.length <= MAX_DISABLED_TOOLS && tools.length > MAX_DISABLED_TOOLS)
    throw new NativeTurnStartRefusedError("pi_plan_disabled_tools_full", { kind: "collaboration_mode", requested: "plan" });
  const added = { [READ_ONLY]: "on", [DISABLED_TOOLS]: JSON.stringify(tools), [SUBAGENTS]: "off" };
  const marker = environment[CONFIGURED_ENVIRONMENT_KEYS];
  const names = new Set<string>([...(marker === undefined ? [] : JSON.parse(marker) as string[]), ...Object.keys(added)]);
  return { ...environment, ...added, [CONFIGURED_ENVIRONMENT_KEYS]: JSON.stringify([...names].sort()) };
}
