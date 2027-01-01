import { parseAgentDetailView } from "../agent-detail-navigation";

/**
 * With the menus short, these two agent addresses are drawn without the list of the agent's pages: the one page
 * itself and a single run. `segments` are the path's parts after the company: `agents`, the agent, the tab, the run.
 */
export function standsAloneAgentPage(segments: readonly string[]): boolean {
  const tab = segments[2] ?? null;
  if (tab?.startsWith("plugin:") || tab?.startsWith("plugin%3A")) return false;
  if (tab === "runs" && segments[3]) return true;
  return parseAgentDetailView(tab) === "overview";
}
