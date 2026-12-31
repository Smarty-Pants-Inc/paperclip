import { isMap, parseDocument } from "yaml";
import { agentConfigurationSpec, canonicalAgentConfiguration } from "@paperclipai/shared";
import type { AgentConfigurationSnapshot } from "./load";

/** Fork: what the panel "Runs at once" saved: fields of `runtimeConfig.heartbeat`. */
export type SavedRuns = Partial<Record<"maxConcurrentRuns" | "reservedRuns", number>>;

/** The unsaved text with the numbers the panel saved, or null if the text cannot be read. A text that leaves out runtimeConfig keeps it so. */
function textWithRuns(source: string, runs: SavedRuns): string | null {
  const document = parseDocument(source, { version: "1.2", schema: "core", uniqueKeys: true, stringKeys: true });
  if (document.errors.length) return null;
  if (!document.hasIn(["spec", "runtimeConfig"])) return source;
  if (!isMap(document.getIn(["spec", "runtimeConfig"]))) return null;
  const heartbeat = document.getIn(["spec", "runtimeConfig", "heartbeat"]);
  if (heartbeat !== undefined && !isMap(heartbeat)) return null;
  for (const [key, value] of Object.entries(runs)) document.setIn(["spec", "runtimeConfig", "heartbeat", key], value);
  return document.toString({ lineWidth: 0 });
}

/**
 * Fork: an unsaved text after the panel saved its numbers: the text keeps every edit and shows the numbers, and counts from what
 * is saved now. Null if anything else changed too: then the text's own save reports it, as for every change made elsewhere.
 */
export function followSavedRuns(source: string, saved: AgentConfigurationSnapshot, now: AgentConfigurationSnapshot, runs: SavedRuns) {
  const before = agentConfigurationSpec(saved.core), after = agentConfigurationSpec(now.core);
  const runtimeConfig = before.runtimeConfig as Record<string, unknown>;
  const expected = { ...before, runtimeConfig: { ...runtimeConfig, heartbeat: { ...(runtimeConfig.heartbeat as object | undefined), ...runs } } };
  if (canonicalAgentConfiguration(expected) !== canonicalAgentConfiguration(after)) return null;
  const text = textWithRuns(source, runs);
  if (text === null) return null;
  // Skills, tools, channels and the rest stay as they were read, so a change made to them elsewhere is still found.
  const snapshot: AgentConfigurationSnapshot = { ...saved, agent: now.agent, core: now.core, revisions: now.revisions,
    document: { ...saved.document, spec: { ...saved.document.spec, runtimeConfig: now.document.spec.runtimeConfig } } };
  return { text, snapshot };
}
