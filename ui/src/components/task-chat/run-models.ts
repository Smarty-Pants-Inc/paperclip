import { createContext } from "react";
import type { IssueRunModel } from "@paperclipai/shared";
import type { TaskChatItem } from "./task-chat-model";
import { EFFORT_LABELS, piModelName } from "./composer-run-settings";

type Runs = ReadonlyMap<string, { agentId: string; admittedModel?: IssueRunModel }>;

export const RunModelContext = createContext<ReadonlyMap<string, string>>(new Map());

export function runModelFooters(runs: Runs) {
  const models = new Map<string, string>();
  for (const [id, { admittedModel: choice }] of runs) {
    if (!choice?.model || choice.source === "agent_default") continue;
    const name = piModelName(choice.model);
    if (!choice.defaultModel || name !== piModelName(choice.defaultModel)) models.set(id, name);
  }
  return models;
}

/** Work segments and saved replies may both describe one turn. Use the displayed
 * reply order, never the order in which the history and live reads arrived. */
export function withModelSwitches(items: TaskChatItem[], runs: Runs): TaskChatItem[] {
  const seen = new Set<string>();
  const result: TaskChatItem[] = [];
  let previous: ReturnType<Runs["get"]>;
  for (const item of items) {
    if (item.kind === "marker" && item.variant === "session_start") previous = undefined;
    const id = item.kind === "turn" && !item.workOnly ? item.sourceRunId
      : item.kind === "message" && item.author === "agent" && !item.interstitial
        ? item.sourceRunId ?? item.attachedTurn?.sourceRunId : undefined;
    if (id && !seen.has(id)) {
      seen.add(id);
      const run = runs.get(id);
      const choice = run?.admittedModel;
      const last = previous?.admittedModel;
      if (choice?.nativeSessionId && choice.nativeSessionId === last?.nativeSessionId
        && run?.agentId === previous?.agentId && choice.model && last.model
        && piModelName(choice.model) !== piModelName(last.model)) {
        const name = piModelName(choice.model);
        const level = choice.level ? ` · ${EFFORT_LABELS[choice.level] ?? choice.level}` : "";
        const returning = choice.source === "agent_default";
        result.push({
          id: `${id}:model-switch`, runId: id, kind: "marker", variant: "model_switch",
          label: returning ? `Back on ${name}${level} (agent default). Same conversation.`
            : `Now on ${name}${level}. Same conversation. ${name} does not see ${piModelName(last.model)}'s private reasoning.`,
        });
      }
      previous = run;
    }
    result.push(item);
  }
  return result.length === items.length ? items : result;
}
