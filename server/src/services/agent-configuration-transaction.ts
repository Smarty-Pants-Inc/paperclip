import type { Db } from "@paperclipai/db";
import type { AgentConfigurationPatch, UpdateAgentOptions } from "../lib/agent-records.js";
import type { ActivityPublication } from "../types/activity-publication.js";
import { conflict } from "../errors.js";
import { updateAgentConfiguration } from "../modules/agent-lifecycle/configuration.js";
import { createAgentLifecycleEffects } from "./agent-lifecycle.js";

/**
 * Pass the caller's post-commit `publications` to have the write's activity
 * (for example `secret.binding.created`) published after the transaction
 * commits; without it they are recorded but not published live.
 */
export function updateAgentConfigurationInTransaction(tx: Db, id: string, data: Omit<AgentConfigurationPatch, "budgetMonthlyCents">, options?: UpdateAgentOptions, publications?: ActivityPublication[]) {
  if (Object.prototype.hasOwnProperty.call(data, "budgetMonthlyCents")) {
    throw conflict("Budget changes require a root lifecycle command");
  }
  return updateAgentConfiguration(tx, createAgentLifecycleEffects(), id, data, options, publications);
}
