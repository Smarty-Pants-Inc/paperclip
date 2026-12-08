import type { Db } from "@paperclipai/db";
import { normalizePiHireConfig, piHireChoiceError } from "../adapters/pi-model-selection.js";
import { isNativePi, isPiRunnerInput, resolveNewAgentRunnerForCompany } from "./agent-runner-selection.js";

type Input = Parameters<typeof resolveNewAgentRunnerForCompany>[2];
type Runner = Awaited<ReturnType<typeof resolveNewAgentRunnerForCompany>>;

/** An execution snapshot must name a choice in the fields its runner actually reads. */
export function assertPiHireExecutionChoices(selected: Runner, agentRequested: boolean) {
  if (!isPiRunnerInput(selected) || (!isNativePi(selected) && !agentRequested)) return;
  const c = selected.adapterConfig;
  const level = selected.adapterType === "pi_local" ? c.thinking
    : isNativePi(selected) ? c.piRpcThinkingLevel ?? c.modelReasoningEffort ?? c.reasoningEffort ?? c.effort : c.piThinkingLevel;
  const actual = normalizePiHireConfig({}, { model: c.model, piRpcThinkingLevel: level });
  if (actual.piRpcThinkingLevel !== normalizePiHireConfig({}, c).piRpcThinkingLevel) {
    throw piHireChoiceError(["piRpcThinkingLevel"], " The saved reasoning settings do not agree.");
  }
}

/** Check the requester's choices before any runner can supply a default. */
export async function prepareHireRunnerSelection(db: Db, companyId: string, input: Input,
  requested: Record<string, unknown>, options: { agentRequested?: boolean; inherited?: boolean } = {}) {
  const agentPi = options.agentRequested === true && !input.setupOnly && isPiRunnerInput(input);
  if (!options.inherited && (isNativePi(input) || agentPi)) {
    const config: Record<string, unknown> = normalizePiHireConfig(input.adapterConfig ?? {}, requested, input.setupOnly);
    if (isNativePi(input)) input = { ...input, adapterConfig: config };
    else {
      const { piRpcThinkingLevel, modelReasoningEffort, reasoningEffort, effort, ...rest } = config;
      input = { ...input, adapterConfig: { ...rest,
        [input.adapterType === "pi_local" ? "thinking" : "piThinkingLevel"]: piRpcThinkingLevel } };
    }
  }
  const selected = await resolveNewAgentRunnerForCompany(db, companyId, input);
  const runner = !options.inherited && isNativePi(selected)
    ? { ...selected, adapterConfig: normalizePiHireConfig(selected.adapterConfig, requested, input.setupOnly) } : selected;
  if (!input.setupOnly && !options.inherited) assertPiHireExecutionChoices(runner, agentPi);
  return { runner };
}
