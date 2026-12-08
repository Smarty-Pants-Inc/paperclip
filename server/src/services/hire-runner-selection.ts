import type { Db } from "@paperclipai/db";
import { normalizePiHireConfig } from "../adapters/pi-model-selection.js";
import { isNativePi, resolveNewAgentRunnerForCompany } from "./agent-runner-selection.js";

type Input = Parameters<typeof resolveNewAgentRunnerForCompany>[2];

/** Keep the proposer's choices separate from the runner's defaults and translated execution config. */
export async function prepareHireRunnerSelection(db: Db, companyId: string, input: Input,
  requested: Record<string, unknown>, inherited = false) {
  const explicitConfig = !inherited && isNativePi(input)
    ? normalizePiHireConfig(input.adapterConfig ?? {}, requested, input.setupOnly) : undefined;
  const selected = await resolveNewAgentRunnerForCompany(db, companyId, explicitConfig ? { ...input, adapterConfig: explicitConfig } : input);
  const runner = !inherited && isNativePi(selected)
    ? { ...selected, adapterConfig: normalizePiHireConfig(selected.adapterConfig, requested, input.setupOnly) } : selected;
  return { runner, explicitConfig };
}
