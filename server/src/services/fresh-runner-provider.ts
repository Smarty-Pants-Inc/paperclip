import type { Db } from "@paperclipai/db";
import { unprocessable } from "../errors.js";
import { managedAgentProfileService } from "./managed-agent-profiles.js";
import { remoteAgentProfileService } from "./remote-agent-profiles.js";
import { PaperclipRunnerProviderProfileError, resolvePaperclipRunnerProviderProfile,
  validatePaperclipRunnerDotConfig, validatePaperclipRunnerGrokConfig } from "./native-runtime/provider-profile.js";

export async function assertFreshPaperclipRunnerProvider(
  db: Db, companyId: string, adapterType: string, adapterConfig: Record<string, unknown>,
): Promise<void> {
  if (adapterType !== "paperclip_runner") return;
  let profile;
  try {
    if (adapterConfig.provider === "grok_bot") {
      validatePaperclipRunnerGrokConfig(adapterConfig, false);
      return;
    }
    if (adapterConfig.provider === "openai_dot") {
      validatePaperclipRunnerDotConfig(adapterConfig, false);
      return;
    }
    profile = resolvePaperclipRunnerProviderProfile(adapterConfig, { companyId });
  } catch (error) {
    if (error instanceof PaperclipRunnerProviderProfileError) throw unprocessable(error.message, { code: error.code });
    throw error;
  }
  if (profile.provider === "claude_managed") {
    await managedAgentProfileService(db).requireQualified(companyId, profile.managedProfileId);
  } else if (profile.provider === "aws_agentcore") {
    await remoteAgentProfileService(db).requireQualified(companyId, profile.agentCoreProfileId, "aws_bedrock_agentcore_harness");
  }
}
